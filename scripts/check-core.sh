#!/usr/bin/env bash
# Canonical Rust/API verification, shared by local validation and OS CI.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]:-$0}")/.."

# Minimal in-CI visibility for existing Rust test invocation wall time.
# Uses only the portable Bash builtin SECONDS (whole-second resolution);
# stdout/stderr of the wrapped command pass through unchanged.
_qcg_test_time_header_written=0
_qcg_test_time_artifact="target/qcg-test-time-${GITHUB_RUN_ID:-local}-${GITHUB_RUN_ATTEMPT:-0}.md"

# Measured invocation budget v4 (Bash SECONDS whole-command wall time,
# not pure test or per-test timing). All five values use exact-cache-hit Linux
# timing artifacts from runs 46733794421 (sha fa6788e) and 46752999991
# (sha 0883932), both on rustc 1.100.0. Four ceilings use ceil(mean+3*sample_SD)
# across those two observations; the server no-default test keeps the existing
# 1.5x maximum margin because it is a short post-build invocation:
#   default workspace: mean 149.00, sample SD 8.49, max 155 -> 175s
#   MCP no-default: mean 14.00, sample SD 1.41, max 15 -> 19s
#     (whole-command samples; the row is measured post-build after the
#      MCP build split, so the unchanged ceiling is a conservative envelope
#      until enough post-build samples exist to ratchet it down)
#   MCP live server: mean 23.00, sample SD 2.83, max 25 -> 32s
#   MCP no-default live server: mean 21.00, sample SD 2.83, max 23 -> 30s
#   server no-default: whole-command sample (11, 11 s), margin 1.5 -> 17s
# Exact-hit artifact observations (Bash SECONDS, in the order above):
#   run 46733794421: 155, 13, 11, 21, 19 s
#   run 46752999991: 143, 15, 11, 25, 23 s
# The ceilings are engineering envelopes, not calibrated false-alarm
# guarantees. Apply only with RUNNER_OS=Linux, cargo exact cache hit=true and
# rustc=1.100.0. Other OS/groups, cache/setup brackets, CI job duration and
# run/day totals remain unbudgeted. `check-core-timing-budget.test.mjs` keeps
# this pin aligned with the `rust` job in `.github/workflows/ci.yml`.
# Focused tests synthesize elapsed time through Bash SECONDS; production
# policy values are fixed here and cannot be raised through the environment.
QCG_TEST_TIME_BUDGET_POLICY_VERSION=v4
QCG_TEST_TIME_BUDGET_LINUX_DEFAULT_WORKSPACE_S=175
QCG_TEST_TIME_BUDGET_LINUX_MCP_NO_DEFAULT_S=19
QCG_TEST_TIME_BUDGET_LINUX_SERVER_NO_DEFAULT_S=17
QCG_TEST_TIME_BUDGET_LINUX_MCP_LIVE_SERVER_S=32
QCG_TEST_TIME_BUDGET_LINUX_MCP_NO_DEFAULT_LIVE_SERVER_S=30
QCG_TEST_TIME_BUDGET_RUSTC_VERSION=1.100.0
_qcg_rustc_version_line=""
qcg_rustc_version() {
  if [[ -z "$_qcg_rustc_version_line" ]]; then
    _qcg_rustc_version_line="$(rustc --version 2>/dev/null)" ||
      _qcg_rustc_version_line=unknown
  fi
}
# Prints the whole-command budget in seconds for a label, or nothing when
# the current budget profile does not apply. Never fails.
qcg_test_time_budget_for_label() {
  local label="$1"
  local budget
  case "$label" in
    "default workspace") budget=$QCG_TEST_TIME_BUDGET_LINUX_DEFAULT_WORKSPACE_S ;;
    "MCP no-default") budget=$QCG_TEST_TIME_BUDGET_LINUX_MCP_NO_DEFAULT_S ;;
    "server no-default") budget=$QCG_TEST_TIME_BUDGET_LINUX_SERVER_NO_DEFAULT_S ;;
    "MCP live server") budget=$QCG_TEST_TIME_BUDGET_LINUX_MCP_LIVE_SERVER_S ;;
    "MCP no-default live server") budget=$QCG_TEST_TIME_BUDGET_LINUX_MCP_NO_DEFAULT_LIVE_SERVER_S ;;
    *) return 0 ;;
  esac
  if [[ "${RUNNER_OS:-}" != "Linux" ]]; then
    return 0
  fi
  if [[ "${QCG_RUST_CACHE_EXACT_HIT:-}" != "true" ]]; then
    return 0
  fi
  local rustc_line rustc_ver
  qcg_rustc_version
  rustc_line="$_qcg_rustc_version_line"
  if [[ "$rustc_line" =~ ^rustc[[:space:]]+([^[:space:]]+) ]]; then
    rustc_ver="${BASH_REMATCH[1]}"
  else
    return 0
  fi
  if [[ "$rustc_ver" != "$QCG_TEST_TIME_BUDGET_RUSTC_VERSION" ]]; then
    return 0
  fi
  printf '%s' "$budget"
}
# Checks one elapsed measurement against the current budget profile. Prints an
# actionable failure to stderr and returns 1 only when a budget applies and
# is exceeded; returns 0 for within-budget or no-budget.
qcg_test_time_check_budget() {
  local label="$1" elapsed="$2"
  local budget
  budget="$(qcg_test_time_budget_for_label "$label")"
  if [[ -z "$budget" ]]; then
    return 0
  fi
  if [[ "$elapsed" =~ ^[0-9]+$ ]] && [[ "$budget" =~ ^[0-9]+$ ]] && (( elapsed > budget )); then
    printf 'qcg-test-time-budget exceeded: label="%s" elapsed_s=%s budget_s=%s policy=%s (Bash SECONDS whole-command invocation wall time; see timing artifact for phase split). Action: investigate the slowdown from the qcg-test-time-* timing artifact; do not raise the budget to hide a regression (budgets ratchet down only after speedups with new evidence).\n' "$label" "$elapsed" "$budget" "$QCG_TEST_TIME_BUDGET_POLICY_VERSION" >&2
    return 1
  fi
  return 0
}
qcg_test_time() {
  local label="$1"
  shift
  local start=$SECONDS
  local status=0
  local result=passed
  "$@" || { status=$?; result=failed; }
  local elapsed=$((SECONDS - start))
  printf 'qcg-test-time label="%s" result=%s elapsed_s=%s\n' "$label" "$result" "$elapsed"
  local budget budget_display budget_result=none budget_status=0
  budget="$(qcg_test_time_budget_for_label "$label")"
  if [[ -z "$budget" ]]; then
    budget_display=none
    budget_result=none
    printf 'qcg-test-time-budget policy=%s label="%s" budget_s=none elapsed_s=%s verdict=none\n' "$QCG_TEST_TIME_BUDGET_POLICY_VERSION" "$label" "$elapsed"
  else
    budget_display="$budget"
    if qcg_test_time_check_budget "$label" "$elapsed"; then
      budget_result=within
    else
      budget_result=exceeded
      budget_status=1
    fi
    printf 'qcg-test-time-budget policy=%s label="%s" budget_s=%s elapsed_s=%s verdict=%s\n' "$QCG_TEST_TIME_BUDGET_POLICY_VERSION" "$label" "$budget" "$elapsed" "$budget_result"
  fi
  if [[ -n "${GITHUB_STEP_SUMMARY:-}" ]]; then
    if [[ $_qcg_test_time_header_written -eq 0 ]]; then
      {
        printf '### qcg test invocation wall time\n\n'
        qcg_rustc_version
        printf 'context: RUNNER_OS=%s rustc=%s\n\n' "${RUNNER_OS:-$(uname -s)}" "$_qcg_rustc_version_line"
        printf 'cargo_cache_exact_hit=%s restore_bracket_elapsed_s=%s (whole-second pre-test bracket; runner overhead included, cache post-save excluded)\n\n' "${QCG_RUST_CACHE_EXACT_HIT:-unknown}" "${QCG_RUST_CACHE_RESTORE_BRACKET_ELAPSED_S:-unknown}"
        printf 'timing_budget_policy=%s Linux_exact_hit_rustc=%s budgets_s={default workspace:%s; MCP no-default:%s; server no-default:%s; MCP live server:%s; MCP no-default live server:%s}; other profiles unbudgeted. Values are Bash SECONDS whole-command invocation wall time including Cargo overhead, not pure test or per-test timing. server no-default measures the post-build Cargo test invocation; server no-default build is a separate visible, unbudgeted diagnostic. MCP no-default also measures the post-build Cargo test invocation; its build row is the same kind of diagnostic. Both MCP live-server variants likewise separate their unbudgeted build rows from post-build timed test invocations.\n\n' "$QCG_TEST_TIME_BUDGET_POLICY_VERSION" "$QCG_TEST_TIME_BUDGET_RUSTC_VERSION" "$QCG_TEST_TIME_BUDGET_LINUX_DEFAULT_WORKSPACE_S" "$QCG_TEST_TIME_BUDGET_LINUX_MCP_NO_DEFAULT_S" "$QCG_TEST_TIME_BUDGET_LINUX_SERVER_NO_DEFAULT_S" "$QCG_TEST_TIME_BUDGET_LINUX_MCP_LIVE_SERVER_S" "$QCG_TEST_TIME_BUDGET_LINUX_MCP_NO_DEFAULT_LIVE_SERVER_S"
        printf 'timing_budget_basis=Rust 1.100.0 exact-hit whole-command samples from runs 46733794421 and 46752999991: default 155/143s, MCP no-default 13/15s, server no-default 11/11s, MCP live 21/25s, MCP no-default live server 19/23s. Four ceilings use ceil(mean+3*sample_sd); server no-default uses ceil(1.5*max)=17s. These are engineering margins, not calibrated false-alarm guarantees.\n\n'
        printf 'Values use Bash SECONDS (whole-second resolution; a displayed 0 may mean <1s) and are whole-command invocation wall times. The server no-default test row is post-build; its separate build row records compilation. '
        printf "Cargo's normal \`test result ... finished in\` lines remain target-harness timing, not per-test timing.\n\n"
        printf '| invocation | result | elapsed_s | budget_s | budget_result |\n'
        printf '|---|---|---|---|---|\n'
      } >>"$GITHUB_STEP_SUMMARY" || printf 'warning: qcg-test-time: failed to write header to GITHUB_STEP_SUMMARY\n' >&2
      _qcg_test_time_header_written=1
    fi
    printf '| %s | %s | %s | %s | %s |\n' "$label" "$result" "$elapsed" "$budget_display" "$budget_result" >>"$GITHUB_STEP_SUMMARY" || printf 'warning: qcg-test-time: failed to append to GITHUB_STEP_SUMMARY\n' >&2
    if [[ "$budget_result" == "exceeded" ]]; then
      printf '**qcg-test-time-budget exceeded**: label="%s" elapsed_s=%s budget_s=%s policy=%s; investigate the slowdown from the qcg-test-time-* timing artifact; do not raise the budget to hide a regression.\n\n' "$label" "$elapsed" "$budget_display" "$QCG_TEST_TIME_BUDGET_POLICY_VERSION" >>"$GITHUB_STEP_SUMMARY" || printf 'warning: qcg-test-time: failed to append budget verdict to GITHUB_STEP_SUMMARY\n' >&2
    fi
    # Keep a machine-readable copy because the CI evidence reader can fetch
    # artifacts, but not GitHub's per-step summary files.
    if ! mkdir -p "$(dirname "$_qcg_test_time_artifact")" ||
      ! cp "$GITHUB_STEP_SUMMARY" "$_qcg_test_time_artifact"; then
      printf 'warning: qcg-test-time: failed to copy summary artifact\n' >&2
    fi
  fi
  if [[ "$budget_status" -ne 0 && "$status" -eq 0 ]]; then
    status=1
  fi
  return $status
}

# Focused timing-budget tests source the helpers above without running the
# verification below.
if [[ "${BASH_SOURCE[0]:-}" != "${0}" ]]; then
  return 0
fi
rm -f "$_qcg_test_time_artifact"

node --test scripts/product.test.mjs scripts/release-workflow.test.mjs scripts/ci-promotion.test.mjs scripts/capabilities.test.mjs scripts/spdx.test.mjs scripts/verify-checksum.test.mjs scripts/check-core-timing-budget.test.mjs scripts/benchmark-http.test.mjs
cargo fmt --all -- --check
if [ "${QCG_CHECK_GENERATED_DOCS:-true}" != false ]; then
  bash scripts/check-generated-docs.sh
fi
QCG_CAPABILITY_MATRIX_ALLOW_FULL=1 bash scripts/check-capability-matrix.sh --all
python3 scripts/comparison/test_run_cleanup.py
python3 scripts/test-ci-job-minutes.py
bash scripts/check-third-party-notices.sh
# Clippy covers all targets here; the MSRV job keeps a separate plain workspace check.
cargo clippy --workspace --all-targets --locked -- -D warnings
# Default-feature behavior runs on every OS; platform/feature cfgs determine
# which assertions register. The Linux-only additions below exercise real
# transports.
qcg_test_time "default workspace" cargo test --workspace --locked
# The shared dev-dependency feature superset intentionally widens test graphs,
# so these non-test library checks verify the actual feature-off production
# graphs: no MCP OAuth and no server CORS. The tests below still exercise their
# no-default test behavior, but cannot establish those dependency boundaries.
env CARGO_BUILD_WARNINGS=deny cargo check -p mcp --no-default-features --lib --locked
env CARGO_BUILD_WARNINGS=deny cargo check -p server --no-default-features --lib --locked
# Compile and run feature-off variants on every OS. MCP covers the no-OAuth
# configuration; server covers the no-CORS build (identical test names do not
# imply identical compile-gated branches). Cargo 1.97+ denies local lint warnings
# without RUSTFLAGS cache churn; scope it to these feature-off test variants.
# Separate compilation from the post-build test invocation budget. The
# feature-off rebuild is otherwise charged to the MCP test budget while the
# default-feature workspace build leaves a distinct target set behind.
qcg_test_time "MCP no-default build" env CARGO_BUILD_WARNINGS=deny cargo test -p mcp --no-default-features --locked --no-run
qcg_test_time "MCP no-default" env CARGO_BUILD_WARNINGS=deny cargo test -p mcp --no-default-features --locked
# Separate compilation from the post-build test invocation budget.
qcg_test_time "server no-default build" env CARGO_BUILD_WARNINGS=deny cargo test -p server --no-default-features --locked --no-run
qcg_test_time "server no-default" env CARGO_BUILD_WARNINGS=deny cargo test -p server --no-default-features --locked
bash scripts/check-fixtures.sh
bash scripts/package-dist.sh --dry-run
if [[ "$(uname -s)" == Linux ]]; then
  # Feature-gated integration tests launch real stdio and streamable-HTTP
  # servers, complementing the in-process transport/unit tests on all OSes.
  # Keep feature compilation out of the bounded post-build test invocations.
  qcg_test_time "MCP live server build" cargo test -p mcp --features mcp-test-server --locked --no-run
  qcg_test_time "MCP live server" cargo test -p mcp --features mcp-test-server --locked
  qcg_test_time "MCP no-default live server build" cargo test -p mcp --no-default-features --features mcp-test-server --locked --no-run
  qcg_test_time "MCP no-default live server" cargo test -p mcp --no-default-features --features mcp-test-server --locked
  # Exercise the qcg serve binary over HTTP through a full run lifecycle.
  bash scripts/e2e-server-smoke.sh
fi
