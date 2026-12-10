import { test } from "node:test";
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

const RUSTC_PINNED = "1.100.0";
const BUDGETED_ENV = {
  RUNNER_OS: "Linux",
  QCG_RUST_CACHE_EXACT_HIT: "true",
  TEST_RUSTC_VERSION: RUSTC_PINNED,
};

function bash(script, env = {}) {
  const sourceLine = "source scripts/check-core.sh";
  const rustcStub =
    "qcg_rustc_version() { _qcg_rustc_version_line=\"rustc ${TEST_RUSTC_VERSION:-1.100.0} (test)\"; }";
  script = script.replace(sourceLine, `${sourceLine}\n${rustcStub}`);
  return spawnSync("bash", ["-c", script], {
    encoding: "utf8",
    env: { ...process.env, ...env },
  });
}

function budgetFor(label, env = {}) {
  const r = bash(`source scripts/check-core.sh
printf '%s' "$(qcg_test_time_budget_for_label ${JSON.stringify(label)})"`, {
    ...BUDGETED_ENV,
    ...env,
  });
  assert.equal(r.status, 0, r.stderr);
  return r.stdout;
}

test("v4 profile budgets only Linux exact-cache-hit rustc-1.100.0 invocations", () => {
  assert.equal(budgetFor("default workspace"), "175");
  assert.equal(
    budgetFor("default workspace", {
      QCG_TEST_TIME_BUDGET_LINUX_DEFAULT_WORKSPACE_S: "9999",
    }),
    "175",
  );
  assert.equal(budgetFor("MCP no-default"), "19");
  assert.equal(budgetFor("MCP no-default build"), "");
  assert.equal(budgetFor("server no-default"), "17");
  assert.equal(budgetFor("MCP live server build"), "");
  assert.equal(budgetFor("MCP live server"), "32");
  assert.equal(budgetFor("MCP no-default live server build"), "");
  assert.equal(budgetFor("MCP no-default live server"), "30");
  assert.equal(budgetFor("server no-default build"), "");
  assert.equal(budgetFor("unknown invocation"), "");
  assert.equal(budgetFor("default workspace ", BUDGETED_ENV), "");
  assert.equal(
    budgetFor("default workspace", { RUNNER_OS: "macOS" }),
    "",
  );
  assert.equal(
    budgetFor("default workspace", { RUNNER_OS: "Windows" }),
    "",
  );
  assert.equal(budgetFor("default workspace", { RUNNER_OS: "" }), "");
  assert.equal(
    budgetFor("default workspace", { QCG_RUST_CACHE_EXACT_HIT: "false" }),
    "",
  );
  assert.equal(
    budgetFor("default workspace", { QCG_RUST_CACHE_EXACT_HIT: "" }),
    "",
  );
  assert.equal(
    budgetFor("default workspace", {
      TEST_RUSTC_VERSION: "1.99.1",
    }),
    "",
  );
  assert.equal(
    budgetFor("default workspace", {
      TEST_RUSTC_VERSION: "1.99.0",
    }),
    "",
  );
  assert.equal(
    budgetFor("default workspace", {
      TEST_RUSTC_VERSION: "1.99.10",
    }),
    "",
  );
  assert.equal(
    budgetFor("default workspace", { TEST_RUSTC_VERSION: "unknown" }),
    "",
  );
});

test("every timing ceiling follows its recorded exact-hit evidence", () => {
  const policy = readFileSync("scripts/check-core.sh", "utf8");
  const observationRows = [...policy.matchAll(/^#   run (\d+): ([\d, ]+) s$/gm)];
  assert.deepEqual(
    observationRows.map(([, run, values]) => [run, ...values.split(", ").map(Number)]),
    [
      ["46733794421", 155, 13, 11, 21, 19],
      ["46752999991", 143, 15, 11, 25, 23],
    ],
    "policy must retain both exact-hit artifact observations",
  );
  const samples = observationRows.map(([, , values]) => values.split(", ").map(Number));
  const columns = {
    "default workspace": 0,
    "MCP no-default": 1,
    "server no-default": 2,
    "MCP live server": 3,
    "MCP no-default live server": 4,
  };
  const lines = [
    ...policy.matchAll(
      /^#   (.+): mean ([\d.]+), sample SD ([\d.]+), max (\d+) -> (\d+)s$/gm,
    ),
  ];
  assert.equal(lines.length, 4, "policy must retain four statistical ceilings");
  const server = policy.match(
    /^#   server no-default: whole-command sample \(([\d., ]+) s\), margin ([\d.]+) -> (\d+)s$/m,
  );
  assert.ok(server, "policy must record the post-build budget basis");
  const serverSample = server[1].split(", ").map(Number);
  assert.deepEqual(serverSample, samples.map((run) => run[columns["server no-default"]]));
  assert.equal(Number(server[2]), 1.5);
  assert.equal(
    Math.ceil(Number(server[2]) * Math.max(...serverSample)),
    Number(server[3]),
  );
  assert.equal(Number(server[3]), Number(budgetFor("server no-default")));
  assert.ok(
    policy.includes(
      'qcg_test_time "MCP no-default build" env CARGO_BUILD_WARNINGS=deny cargo test -p mcp --no-default-features --locked --no-run\n' +
        'qcg_test_time "MCP no-default" env CARGO_BUILD_WARNINGS=deny cargo test -p mcp --no-default-features --locked\n',
    ),
    "MCP no-default must separate its build from the timed test invocation",
  );
  assert.ok(
    policy.includes(
      'qcg_test_time "server no-default build" env CARGO_BUILD_WARNINGS=deny cargo test -p server --no-default-features --locked --no-run\n' +
        'qcg_test_time "server no-default" env CARGO_BUILD_WARNINGS=deny cargo test -p server --no-default-features --locked\n',
    ),
    "warn-denying build must precede the unchanged feature-off test command",
  );
  assert.ok(
    policy.includes(
      '  qcg_test_time "MCP live server build" cargo test -p mcp --features mcp-test-server --locked --no-run\n' +
        '  qcg_test_time "MCP live server" cargo test -p mcp --features mcp-test-server --locked\n' +
        '  qcg_test_time "MCP no-default live server build" cargo test -p mcp --no-default-features --features mcp-test-server --locked --no-run\n' +
        '  qcg_test_time "MCP no-default live server" cargo test -p mcp --no-default-features --features mcp-test-server --locked\n',
    ),
    "both live-server feature builds must precede their timed post-build test commands",
  );

  for (const [, label, mean, sd, max, ceiling] of lines) {
    const sample = samples.map((run) => run[columns[label]]);
    const sampleMean = sample.reduce((sum, value) => sum + value, 0) / sample.length;
    const sampleSd = Math.sqrt(
      sample.reduce((sum, value) => sum + (value - sampleMean) ** 2, 0) /
        (sample.length - 1),
    );
    assert.equal(Number(mean).toFixed(2), sampleMean.toFixed(2), `${label}: recorded mean`);
    assert.equal(Number(sd).toFixed(2), sampleSd.toFixed(2), `${label}: recorded sample SD`);
    assert.equal(Number(max), Math.max(...sample), `${label}: recorded maximum`);
    assert.equal(
      Math.ceil(Number(mean) + 3 * Number(sd)),
      Number(ceiling),
      `${label}: ceiling must be ceil(mean+3*sample_SD)`,
    );
    assert.ok(Number(max) <= Number(ceiling), `${label}: max must fit the ceiling`);
    assert.equal(Number(ceiling), Number(budgetFor(label)), `${label}: configured ceiling`);
  }
});

test("budget toolchain pin matches the Rust CI job", () => {
  const workflow = readFileSync(".github/workflows/ci.yml", "utf8");
  const rustJob = workflow.match(/^  rust:\n([\s\S]*?)(?=^  [a-z][a-z0-9_-]*:)/m);
  assert.ok(rustJob, "CI workflow must define its rust job");
  const workflowPin = rustJob[1].match(/^\s+toolchain:\s*([0-9.]+)(?:\s+#.*)?$/m);
  assert.ok(workflowPin, "Rust CI job must pin its toolchain");

  const policy = readFileSync("scripts/check-core.sh", "utf8");
  const budgetPin = policy.match(/^QCG_TEST_TIME_BUDGET_RUSTC_VERSION=([0-9.]+)$/m);
  assert.ok(budgetPin, "budget profile must pin the toolchain it measures");
  assert.equal(budgetPin[1], workflowPin[1]);
});

test("budget verdict is synthetic: within at the bound, exceeded above it", () => {
  let r = bash(
    `source scripts/check-core.sh
set +e
qcg_test_time_check_budget "default workspace" 0
echo "rc=$?"`,
    BUDGETED_ENV,
  );
  assert.equal(r.status, 0, r.stderr);
  assert.match(r.stdout, /rc=0/);

  r = bash(
    `source scripts/check-core.sh
set +e
qcg_test_time_check_budget "default workspace" 175
echo "rc=$?"`,
    BUDGETED_ENV,
  );
  assert.equal(r.status, 0, r.stderr);
  assert.match(r.stdout, /rc=0/);

  r = bash(
    `source scripts/check-core.sh
set +e
qcg_test_time_check_budget "default workspace" 176
echo "rc=$?"`,
    BUDGETED_ENV,
  );
  assert.equal(r.status, 0, r.stderr);
  assert.match(r.stdout, /rc=1/);
  assert.match(r.stderr, /qcg-test-time-budget exceeded/);
  assert.match(r.stderr, /label="default workspace"/);
  assert.match(r.stderr, /budget_s=175/);
  assert.match(r.stderr, /policy=v4/);

  // Unbudgeted labels never exceed, even far above the budget.
  r = bash(
    `source scripts/check-core.sh
set +e
qcg_test_time_check_budget "unknown invocation" 10000
echo "rc=$?"`,
    BUDGETED_ENV,
  );
  assert.equal(r.status, 0, r.stderr);
  assert.match(r.stdout, /rc=0/);
  assert.doesNotMatch(r.stderr, /exceeded/);
});

test("timed wrapper keeps output, fails on exceed, preserves prior failure", () => {
  // Within budget: instant command passes with the budget line.
  let r = bash(
    `source scripts/check-core.sh
unset GITHUB_STEP_SUMMARY
set +e
qcg_test_time "default workspace" true
echo "rc=$?"`,
    BUDGETED_ENV,
  );
  assert.equal(r.status, 0, r.stderr);
  assert.match(r.stdout, /qcg-test-time label="default workspace" result=passed elapsed_s=/);
  assert.match(
    r.stdout,
    /qcg-test-time-budget policy=v4 label="default workspace" budget_s=175 elapsed_s=\d+ verdict=within/,
  );

  // Unbudgeted label reports no budget and still passes.
  r = bash(
    `source scripts/check-core.sh
unset GITHUB_STEP_SUMMARY
set +e
qcg_test_time "unknown invocation" true
echo "rc=$?"`,
    BUDGETED_ENV,
  );
  assert.equal(r.status, 0, r.stderr);
  assert.match(r.stdout, /budget_s=none elapsed_s=\d+ verdict=none/);

  // Synthetic Bash SECONDS avoids sleeping while exercising the wrapper.
  r = bash(
    `source scripts/check-core.sh
unset GITHUB_STEP_SUMMARY
fake_over_budget() { SECONDS=$((start + 176)); }
set +e
qcg_test_time "default workspace" fake_over_budget
echo "rc=$?"`,
    BUDGETED_ENV,
  );
  assert.equal(r.status, 0, r.stderr);
  assert.match(r.stdout, /result=passed/);
  assert.match(r.stdout, /budget_s=175 elapsed_s=176 verdict=exceeded/);
  assert.match(r.stderr, /qcg-test-time-budget exceeded/);
  assert.match(r.stdout, /rc=1/);

  // A preexisting command failure keeps its own exit code on exceed.
  r = bash(
    `source scripts/check-core.sh
unset GITHUB_STEP_SUMMARY
fake_failed_over_budget() { SECONDS=$((start + 176)); return 42; }
set +e
qcg_test_time "default workspace" fake_failed_over_budget
echo "rc=$?"`,
    BUDGETED_ENV,
  );
  assert.equal(r.status, 0, r.stderr);
  assert.match(r.stdout, /result=failed/);
  assert.match(r.stdout, /budget_s=175 elapsed_s=176 verdict=exceeded/);
  assert.match(r.stderr, /qcg-test-time-budget exceeded/);
  assert.match(r.stdout, /rc=42/);
});

test("timing report carries policy version, budget columns, and exceed note", () => {
  const dir = mkdtempSync(join(tmpdir(), "qcg-timing-budget-"));
  const summary = join(dir, "summary.md");
  const runId = `timing-budget-${process.pid}`;
  const artifact = `target/qcg-test-time-${runId}-0.md`;
  try {
    const r = bash(
      `source scripts/check-core.sh
rm -f "$GITHUB_STEP_SUMMARY"
set +e
qcg_test_time "default workspace" true
qcg_test_time "MCP no-default build" true
qcg_test_time "MCP no-default" true
qcg_test_time "server no-default build" true
qcg_test_time "server no-default" true
qcg_test_time "MCP live server build" true
qcg_test_time "MCP live server" true
qcg_test_time "MCP no-default live server build" true
qcg_test_time "MCP no-default live server" true
fake_over_budget() { SECONDS=$((start + 176)); }
qcg_test_time "default workspace" fake_over_budget
echo "rc=$?"`,
      {
        ...BUDGETED_ENV,
        GITHUB_STEP_SUMMARY: summary,
        GITHUB_RUN_ID: runId,
        GITHUB_RUN_ATTEMPT: "0",
      },
    );
    assert.equal(r.status, 0, r.stderr);
    const text = readFileSync(summary, "utf8");
    assert.match(text, /timing_budget_policy=v4/);
    assert.match(text, /budgets_s=\{default workspace:175; MCP no-default:19; server no-default:17;/);
    assert.match(text, /MCP live server:32; MCP no-default live server:30\}/);
    assert.ok(
      text.includes(
        "timing_budget_basis=Rust 1.100.0 exact-hit whole-command samples from runs 46733794421 and 46752999991: default 155/143s, MCP no-default 13/15s, server no-default 11/11s, MCP live 21/25s, MCP no-default live server 19/23s. Four ceilings use ceil(mean+3*sample_sd); server no-default uses ceil(1.5*max)=17s. These are engineering margins, not calibrated false-alarm guarantees.",
      ),
      "timing summary must carry the complete basis sentence",
    );
    assert.match(
      text,
      /\| invocation \| result \| elapsed_s \| budget_s \| budget_result \|/,
    );
    assert.match(text, /\| default workspace \| passed \| \d+ \| 175 \| within \|/);
    assert.match(text, /\| MCP no-default build \| passed \| \d+ \| none \| none \|/);
    assert.match(text, /\| MCP no-default \| passed \| \d+ \| 19 \| within \|/);
    assert.match(text, /\| default workspace \| passed \| 176 \| 175 \| exceeded \|/);
    assert.match(text, /server no-default measures the post-build Cargo test invocation/);
    assert.match(text, /server no-default build is a separate visible, unbudgeted diagnostic/);
    assert.match(text, /MCP no-default also measures the post-build Cargo test invocation/);
    assert.match(text, /Both MCP live-server variants likewise separate their unbudgeted build rows from post-build timed test invocations/);
    assert.match(text, /\| server no-default build \| passed \| \d+ \| none \| none \|/);
    assert.match(text, /\| server no-default \| passed \| \d+ \| 17 \| within \|/);
    assert.match(text, /\| MCP live server build \| passed \| \d+ \| none \| none \|/);
    assert.match(text, /\| MCP live server \| passed \| \d+ \| 32 \| within \|/);
    assert.match(text, /\| MCP no-default live server build \| passed \| \d+ \| none \| none \|/);
    assert.match(text, /\| MCP no-default live server \| passed \| \d+ \| 30 \| within \|/);
    assert.match(text, /\*\*qcg-test-time-budget exceeded\*\*/);
    const artifactText = readFileSync(artifact, "utf8");
    assert.match(artifactText, /timing_budget_policy=v4/);
  } finally {
    rmSync(dir, { recursive: true, force: true });
    rmSync(artifact, { force: true });
  }
});
