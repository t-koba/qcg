import assert from "node:assert/strict";
import { test } from "node:test";
import { hasReusableMizuRun, hasVerifiedPromotionCi } from "./ci-promotion.mjs";

const sha = "51dab24ad3226e40404b2229245926a37db4aae8";
const goodRun = {
  head_sha: sha,
  head_branch: "mizu",
  path: ".github/workflows/ci.yml",
  event: "workflow_dispatch",
  status: "completed",
  conclusion: "success",
  id: 7,
  run_number: 7,
  run_attempt: 1,
  updated_at: "2026-12-30T05:00:00Z",
};

function workflowRuns(...runs) {
  return { total_count: runs.length, workflow_runs: runs };
}

test("promotion reuse requires a complete successful exact-SHA mizu CI dispatch", () => {
  assert.equal(hasReusableMizuRun(workflowRuns(goodRun), sha), true);
  for (const field of [
    ["head_sha", "51dab24ad3226e40404b2229245926a37db4aaa9"],
    ["head_branch", "main"],
    ["path", ".github/workflows/release.yml"],
    ["event", "push"],
    ["status", "in_progress"],
    ["conclusion", "failure"],
  ]) {
    assert.equal(
      hasReusableMizuRun(workflowRuns({ ...goodRun, [field[0]]: field[1] }), sha),
      false,
      `reject ${field[0]} mismatch`,
    );
  }
  assert.equal(hasReusableMizuRun({ workflow_runs: {} }, sha), false);
  assert.equal(hasReusableMizuRun(workflowRuns(goodRun), `${sha}0`), false);
});

test("promotion reuse follows the latest exact-SHA run, not any earlier success", () => {
  const olderSuccess = {
    ...goodRun,
    id: 10,
    run_number: 10,
    updated_at: "2026-12-30T05:00:00Z",
  };
  const newerFailure = {
    ...goodRun,
    id: 11,
    run_number: 11,
    conclusion: "failure",
    updated_at: "2026-12-30T05:10:00Z",
  };
  assert.equal(
    hasReusableMizuRun(workflowRuns(newerFailure, olderSuccess), sha),
    false,
    "a newer failure cannot be masked by an older success later in the response",
  );
  assert.equal(
    hasReusableMizuRun(
      workflowRuns(
        { ...goodRun, id: 12, run_number: 12, updated_at: "2026-12-30T05:20:00Z" },
        newerFailure,
        { ...olderSuccess, conclusion: "failure" },
      ),
      sha,
    ),
    true,
    "the latest successful run is reusable regardless of API array order",
  );
  assert.equal(
    hasReusableMizuRun(
      workflowRuns(
        olderSuccess,
        {
          ...olderSuccess,
          id: 10,
          run_attempt: 2,
          conclusion: "failure",
          updated_at: "2026-12-30T05:30:00Z",
        },
      ),
      sha,
    ),
    false,
    "a failing rerun is newer than the earlier attempt",
  );
  assert.equal(
    hasReusableMizuRun(
      workflowRuns(
        { ...goodRun, id: 11, run_number: 11, updated_at: "2026-12-30T05:20:00Z" },
        {
          ...olderSuccess,
          run_attempt: 2,
          conclusion: "failure",
          updated_at: "2026-12-30T05:30:00Z",
        },
      ),
      sha,
    ),
    false,
    "a later rerun outranks a successful run with a higher run number",
  );
  assert.equal(
    hasReusableMizuRun(
      workflowRuns(
        { ...olderSuccess, updated_at: "2026-12-30T05:10:00Z" },
        { ...newerFailure, updated_at: "2026-12-30T05:10:00Z" },
        { ...goodRun, id: 12, updated_at: "2026-12-30T05:20:00Z" },
      ),
      sha,
    ),
    true,
    "ties among older runs do not obscure a unique latest pass",
  );
});

test("incomplete or ambiguous run history falls back to full CI", () => {
  assert.equal(hasReusableMizuRun({ total_count: 2, workflow_runs: [goodRun] }, sha), false);
  assert.equal(hasReusableMizuRun({ workflow_runs: [goodRun] }, sha), false);
  assert.equal(
    hasReusableMizuRun(
      workflowRuns(
        { ...goodRun, id: 10, updated_at: "2026-12-30T05:10:00Z" },
        { ...goodRun, id: 11, updated_at: "2026-12-30T05:10:00Z" },
      ),
      sha,
    ),
    false,
    "tied completion times are ambiguous",
  );
  assert.equal(
    hasReusableMizuRun(
      workflowRuns(
        { ...goodRun, id: 10 },
        { ...goodRun, id: 11, updated_at: undefined },
      ),
      sha,
    ),
    false,
    "multiple runs without update timestamps are ambiguous",
  );
  assert.equal(
    hasReusableMizuRun(
      workflowRuns(
        { ...goodRun, id: 10, run_number: 10 },
        { ...goodRun, id: 11, run_number: 11, status: "in_progress" },
      ),
      sha,
    ),
    false,
    "an unexpected nonterminal matching run makes the lookup untrustworthy",
  );
  assert.equal(
    hasReusableMizuRun(
      workflowRuns(
        { ...goodRun, id: 10, run_number: 10 },
        { ...goodRun, id: undefined, run_number: 11 },
      ),
      sha,
    ),
    false,
    "a matching run with missing identity metadata cannot be ignored",
  );
});

test("only a main push queries the exact mizu workflow run", async () => {
  let calls = 0;
  const fetchImpl = async (url, options) => {
    calls += 1;
    assert.equal(
      url.pathname,
      "/repos/t-koba/qcg/actions/workflows/ci.yml/runs",
    );
    assert.equal(url.searchParams.get("branch"), "mizu");
    assert.equal(url.searchParams.get("event"), "workflow_dispatch");
    assert.equal(url.searchParams.get("head_sha"), sha);
    assert.equal(url.searchParams.get("status"), "completed");
    assert.equal(url.searchParams.get("per_page"), "100");
    assert.equal(options.headers.authorization, "Bearer test-token");
    return { ok: true, json: async () => workflowRuns(goodRun) };
  };

  const input = {
    workflowName: "CI",
    eventName: "push",
    ref: "refs/heads/main",
    sha,
    repository: "t-koba/qcg",
    token: "test-token",
    fetchImpl,
  };
  assert.equal(await hasVerifiedPromotionCi(input), true);
  for (const override of [
    { eventName: "pull_request" },
    { eventName: "workflow_dispatch" },
    { eventName: "workflow_call" },
    { workflowName: "Release", eventName: "push" },
    { ref: "refs/heads/mizu" },
  ]) {
    assert.equal(await hasVerifiedPromotionCi({ ...input, ...override }), false);
  }
  assert.equal(calls, 1, "non-promotion events do not make a lookup");
});

test("missing, invalid, or unreadable GitHub evidence falls back to full CI", async () => {
  const base = {
    workflowName: "CI",
    eventName: "push",
    ref: "refs/heads/main",
    sha,
    repository: "t-koba/qcg",
    token: "test-token",
  };
  for (const fetchImpl of [
    async () => ({ ok: false, json: async () => workflowRuns(goodRun) }),
    async () => ({ ok: true, json: async () => ({ workflow_runs: [] }) }),
    async () => ({ ok: true, json: async () => { throw new Error("invalid response"); } }),
    async () => { throw new Error("network unavailable"); },
  ]) {
    assert.equal(await hasVerifiedPromotionCi({ ...base, fetchImpl }), false);
  }
  assert.equal(
    await hasVerifiedPromotionCi({ ...base, token: "", fetchImpl: async () => assert.fail() }),
    false,
  );
});
