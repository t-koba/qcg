import assert from "node:assert/strict";
import { test } from "node:test";
import { hasSuccessfulMizuRun, hasVerifiedPromotionCi } from "./ci-promotion.mjs";

const sha = "51dab24ad3226e40404b2229245926a37db4aae8";
const goodRun = {
  head_sha: sha,
  head_branch: "mizu",
  path: ".github/workflows/ci.yml",
  event: "workflow_dispatch",
  status: "completed",
  conclusion: "success",
};

function workflowRuns(...runs) {
  return { workflow_runs: runs };
}

test("promotion reuse requires a complete successful exact-SHA mizu CI dispatch", () => {
  assert.equal(hasSuccessfulMizuRun(workflowRuns(goodRun), sha), true);
  for (const field of [
    ["head_sha", "51dab24ad3226e40404b2229245926a37db4aaa9"],
    ["head_branch", "main"],
    ["path", ".github/workflows/release.yml"],
    ["event", "push"],
    ["status", "in_progress"],
    ["conclusion", "failure"],
  ]) {
    assert.equal(
      hasSuccessfulMizuRun(workflowRuns({ ...goodRun, [field[0]]: field[1] }), sha),
      false,
      `reject ${field[0]} mismatch`,
    );
  }
  assert.equal(hasSuccessfulMizuRun({ workflow_runs: {} }, sha), false);
  assert.equal(hasSuccessfulMizuRun(workflowRuns(goodRun), `${sha}0`), false);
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
