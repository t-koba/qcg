import { appendFileSync } from "node:fs";
import { resolve } from "node:path";
import { pathToFileURL } from "node:url";

export function hasReusableMizuRun(payload, sha) {
  if (
    !Array.isArray(payload?.workflow_runs) ||
    !Number.isSafeInteger(payload.total_count) ||
    payload.total_count !== payload.workflow_runs.length
  ) {
    return false;
  }

  const matchingRuns = payload.workflow_runs.filter(
    (run) =>
      run?.head_sha === sha &&
      run.head_branch === "mizu" &&
      run.path === ".github/workflows/ci.yml" &&
      run.event === "workflow_dispatch",
  );
  if (matchingRuns.length === 0) return false;
  if (
    !matchingRuns.every(
      (run) =>
        run.status === "completed" && Number.isSafeInteger(run.id) && run.id > 0,
    )
  ) {
    return false;
  }
  if (matchingRuns.length === 1) return matchingRuns[0].conclusion === "success";
  if (
    !matchingRuns.every(
      (run) =>
        Number.isSafeInteger(run.run_number) &&
        run.run_number > 0 &&
        Number.isSafeInteger(run.run_attempt) &&
        run.run_attempt > 0,
    )
  ) {
    return false;
  }

  // The API list order is not evidence of recency; run numbers and attempts are.
  let latest = matchingRuns[0];
  for (const run of matchingRuns.slice(1)) {
    const newer =
      run.run_number > latest.run_number ||
      (run.run_number === latest.run_number && run.run_attempt > latest.run_attempt);
    if (newer) {
      latest = run;
      continue;
    }
    const tied =
      run.run_number === latest.run_number && run.run_attempt === latest.run_attempt;
    if (tied) return false;
  }
  return latest.conclusion === "success";
}

export async function hasVerifiedPromotionCi({
  workflowName,
  eventName,
  ref,
  sha,
  repository,
  token,
  fetchImpl = globalThis.fetch,
}) {
  if (workflowName !== "CI" || eventName !== "push" || ref !== "refs/heads/main") {
    return false;
  }
  if (!sha || !token || typeof fetchImpl !== "function") return false;

  const [owner, repo, extra] = String(repository ?? "").split("/");
  if (!owner || !repo || extra !== undefined) return false;

  const url = new URL(
    `https://api.github.com/repos/${encodeURIComponent(owner)}/${encodeURIComponent(repo)}/actions/workflows/ci.yml/runs`,
  );
  url.searchParams.set("branch", "mizu");
  url.searchParams.set("event", "workflow_dispatch");
  url.searchParams.set("head_sha", sha);
  url.searchParams.set("status", "completed");
  url.searchParams.set("per_page", "100");

  try {
    const response = await fetchImpl(url, {
      headers: {
        accept: "application/vnd.github+json",
        authorization: `Bearer ${token}`,
        "x-github-api-version": "2026-03-10",
      },
      signal: AbortSignal.timeout(10_000),
    });
    if (!response.ok) return false;
    return hasReusableMizuRun(await response.json(), sha);
  } catch {
    // Missing or unreadable evidence runs the full suite; only a verified match skips it.
    return false;
  }
}

async function main() {
  const reuse = await hasVerifiedPromotionCi({
    workflowName: process.env.GITHUB_WORKFLOW,
    eventName: process.env.GITHUB_EVENT_NAME,
    ref: process.env.GITHUB_REF,
    sha: process.env.GITHUB_SHA,
    repository: process.env.GITHUB_REPOSITORY,
    token: process.env.GH_TOKEN,
  });
  const output = process.env.GITHUB_OUTPUT;
  if (!output) throw new Error("GITHUB_OUTPUT is unavailable");
  appendFileSync(output, `reuse=${reuse}\n`);
}

if (process.argv[1] && import.meta.url === pathToFileURL(resolve(process.argv[1])).href) {
  await main();
}
