import { spawnSync } from "node:child_process";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import { createRequire } from "node:module";
import assert from "node:assert/strict";

// Reuse the locked verification dependencies installed before check-core.sh.
const { load } = createRequire(
  new URL("../frontend/generator/package.json", import.meta.url),
)("js-yaml");

const ci = readFileSync(new URL("../.github/workflows/ci.yml", import.meta.url), "utf8");
const release = readFileSync(
  new URL("../.github/workflows/release.yml", import.meta.url),
  "utf8",
);
const { jobs: releaseJobs } = load(release);

function jobBlock(source, id) {
  const lines = source.split(/\r?\n/);
  const jobLine = /^  ([A-Za-z0-9_-]+):\s*$/;
  const start = lines.findIndex((line) => jobLine.exec(line)?.[1] === id);
  assert.notEqual(start, -1, `workflow must define job ${id}`);
  let end = lines.length;
  for (let index = start + 1; index < lines.length; index += 1) {
    if (jobLine.test(lines[index])) {
      end = index;
      break;
    }
  }
  return lines.slice(start, end).join("\n");
}

test("release and reusable CI use distinct concurrency groups per ref", () => {
  const ciConcurrency = load(ci).concurrency;
  const releaseConcurrency = load(release).concurrency;
  assert.equal(ciConcurrency.group, "qcg-ci-${{ github.ref }}");
  assert.equal(releaseConcurrency.group, "qcg-release-${{ github.ref }}");
  assert.notEqual(ciConcurrency.group, releaseConcurrency.group);
  assert.equal(ciConcurrency["cancel-in-progress"], false);
  assert.equal(releaseConcurrency["cancel-in-progress"], false);
});

test("tag releases wait for local CI on the same commit before bundle publication", () => {
  const triggers = ci.split(/^jobs:\s*$/m, 1)[0];
  const releaseTriggers = release.split(/^jobs:\s*$/m, 1)[0];
  assert.match(releaseTriggers, /^  push:\n    tags:\n      - "v\*"\s*$/m);
  assert.match(triggers, /^  workflow_call:\s*$/m);
  assert.match(triggers, /^  push:\n    branches: \[main\]/m);
  assert.match(triggers, /^  pull_request:\s*$/m);
  assert.match(triggers, /^  workflow_dispatch:\s*$/m);

  const requiredCi = jobBlock(release, "required-ci");
  assert.match(requiredCi, /^    uses: \.\/\.github\/workflows\/ci\.yml\s*$/m);
  assert.doesNotMatch(requiredCi, /^\s+with:\s*$/m);
  const bundle = jobBlock(release, "bundle");
  const publish = jobBlock(release, "github-release");
  assert.match(bundle, /^    needs: required-ci\s*$/m);
  assert.match(publish, /^    needs: bundle\s*$/m);
  assert.doesNotMatch(bundle, /^    if:.*\b(?:always|failure|cancelled)\s*\(/m);
  assert.doesNotMatch(publish, /^    if:.*\b(?:always|failure|cancelled)\s*\(/m);
});

test("GitHub Release publication stays tag-only on manual dispatch", () => {
  assert.equal(
    releaseJobs["github-release"].if,
    "startsWith(github.ref, 'refs/tags/')",
    "manual branch dispatch must not publish a GitHub release",
  );
});

test("tag releases attest every archive after download and before publication", () => {
  const { permissions, steps } = releaseJobs["github-release"];
  assert.deepEqual(permissions, {
    contents: "write",
    "id-token": "write",
    attestations: "write",
  });

  const download = steps.findIndex((step) => step.uses?.startsWith("actions/download-artifact@"));
  const attest = steps.findIndex((step) => step.uses?.startsWith("actions/attest@"));
  const publish = steps.findIndex((step) => step.uses?.startsWith("softprops/action-gh-release@"));
  assert.ok(download >= 0 && download < attest && attest < publish,
    "download, attestation and publication must occur in that order");
  assert.equal(steps[attest].uses, "actions/attest@1e69f48acb82d1966a394da916b4c1698aa569d6");

  const subjects = steps[attest].with["subject-path"].trim().split(/\s+/).sort();
  const publishedArchives = steps[publish].with.files.trim().split(/\s+/)
    .filter((path) => /\.(?:tar\.gz|zip)$/.test(path)).sort();
  assert.deepEqual(subjects, ["dist/**/*.tar.gz", "dist/**/*.zip"]);
  assert.deepEqual(subjects, publishedArchives);
});

test("called CI retains required jobs and Rust platforms", () => {
  const { jobs } = load(ci);
  for (const id of ["rust", "demo-frontend", "e2e", "msrv", "security", "host-cgroup"]) {
    assert.ok(Object.hasOwn(jobs, id), `CI must retain required job ${id}`);
  }
  const platforms = jobs.rust.strategy.matrix.os;
  assert.ok(Array.isArray(platforms), "Rust OS matrix must be an array");
  for (const os of ["ubuntu-latest", "macos-latest", "windows-latest"]) {
    assert.ok(platforms.includes(os), `Rust OS matrix must retain ${os}`);
  }
});

test("Rust CI gates only generated-docs verification to Linux", () => {
  const { jobs } = load(ci);
  const core = jobs.rust.steps.find((step) => step.run === "bash scripts/check-core.sh");
  assert.ok(core, "Rust CI must run shared core verification");
  assert.equal(core.if, undefined);
  assert.equal(
    core.env?.QCG_CHECK_GENERATED_DOCS,
    "${{ matrix.os == 'ubuntu-latest' }}",
  );
});

test("core verification checks generated docs unless explicitly disabled", () => {
  // Run the actual entry point without compiling Rust or running other checks.
  const stubbedCore = `
node() { :; }
cargo() { :; }
env() { :; }
python3() { :; }
rm() { :; }
bash() {
  if [[ "$1" == scripts/check-generated-docs.sh ]]; then
    printf '%s\\n' "$1"
  fi
}
export -f node cargo env python3 rm bash
command bash scripts/check-core.sh`;
  for (const value of [undefined, "", "true", "False", "false"]) {
    const result = spawnSync("bash", ["-c", stubbedCore], {
      cwd: new URL("../", import.meta.url),
      encoding: "utf8",
      env: {
        ...process.env,
        QCG_CHECK_GENERATED_DOCS: value,
        RUNNER_OS: "",
        GITHUB_STEP_SUMMARY: "",
      },
    });
    assert.equal(result.status, 0, result.error?.message ?? result.stderr);
    const calls = result.stdout.split(/\r?\n/)
      .filter((line) => line === "scripts/check-generated-docs.sh");
    assert.equal(calls.length, value === "false" ? 0 : 1, `gate value: ${JSON.stringify(value)}`);
  }
});

test("only verified same-SHA mizu promotion skips the full matrix", () => {
  const workflow = load(ci);
  const { jobs } = workflow;
  assert.equal(workflow.name, "CI");
  const verifier = jobs["promotion-verification"];
  assert.ok(verifier, "CI must verify promotion evidence");
  assert.deepEqual(verifier.permissions, { actions: "read", contents: "read" });
  assert.equal(verifier["continue-on-error"], true);
  assert.equal(verifier.outputs.reuse, "${{ steps.lookup.outputs.reuse }}");
  assert.ok(
    verifier.steps.some((step) => step.run === "node scripts/ci-promotion.mjs"),
    "the verifier must use the tested fail-open lookup",
  );

  const skip =
    "${{ always() && !cancelled() && needs.promotion-verification.outputs.reuse != 'true' }}";
  for (const id of [
    "rust",
    "demo-frontend",
    "msrv",
    "security",
    "host-cgroup",
    "container-network",
  ]) {
    assert.equal(jobs[id].if, skip, `${id} skips only after verified reuse`);
    assert.equal(jobs[id].needs, "promotion-verification");
  }
  assert.equal(
    jobs.e2e.if,
    "${{ always() && !cancelled() && needs.demo-frontend.result == 'success' && needs.promotion-verification.outputs.reuse != 'true' }}",
  );
  assert.deepEqual(jobs.e2e.needs, ["demo-frontend", "promotion-verification"]);
});
