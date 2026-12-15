import { spawnSync } from "node:child_process";
import { test } from "node:test";
import assert from "node:assert/strict";
import { copyFileSync, mkdtempSync, mkdirSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { Script } from "node:vm";
import { join, dirname } from "node:path";
import { fileURLToPath } from "node:url";
import {
  verify,
  verifyObservedMarkers,
  labelListing,
  parseTestListing,
  platformGatedInFile,
  platformGatedTests,
  unixGatedInFile,
  unixGatedTests,
} from "./check-capabilities.mjs";
test("only registered tests satisfy claims; empty inputs fail closed", () => {
  assert.equal(
    verify("| A | guarantee | `module::live_test` |", "module::live_test: test"),
    1,
  );
  assert.throws(() =>
    verify("| A | guarantee | `module::inert_function` |", "module::live_test: test"),
  );
  assert.throws(() => verify("", "module::live_test: test"));
  assert.throws(() => verify("| A | guarantee | `module::live_test` |", ""));
});
test("rows without a trailing pipe still bind their Test cell", () => {
  assert.equal(
    verify("| A | guarantee | `module::live_test`", "module::live_test: test"),
    1,
  );
  assert.throws(() =>
    verify("| A | guarantee | `module::deleted_test`", "module::live_test: test"),
  );
  assert.throws(() =>
    verify(
      "| A | guarantee | `module::live_test` |\n| B | guarantee | `module::deleted_test`",
      "module::live_test: test",
    ),
  );
});
test("win32 skips unix-gated claims but still demands everything else", () => {
  const matrix =
    "| U | unix guarantee | `module::unix_only_test` |\n| P | portable guarantee | `module::portable_test` |";
  const gated = new Set(["unix_only_test"]);
  assert.equal(
    verify(matrix, "module::portable_test: test", "win32", gated),
    2,
  );
  assert.throws(() =>
    verify(matrix, "module::portable_test: test", "linux", gated),
  );
  assert.throws(() =>
    verify(matrix, "module::unix_only_test: test", "win32", gated),
  );
});
test("unix-gated scan finds test modules, not portable code", () => {
  const source = `
#[cfg(all(test, unix))]
mod unix_only {
    #[test]
    fn unix_test() {}
    fn helper() {}
    #[test]
    fn brace_in_string() {
        let s = format!("{} {toml = 1}");
        let raw = r#"{"a": 1}"#;
        // } stray brace in comment
        /* } block comment */ let _ = s.len() + raw.len();
    }
}
#[cfg(test)]
mod portable {
    #[test]
    fn portable_test() {}
}
#[cfg(unix)]
#[test]
fn direct_gated_test() {}
#[test]
fn plain_test() {}
`;
  assert.deepEqual(
    [...unixGatedInFile(source)].sort(),
    ["brace_in_string", "direct_gated_test", "unix_test"],
  );
});
const platformSource = `#[cfg(not(unix))]
mod non_unix {
    #[test]
    fn windows_test() {}
}
#[cfg(any(unix, windows))]
mod both_families {
    #[test]
    fn portable_test() {}
}
#[cfg(all(test, unix))]
mod unix_tests {
    #[test]
    fn unix_only_test() {}
}
#[cfg(any(unix, target_os = "macos"))]
mod unknown_target {
    #[test]
    fn unknown_test() {}
}
#[cfg(test)] #[cfg(windows)]
#[test]
fn windows_direct_test() {}
#[cfg(unix)]
#[cfg(test)]
#[tokio::test]
async fn unix_direct_test() {}
#[cfg(any(windows, feature = "optional"))]
#[test]
fn unknown_windows_test() {}
#[cfg(not(feature = "optional"))]
#[test]
fn unknown_negated_test() {}
`;
const unixOnly = ["unix_only_test", "unix_direct_test"];
const windowsOnly = ["windows_test", "windows_direct_test"];

test("scan exempts direct tests and modules only when cfg is false on the target", () => {
  assert.deepEqual(platformGatedInFile(platformSource, "win32"), new Set(unixOnly));
  for (const platform of ["linux", "darwin"])
    assert.deepEqual(platformGatedInFile(platformSource, platform), new Set(windowsOnly));
  assert.deepEqual(platformGatedInFile(platformSource, "aix"), new Set());
});

test("verify requires all claims not proved unavailable on the target", () => {
  const shared = ["portable_test", "unknown_test", "unknown_windows_test", "unknown_negated_test"];
  const names = [...unixOnly, ...windowsOnly, ...shared];
  const matrix = names.map((name) => `| C | guarantee | \`module::${name}\` |`).join("\n");
  const unixGated = platformGatedInFile(platformSource, "win32");
  const windowsGated = platformGatedInFile(platformSource, "linux");
  const verifyListing = (platform, listed) => verify(
    matrix,
    listed.map((name) => `module::${name}: test`).join("\n"),
    platform,
    unixGated,
    undefined,
    windowsGated,
  );
  for (const [platform, required] of [
    ["win32", [...windowsOnly, ...shared]],
    ["linux", [...unixOnly, ...shared]],
    ["darwin", [...unixOnly, ...shared]],
    ["aix", names],
  ]) {
    assert.equal(verifyListing(platform, required), names.length);
    for (const missing of required)
      assert.throws(
        () => verifyListing(platform, required.filter((name) => name !== missing)),
        new RegExp(`test is not registered in this build: module::${missing}$`),
      );
  }
});
test("win32 scan binds a direct cfg only to its annotated test item", () => {
  const source = `#[cfg(unix)]
fn unix_helper() {}
#[test]
fn portable_test() {}
#[cfg(unix)]
#[tokio::test]
async fn unix_only_test() {}
`;
  const gated = unixGatedInFile(source);
  assert.deepEqual([...gated], ["unix_only_test"]);
  const matrix =
    "| U | unix guarantee | `module::unix_only_test` |\n| P | portable guarantee | `module::portable_test` |";
  assert.throws(
    () => verify(matrix, "module::unrelated_test: test", "win32", gated),
    /module::portable_test/,
  );
  assert.equal(
    verify(matrix, "module::portable_test: test", "win32", gated),
    2,
  );
});

test("win32 scan honors semantics of stacked cfg predicates", () => {
  const source = `#[cfg(any(unix, windows))] #[cfg(test)]
mod both_families {
    #[test]
    fn portable_test() {}
}
#[cfg(not(unix))] #[cfg(test)]
mod non_unix {
    #[test]
    fn windows_test() {}
}
#[cfg(unix)] #[cfg(test)]
mod unix_only {
    #[test]
    fn unix_test() {}
}
`;
  assert.deepEqual([...unixGatedInFile(source)], ["unix_test"]);
});
test("unix-gated scan handles long raw-string delimiters", () => {
  const source = `
#[cfg(unix)]
mod unix_only {
    fn helper() {
        let _ = r#######"" } "#######;
    }
    #[test]
    fn after_long_raw_string() {}
}
`;
  assert.deepEqual([...unixGatedInFile(source)], ["after_long_raw_string"]);
});
test("unix-gated scan strips nested comments without losing line boundaries", () => {
  const source = `fn portable() {} /* prefix
    /* nested } */
    still outer */#[cfg(unix)]
mod unix_only {
    fn helper() { /* outer /* inner } */ still outer } */ }
    #[test]
    fn after_nested_comment() {}
}
`;
  assert.deepEqual([...unixGatedInFile(source)], ["after_nested_comment"]);
});
test("unix-gated scan handles multiline cfg attributes after comments", () => {
  const source = `#[cfg(/* comment */unix)]
mod inline_unix {
    #[test]
    fn inline_cfg() {}
}
#[cfg(/* comment
 */unix)]
mod multiline_unix {
    #[test]
    fn multiline_cfg() {}
}
`;
  assert.deepEqual([...unixGatedInFile(source)].sort(), ["inline_cfg", "multiline_cfg"]);
});
test("unix-gated scan recognizes stacked cfg attributes", () => {
  const source = `#[cfg(unix)] #[cfg(test)]
mod unix_then_test {
    #[test]
    fn only_unix() {}
}
#[cfg(test)] #[cfg(unix)]
mod test_then_unix {
    #[test]
    fn reversed_order() {}
}
#[cfg(test)]
#[cfg(unix)]
mod separate_lines {
    #[test]
    fn stacked_lines() {}
}
`;
  assert.deepEqual([...unixGatedInFile(source)].sort(), ["only_unix", "reversed_order", "stacked_lines"]);
});
test("unix-gated scan does not mix cfg attributes across adjacent items", () => {
  const source = `#[cfg(test)] fn unix_helper() {}
#[cfg(test)]
mod portable {
    #[test]
    fn portable_test() {}
}
#[cfg(unix)]
mod unix_only {
    #[test]
    fn unix_test() {}
}
`;
  assert.deepEqual([...unixGatedInFile(source)], ["unix_test"]);
});
test("win32 scan stops at same-line siblings after a gated module", () => {
  const source = `#[cfg(unix)]
mod local { #[test] fn local_test() {} } #[test] fn portable_test() {}
`;
  const gated = unixGatedInFile(source);
  assert.deepEqual([...gated], ["local_test"]);

  const listing = "module::unrelated_test: test";
  assert.equal(
    verify("| U | Unix module test | `module::local_test` |", listing, "win32", gated),
    1,
  );
  assert.throws(
    () => verify("| P | portable test | `module::portable_test` |", listing, "win32", gated),
    /module::portable_test/,
  );
});

test("live tree exposes platform-gated matrix claims to the gate", () => {
  const root = join(dirname(fileURLToPath(import.meta.url)), "..", "crates");
  const gated = unixGatedTests(root);
  assert.ok(
    !gated.has("rejected_new_private_file_is_removed_and_existing_file_is_not_replaced"),
    "Windows-capable cfg predicates must remain required by the win32 matrix",
  );
  for (const name of [
    "concurrent_same_file_patches_fail_closed_on_base_drift",
    "commit_time_recheck_refuses_a_foreign_writer",
    "g02_patch_vs_ordinary_write_serializes_without_loss",
    "g02_repair_style_verify_then_preserving_write_serializes",
    "g02_delete_recreate_keeps_presence_expectation",
    "g02_guarded_writer_does_not_self_deadlock_and_keeps_parallelism",
    "g06_patch_preserves_executable_bit_and_runs",
    "g06_data_mode_and_special_bits_are_sanitized",
    "g06_rejected_patch_leaves_content_and_mode_untouched",
  ])
    assert.ok(gated.has(name), `${name} must be unix-gated`);
  const windowsTest = "windows_workspace_evidence_refuses_replaced_parent_even_with_matching_bytes";
  assert.ok(!gated.has(windowsTest), `${windowsTest} must remain required on Windows`);
  assert.ok(platformGatedTests(root, "linux").has(windowsTest), `${windowsTest} must be Windows-only`);
});

const pythonPath = "scripts/sdk-behavior/test_sse_behavior.py";
const redirectPath = "scripts/sdk-behavior/test_sse_redirect.mjs";
const scriptMatrix = [
  "| R | Rust | `module::live_test` |",
  `| G04 | immediate SSE and consistent splits | See \`${pythonPath}::test_g04_01_immediate_delivery_over_real_http\` and \`${pythonPath}::test_g04_02_split_positions_match_unsplit\`, run by \`scripts/check-sdk-behavior.sh\` |`,
  `| G05 | safe redirects | See \`${redirectPath}::G05-01\`, run by \`scripts/check-sdk-behavior.sh\` |`,
  "| G07 | separate gates | See `scripts/check-capability-matrix.sh`, `scripts/check-sdk.sh`, `scripts/check-sdk-behavior.sh`, invoked by `scripts/check-core.sh` in CI |",
].join("\n");

test("script-backed capability rows check script existence and CI wiring, not source assertions", (t) => {
  const root = mkdtempSync(join(tmpdir(), "qcg-capability-script-"));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  const scripts = join(root, "scripts");
  const workflows = join(root, ".github", "workflows");
  mkdirSync(join(scripts, "sdk-behavior"), { recursive: true });
  mkdirSync(workflows, { recursive: true });
  for (const path of [pythonPath, redirectPath, "scripts/check-capability-matrix.sh", "scripts/check-sdk.sh"])
    writeFileSync(join(root, path), "");
  const behavior = join(scripts, "check-sdk-behavior.sh");
  const behaviorCommands = [
    `QCG_SDK_OBSERVATIONS="$observations" PYTHONOPTIMIZE=0 python3 "$repo_root/${pythonPath}"`,
    `QCG_SDK_OBSERVATIONS="$observations" QCG_TS_CLIENT="$bundle" node "$repo_root/${redirectPath}"`,
  ];
  writeFileSync(behavior, behaviorCommands.join("\n"));
  const core = join(scripts, "check-core.sh");
  const coreCommands = [
    "bash scripts/check-capability-matrix.sh",
    "bash scripts/check-sdk.sh",
    "bash scripts/check-sdk-behavior.sh",
  ];
  writeFileSync(core, coreCommands.join("\n"));
  const workflow = join(workflows, "ci.yml");
  writeFileSync(workflow, "jobs:\n  core:\n    steps:\n      - shell: bash\n        run: bash scripts/check-core.sh\n");
  const verifyMapping = () => verify(scriptMatrix, "module::live_test: test", "linux", new Set(), root);
  assert.equal(verifyMapping(), 4);
  assert.throws(
    () => verify(`${scriptMatrix}\n| X | unrelated | See \`scripts/other/check.py::some_test\` |`, "module::live_test: test", "linux", new Set(), root),
    /unsupported script capability assertion/,
  );

  for (const path of [pythonPath, redirectPath]) {
    rmSync(join(root, path));
    assert.throws(verifyMapping, /capability script is missing/);
    writeFileSync(join(root, path), "");
    writeFileSync(behavior, behaviorCommands.map((command) => command.includes(path) ? `# ${command}` : command).join("\n"));
    assert.throws(verifyMapping, /not run by scripts\/check-sdk-behavior\.sh/);
    writeFileSync(behavior, behaviorCommands.join("\n"));
  }
  writeFileSync(core, coreCommands.filter((command) => !command.endsWith("check-sdk.sh")).join("\n"));
  assert.throws(verifyMapping, /not invoked by scripts\/check-core\.sh: scripts\/check-sdk\.sh/);
  writeFileSync(core, coreCommands.join("\n"));
  writeFileSync(workflow, "jobs: {}\n");
  assert.throws(verifyMapping, /not run by the CI core verification/);
});

const observation = (path, name) => `${JSON.stringify({ path, name })}\n`;
const pythonImmediate = observation(
  pythonPath,
  "test_g04_01_immediate_delivery_over_real_http",
);
const pythonSplits = observation(
  pythonPath,
  "test_g04_02_split_positions_match_unsplit",
);
const redirectCheck = observation(redirectPath, "G05-01 self-loop finite");
const complete = pythonImmediate + pythonSplits + redirectCheck;

test("the SDK gate accepts complete passing observations and extra checks", () => {
  assert.equal(verifyObservedMarkers(scriptMatrix, complete + observation(redirectPath, "G05-01b other")), 3);
});

test("the SDK gate observes formatted JavaScript assertions only when reached", () => {
  const execute = (body) => {
    const source = [
      "const results = [];",
      "function check(name, condition) {",
      "  if (!condition) throw new Error(name);",
      "  results.push(name);",
      "}",
      body,
      `results
  .map((name) => JSON.stringify({ path: ${JSON.stringify(redirectPath)}, name }))
  .join("\\n") + (results.length ? "\\n" : "");`,
    ].join("\n");
    return new Script(source).runInNewContext();
  };
  const formatted = execute(
    'check /* explain this redirect assertion */ ("G05-01 self-loop", true);',
  );
  assert.equal(verifyObservedMarkers(scriptMatrix, pythonImmediate + pythonSplits + formatted), 3);

  const unreachable = execute(
    'if (false) check /* explain this redirect assertion */ ("G05-01 self-loop", true);',
  );
  assert.throws(
    () => verifyObservedMarkers(scriptMatrix, pythonImmediate + pythonSplits + unreachable),
    /not observed at runtime: scripts\/sdk-behavior\/test_sse_redirect\.mjs::G05-01$/,
  );
});

test("the SDK gate requires each marker on its matrix path", () => {
  assert.throws(
    () => verifyObservedMarkers(scriptMatrix, pythonImmediate + pythonSplits + observation(redirectPath, "G05-01b other")),
    /not observed at runtime: scripts\/sdk-behavior\/test_sse_redirect\.mjs::G05-01$/,
  );
  assert.throws(
    () => verifyObservedMarkers(scriptMatrix, pythonImmediate + redirectCheck + observation(redirectPath, "test_splits")),
    /not observed at runtime: scripts\/sdk-behavior\/test_sse_behavior\.py::test_g04_02_split_positions_match_unsplit$/,
  );
});

test("the SDK gate rejects missing script output", () => {
  for (const [partial, missingPath] of [[redirectCheck, pythonPath], [pythonImmediate + pythonSplits, redirectPath]]) {
    assert.throws(() => verifyObservedMarkers(scriptMatrix, partial), { message: new RegExp(`not observed at runtime: ${missingPath}::`) });
  }
  assert.throws(() => verifyObservedMarkers(scriptMatrix, ""), /not observed at runtime/);
});

test("the SDK gate refuses marker paths outside its behavior runner", () => {
  const matrix = `${scriptMatrix}\n| X | unrelated | See \`scripts/other/check.py::some_test\` |`;
  assert.throws(() => verifyObservedMarkers(matrix, complete), /outside the observed behavior runner/);
});

test("the SDK gate rejects malformed records even with complete observations", () => {
  for (const bad of ["{\n", observation(pythonPath, null), observation("unknown-script", "test_immediate")]) {
    assert.throws(() => verifyObservedMarkers(scriptMatrix, complete + bad), /malformed SDK observation at line 4/);
  }
});

test("capability rows bind to qualified identity, not the basename", () => {
  // An unrelated module exporting the same basename must not satisfy a row
  // intending a different module: the old basename comparison passed this.
  assert.throws(
    () =>
      verify(
        "| A | guarantee | `intended_module::same_name` |",
        "unrelated_module::same_name: test",
      ),
    /test is not registered in this build: intended_module::same_name$/,
  );
  assert.equal(
    verify(
      "| A | guarantee | `intended_module::same_name` |",
      "intended_module::same_name: test",
    ),
    1,
  );
});

test("unqualified Test-column references fail even when unknown to the listing", () => {
  // Reviewer reproduction: `deleted_test` is bare and absent from the
  // listing, so the old basename-member check discarded it as prose and the
  // matrix verified with one reference. Every Test-column entry is a claim.
  const listing = "module::existing: test";
  assert.throws(
    () =>
      verify(
        "| A | guarantee | `module::existing` |\n| B | guarantee | `deleted_test` |",
        listing,
      ),
    /must use the qualified test identity, not the basename: deleted_test$/,
  );
  assert.throws(
    () => verify("| A | guarantee | `module::existing` `deleted_test` |", listing),
    /must use the qualified test identity, not the basename: deleted_test$/,
  );
  assert.equal(verify("| A | guarantee | `module::existing` |", listing), 1);
});

test("capability rows must use the qualified identity, never a basename", () => {
  // A bare basename row fails closed even when a test with that basename is
  // registered: the row no longer names an identity cargo could have listed.
  assert.throws(
    () =>
      verify(
        "| A | guarantee | `same_name` |",
        "intended_module::same_name: test",
      ),
    /must use the qualified test identity, not the basename: same_name$/,
  );
});

test("listing labels distinguish unresolved binaries and qualify unique targets", () => {
  const packages = ["pkg-a", "pkg-b"].map((name) => ({
    name,
    id: name,
    manifest_path: `C:\\${name}\\Cargo.toml`,
    targets: [
      { name: "integration", src_path: `C:\\${name}\\tests\\integration.rs`, kind: ["test"] },
      { name, src_path: `C:\\${name}\\src\\lib.rs`, kind: ["lib"] },
    ],
  }));
  const conflict = packages.map((pkg) => JSON.stringify({
    reason: "compiler-artifact",
    executable: "target\\debug\\deps\\pkg_a-def.exe",
    package_id: pkg.id,
    target: pkg.targets[1],
  }));
  const listing = labelListing([
    ...conflict,
    "Running unittests src/lib.rs (target/debug/deps/pkg_a-def.exe)",
    "suite::conflict: test",
    "Running tests/integration.rs (target/debug/deps/integration-aaa)",
    "suite::shared_case: test",
    "Running tests/integration.rs (target/debug/deps/integration-bbb)",
    "suite::shared_case: test",
    "     Running unittests src\\lib.rs (target\\debug\\deps\\pkg_a-abc.exe)",
    "suite::unique: test",
  ].join("\n"), { packages });
  const { registered, ambiguousBare } = parseTestListing(listing);
  assert.ok(registered.has("Running unittests src/lib.rs (target/debug/deps/pkg_a-def.exe)::suite::conflict"));
  for (const hash of ["aaa", "bbb"])
    assert.ok(registered.has(`Running tests/integration.rs (target/debug/deps/integration-${hash})::suite::shared_case`));
  assert.ok(registered.has("suite::shared_case"));
  assert.ok(ambiguousBare.has("suite::shared_case"));
  assert.throws(
    () =>
      verify(
        "| A | guarantee | `suite::shared_case` |",
        listing,
      ),
    /ambiguous across targets/,
  );
  assert.equal(
    verify(
      "| A | guarantee | `pkg-a src/lib.rs::suite::unique` |",
      listing,
    ),
    1,
  );
});

test("matrix wrapper distinguishes packages across Cargo build configurations", (t) => {
  const root = mkdtempSync(join(tmpdir(), "capability-workspace-"));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  mkdirSync(join(root, "scripts"));
  mkdirSync(join(root, "docs"));
  const wrapper = "check-capability-matrix.sh";
  for (const file of [wrapper, "check-capabilities.mjs"])
    copyFileSync(new URL(file, import.meta.url), join(root, "scripts", file));
  writeFileSync(join(root, "Cargo.toml"), '[workspace]\nmembers = ["crates/*"]\nresolver = "2"\n');
  for (const pkg of ["probe", "pkg_a"]) {
    const dir = join(root, "crates", pkg);
    mkdirSync(join(dir, "tests"), { recursive: true });
    const features = pkg === "probe"
      ? '[features]\nprobe = []'
      : '[dev-dependencies]\nprobe = { path = "../probe", features = ["probe"] }';
    writeFileSync(join(dir, "Cargo.toml"), `[package]
name = "${pkg}"
version = "0.1.0"
edition = "2021"
${features}
`);
    writeFileSync(join(dir, "tests/integration.rs"), "mod suite { #[test] fn shared_case() {} }");
  }
  mkdirSync(join(root, "crates/probe/src"));
  writeFileSync(join(root, "crates/probe/src/lib.rs"), `
    #[cfg(feature = "probe")]
    mod suite { #[test] fn workspace_feature() {} }
  `);
  for (const [target, flags] of [["target", ""], ["alternate", "-C debuginfo=0"]]) {
    function check(...identities) {
      const refs = identities.map((identity) => `\`${identity}\``).join(" ");
      writeFileSync(join(root, "docs/capability-matrix.md"), `| A | guarantee | ${refs} \`suite::workspace_feature\` |\n`);
      const result = spawnSync("bash", [join(root, "scripts", wrapper)], {
        encoding: "utf8",
        env: { ...process.env, CARGO_TARGET_DIR: join(root, target), RUSTFLAGS: flags },
      });
      assert.ifError(result.error);
      return result;
    }
    const bare = check("suite::shared_case");
    assert.equal(bare.status, 1);
    assert.match(bare.stderr, /ambiguous across targets/);
    const qualified = check("pkg_a tests/integration.rs::suite::shared_case", "probe tests/integration.rs::suite::shared_case");
    assert.equal(qualified.status, 0, qualified.stderr);
  }
});
