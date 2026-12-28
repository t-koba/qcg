import { spawnSync } from "node:child_process";
import { test } from "node:test";
import assert from "node:assert/strict";
import { copyFileSync, mkdtempSync, mkdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, dirname } from "node:path";
import { fileURLToPath } from "node:url";
import {
  verify,
  declaredOutsideTests,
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
  assert.throws(() => verify("| A | guarantee | See `scripts/check.sh::existing` |", listing), /expected a Cargo test/);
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

test("scoped verify fails missing in-scope refs and skips intact outside refs", () => {
  const listing = "engine::tests::kept_test: test";
  // --all mode: every matrix ref must be registered in the listing.
  assert.throws(
    () => verify("| A | outside | `server::tests::elsewhere_test` |", listing),
    /test is not registered in this build: server::tests::elsewhere_test$/,
  );
  // Scoped mode: a ref present in the scoped listing passes.
  assert.equal(
    verify("| A | in scope | `engine::tests::kept_test` |", listing, "linux", undefined, undefined, new Set()),
    1,
  );
  // Scoped mode: an unscoped ref whose basename is declared outside is skipped.
  assert.equal(
    verify(
      "| A | in scope | `engine::tests::kept_test` |\n| B | outside | `server::tests::elsewhere_test` |",
      listing,
      "linux",
      undefined,
      undefined,
      new Set(["elsewhere_test"]),
    ),
    2,
  );
  // Scoped mode: a missing in-scope ref still fails even when other packages
  // declare unrelated test basenames.
  assert.throws(
    () =>
      verify(
        "| A | renamed in scope | `engine::tests::renamed_test` |",
        listing,
        "linux",
        undefined,
        undefined,
        new Set(["elsewhere_test"]),
      ),
    /test is not registered in this build: engine::tests::renamed_test$/,
  );
});

test("scoped outside declaration scan reads only unscoped package directories", (t) => {
  const root = mkdtempSync(join(tmpdir(), "capability-scope-"));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  const scopedDir = join(root, "scoped");
  const otherDir = join(root, "other");
  mkdirSync(join(scopedDir, "src"), { recursive: true });
  mkdirSync(join(otherDir, "tests"), { recursive: true });
  writeFileSync(join(scopedDir, "Cargo.toml"), "");
  writeFileSync(join(otherDir, "Cargo.toml"), "");
  writeFileSync(join(scopedDir, "src/lib.rs"), "#[test] fn only_in_scoped_package() {}\n");
  writeFileSync(
    join(otherDir, "tests/integration.rs"),
    `// #[test] fn commented_out() {}
#[tokio::test]
async fn other_package_test() {}
`,
  );
  const metadata = {
    packages: [
      { name: "scoped", manifest_path: join(scopedDir, "Cargo.toml") },
      { name: "other", manifest_path: join(otherDir, "Cargo.toml") },
    ],
  };
  assert.deepEqual(declaredOutsideTests(metadata, ["scoped"]), new Set(["other_package_test"]));
});

test("matrix wrapper passes each scoped package to Cargo separately", (t) => {
  const root = mkdtempSync(join(tmpdir(), "capability-multi-package-"));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  const scripts = join(root, "scripts");
  const docs = join(root, "docs");
  const crates = join(root, "crates");
  const bin = join(root, "bin");
  mkdirSync(scripts);
  mkdirSync(docs);
  mkdirSync(crates);
  mkdirSync(bin);
  for (const file of ["check-capability-matrix.sh", "check-capabilities.mjs"])
    copyFileSync(new URL(file, import.meta.url), join(scripts, file));
  const wrapper = join(scripts, "check-capability-matrix.sh");
  writeFileSync(
    join(docs, "capability-matrix.md"),
    "| A | engine contract | `engine::tests::engine_case` |\n| B | service contract | `service::tests::service_case` |\n",
  );
  writeFileSync(join(crates, ".keep"), "");
  const metadata = join(root, "metadata.json");
  const listing = join(root, "listing.txt");
  const cargoLog = join(root, "cargo-args.log");
  writeFileSync(metadata, JSON.stringify({ packages: [] }));
  writeFileSync(listing, "engine::tests::engine_case: test\nservice::tests::service_case: test\n");
  const fakeCargo = join(bin, "cargo");
  writeFileSync(
    fakeCargo,
    `#!/bin/sh\nprintf 'CALL\\n' >> "$CARGO_ARGS_LOG"\nprintf '<%s>\\n' "$@" >> "$CARGO_ARGS_LOG"\nif [ "$1" = metadata ]; then cat "$CARGO_METADATA_FILE"; else cat "$CARGO_LISTING_FILE"; fi\n`,
    { mode: 0o755 },
  );
  const result = spawnSync("bash", [wrapper, "engine", "service"], {
    encoding: "utf8",
    env: {
      ...process.env,
      PATH: `${bin}:${process.env.PATH}`,
      CARGO_ARGS_LOG: cargoLog,
      CARGO_METADATA_FILE: metadata,
      CARGO_LISTING_FILE: listing,
    },
  });
  assert.ifError(result.error);
  assert.equal(result.status, 0, result.stderr);
  assert.match(result.stdout, /mapping passed \(2 references\)/);
  const calls = readFileSync(cargoLog, "utf8");
  assert.match(calls, /<test>\n<--color>\n<never>\n<-p>\n<engine>\n<-p>\n<service>\n<--locked>/);

  const full = spawnSync("bash", [wrapper, "--all"], {
    encoding: "utf8",
    env: {
      ...process.env,
      PATH: `${bin}:${process.env.PATH}`,
      CARGO_ARGS_LOG: cargoLog,
      CARGO_METADATA_FILE: metadata,
      CARGO_LISTING_FILE: listing,
      QCG_CAPABILITY_MATRIX_ALLOW_FULL: "1",
    },
  });
  assert.ifError(full.error);
  assert.equal(full.status, 0, full.stderr);
  assert.match(full.stdout, /mapping passed \(2 references\)/);
  assert.match(readFileSync(cargoLog, "utf8"), /<--workspace>\n<--message-format=json>/);
});

test("matrix wrapper requires --all or package names", () => {
  const wrapper = fileURLToPath(new URL("check-capability-matrix.sh", import.meta.url));
  for (const args of [[], ["--bogus"], ["--all", "engine"]]) {
    const result = spawnSync("bash", [wrapper, ...args], { encoding: "utf8" });
    assert.notEqual(result.status, 0);
    assert.match(result.stderr, /pass package names for a scoped check or --all/);
  }
});

test("matrix wrapper refuses an accidental full-workspace listing", () => {
  const wrapper = fileURLToPath(new URL("check-capability-matrix.sh", import.meta.url));
  const result = spawnSync("bash", [wrapper, "--all"], {
    encoding: "utf8",
    env: { ...process.env, QCG_CAPABILITY_MATRIX_ALLOW_FULL: "" },
  });
  assert.equal(result.status, 2);
  assert.match(result.stderr, /pass package names for a scoped local check/);
  assert.match(result.stderr, /QCG_CAPABILITY_MATRIX_ALLOW_FULL=1/);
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
      const result = spawnSync("bash", [join(root, "scripts", wrapper), "--all"], {
        encoding: "utf8",
        env: {
          ...process.env,
          CARGO_TARGET_DIR: join(root, target),
          RUSTFLAGS: flags,
          QCG_CAPABILITY_MATRIX_ALLOW_FULL: "1",
        },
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
