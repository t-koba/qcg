import { test } from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, mkdirSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { Script } from "node:vm";
import { join, dirname } from "node:path";
import { fileURLToPath } from "node:url";
import {
  verify,
  verifyObservedMarkers,
  unixGatedInFile,
  unixGatedTests,
} from "./check-capabilities.mjs";
test("only registered tests satisfy claims; empty inputs fail closed", () => {
  assert.equal(
    verify("| A | guarantee | `live_test` |", "module::live_test: test"),
    1,
  );
  assert.throws(() =>
    verify("| A | guarantee | `inert_function` |", "module::live_test: test"),
  );
  assert.throws(() => verify("", "module::live_test: test"));
  assert.throws(() => verify("| A | guarantee | `live_test` |", ""));
});
test("win32 skips unix-gated claims but still demands everything else", () => {
  const matrix =
    "| U | unix guarantee | `unix_only_test` |\n| P | portable guarantee | `portable_test` |";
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
test("win32 scan exempts only cfg predicates false on Windows", () => {
  const source = `#[cfg(not(unix))]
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
`;
  assert.deepEqual([...unixGatedInFile(source)], ["unix_only_test"]);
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
    "| U | unix guarantee | `unix_only_test` |\n| P | portable guarantee | `portable_test` |";
  assert.throws(
    () => verify(matrix, "module::unrelated_test: test", "win32", gated),
    /portable_test/,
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
test("live tree exposes every unix-only matrix claim to the gate", () => {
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
});

test("script-backed capability rows register assertions and CI gates", () => {
  const root = mkdtempSync(join(tmpdir(), "qcg-capability-script-"));
  const scripts = join(root, "scripts");
  const sdk = join(scripts, "sdk-behavior");
  const workflows = join(root, ".github", "workflows");
  mkdirSync(sdk, { recursive: true });
  mkdirSync(workflows, { recursive: true });
  try {
    const python = join(sdk, "test_sse_behavior.py");
    const redirectPath = "scripts/sdk-behavior/test_redirect.mjs";
    const redirect = join(root, redirectPath);
    const pythonSource = '# Unicode source: 日本語 🎉\ndef test_immediate():\n    pass\nif __name__ == "__main__":\n    test_immediate()\n';
    const redirectSource = 'function check(name, condition) {}\ncheck("G05-01 self-loop", true);\n';
    writeFileSync(python, pythonSource);
    writeFileSync(redirect, redirectSource);
    for (const gate of ["check-capability-matrix.sh", "check-sdk.sh"])
      writeFileSync(join(scripts, gate), "#!/usr/bin/env bash\n");
    const behavior = join(scripts, "check-sdk-behavior.sh");
    const behaviorCommands = [
      "python3 scripts/sdk-behavior/test_sse_behavior.py",
      `node ${redirectPath}`,
    ].join("\n");
    writeFileSync(behavior, `${behaviorCommands}\n`);
    const core = join(scripts, "check-core.sh");
    const coreCommands = [
      "bash scripts/check-capability-matrix.sh",
      "bash scripts/check-sdk.sh",
      "bash scripts/check-sdk-behavior.sh",
    ].join("\n");
    writeFileSync(core, `${coreCommands}\n`);
    writeFileSync(
      join(workflows, "ci.yml"),
      "jobs:\n  core:\n    steps:\n      - shell: bash\n        run: bash scripts/check-core.sh\n",
    );
    const matrix = [
      "| R | Rust | `live_test` |",
      "| G04 | immediate SSE | See `scripts/sdk-behavior/test_sse_behavior.py::test_immediate` and `scripts/check-sdk-behavior.sh` |",
      `| G05 | safe redirects | See \`${redirectPath}::G05-01\` and \`scripts/check-sdk-behavior.sh\` |`,
      "| G07 | separate gates | See `scripts/check-capability-matrix.sh`, `scripts/check-sdk.sh`, `scripts/check-sdk-behavior.sh`, invoked by `scripts/check-core.sh` in CI |",
    ].join("\n");
    const listing = "module::live_test: test";
    assert.equal(verify(matrix, listing, "linux", new Set(), root), 3);

    const runtimeSource = [
      "const results = [];",
      'function check(name, condition) { if (!condition) throw new Error(name); results.push(name); }',
      'check("G05-01b other assertion", true);',
      "if (false) {",
      '  check("G05-01 self-loop finite", true);',
      "}",
      "results;",
    ].join("\n");
    writeFileSync(redirect, runtimeSource);
    assert.equal(verify(matrix, listing, "linux", new Set(), root), 3);
    assert.throws(
      () => verifyObservedMarkers(matrix, redirectPath, new Script(runtimeSource).runInNewContext()),
      /not observed at runtime: .*::G05-01$/,
    );
    const activeResults = new Script(runtimeSource.replace("if (false)", "if (true)")).runInNewContext();
    verifyObservedMarkers(matrix, redirectPath, activeResults);

    writeFileSync(redirect, 'const pattern = /["`]/;\ncheck("G05-01 self-loop", true);\n');
    assert.equal(verify(matrix, listing, "linux", new Set(), root), 3);
    for (const statement of [
      'if (ready) /["]./.test(x);',
      'if (ready) {} /["]./.test(x);',
      'label: {} /["]./.test(x);',
      'switch (ready) { case 1: {} /["]./.test(x); }',
      'switch (ready) { case ready ? 1 : 2: {} /["]./.test(x); }',
      'switch (ready) { case ready ?? 1: {} /["]./.test(x); }',
      'switch (ready) { default: {} /["]./.test(x); }',
      'if (ready) {} else /["]./.test(x);',
      'if (ready) {} else { {} } /["]./.test(x);',
      'do /["]./.test(x); while (false);',
      'for (let i = 0; i < 0; i++) /["]./.test(x);',
      'function f() {} /["]./.test(x);',
      'function outer(a = function(){ function inner() {} }) {} /["]./.test(x);',
      'class C {} /["]./.test(x);',
      'class Outer extends (function(){ function inner() {} }) {} /["]./.test(x);',
      'async function f() {} /["]./.test(x);',
      'function* f() {} /["]./.test(x);',
      'class C extends Object {} /["]./.test(x);',
      'const t = `${(() => { if (ready(x)) /* body */ /["]./.test(x); })()}`;',
      'const t = `${(() => { if (ready(x)) {} /["}]./.test(x); })()}`;',
      'const ratio = { value: {} } / "2/3".length;',
      'const ratio = function () {} / "2/3".length;',
      'const ratio = class {} / "2/3".length;',
      'const ratio = value() / "2/3".length + (6) / "2/3".length;',
      'const ratio = obj.if(ready) / "2/3".length;',
      'const ratio = obj.return / "2/3".length;',
      'const ratio = obj?.return / "2/3".length;',
      'const chars = [...typeof /["]./];',
    ]) {
      const source = `${statement}\ncheck("G05-01 self-loop", true);\n`;
      assert.doesNotThrow(() => new Script(source));
      writeFileSync(redirect, source);
      assert.equal(verify(matrix, listing, "linux", new Set(), root), 3, statement);
    }
    writeFileSync(redirect, 'const ratio = 6 / "2/3".length;\ncheck("G05-01 self-loop", true);\n');
    assert.equal(verify(matrix, listing, "linux", new Set(), root), 3);
    writeFileSync(redirect, 'debugger\n/["`]/.test("x");\ncheck("G05-01 self-loop", true);\n');
    assert.equal(verify(matrix, listing, "linux", new Set(), root), 3);
    writeFileSync(redirect, 'const ratio = 6\n/ "2/3".length;\ncheck("G05-01 self-loop", true);\n');
    assert.equal(verify(matrix, listing, "linux", new Set(), root), 3);
    writeFileSync(redirect, 'function useBreak() { outer: while (true) { break outer\n/["`]/.test("x"); } }\nfunction useContinue() { outer: for (;;) { continue outer\n/["`]/.test("x"); } }\ncheck("G05-01 self-loop", true);\n');
    assert.equal(verify(matrix, listing, "linux", new Set(), root), 3);
    const breakAndDivision = [
      "function f() { while (true) { break",
      "foo",
      '/ "2/3".length; } }',
      'check("G05-01 self-loop", true);',
      "",
    ].join("\n");
    writeFileSync(redirect, breakAndDivision);
    assert.equal(verify(matrix, listing, "linux", new Set(), root), 3);
    const templateBreakAndDivision = [
      'const t = `${(() => { while (true) { break',
      "foo",
      '/ "2/3".length; } })()}`;',
      'check("G05-01 self-loop", true);',
      "",
    ].join("\n");
    writeFileSync(redirect, templateBreakAndDivision);
    assert.equal(verify(matrix, listing, "linux", new Set(), root), 3);
    writeFileSync(redirect, redirectSource);
    assert.throws(
      () => verify(matrix.replace("::G05-01", "::G05-02"), listing, "linux", new Set(), root),
      /assertion is not registered/,
    );
    writeFileSync(core, "bash scripts/check-capability-matrix.sh\nbash scripts/check-sdk-behavior.sh\n");
    assert.throws(() => verify(matrix, listing, "linux", new Set(), root), /not invoked/);
    const missingRunner = /not run by scripts\/check-sdk-behavior\.sh/;
    writeFileSync(behavior, "node scripts/sdk-behavior/test_redirect.mjs\n");
    assert.throws(() => verify(matrix, listing, "linux", new Set(), root), missingRunner);
    writeFileSync(behavior, "python3 scripts/sdk-behavior/test_sse_behavior.py\n");
    assert.throws(() => verify(matrix, listing, "linux", new Set(), root), missingRunner);
    writeFileSync(
      behavior,
      "# python3 scripts/sdk-behavior/test_sse_behavior.py\nnode scripts/sdk-behavior/test_redirect.mjs\n",
    );
    assert.throws(() => verify(matrix, listing, "linux", new Set(), root), missingRunner);
    writeFileSync(
      behavior,
      "python3 scripts/sdk-behavior/test_sse_behavior.py\n# node scripts/sdk-behavior/test_redirect.mjs\n",
    );
    assert.throws(() => verify(matrix, listing, "linux", new Set(), root), missingRunner);
    writeFileSync(behavior, `${behaviorCommands}\n`);
    writeFileSync(core, `${coreCommands}\n`);
    writeFileSync(python, pythonSource.replace("    test_immediate()", "    # test_immediate()"));
    assert.throws(
      () => verify(matrix, listing, "linux", new Set(), root),
      /Python capability assertion is not registered/,
    );
    writeFileSync(python, pythonSource);
    const inlinePythonSource = pythonSource.replace(
      'if __name__ == "__main__":\n    test_immediate()',
      'if __name__ == "__main__": test_immediate()',
    );
    writeFileSync(python, inlinePythonSource);
    assert.equal(verify(matrix, listing, "linux", new Set(), root), 3);
    writeFileSync(
      python,
      inlinePythonSource.replace(
        'if __name__ == "__main__": test_immediate()',
        '# if __name__ == "__main__": test_immediate()',
      ),
    );
    assert.throws(
      () => verify(matrix, listing, "linux", new Set(), root),
      /Python capability assertion is not registered/,
    );
    writeFileSync(python, pythonSource);
    writeFileSync(
      python,
      pythonSource.replace(
        'if __name__ == "__main__":\n    test_immediate()',
        'if __name__ == "__main__":\n    """\n    test_immediate()\n    """',
      ),
    );
    assert.throws(
      () => verify(matrix, listing, "linux", new Set(), root),
      /Python capability assertion is not registered/,
    );
    writeFileSync(python, pythonSource);
    writeFileSync(
      python,
      'if __name__ == "__main__":\n    def test_immediate():\n        pass\n    test_immediate()\n',
    );
    assert.equal(verify(matrix, listing, "linux", new Set(), root), 3);
    writeFileSync(
      python,
      'def outer():\n    def test_immediate():\n        pass\nif __name__ == "__main__":\n    test_immediate()\n',
    );
    assert.throws(
      () => verify(matrix, listing, "linux", new Set(), root),
      /Python capability assertion is not registered/,
    );
    writeFileSync(
      python,
      'def test_immediate():\n    pass\nif __name__ == "__main__":\n    if False:\n        test_immediate()\n',
    );
    assert.throws(
      () => verify(matrix, listing, "linux", new Set(), root),
      /Python capability assertion is not registered/,
    );
    writeFileSync(
      python,
      'if False:\n    def test_immediate():\n        pass\nif __name__ == "__main__":\n    test_immediate()\n',
    );
    assert.throws(
      () => verify(matrix, listing, "linux", new Set(), root),
      /Python capability assertion is not registered/,
    );
    writeFileSync(python, pythonSource);
    writeFileSync(
      redirect,
      redirectSource.replace('check("G05-01 self-loop", true);', '// check("G05-01 self-loop", true);'),
    );
    assert.throws(
      () => verify(matrix, listing, "linux", new Set(), root),
      /JavaScript capability assertion is not registered/,
    );
    writeFileSync(
      redirect,
      'const fixture = `\ncheck("G05-01 self-loop", true);\n`;\n',
    );
    assert.throws(
      () => verify(matrix, listing, "linux", new Set(), root),
      /JavaScript capability assertion is not registered/,
    );
    writeFileSync(
      redirect,
      'const fixture = `${false ? `\ncheck("G05-01 self-loop", true);\n` : ""}`;\n',
    );
    assert.throws(
      () => verify(matrix, listing, "linux", new Set(), root),
      /JavaScript capability assertion is not registered/,
    );
    writeFileSync(
      redirect,
      '/*\ncheck("G05-01 self-loop", true);\n*/\n',
    );
    assert.throws(
      () => verify(matrix, listing, "linux", new Set(), root),
      /JavaScript capability assertion is not registered/,
    );
    writeFileSync(redirect, 'check(`G05-01 self-loop`, true);\n');
    assert.equal(verify(matrix, listing, "linux", new Set(), root), 3);
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});
