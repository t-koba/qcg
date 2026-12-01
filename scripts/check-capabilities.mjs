import { spawnSync } from "node:child_process";
import { readFileSync, readdirSync, statSync } from "node:fs";
import { join, dirname } from "node:path";
import { fileURLToPath } from "node:url";

// Collect test names from modules unavailable on the Windows test target.
// The win32 gate omits tests only when their stacked cfg predicates are false
// for Windows. It evaluates all/any/not with unix=false and windows=true;
// unknown predicates are not grounds for exemption. Gated modules are
// brace-matched after strings, chars, raw strings and comments are stripped.
export function unixGatedTests(rootDir) {
  const found = new Set();
  const walk = (dir) => {
    for (const entry of readdirSync(dir)) {
      const path = join(dir, entry);
      if (statSync(path).isDirectory()) {
        walk(path);
      } else if (entry.endsWith(".rs")) {
        for (const name of unixGatedInFile(readFileSync(path, "utf8")))
          found.add(name);
      }
    }
  };
  walk(rootDir);
  return found;
}

function stripRustNoise(source) {
  let out = "";
  let i = 0;
  const n = source.length;
  while (i < n) {
    const c = source[i];
    if (c === "/" && source[i + 1] === "/") {
      while (i < n && source[i] !== "\n") i++;
    } else if (c === "/" && source[i + 1] === "*") {
      let depth = 1;
      i += 2;
      while (i < n && depth > 0) {
        if (source.startsWith("/*", i)) {
          depth++;
          i += 2;
        } else if (source.startsWith("*/", i)) {
          depth--;
          i += 2;
        } else {
          if (source[i] === "\n" || source[i] === "\r") out += source[i];
          i++;
        }
      }
    } else if (c === "r") {
      let quote = i + 1;
      while (source[quote] === "#") quote++;
      if (quote > i + 1 && source[quote] === '"') {
        const hashes = source.slice(i + 1, quote);
        const close = `"${hashes}`;
        const end = source.indexOf(close, quote + 1);
        i = end === -1 ? n : end + close.length;
      } else if (source[i + 1] === '"') {
        i += 2;
        while (i < n) {
          if (source[i] === "\\") i += 2;
          else if (source[i] === '"') {
            i++;
            break;
          } else i++;
        }
      } else {
        out += c;
        i++;
      }
    } else if (c === '"') {
      i++;
      while (i < n) {
        if (source[i] === "\\") i += 2;
        else if (source[i] === '"') {
          i++;
          break;
        } else i++;
      }
    } else if (
      c === "'" &&
      i + 2 < n &&
      (source[i + 2] === "'" || (source[i + 1] === "\\" && i + 3 < n))
    ) {
      if (source[i + 1] === "\\") {
        const end = source.indexOf("'", i + 2);
        i = end === -1 ? n : end + 1;
      } else {
        i += 3;
      }
    } else {
      out += c;
      i++;
    }
  }
  return out;
}

function cfgAttributeAt(lines, start) {
  const first = lines[start].trim();
  if (!first.startsWith("#[cfg(")) return null;
  let text = first;
  let end = start;
  let cursor = 0;
  const attributes = [];
  while (true) {
    const closing = /\)\s*\]/.exec(text.slice(cursor));
    if (!closing) {
      if (end + 1 >= lines.length) return null;
      text += `\n${lines[++end].trim()}`;
      continue;
    }
    const closeEnd = cursor + closing.index + closing[0].length;
    attributes.push(text.slice(cursor, closeEnd));
    const after = text.slice(closeEnd);
    if (after.trim() !== "") {
      const next = after.trimStart();
      if (!next.startsWith("#[cfg(")) return null;
      cursor = closeEnd + after.length - next.length;
      continue;
    }
    let nextLine = end + 1;
    while (nextLine < lines.length && lines[nextLine].trim() === "") nextLine++;
    if (nextLine >= lines.length || !lines[nextLine].trim().startsWith("#[cfg("))
      return { attributes, end };
    const nextAttribute = lines[nextLine].trim();
    cursor = text.length + 1;
    text += `\n${nextAttribute}`;
    end = nextLine;
  }
}

function splitCfgArguments(expression) {
  const args = [];
  let depth = 0;
  let start = 0;
  for (let i = 0; i < expression.length; i++) {
    const char = expression[i];
    if (char === "(") depth++;
    else if (char === ")") {
      if (depth === 0) return null;
      depth--;
    } else if (char === "," && depth === 0) {
      const arg = expression.slice(start, i).trim();
      if (!arg) return null;
      args.push(arg);
      start = i + 1;
    }
  }
  if (depth !== 0) return null;
  const tail = expression.slice(start).trim();
  if (tail) args.push(tail);
  else if (expression.trim() && !expression.trimEnd().endsWith(",")) return null;
  return args;
}

function windowsCfgValue(expression) {
  const predicate = expression.trim();
  if (predicate === "unix") return false;
  if (predicate === "windows") return true;
  const call = /^(all|any|not)\s*\(([\s\S]*)\)$/.exec(predicate);
  if (!call) return null;
  const args = splitCfgArguments(call[2]);
  if (!args) return null;
  const values = args.map(windowsCfgValue);
  if (call[1] === "not") {
    if (values.length !== 1 || values[0] === null) return null;
    return !values[0];
  }
  if (call[1] === "all") {
    if (values.includes(false)) return false;
    return values.every((value) => value === true) ? true : null;
  }
  if (values.includes(true)) return true;
  return values.every((value) => value === false) ? false : null;
}

function cfgFalseOnWindows(attribute) {
  const closing = /\)\s*\]$/.exec(attribute);
  if (!closing) return false;
  return windowsCfgValue(attribute.slice("#[cfg(".length, closing.index)) === false;
}

export function unixGatedInFile(source) {
  const clean = stripRustNoise(source);
  const lines = clean.split("\n");
  const found = new Set();
  for (let i = 0; i < lines.length; i++) {
    const parsed = cfgAttributeAt(lines, i);
    if (!parsed) continue;
    const { attributes, end: attrEnd } = parsed;
    const excludedOnWindows = attributes.some(cfgFalseOnWindows);
    if (!excludedOnWindows) {
      i = attrEnd;
      continue;
    }
    // Skip blank lines between the attribute and the module it gates.
    let j = attrEnd + 1;
    while (j < lines.length && lines[j].trim() === "") j++;
    const modMatch = /^(?:pub(?:\([^)]*\))?\s+)?mod\s+([A-Za-z0-9_]+)\s*\{/.exec(
      lines[j]?.trim() ?? "",
    );
    if (!modMatch) {
      // A directly gated test function (no enclosing gated module):
      // `#[cfg(unix)]` above `#[test]` + `fn`, or directly above the fn.
      // Match only attributes and the declaration of the item immediately
      // after cfg; never scan past an ordinary helper to a later test.
      const rest = lines.slice(j, j + 3).join("\n");
      const direct =
        /^\s*(?:#\[[^\]\n]+\]\s*)*#\[(?:tokio::)?test[^\]\n]*\]\s*(?:pub(?:\([^)]*\))?\s+)?(?:async\s+)?fn\s+([A-Za-z0-9_]+)\s*\(/.exec(
          rest,
        );
      if (direct) found.add(direct[1]);
      i = attrEnd;
      continue;
    }
    // Brace-match from the opening line to the module end.
    let depth = 0;
    let k = j;
    for (; k < lines.length; k++) {
      for (const ch of lines[k]) {
        if (ch === "{") depth++;
        else if (ch === "}") depth--;
      }
      if (depth === 0) break;
    }
    const span = lines.slice(j, k + 1).join("\n");
    for (const m of span.matchAll(
      /#\[(?:tokio::)?test[^\]]*\]\s*(?:\/\/[^\n]*\n\s*)*async\s+fn\s+([A-Za-z0-9_]+)\s*\(|#\[(?:tokio::)?test[^\]]*\]\s*(?:\/\/[^\n]*\n\s*)*fn\s+([A-Za-z0-9_]+)\s*\(/g,
    ))
      found.add(m[1] ?? m[2]);
    i = k;
  }
  return found;
}

function escapeRegExp(value) {
  return value.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}

// Python AST prevents comments and docstrings from looking like active calls.
function pythonAssertionRegistered(source, marker) {
  const checker = `import ast
import sys

marker = sys.argv[1]
module = ast.parse(sys.stdin.buffer.read().decode("utf-8"))

def is_main_guard(test):
    return (
        isinstance(test, ast.Compare)
        and isinstance(test.left, ast.Name)
        and test.left.id == "__name__"
        and len(test.ops) == 1
        and isinstance(test.ops[0], ast.Eq)
        and len(test.comparators) == 1
        and isinstance(test.comparators[0], ast.Constant)
        and test.comparators[0].value == "__main__"
    )

# Only direct module or main-guard definitions and direct main-body calls count.
definitions = [
    node.lineno
    for node in module.body
    if isinstance(node, ast.FunctionDef) and node.name == marker
]
definitions.extend(
    node.lineno
    for guard in module.body
    if isinstance(guard, ast.If) and is_main_guard(guard.test)
    for node in guard.body
    if isinstance(node, ast.FunctionDef) and node.name == marker
)
called = any(
    isinstance(guard, ast.If)
    and is_main_guard(guard.test)
    and any(
        isinstance(statement, ast.Expr)
        and isinstance(statement.value, ast.Call)
        and isinstance(statement.value.func, ast.Name)
        and statement.value.func.id == marker
        and any(definition < statement.lineno for definition in definitions)
        for statement in guard.body
    )
    for guard in module.body
)
sys.exit(0 if called else 1)
`;
  const result = spawnSync("python3", ["-c", checker, marker], {
    input: source,
    encoding: "utf8",
  });
  if (result.error)
    throw new Error(`Python capability checker could not run: ${result.error.message}`);
  return result.status === 0;
}

// Only direct, line-leading check() calls register; skip comments and literal contents.
function skipJavaScriptString(source, start, quote) {
  for (let i = start + 1; i < source.length; i++) {
    if (source[i] === "\\") {
      if (source[i + 1] === "\r" && source[i + 2] === "\n") i += 2;
      else i++;
    } else if (source[i] === quote) {
      return i + 1;
    } else if (quote !== "`" && (source[i] === "\n" || source[i] === "\r")) {
      return source.length;
    }
  }
  return source.length;
}

const javaScriptRegexPrefixKeywords = new Set([
  "case",
  "delete",
  "do",
  "else",
  "in",
  "instanceof",
  "new",
  "of",
  "return",
  "throw",
  "typeof",
  "void",
  "await",
  "yield",
]);

const javaScriptRegexAsiPrefixKeywords = new Set(["break", "continue", "debugger"]);
const javaScriptRegexAsiLabelKeywords = new Set(["break", "continue"]);
const javaScriptControlHeadKeywords = new Set(["catch", "for", "if", "switch", "while", "with"]);
const javaScriptBlockPrefixKeywords = new Set(["catch", "do", "else", "finally", "try"]);
const javaScriptDeclarationPrefixKeywords = new Set(["export", "default", "async"]);

function isJavaScriptStatementStart(previous, contexts) {
  const parent = contexts.at(-1);
  if (
    !(parent === undefined || parent === "block" || parent === "body" || parent === "switch-block")
  ) return false;
  if (!previous) return true;
  if (previous.value === "{" || previous.value === ";") return true;
  if (previous.beforeStatement) return true;
  return false;
}

function isJavaScriptLineTerminator(c) {
  return c === "\n" || c === "\r" || c === "\u2028" || c === "\u2029";
}

function skipJavaScriptLineComment(source, start) {
  let i = start + 2;
  while (i < source.length && !isJavaScriptLineTerminator(source[i])) i++;
  return i;
}

function javaScriptWordToken(value, previous, lineTerminatorBefore) {
  const property = [".", "?.", "#"].includes(previous?.value);
  return {
    type: "word",
    value,
    regexPrefix: !property && javaScriptRegexPrefixKeywords.has(value),
    beforeStatement: !property && javaScriptBlockPrefixKeywords.has(value),
    controlHead: !property && (
      javaScriptControlHeadKeywords.has(value) ||
      (value === "await" && previous?.value === "for" && previous.controlHead)
    ),
    switchHead: !property && value === "switch",
    asiRegexPrefix: !property && (
      javaScriptRegexAsiPrefixKeywords.has(value) ||
      (!lineTerminatorBefore && previous?.type === "word" && previous.asiRegexPrefix === true &&
        javaScriptRegexAsiLabelKeywords.has(previous.value))
    ),
  };
}

function javaScriptPunctuationToken(source, start, previous, contexts, declState, switchCase) {
  const pair = source.slice(start, start + 2);
  // A spread operator can precede a keyword expression, unlike a property dot.
  const value = source.startsWith("...", start) ? "..." :
    ["++", "--", "=>", "??", "?."].includes(pair) ? pair : source[start];
  const token = { type: "punctuation", value };
  switch (value) {
    case "(":
      contexts.push(previous?.switchHead ? "switch-head" : previous?.controlHead ? "control-head" : "(");
      break;
    case "[": contexts.push("["); break;
    case ")": {
      const context = contexts.pop();
      token.beforeStatement = context === "control-head" || context === "switch-head";
      token.opensSwitch = context === "switch-head";
      break;
    }
    case "]": contexts.pop(); break;
    case "?":
      if (
        switchCase.pending &&
        contexts.length === switchCase.pending.depth &&
        !source.startsWith("?.", start) &&
        !source.startsWith("??", start)
      ) switchCase.pending.conditionals++;
      break;
    case ":":
      if (switchCase.pending && contexts.length === switchCase.pending.depth) {
        if (switchCase.pending.conditionals > 0) switchCase.pending.conditionals--;
        else {
          token.beforeStatement = true;
          switchCase.pending = null;
        }
      } else {
        token.beforeStatement = previous?.statementStart === true;
      }
      break;
    case "{": {
      if (previous?.opensSwitch) {
        contexts.push("switch-block");
        break;
      }
      const declaration = declState.pending.at(-1);
      if (
        declaration &&
        declaration.depth === contexts.length &&
        (declaration.kind === "class" ||
          (declaration.kind === "function" && previous?.value === ")"))
      ) {
        // Function and class declaration bodies close a statement, so a
        // following slash starts a regex. Expression bodies stay division.
        contexts.push("block");
        declState.pending.pop();
        break;
      }
      const parent = contexts.at(-1);
      const inStatements =
        parent === undefined || parent === "block" || parent === "body" || parent === "switch-block";
      if (previous?.beforeStatement ||
          (inStatements && (!previous || previous.value === "{" || previous.value === ";"))) {
        contexts.push("block");
      } else {
        // Function/arrow bodies contain statements, but can close an expression.
        contexts.push(previous?.value === ")" || previous?.value === "=>" ? "body" : "object");
      }
      break;
    }
    case "}": {
      const context = contexts.pop();
      token.beforeStatement = context === "block" || context === "switch-block";
      token.closesTemplateExpression = context === "template";
      break;
    }
  }
  return token;
}

function canStartJavaScriptRegex(previous, lineTerminatorBefore = false) {
  if (!previous) return true;
  if (previous.type === "value") return false;
  if (previous.type === "word")
    return previous.regexPrefix ||
      (lineTerminatorBefore && previous.asiRegexPrefix === true);
  return previous.beforeStatement || !["}", "]", ")", "++", "--"].includes(previous.value);
}

function skipJavaScriptRegex(source, start) {
  let inClass = false;
  for (let i = start + 1; i < source.length; i++) {
    if (source[i] === "\\") i++;
    else if (source[i] === "\n" || source[i] === "\r") return start + 1;
    else if (source[i] === "[" && !inClass) inClass = true;
    else if (source[i] === "]" && inClass) inClass = false;
    else if (source[i] === "/" && !inClass) {
      i++;
      while (/[A-Za-z]/.test(source[i] ?? "")) i++;
      return i;
    }
  }
  return start + 1;
}

// Scan to a matching template substitution brace, or to the first registered marker.
function scanJavaScript(source, start, marker = null) {
  const contexts = marker === null ? ["template"] : [];
  const declState = { pending: [] };
  const switchCase = { pending: null };
  let previous = null;
  let lineTerminatorBefore = false;
  for (let i = start; i < source.length; ) {
    if (source.startsWith("//", i)) {
      i = skipJavaScriptLineComment(source, i);
      continue;
    }
    if (source.startsWith("/*", i)) {
      const end = source.indexOf("*/", i + 2);
      if (end < 0) return source.length;
      if (/[\r\n\u2028\u2029]/.test(source.slice(i, end + 2)))
        lineTerminatorBefore = true;
      i = end + 2;
      continue;
    }
    const c = source[i];
    if (/\s/.test(c)) {
      if (isJavaScriptLineTerminator(c)) lineTerminatorBefore = true;
      i++;
      continue;
    }
    if (c === "\"" || c === "'") {
      i = skipJavaScriptString(source, i, c);
      previous = { type: "value" };
    } else if (c === "`") {
      i = skipJavaScriptTemplate(source, i);
      previous = { type: "value" };
    } else if (c === "/" && canStartJavaScriptRegex(previous, lineTerminatorBefore)) {
      const end = skipJavaScriptRegex(source, i);
      previous = end > i + 1 ? { type: "value" } : { type: "punctuation", value: "/" };
      i = end;
    } else if (/[A-Za-z_$]/.test(c)) {
      let end = i + 1;
      while (/[A-Za-z0-9_$]/.test(source[end] ?? "")) end++;
      const word = source.slice(i, end);
      if (marker !== null && word === "check") {
        const lineStart = source.lastIndexOf("\n", i - 1) + 1;
        if (source.slice(lineStart, i).trim() === "" && javaScriptCallHasMarker(source, i, marker))
          return i;
      }
      const oldPrevious = previous;
      const statementStart = isJavaScriptStatementStart(oldPrevious, contexts);
      const isProperty = [".", "?.", "#"].includes(oldPrevious?.value);
      previous = javaScriptWordToken(word, oldPrevious, lineTerminatorBefore);
      if (!isProperty && contexts.at(-1) === "switch-block" && (word === "case" || word === "default"))
        switchCase.pending = { depth: contexts.length, conditionals: 0 };
      previous.statementStart = statementStart;
      if (
        !isProperty &&
        javaScriptDeclarationPrefixKeywords.has(word) &&
        (statementStart || oldPrevious?.declPrefix)
      ) {
        previous.declPrefix = true;
      }
      if (
        !isProperty &&
        (word === "function" || word === "class") &&
        (statementStart || oldPrevious?.declPrefix)
      ) {
        declState.pending.push({ kind: word, depth: contexts.length });
      }
      i = end;
    } else if (/[0-9]/.test(c)) {
      let end = i + 1;
      while (/[A-Za-z0-9_.]/.test(source[end] ?? "")) end++;
      previous = { type: "value" };
      i = end;
    } else {
      previous = javaScriptPunctuationToken(source, i, previous, contexts, declState, switchCase);
      i += previous.value.length;
      if (previous.closesTemplateExpression) return i;
      if (previous.value === ";") {
        while (
          declState.pending.at(-1) &&
          contexts.length <= declState.pending.at(-1).depth
        ) declState.pending.pop();
      } else if (previous.value === "}") {
        while (declState.pending.at(-1)?.depth > contexts.length) declState.pending.pop();
      }
    }
    lineTerminatorBefore = false;
  }
  return source.length;
}

function skipJavaScriptTemplate(source, start) {
  for (let i = start + 1; i < source.length; ) {
    if (source[i] === "\\") {
      if (source[i + 1] === "\r" && source[i + 2] === "\n") i += 3;
      else i += 2;
    } else if (source[i] === "`") {
      return i + 1;
    } else if (source[i] === "$" && source[i + 1] === "{") {
      i = scanJavaScript(source, i + 2);
    } else {
      i++;
    }
  }
  return source.length;
}

function skipJavaScriptWhitespace(source, start) {
  let i = start;
  while (/\s/.test(source[i] ?? "")) i++;
  return i;
}

function javaScriptCallHasMarker(source, start, marker) {
  let i = start + "check".length;
  i = skipJavaScriptWhitespace(source, i);
  if (source[i++] !== "(") return false;
  i = skipJavaScriptWhitespace(source, i);
  const quote = source[i];
  if (quote !== "\"" && quote !== "'" && quote !== "`") return false;
  const literalEnd = quote === "`" ? skipJavaScriptTemplate(source, i) : skipJavaScriptString(source, i, quote);
  if (source[literalEnd - 1] !== quote) return false;
  const markerEnd = i + 1 + marker.length;
  if (
    !source.startsWith(marker, i + 1) ||
    !/[\s\"'`]/.test(source[markerEnd] ?? "")
  ) return false;
  const next = skipJavaScriptWhitespace(source, literalEnd);
  return source[next] === "," || source[next] === ")";
}

function javaScriptAssertionRegistered(source, marker) {
  return scanJavaScript(source, 0, marker) < source.length;
}

function readScript(rootDir, path) {
  try {
    return readFileSync(join(rootDir, path), "utf8");
  } catch {
    throw new Error(`capability script is missing: ${path}`);
  }
}

function scriptReferences(matrix) {
  const rows = matrix.split("\n").filter((row) => row.startsWith("|") && row.includes("See `scripts/"));
  return new Set(
    rows.flatMap((row) => [...row.matchAll(/`(scripts\/[^`]+)`/g)].map((match) => match[1])),
  );
}

export function verifyObservedMarkers(matrix, path, results) {
  const prefix = `${path}::`;
  const expected = [...scriptReferences(matrix)].filter((reference) => reference.startsWith(prefix));
  if (!expected.length) throw new Error(`capability matrix names no markers for ${path}`);

  const observed = new Set(results.map((name) => name.split(/\s/, 1)[0]));
  const missing = expected.filter((reference) => {
    const marker = reference.slice(prefix.length);
    return !marker || !observed.has(marker);
  });
  if (missing.length)
    throw new Error(`JavaScript capability assertions not observed at runtime: ${missing.join(", ")}`);
}

function verifyScriptReferences(matrix, rootDir) {
  const references = scriptReferences(matrix);
  if (!references.size) return 0;

  const core = readScript(rootDir, "scripts/check-core.sh");
  const workflow = readScript(rootDir, ".github/workflows/ci.yml");
  if (!/^\s*run:\s*bash scripts\/check-core\.sh\s*$/m.test(workflow))
    throw new Error("capability scripts are not run by the CI core verification");

  let registered = 0;
  for (const reference of references) {
    const separator = reference.indexOf("::");
    const path = separator < 0 ? reference : reference.slice(0, separator);
    const marker = separator < 0 ? null : reference.slice(separator + 2);
    const source = readScript(rootDir, path);

    if (
      path.startsWith("scripts/check-") &&
      path.endsWith(".sh") &&
      path !== "scripts/check-core.sh" &&
      !new RegExp(`(?:^|\\n)\\s*bash\\s+${escapeRegExp(path)}\\s*(?:\\n|$)`, "m").test(core)
    )
      throw new Error(`capability gate is not invoked by scripts/check-core.sh: ${path}`);

    if (path.startsWith("scripts/sdk-behavior/")) {
      const behaviorCommands = readScript(rootDir, "scripts/check-sdk-behavior.sh")
        .split(/\r?\n/)
        .filter((line) => !line.trimStart().startsWith("#"))
        .join("\n");
      const invocation = new RegExp(
        `^\\s*(?:(?:[A-Za-z_][A-Za-z0-9_]*=(?:"[^"]*"|'[^']*'|[^\\s]+))\\s+)*(?:python3|node)\\s+[^\\n]*${escapeRegExp(path)}(?:\\s|["']|$)`,
        "m",
      );
      if (!invocation.test(behaviorCommands))
        throw new Error(`script-backed assertion source is not run by scripts/check-sdk-behavior.sh: ${path}`);
    }

    if (!marker) continue;
    if (path.endsWith(".py")) {
      if (!pythonAssertionRegistered(source, marker))
        throw new Error(`Python capability assertion is not registered: ${reference}`);
    } else if (path.endsWith(".mjs")) {
      if (!javaScriptAssertionRegistered(source, marker))
        throw new Error(`JavaScript capability assertion is not registered: ${reference}`);
    } else {
      throw new Error(`unsupported script capability assertion: ${reference}`);
    }
    registered++;
  }
  return registered;
}

export function verify(
  matrix,
  listing,
  platform = process.platform,
  unixGated = new Set(),
  rootDir = join(dirname(fileURLToPath(import.meta.url)), ".."),
) {
  const registered = new Set(
    [...listing.matchAll(/^(.+): test$/gm)].map((m) => m[1].split("::").at(-1)),
  );
  if (!registered.size) throw new Error("test registry is empty");
  const scriptCount = verifyScriptReferences(matrix, rootDir);
  const rows = matrix
    .split("\n")
    .filter((row) => row.startsWith("|") && !row.includes("See `scripts/"));
  const names = rows.flatMap((row) =>
    [...row.matchAll(/`([a-z0-9_]+)`/g)].map((m) => m[1]),
  );
  if (!names.length && !scriptCount) throw new Error("matrix names no tests");
  for (const name of names) {
    // Unix file-semantics guarantees (F06/G02/G06 rows) live in Unix-only
    // test modules and never register on Windows; every other platform
    // still demands them, and Windows still demands everything else.
    if (platform === "win32" && unixGated.has(name)) continue;
    if (!registered.has(name))
      throw new Error(`test is not registered in this build: ${name}`);
  }
  return names.length + scriptCount;
}
if (process.argv[1]?.endsWith("check-capabilities.mjs")) {
  const repoRoot = join(dirname(fileURLToPath(import.meta.url)), "..");
  const cratesDir =
    process.argv[4] ??
    join(dirname(process.argv[2] ?? "docs/capability-matrix.md"), "..", "crates");
  console.log(
    `capability matrix check passed (${verify(readFileSync(process.argv[2], "utf8"), readFileSync(process.argv[3], "utf8"), process.platform, unixGatedTests(cratesDir), repoRoot)} tests)`,
  );
}
