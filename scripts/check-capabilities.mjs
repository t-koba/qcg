import { readFileSync, readdirSync, statSync } from "node:fs";
import { join, dirname, posix, resolve } from "node:path";
import { fileURLToPath } from "node:url";

// Only the platforms in the CI matrix have known Rust cfg families here.
function windowsTarget(platform) {
  if (platform === "win32") return true;
  if (platform === "linux" || platform === "darwin") return false;
}

export function platformGatedTests(rootDir, platform) {
  const found = new Set();
  if (windowsTarget(platform) === undefined) return found;
  const walk = (dir) => {
    for (const entry of readdirSync(dir)) {
      const path = join(dir, entry);
      if (statSync(path).isDirectory()) {
        walk(path);
      } else if (entry.endsWith(".rs")) {
        for (const name of platformGatedInFile(readFileSync(path, "utf8"), platform))
          found.add(name);
      }
    }
  };
  walk(rootDir);
  return found;
}

export function unixGatedTests(rootDir) {
  return platformGatedTests(rootDir, "win32");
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

// Unknown atoms remain unknown unless a known operand determines the value.
function cfgValue(expression, windows) {
  const predicate = expression.trim();
  if (predicate === "unix") return !windows;
  if (predicate === "windows") return windows;
  const call = /^(all|any|not)\s*\(([\s\S]*)\)$/.exec(predicate);
  if (!call) return null;
  const args = splitCfgArguments(call[2]);
  if (!args) return null;
  const values = args.map((arg) => cfgValue(arg, windows));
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

function cfgFalseOnTarget(attribute, windows) {
  const closing = /\)\s*\]$/.exec(attribute);
  if (!closing) return false;
  return cfgValue(attribute.slice("#[cfg(".length, closing.index), windows) === false;
}

// Stacked cfgs are a conjunction: at least one must be known false to exempt
// the item. Brace-match gated modules after removing Rust literals/comments.
export function platformGatedInFile(source, platform) {
  const found = new Set();
  const windows = windowsTarget(platform);
  if (windows === undefined) return found;
  const clean = stripRustNoise(source);
  const lines = clean.split("\n");
  for (let i = 0; i < lines.length; i++) {
    const parsed = cfgAttributeAt(lines, i);
    if (!parsed) continue;
    const { attributes, end: attrEnd } = parsed;
    if (!attributes.some((attribute) => cfgFalseOnTarget(attribute, windows))) {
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
      // A directly gated test function (cfg above the test attribute).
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
    // Stop at the exact module-closing character; the rest of that line may
    // already contain a portable sibling item.
    let depth = 0;
    let k = j;
    let end = 0;
    for (; k < lines.length; k++) {
      for (let position = 0; position < lines[k].length; position++) {
        const ch = lines[k][position];
        if (ch === "{") depth++;
        else if (ch === "}") {
          depth--;
          if (depth === 0) {
            end = position + 1;
            break;
          }
        }
      }
      if (depth === 0) break;
    }
    const spanLines = lines.slice(j, k);
    if (k < lines.length) spanLines.push(lines[k].slice(0, end));
    const span = spanLines.join("\n");
    for (const m of span.matchAll(
      /#\[(?:tokio::)?test[^\]]*\]\s*(?:\/\/[^\n]*\n\s*)*async\s+fn\s+([A-Za-z0-9_]+)\s*\(|#\[(?:tokio::)?test[^\]]*\]\s*(?:\/\/[^\n]*\n\s*)*fn\s+([A-Za-z0-9_]+)\s*\(/g,
    ))
      found.add(m[1] ?? m[2]);
    i = k;
  }
  return found;
}

export function unixGatedInFile(source) {
  return platformGatedInFile(source, "win32");
}

function escapeRegExp(value) {
  return value.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}

function readScript(rootDir, path) {
  try {
    return readFileSync(join(rootDir, path), "utf8");
  } catch {
    throw new Error(`capability script is missing: ${path}`);
  }
}

const sdkBehaviorPrefix = "scripts/sdk-behavior/";

function scriptReferences(matrix) {
  const rows = matrix.split("\n").filter((row) => row.startsWith("|") && row.includes("See `scripts/"));
  const references = new Set(
    rows.flatMap((row) => [...row.matchAll(/`(scripts\/[^`]+)`/g)].map((match) => match[1])),
  );
  return [...references].map((reference) => {
    const separator = reference.indexOf("::");
    return separator < 0
      ? { path: reference }
      : { path: reference.slice(0, separator), marker: reference.slice(separator + 2) };
  });
}

// One JSON record per passing assertion: {path: repo-relative script, name: check name}.
// The first word of a check name is its matrix marker (the full function name in Python).
export function verifyObservedMarkers(matrix, observations) {
  const expected = scriptReferences(matrix).filter(({ marker }) => marker !== undefined);
  if (!expected.length) throw new Error("capability matrix names no SDK assertion markers");
  const unsupported = expected.find(({ path }) => !path.startsWith(sdkBehaviorPrefix));
  if (unsupported)
    throw new Error(`SDK assertion is outside the observed behavior runner: ${unsupported.path}::${unsupported.marker}`);

  const observed = new Map(expected.map(({ path }) => [path, new Set()]));
  const lines = observations ? observations.replace(/\n$/, "").split("\n") : [];
  for (const [index, line] of lines.entries()) {
    const malformed = `malformed SDK observation at line ${index + 1}`;
    let record;
    try {
      record = JSON.parse(line);
    } catch {
      throw new Error(malformed);
    }
    if (
      !record || !observed.has(record.path) || typeof record.name !== "string" ||
      !/^\S/.test(record.name) || Object.keys(record).length !== 2
    )
      throw new Error(malformed);
    observed.get(record.path).add(record.name.split(/\s/, 1)[0]);
  }

  const missing = expected
    .filter(({ path, marker }) => !observed.get(path).has(marker))
    .map(({ path, marker }) => `${path}::${marker}`);
  if (missing.length)
    throw new Error(`SDK capability assertions not observed at runtime: ${missing.join(", ")}`);
  return expected.length;
}

function verifyScriptReferences(matrix, rootDir) {
  const references = scriptReferences(matrix);
  if (!references.length) return 0;

  const core = readScript(rootDir, "scripts/check-core.sh");
  const workflow = readScript(rootDir, ".github/workflows/ci.yml");
  if (!/^\s*run:\s*bash scripts\/check-core\.sh\s*$/m.test(workflow))
    throw new Error("capability scripts are not run by the CI core verification");

  let assertions = 0;
  const checked = new Set();
  for (const { path, marker } of references) {
    if (marker !== undefined) {
      if (!marker || !/\.(py|mjs)$/.test(path) || !path.startsWith(sdkBehaviorPrefix))
        throw new Error(`unsupported script capability assertion: ${path}::${marker}`);
      assertions++;
    }
    if (checked.has(path)) continue;
    checked.add(path);
    readScript(rootDir, path);

    if (
      path.startsWith("scripts/check-") &&
      path.endsWith(".sh") &&
      path !== "scripts/check-core.sh" &&
      !new RegExp(`(?:^|\\n)\\s*bash\\s+${escapeRegExp(path)}\\s*(?:\\n|$)`, "m").test(core)
    )
      throw new Error(`capability gate is not invoked by scripts/check-core.sh: ${path}`);

    if (path.startsWith(sdkBehaviorPrefix)) {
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
  }
  return assertions;
}

// The wrapper runs Cargo and this transform from the same directory. Join
// relative Running paths to absolute executables only within this capture.
export function labelListing(listing, { packages }) {
  const byId = new Map(packages.map((pkg) => [pkg.id, pkg]));
  const executables = new Map();
  const targets = new Map();
  const executableKey = (path) => resolve(path.replaceAll("\\", "/"));
  function sourcePath(pkg, target) {
    const root = posix.dirname(pkg.manifest_path.replaceAll("\\", "/"));
    return posix.relative(root, target.src_path.replaceAll("\\", "/"));
  }
  function record(index, key, pkg, source) {
    if (!index.has(key)) index.set(key, new Set());
    index.get(key).add(`${pkg.name} ${source}`);
  }
  for (const pkg of packages) {
    for (const target of pkg.targets) {
      const source = sourcePath(pkg, target);
      for (const stem of [target.name, target.name.replaceAll("-", "_")])
        record(targets, `${source}/${stem}`, pkg, source);
    }
  }
  const plain = listing.replace(/^\{.*$/gm, (line) => {
    const message = JSON.parse(line);
    if (message.reason === "compiler-artifact" && message.executable) {
      const pkg = byId.get(message.package_id);
      if (pkg) record(executables, executableKey(message.executable), pkg, sourcePath(pkg, message.target));
    }
    return "";
  });
  return plain.replace(/^[ \t]*Running .+$/gm, (line) => {
    const header = line.trim().replaceAll("\\", "/");
    const match = /^Running (?:unittests )?(.+?) \((.+)\)$/.exec(header);
    if (match) {
      const [, source, artifact] = match;
      const stem = posix.basename(artifact).replace(/(?:-[a-f0-9]+)?(?:\.exe)?$/i, "");
      const candidates = executables.get(executableKey(artifact)) ?? targets.get(`${source}/${stem}`);
      if (candidates?.size === 1)
        return `Running ${candidates.values().next().value} (${artifact})`;
    }
    // Retain the entire header, including the artifact, to distinguish collisions.
    return `Unresolved ${header}`;
  });
}

// Capability rows bind to the full qualified test identity exactly as cargo
// lists it (the text before ": test", e.g. `gateway::tests::foo`), never a
// bare function basename: an `unrelated_module::same_name` listing must not
// satisfy a row intending `intended_module::same_name`. Registration verifies
// identity — that a test exists under that path in this build — not the
// substance of its assertions.
// Package-attributed labels omit the build-dependent artifact. Unresolved
// headers keep it so bare paths across distinct binaries remain ambiguous.
export function parseTestListing(listing) {
  const registered = new Set();
  const pathTargets = new Map();
  let binary = null;
  for (const rawLine of listing.split("\n")) {
    const line = rawLine.trim();
    if (line.startsWith("Doc-tests ")) binary = null;
    if (line.startsWith("Unresolved Running ")) {
      binary = line.slice("Unresolved ".length);
      continue;
    }
    if (line.startsWith("Running ")) {
      binary = line.slice("Running ".length).split(" (", 1)[0].trim().replaceAll("\\", "/") || null;
      continue;
    }
    const match = /^(.+): test$/.exec(line);
    if (!match) continue;
    const path = match[1].trim();
    registered.add(path);
    if (binary) registered.add(`${binary}::${path}`);
    if (!pathTargets.has(path)) pathTargets.set(path, new Set());
    if (binary) pathTargets.get(path).add(binary);
  }
  const ambiguousBare = new Set(
    [...pathTargets.entries()]
      .filter(([, targets]) => targets.size > 1)
      .map(([path]) => path),
  );
  return { registered, ambiguousBare };
}

export function verify(
  matrix,
  listing,
  platform = process.platform,
  unixGated = new Set(),
  rootDir = join(dirname(fileURLToPath(import.meta.url)), ".."),
  windowsGated = new Set(),
) {
  const { registered, ambiguousBare } = parseTestListing(listing);
  if (!registered.size) throw new Error("test registry is empty");
  const scriptCount = verifyScriptReferences(matrix, rootDir);
  const rows = matrix
    .split("\n")
    .filter((row) => row.startsWith("|") && !row.includes("See `scripts/"));
  const names = [];
  for (const row of rows) {
    // Only the Test column (after the second `|`) carries references: every
    // backtick span there is a claimed test identity, so an unqualified or
    // vanished entry fails even when no registered basename matches it.
    // Guarantee prose (code spans like `tools/call`) never names a test and
    // is ignored.
    // A trailing pipe yields a final empty split cell; without one the
    // final cell is the Test cell itself and must not be sliced away.
    const trimmedRow = row.trimEnd();
    const cells = trimmedRow.split("|");
    const lastCell = trimmedRow.endsWith("|") ? cells.length - 1 : cells.length;
    const testCell = cells.length >= 4 ? cells.slice(3, lastCell).join("|") : "";
    for (const match of testCell.matchAll(/`([^`]+?)`/g)) {
      const ref = match[1];
      if (!ref.includes("::")) {
        throw new Error(
          `capability row must use the qualified test identity, not the basename: ${ref}`,
        );
      }
      names.push(ref);
    }
  }
  if (!names.length && !scriptCount) throw new Error("matrix names no tests");
  const windows = windowsTarget(platform);
  const gated =
    windows === true ? unixGated : windows === false ? windowsGated : undefined;
  // Platform treatment is unchanged: the source scan reports gated basenames
  // and a row whose basename is gated is not required on that target, exactly
  // as before. Only the claim side binds to qualified identities: when the
  // row is required, its full identity must be registered.
  for (const name of names) {
    if (ambiguousBare.has(name))
      throw new Error(
        `test identity is ambiguous across targets, qualify it with its binary: ${name}`,
      );
    if (gated?.has(name.split("::").at(-1))) continue;
    if (!registered.has(name))
      throw new Error(`test is not registered in this build: ${name}`);
  }
  return names.length + scriptCount;
}
if (process.argv[1]?.endsWith("check-capabilities.mjs")) {
  if (process.argv[2] === "--label-listing") {
    const [, , , listing, metadata] = process.argv;
    process.stdout.write(labelListing(readFileSync(listing, "utf8"), JSON.parse(readFileSync(metadata, "utf8"))));
  } else if (process.argv[2] === "--observations") {
    const [, , , matrix, observations] = process.argv;
    const count = verifyObservedMarkers(readFileSync(matrix, "utf8"), readFileSync(observations, "utf8"));
    console.log(`SDK capability assertions observed (${count} matrix references)`);
  } else {
    const [, , matrix, listing, crates] = process.argv;
    const repoRoot = join(dirname(fileURLToPath(import.meta.url)), "..");
    const cratesDir = crates ?? join(dirname(matrix ?? "docs/capability-matrix.md"), "..", "crates");
    const windows = windowsTarget(process.platform);
    const unavailable = platformGatedTests(cratesDir, process.platform);
    const references = verify(
      readFileSync(matrix, "utf8"),
      readFileSync(listing, "utf8"),
      process.platform,
      windows === true ? unavailable : undefined,
      repoRoot,
      windows === false ? unavailable : undefined,
    );
    console.log(`capability matrix mapping passed (${references} references)`);
  }
}
