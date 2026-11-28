#!/usr/bin/env node
// Verify that a distribution checksum manifest actually describes the archive
// it ships beside: exactly one entry, naming that archive, with a SHA-256 digest
// matching the archive's bytes. Node is available on every release platform and
// is already used by package-dist.sh, so this avoids platform tool differences.
import { createHash } from "node:crypto";
import { createReadStream, readFileSync } from "node:fs";
import { basename } from "node:path";

function fail(message) {
  console.error(`checksum verification failed: ${message}`);
  process.exit(1);
}

const [archivePath, manifestPath] = process.argv.slice(2);
if (!archivePath || !manifestPath) {
  console.error("usage: node scripts/verify-checksum.mjs <archive> <manifest>");
  process.exit(2);
}

let lines;
try {
  lines = readFileSync(manifestPath, "utf8").split("\n").filter((line) => line.trim().length > 0);
} catch {
  fail(`cannot read manifest ${manifestPath}`);
}
if (lines.length !== 1) {
  fail(`expected exactly one checksum entry, found ${lines.length}`);
}
const entry = /^([0-9a-fA-F]{64})[ \t]+(?:\*)?(.*)$/.exec(lines[0].trim());
if (!entry) {
  fail("manifest entry is not a SHA-256 record");
}
const recorded = entry[1].toLowerCase();
const named = entry[2];
const expected = basename(archivePath);
if (named !== expected) {
  fail(`manifest names ${JSON.stringify(named)}, expected ${JSON.stringify(expected)}`);
}

const hash = createHash("sha256");
try {
  for await (const chunk of createReadStream(archivePath)) {
    hash.update(chunk);
  }
} catch {
  fail(`cannot read archive ${archivePath}`);
}
const actual = hash.digest("hex");
if (actual !== recorded) {
  fail(`digest mismatch for ${expected}: recorded ${recorded}, computed ${actual}`);
}
console.log(`checksum ok: ${expected}`);
