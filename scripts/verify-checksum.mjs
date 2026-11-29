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

// Read records the way the documented `sha256sum -c` consumer does: a line is
// `<64 hex><two-char separator><filename>`, where the separator is two spaces
// or a space and an asterisk. Strip only the line terminator (LF by the split,
// one trailing CR for CRLF); every other byte of the filename is significant.
// Trimming the whole record would accept a name the consumer cannot open.
let lines;
try {
  lines = readFileSync(manifestPath, "utf8")
    .split("\n")
    .map((line) => (line.endsWith("\r") ? line.slice(0, -1) : line))
    .filter((line) => line.length > 0);
} catch {
  fail(`cannot read manifest ${manifestPath}`);
}
if (lines.length !== 1) {
  fail(`expected exactly one checksum entry, found ${lines.length}`);
}
const entry = /^([0-9a-fA-F]{64})(  | \*)(.*)$/.exec(lines[0]);
if (!entry) {
  fail("manifest entry is not a SHA-256 record");
}
const recorded = entry[1].toLowerCase();
const named = entry[3];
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
