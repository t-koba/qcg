import test from "node:test";
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import { mkdtempSync, writeFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";

const verifier = fileURLToPath(new URL("./verify-checksum.mjs", import.meta.url));
const archiveName = "qcg-linux-x86_64.tar.gz";

function fixture() {
  const dir = mkdtempSync(join(tmpdir(), "qcg-checksum-"));
  const archive = join(dir, archiveName);
  const bytes = Buffer.from(`distribution bytes ${Math.random()}\n`);
  writeFileSync(archive, bytes);
  const digest = createHash("sha256").update(bytes).digest("hex");
  const manifest = join(dir, "SHA256SUMS-linux-x86_64");
  return { dir, archive, manifest, digest };
}

function run(archive, manifest) {
  return spawnSync(process.execPath, [verifier, archive, manifest], { encoding: "utf8" });
}

test("accepts a manifest that names the archive and matches its bytes", () => {
  const f = fixture();
  try {
    writeFileSync(f.manifest, `${f.digest}  ${archiveName}\n`);
    const result = run(f.archive, f.manifest);
    assert.equal(result.status, 0, result.stderr);
    assert.match(result.stdout, new RegExp(`checksum ok: ${archiveName}`));
  } finally {
    rmSync(f.dir, { recursive: true, force: true });
  }
});

test("rejects a stale digest", () => {
  const f = fixture();
  try {
    writeFileSync(f.manifest, `0000000000000000000000000000000000000000000000000000000000000000  ${archiveName}\n`);
    const result = run(f.archive, f.manifest);
    assert.notEqual(result.status, 0);
    assert.match(result.stderr, /checksum verification failed: digest mismatch/);
  } finally {
    rmSync(f.dir, { recursive: true, force: true });
  }
});

test("rejects an empty manifest", () => {
  const f = fixture();
  try {
    writeFileSync(f.manifest, "");
    const result = run(f.archive, f.manifest);
    assert.notEqual(result.status, 0);
    assert.match(result.stderr, /exactly one checksum entry, found 0/);
  } finally {
    rmSync(f.dir, { recursive: true, force: true });
  }
});

test("rejects a manifest naming a different archive", () => {
  const f = fixture();
  try {
    writeFileSync(f.manifest, `${f.digest}  other.tar.gz\n`);
    const result = run(f.archive, f.manifest);
    assert.notEqual(result.status, 0);
    assert.match(result.stderr, /checksum verification failed: manifest names/);
  } finally {
    rmSync(f.dir, { recursive: true, force: true });
  }
});

test("rejects a manifest with two entries", () => {
  const f = fixture();
  try {
    writeFileSync(f.manifest, `${f.digest}  ${archiveName}\n${f.digest}  ${archiveName}\n`);
    const result = run(f.archive, f.manifest);
    assert.notEqual(result.status, 0);
    assert.match(result.stderr, /exactly one checksum entry, found 2/);
  } finally {
    rmSync(f.dir, { recursive: true, force: true });
  }
});

test("rejects trailing whitespace after the archive name", () => {
  const f = fixture();
  try {
    writeFileSync(f.manifest, `${f.digest}  ${archiveName} \n`);
    const result = run(f.archive, f.manifest);
    assert.notEqual(result.status, 0);
    assert.match(result.stderr, /checksum verification failed: manifest names/);
  } finally {
    rmSync(f.dir, { recursive: true, force: true });
  }
});

test("rejects extra leading whitespace before the archive name", () => {
  const f = fixture();
  try {
    writeFileSync(f.manifest, `${f.digest}   ${archiveName}\n`);
    const result = run(f.archive, f.manifest);
    assert.notEqual(result.status, 0);
    assert.match(result.stderr, /checksum verification failed: manifest names/);
  } finally {
    rmSync(f.dir, { recursive: true, force: true });
  }
});

test("accepts a CRLF-terminated canonical record", () => {
  const f = fixture();
  try {
    writeFileSync(f.manifest, `${f.digest}  ${archiveName}\r\n`);
    const result = run(f.archive, f.manifest);
    assert.equal(result.status, 0, result.stderr);
    assert.match(result.stdout, new RegExp(`checksum ok: ${archiveName}`));
  } finally {
    rmSync(f.dir, { recursive: true, force: true });
  }
});
