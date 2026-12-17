import { execFileSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const uiRoot = resolve(dirname(fileURLToPath(import.meta.url)), "..");
const apiDir = resolve(uiRoot, "src/api");
const generated = mkdtempSync(resolve(tmpdir(), "generator-api."));

function readCurrentTypes() {
  try {
    return readFileSync(resolve(apiDir, "types.d.ts"), "utf8");
  } catch (error) {
    throw new Error(`src/api/types.d.ts is missing or unreadable; run npm run generate:api (${error.message})`);
  }
}

try {
  execFileSync(process.execPath, [resolve(uiRoot, "scripts/generate-api-types.mjs"), generated], {
    cwd: uiRoot,
    stdio: "inherit",
  });
  if (readCurrentTypes() !== readFileSync(resolve(generated, "types.d.ts"), "utf8")) {
    throw new Error("src/api/types.d.ts is stale; run npm run generate:api in frontend/generator");
  }
} finally {
  rmSync(generated, { recursive: true, force: true });
}
console.log("checked-in frontend API declarations match a fresh generation");
