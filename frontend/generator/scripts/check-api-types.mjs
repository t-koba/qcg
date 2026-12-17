import { execFileSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const uiRoot = resolve(dirname(fileURLToPath(import.meta.url)), "..");
const apiDir = resolve(uiRoot, "src/api");
const generated = mkdtempSync(resolve(tmpdir(), "generator-api."));

function readCurrent(file) {
  try {
    return readFileSync(resolve(apiDir, file), "utf8");
  } catch (error) {
    throw new Error(`src/api/${file} is missing or unreadable; run npm run generate:api (${error.message})`);
  }
}

try {
  execFileSync(process.execPath, [resolve(uiRoot, "scripts/generate-api-types.mjs"), generated], {
    cwd: uiRoot,
    stdio: "inherit",
  });
  for (const file of ["openapi.json", "types.d.ts"]) {
    const actual = readCurrent(file);
    if (actual !== readFileSync(resolve(generated, file), "utf8")) {
      throw new Error(`src/api/${file} is stale; run npm run generate:api in frontend/generator`);
    }
  }
} finally {
  rmSync(generated, { recursive: true, force: true });
}
console.log("generated OpenAPI and frontend API artifacts match a fresh generation");
