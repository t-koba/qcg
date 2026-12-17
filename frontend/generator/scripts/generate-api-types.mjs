import { execFileSync } from "node:child_process";
import { mkdirSync, writeFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";

import { openapiTypes } from "./openapi-types.mjs";

const root = resolve(dirname(fileURLToPath(import.meta.url)), "../../..");
const uiRoot = resolve(root, "frontend/generator");
const outDir = resolve(process.argv[2] ?? resolve(uiRoot, "src/api"));
const openapiPath = resolve(outDir, "openapi.json");
const typesPath = resolve(outDir, "types.d.ts");

mkdirSync(dirname(openapiPath), { recursive: true });
const openapi = execFileSync("cargo", ["run", "-q", "-p", "cli", "--locked", "--", "docs", "openapi"], {
  cwd: root,
  encoding: "utf8",
});
writeFileSync(openapiPath, openapi);
writeFileSync(typesPath, await openapiTypes(JSON.parse(openapi)));
console.log(`generated ${outDir}`);
