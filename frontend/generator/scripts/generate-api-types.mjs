import { execFileSync } from "node:child_process";
import { readFileSync, writeFileSync } from "node:fs";
import { openapiTypes } from "./openapi-types.mjs";

const mode = process.argv[2];
if (!["--check", "--write"].includes(mode)) {
  throw new Error("Expected --check or --write");
}
const types = new URL("../src/api/types.d.ts", import.meta.url);
const schema = execFileSync("cargo", ["run", "-q", "--locked", "-p", "api", "--example", "openapi"], {
  cwd: new URL("../../../", import.meta.url),
  encoding: "utf8",
});
const generated = await openapiTypes(JSON.parse(schema));
if (mode === "--write") {
  writeFileSync(types, generated);
} else if (readFileSync(types, "utf8") !== generated) {
  throw new Error("src/api/types.d.ts is stale; run npm run generate:api in frontend/generator");
}
