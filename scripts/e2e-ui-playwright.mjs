import { execFileSync, spawn } from "node:child_process";
import { cp, mkdtemp, mkdir, readdir, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { on, once } from "node:events";
import { createServer } from "node:http";
import { createRequire } from "node:module";
import { createInterface } from "node:readline";

const requireFrontend = createRequire(new URL("../frontend/generator/package.json", import.meta.url));
const frontendRoot = join(process.cwd(), "frontend", "generator");
const qcgBinary = join("target", "debug", process.platform === "win32" ? "qcg.exe" : "qcg");
const host = "127.0.0.1";
const assetsIndex = "/api/generators/generator/assets/ui/index.html";
const startupTimeout = 30000;
const root = await mkdtemp(join(tmpdir(), "qcg-ui-smoke."));
let browser;
const logChunks = [];

function smokePorts() {
  const assigned = new Set();
  return ["UI_SMOKE_PORT", "UI_VITE_SMOKE_PORT", "UI_SERVE_ASSETS_SMOKE_PORT"].map((name) => {
    const configured = process.env[name];
    if (configured === undefined) return 0;
    const port = Number(configured);
    if (!/^\d+$/.test(configured) || port < 1 || port > 65535) {
      throw new Error(`${name} must be an integer between 1 and 65535`);
    }
    if (assigned.has(port)) throw new Error(`${name} must select a distinct port`);
    assigned.add(port);
    return port;
  });
}

async function bindFrontend(port, apiPort) {
  async function listen() {
    const listener = createServer();
    const listening = once(listener, "listening");
    listener.listen(port, host);
    await listening;
    const address = listener.address();
    if (!address || typeof address === "string") {
      await closeFrontend(listener);
      throw new Error("could not determine the Vite listener address");
    }
    return listener;
  }
  const rejected = [];
  try {
    while (true) {
      const listener = await listen();
      if (listener.address().port !== apiPort) {
        await Promise.all(rejected.map(closeFrontend));
        return listener;
      }
      // Keep a conflicting ephemeral bind held while selecting its replacement.
      rejected.push(listener);
    }
  } catch (error) {
    await Promise.all(rejected.map(closeFrontend));
    throw error;
  }
}

function closeFrontend(listener) {
  if (!listener) return;
  return new Promise((resolve, reject) => {
    listener.close((error) => (error ? reject(error) : resolve()));
    listener.closeAllConnections();
  });
}

async function mountVite(listener, apiBase) {
  const { createServer: createViteServer } = requireFrontend("vite");
  const previousTarget = process.env.API_TARGET;
  process.env.API_TARGET = apiBase;
  try {
    return await createViteServer({
      root: frontendRoot,
      cacheDir: join(root, "vite-cache"),
      server: {
        host,
        port: listener.address().port,
        middlewareMode: { server: listener },
        hmr: { server: listener },
      },
    });
  } finally {
    if (previousTarget === undefined) delete process.env.API_TARGET;
    else process.env.API_TARGET = previousTarget;
  }
}

async function waitForQcg(child, requestedPort, label) {
  const startup = new AbortController();
  const { signal } = startup;
  const timer = setTimeout(() => startup.abort(new Error("startup timed out")), startupTimeout);
  const onError = (error) => startup.abort(error);
  const onClose = (code, signal) => startup.abort(new Error(`exited during startup (${signal ?? `code ${code}`})`));
  child.once("error", onError);
  child.once("close", onClose);
  const output = createInterface({ input: child.stdout });
  try {
    for await (const [line] of on(output, "line", { signal })) {
      const match = /^qcg listening on http:\/\/127\.0\.0\.1:(\d+)$/.exec(line);
      if (!match) continue;
      const port = Number(match[1]);
      if (port < 1 || port > 65535 || (requestedPort !== 0 && port !== requestedPort)) {
        throw new Error(`unexpected listener address: ${line}`);
      }
      // Only probe after this child has announced a successful bind. The
      // listening socket queues the request while QCG finishes building its router.
      const apiBase = `http://${host}:${port}`;
      const response = await fetch(`${apiBase}/healthz`, { redirect: "error", signal });
      if (!response.ok || (await response.json())?.ok !== true) {
        throw new Error(`unexpected health response from ${apiBase} (HTTP ${response.status})`);
      }
      if (child.exitCode !== null || child.signalCode !== null) {
        throw new Error(`exited during startup (${child.signalCode ?? `code ${child.exitCode}`})`);
      }
      return apiBase;
    }
    throw new Error("child exited without announcing its bound address");
  } catch (error) {
    const cause = signal.reason ?? error;
    throw new Error(`${label} failed to start: ${cause.message}\n${Buffer.concat(logChunks).toString()}`, { cause });
  } finally {
    output.close();
    child.stdout.resume(); // Keep captureOutput draining stdout after readline pauses it.
    clearTimeout(timer);
    child.off("error", onError);
    child.off("close", onClose);
  }
}

async function assertForeignListenerCannotSatisfyReadiness() {
  let requests = 0;
  let child;
  const foreign = createServer((_request, response) => {
    requests += 1;
    response.writeHead(200, { "content-type": "application/json" });
    response.end('{"ok":true}');
  });
  const listening = once(foreign, "listening");
  foreign.listen(0, host);
  await listening;
  try {
    const address = foreign.address();
    if (!address || typeof address === "string") {
      throw new Error("could not bind the foreign-listener readiness regression");
    }
    const health = await fetch(`http://${host}:${address.port}/healthz`);
    if (!health.ok || (await health.json())?.ok !== true) {
      throw new Error("foreign listener did not provide a healthy response");
    }
    requests = 0;

    child = spawn(process.execPath, ["-e", "setTimeout(() => process.exit(1), 250)"], {
      stdio: ["ignore", "pipe", "ignore"],
    });
    if (!child.pid) throw new Error("could not spawn the readiness regression child");
    let accepted = false;
    try {
      await waitForQcg(child, address.port, "readiness regression");
      accepted = true;
    } catch {
      // A healthy unrelated endpoint is not proof that this child bound a listener.
    }
    if (accepted || requests !== 0) {
      throw new Error("a foreign listener satisfied QCG child readiness");
    }
  } finally {
    await Promise.all([closeFrontend(foreign), stopProcess(child)]);
  }
}

async function main() {
  const [apiPort, frontendPort, assetsPort] = smokePorts();
  await assertForeignListenerCannotSatisfyReadiness();
  execFileSync("npm", ["run", "build"], { cwd: frontendRoot, stdio: "inherit" });
  execFileSync("cargo", ["build", "-p", "cli", "--locked"], { stdio: "inherit" });
  const { chromium } = requireFrontend("playwright");
  browser = await chromium.launch();
  await runMode({ name: "vite-proxy", frontend: "vite", apiPort, frontendPort });
  await runMode({ name: "serve-assets", frontend: "assets", apiPort: assetsPort });
  console.log("ui playwright smoke ok");
}

async function runMode(mode) {
  const modeRoot = join(root, mode.name);
  const generatorsDir = await mergeGenerators(join(modeRoot, "generators"));
  const runsDir = join(modeRoot, "runs");
  const providersPath = join(modeRoot, "providers.toml");
  await writeFile(providersPath, "");
  let listener;
  let vite;
  let qcg;
  let context;
  try {
    // Bind the real frontend socket first to discover its CORS origin. Mount
    // Vite only after QCG binds, so Vite can proxy directly to the actual API.
    if (mode.frontend === "vite") listener = await bindFrontend(mode.frontendPort, mode.apiPort);
    const viteOrigin = listener && `http://${host}:${listener.address().port}`;
    const qcgArgs = [
      "--providers", providersPath,
      "serve", "--bind", host, "--port", String(mode.apiPort),
      "--generators-dir", generatorsDir, "--runs-dir", runsDir,
      ...(viteOrigin ? ["--cors-origin", viteOrigin] : []),
    ];
    qcg = spawn(qcgBinary, qcgArgs, { stdio: ["ignore", "pipe", "pipe"] });
    const label = `${mode.name} qcg`;
    captureOutput(qcg, label);
    const apiBase = await waitForQcg(qcg, mode.apiPort, label);
    if (listener) {
      vite = await mountVite(listener, apiBase);
      listener.on("request", vite.middlewares);
    }
    const frontendOrigin = viteOrigin ?? `${apiBase}${assetsIndex}`;
    const response = await fetch(frontendOrigin, { redirect: "error", signal: AbortSignal.timeout(startupTimeout) });
    await response.body?.cancel();
    if (!response.ok || !response.headers.get("content-type")?.startsWith("text/html")) {
      throw new Error(`${mode.name} did not serve HTML at ${frontendOrigin} (HTTP ${response.status})`);
    }

    context = await browser.newContext();
    const page = await context.newPage();
    page.on("console", (message) => logChunks.push(Buffer.from(`${mode.name} browser console ${message.type()}: ${message.text()}\n`)));
    page.on("pageerror", (error) => {
      if (logChunks.length < 100) logChunks.push(Buffer.from(`${mode.name} browser pageerror: ${error.message}\n`));
    });
    await page.goto(frontendOrigin, { waitUntil: "domcontentloaded" });
    await page.getByRole("button", { name: /Hello Template/ }).waitFor({ timeout: 10000 });
    await assertMcpConnections(page);
    await assertSuccessfulRun(page);
    if (mode.frontend === "vite") await assertCrossOriginApi(page, apiBase);
    await assertCancelRun(page);
    await assertApprovalApprove(page);
    await assertApprovalDeny(page);
    await assertQuestionForm(page);
    await assertListMultiselectForm(page);
    await assertSchemaDrivenForm(page);
    await assertSkippedReason(page);
    await assertArtifactPreviewSandbox(page, mode, frontendOrigin);
    await assertFileInput(page);
    await context.close();
    context = undefined;

    context = await browser.newContext({ locale: "ja-JP" });
    await assertLocalizedGeneratorQuestion(await context.newPage(), frontendOrigin);
    await context.close();
    context = undefined;
  } finally {
    try {
      if (context) await context.close();
    } finally {
      await Promise.all([vite?.close(), closeFrontend(listener), stopProcess(qcg)]);
    }
  }
}

async function assertLocalizedGeneratorQuestion(page, frontendOrigin) {
  await page.goto(frontendOrigin, { waitUntil: "domcontentloaded" });
  await page.getByRole("button", { name: /^Generator Builds a qcg\b/ }).click();
  await page.getByRole("button", { name: /^生成を開始$/ }).click();
  await page.locator("#run-state.waiting").waitFor({ timeout: 15000 });
  await page
    .getByRole("heading", { name: "作成したいジェネレーターの目的を説明してください。" })
    .waitFor({ timeout: 5000 });
  await page.getByLabel("目的", { exact: true }).waitFor({ timeout: 5000 });
}

async function assertMcpConnections(page) {
  const panel = page.locator(".mcp-connections");
  await panel.waitFor({ timeout: 10000 });
  for (const id of ["exa-public", "parallel-public"]) {
    const server = panel.locator(".mcp-server-row").filter({ hasText: id });
    await server.waitFor({ timeout: 5000 });
    await server.locator("small").filter({ hasText: "streamable_http" }).waitFor({ timeout: 5000 });
    await server.locator("small").filter({ hasText: "none" }).waitFor({ timeout: 5000 });
  }
}

function captureOutput(child, label) {
  child?.stdout?.on("data", (chunk) => logChunks.push(Buffer.from(`${label}: ${chunk}`)));
  child?.stderr?.on("data", (chunk) => logChunks.push(Buffer.from(`${label}: ${chunk}`)));
}

async function assertSuccessfulRun(page) {
  await selectGenerator(page, /Hello Template/);
  await page.getByRole("button", { name: /^Start generation$/ }).click();
  await page.locator("#run-state.succeeded").waitFor({ timeout: 15000 });
  const row = page.locator("#artifact-list .artifact").filter({ hasText: "README.md" });
  await row.waitFor({ timeout: 5000 });
  await row.getByRole("button", { name: /^Preview$/ }).click();
  const preview = page.locator("#artifact-preview pre");
  await preview.waitFor({ timeout: 5000 });
  const artifact = await preview.innerText();
  if (!artifact.includes("Hello from qcg")) {
    throw new Error(`artifact content was unexpected: ${artifact}`);
  }
  const zipButton = page.locator("#zip-link");
  await zipButton.waitFor({ timeout: 5000 });
  const [download] = await Promise.all([
    page.waitForEvent("download", { timeout: 10000 }),
    zipButton.click(),
  ]);
  const zipPath = await download.path();
  if (!zipPath) {
    throw new Error("zip download was not captured");
  }
  const zipBytes = (await stat(zipPath)).size;
  if (zipBytes <= 0) {
    throw new Error("zip response was empty");
  }
}

async function assertCancelRun(page) {
  await selectGenerator(page, /Cancelable UI/);
  await page.getByRole("button", { name: /^Start generation$/ }).click();
  await page.locator("#run-state.running").waitFor({ timeout: 15000 });
  await page.getByRole("button", { name: /^Cancel run$/ }).click();
  await page.locator("#run-state.canceled").waitFor({ timeout: 5000 });
  await page.getByRole("button", { name: /^Start again$/ }).click();
  await page.getByRole("button", { name: /^Start generation$/ }).waitFor({ timeout: 5000 });
}

async function assertQuestionForm(page) {
  await selectGenerator(page, /^Ask User\b/);
  await page.getByRole("button", { name: /^Start generation$/ }).click();
  await page.locator("#run-state.waiting").waitFor({ timeout: 15000 });
  const answer = page.locator("#question-panel [name='answer']");
  await answer.waitFor({ timeout: 5000 });
  const tagName = await answer.evaluate((node) => node.tagName.toLowerCase());
  if (tagName !== "select") {
    throw new Error(`question answer control should be select, got ${tagName}`);
  }
  await answer.selectOption("detailed");
  await page.getByRole("button", { name: /^Continue$/ }).click();
  await page.locator("#run-state.succeeded").waitFor({ timeout: 15000 });
  await page.locator("#artifact-list .artifact").filter({ hasText: "answer.txt" }).waitFor({ timeout: 15000 });
}

async function assertListMultiselectForm(page) {
  await selectGenerator(page, /List Multiselect/);
  const sites = page.locator("[name='sites']");
  const features = page.locator("[name='features']");
  await sites.waitFor({ timeout: 5000 });
  await features.waitFor({ timeout: 5000 });
  const sitesTag = await sites.evaluate((node) => node.tagName.toLowerCase());
  const featuresTag = await features.evaluate((node) => node.tagName.toLowerCase());
  if (sitesTag !== "textarea") {
    throw new Error(`list input should render as textarea, got ${sitesTag}`);
  }
  if (featuresTag !== "select") {
    throw new Error(`multiselect input should render as select, got ${featuresTag}`);
  }
  const isMultiple = await features.evaluate((node) => node.hasAttribute("multiple"));
  if (!isMultiple) {
    throw new Error("multiselect input should have the multiple attribute");
  }
  await sites.fill("one.example\ntwo.example");
  await features.selectOption(["tls", "cache"]);
  await page.getByRole("button", { name: /^Start generation$/ }).click();
  await page.locator("#run-state.succeeded").waitFor({ timeout: 15000 });
  const row = page.locator("#artifact-list .artifact").filter({ hasText: "summary.txt" });
  await row.waitFor({ timeout: 5000 });
  await row.getByRole("button", { name: "Preview" }).click();
  await page.locator("#artifact-preview").filter({ hasText: "sites=one.example,two.example" }).waitFor({ timeout: 5000 });
  await page.locator("#artifact-preview").filter({ hasText: "features=tls,cache" }).waitFor({ timeout: 5000 });
}

async function assertSchemaDrivenForm(page) {
  // The generator button also exposes its description to assistive technology.
  await selectGenerator(page, /^Schema-driven UI\b/);
  const preview = page.locator(".schema-preview");
  await preview.waitFor({ timeout: 5000 });

  await page.getByRole("button", { name: /^Start generation$/ }).click();
  await page.locator(".schema-errors").filter({ hasText: "name" }).first().waitFor({ timeout: 5000 });
  if ((await page.locator("#run-state").count()) !== 0) {
    throw new Error("schema validation should prevent an invalid custom form submission");
  }

  const name = page.getByLabel(/^Name/);
  const port = page.locator(".schema-array input[type='number']").first();
  const branch = page.locator(".schema-union > select");
  await name.fill("demo");
  await page.getByRole("button", { name: "Add item" }).click();
  await port.fill("8080");
  await branch.selectOption("1");
  await page.getByRole("button", { name: /^Start generation$/ }).click();
  await page.locator("#run-state.succeeded").waitFor({ timeout: 15000 });
  await page.locator("#artifact-list .artifact").filter({ hasText: "settings.json" }).waitFor({ timeout: 5000 });
}

async function assertSkippedReason(page) {
  await selectGenerator(page, /Branching/);
  await page.getByRole("button", { name: /^Start generation$/ }).click();
  await page.locator("#run-state.succeeded").waitFor({ timeout: 15000 });
  await page.locator(".run-details summary").click();
  await page
    .locator(".event-log li")
    .filter({ hasText: "write_b" })
    .filter({ hasText: "when expression evaluated false" })
    .waitFor({ timeout: 5000 });
}

async function assertArtifactPreviewSandbox(page, mode, frontendOrigin) {
  await selectGenerator(page, /Artifact Preview Sandbox/);
  await page.getByRole("button", { name: /^Start generation$/ }).click();
  await page.locator("#run-state.succeeded").waitFor({ timeout: 15000 });
  const row = page.locator("#artifact-list .artifact").filter({ hasText: "preview.html" });
  await row.waitFor({ timeout: 5000 });
  // Watch for the iframe before it exists: the load event proves the blob
  // URL actually framed content instead of being blocked by CSP frame-src.
  const frameLoaded = page.evaluate(() => new Promise((resolve) => {
    const timer = setTimeout(() => resolve("timeout"), 10000);
    const observer = new MutationObserver(() => {
      const iframe = document.querySelector("#artifact-preview iframe");
      if (iframe) {
        observer.disconnect();
        iframe.addEventListener("load", () => {
          clearTimeout(timer);
          resolve("loaded");
        });
        iframe.addEventListener("error", () => {
          clearTimeout(timer);
          resolve("error");
        });
      }
    });
    observer.observe(document.body, { childList: true, subtree: true });
  }));
  const cspErrors = [];
  const cspListener = (message) => {
    if (message.type() === "error" && /content security policy/i.test(message.text())) {
      cspErrors.push(message.text());
    }
  };
  page.on("console", cspListener);
  const titleBeforePreview = await page.title();
  await row.getByRole("button", { name: "Preview" }).click();
  try {
    await page.locator("#artifact-preview").waitFor({ timeout: 5000 });
  } catch (error) {
    throw new Error(`artifact preview did not render; body:\n${await page.locator("body").innerText()}\nlog:\n${Buffer.concat(logChunks).toString()}\n${error}`);
  }
  const frame = page.locator("#artifact-preview iframe");
  await frame.waitFor({ timeout: 5000 });
  if ((await frame.count()) !== 1) {
    throw new Error(`HTML artifact preview should use a sandboxed iframe; preview text: ${await page.locator("#artifact-preview").innerText()}`);
  }
  const sandbox = await frame.getAttribute("sandbox");
  if (sandbox !== "") {
    throw new Error(`artifact preview iframe should have an empty sandbox policy, got ${sandbox}`);
  }
  const frameSrc = await frame.getAttribute("src");
  if (!frameSrc || !frameSrc.startsWith("blob:")) {
    throw new Error(`artifact preview iframe should load a blob URL, got ${frameSrc}`);
  }
  if ((await frameLoaded) !== "loaded") {
    throw new Error(`artifact preview frame never fired load (${await frameLoaded}); CSP frame-src may be blocking the blob URL`);
  }
  await page.waitForTimeout(300);
  const title = await page.title();
  if (title !== titleBeforePreview) {
    throw new Error(`artifact preview script escaped sandbox and changed title to ${title}`);
  }

  const jsonRow = page.locator("#artifact-list .artifact").filter({ hasText: "result.json" });
  await jsonRow.getByRole("button", { name: "Preview" }).click();
  await page.locator("#artifact-preview .json-preview").filter({ hasText: '"safe":true' }).waitFor({ timeout: 5000 });

  const markdownRow = page.locator("#artifact-list .artifact").filter({ hasText: "README.md" });
  await markdownRow.getByRole("button", { name: "Preview" }).click();
  await page.locator("#artifact-preview .markdown-preview").filter({ hasText: "# Safe markdown" }).waitFor({ timeout: 5000 });

  const mismatchedRow = page.locator("#artifact-list .artifact").filter({ hasText: "mismatch.txt" });
  await mismatchedRow.getByRole("button", { name: "Preview" }).click();
  await page.locator("#artifact-preview .preview-error").filter({ hasText: "MIME" }).waitFor({ timeout: 5000 });
  page.off("console", cspListener);
  if (cspErrors.length > 0) {
    throw new Error(`CSP blocked preview content: ${cspErrors.join(" | ")}`);
  }
  if (mode.frontend === "assets") {
    // Production asset delivery must explicitly allow framed and media blob
    // URLs; without them HTML/PDF frames and audio/video previews stay blank.
    const response = await fetch(frontendOrigin);
    const csp = response.headers.get("content-security-policy") || "";
    for (const directive of ["frame-src blob:", "media-src blob:"]) {
      if (!csp.includes(directive)) {
        throw new Error(`production CSP must allow ${directive}, got: ${csp}`);
      }
    }
  }
}

async function assertFileInput(page) {
  await selectGenerator(page, /File Input/);
  const input = page.locator("input[type='file'][name='config_file']");
  await input.waitFor({ timeout: 5000 });
  await input.setInputFiles({
    name: "config.json",
    mimeType: "application/json",
    buffer: Buffer.from('{"enabled":true}\n'),
  });
  await page.getByRole("button", { name: /^Start generation$/ }).click();
  await page.locator("#run-state.succeeded").waitFor({ timeout: 15000 });
  const row = page.locator("#artifact-list .artifact").filter({ hasText: "summary.md" });
  await row.waitFor({ timeout: 5000 });
  await row.getByRole("button", { name: "Preview" }).click();
  await page
    .locator("#artifact-preview")
    .filter({ hasText: "files/config_file/config.json" })
    .waitFor({ timeout: 5000 });
}

async function assertApprovalApprove(page) {
  // Real-click approval E2E: Side Effect Confirm reaches
  // confirming against the real server, a real Approve click resumes the
  // run, and the terminal state plus the post-confirm artifact are asserted.
  await selectGenerator(page, /Side Effect Confirm/);
  await page.getByRole("button", { name: /^Start generation$/ }).click();
  await page.locator("#run-state.confirming").waitFor({ timeout: 15000 });
  await page.getByRole("button", { name: /^Approve and continue$/ }).click();
  await page.locator("#run-state.succeeded").waitFor({ timeout: 15000 });
  const row = page.locator("#artifact-list .artifact").filter({ hasText: "after.txt" });
  await row.waitFor({ timeout: 5000 });
  await page.getByRole("button", { name: /^Start again$/ }).click();
  await page.getByRole("button", { name: /^Start generation$/ }).waitFor({ timeout: 5000 });
}

async function assertApprovalDeny(page) {
  // Real-click denial E2E: a second confirming run is denied
  // with a real Deny click and must settle as failed, not resume.
  await selectGenerator(page, /Side Effect Confirm/);
  await page.getByRole("button", { name: /^Start generation$/ }).click();
  await page.locator("#run-state.confirming").waitFor({ timeout: 15000 });
  await page.getByRole("button", { name: /^Deny$/ }).click();
  await page.locator("#run-state.failed").waitFor({ timeout: 15000 });
  await page.getByRole("button", { name: /^Start again$/ }).click();
  await page.getByRole("button", { name: /^Start generation$/ }).waitFor({ timeout: 5000 });
}

async function selectGenerator(page, name) {
  // Scope to the generator list: open-run tabs (button.run-tab-open) also
  // expose the generator name, so an unscoped role query goes strict-mode
  // ambiguous once an earlier run left a tab behind.
  try {
    await page.locator(".generator-nav").getByRole("button", { name }).click();
  } catch (error) {
    const body = await page.locator("body").innerText().catch(() => "");
    throw new Error(`generator ${name} was not selectable; body:\n${body}\nlog:\n${Buffer.concat(logChunks).toString()}\n${error}`);
  }
  await page.getByRole("button", { name: /^Start generation$/ }).waitFor({ timeout: 5000 });
}

async function stopProcess(child) {
  if (!child?.pid || child.exitCode !== null || child.signalCode !== null) return;
  child.kill("SIGTERM");
  await new Promise((resolve) => {
    const timer = setTimeout(resolve, 2000);
    child.once("exit", () => {
      clearTimeout(timer);
      resolve();
    });
  });
  if (child.exitCode === null && child.signalCode === null) child.kill("SIGKILL");
}

async function mergeGenerators(target) {
  await mkdir(target, { recursive: true });
  for (const source of ["fixtures/generators", "generators"]) {
    for (const entry of await readdir(source)) {
      const destination = join(target, entry);
      await rm(destination, { recursive: true, force: true });
      await cp(join(process.cwd(), source, entry), destination, { recursive: true });
    }
  }
  const cancelable = join(target, "ui-cancelable");
  await mkdir(cancelable, { recursive: true });
  await writeFile(join(cancelable, "qcg.toml"), `
[generator]
id = "ui-cancelable"
name = "Cancelable UI"
version = "0.1.0"

[permissions]
side_effects = "allowed"
fs_read = []
fs_write = ["workspace"]
network = []
commands = [{ bin = "sh", args = ["-c", "sleep 30"], purpose = "UI cancellation test", isolation = "trusted_host" }]

[permissions.containers]
enabled = false

[[flow]]
id = "wait"
type = "command"
[flow.params]
command = ["sh", "-c", "sleep 30"]

[[flow]]
id = "must_not_run"
type = "write"
needs = ["wait"]
artifact = { label = "Unexpected", required = false }
[flow.params]
output_file = "must-not-exist.txt"
content = "unexpected"
`);
  return target;
}

try {
  await main();
} finally {
  if (browser) {
    await browser.close();
  }
  await rm(root, { recursive: true, force: true });
}

async function assertCrossOriginApi(page, apiBase) {
  const result = await page.evaluate(async base => {
    const list = await (await fetch(`${base}/api/runs`)).json();
    const run = (Array.isArray(list) ? list : list.items ?? list.runs)[0];
    if (!run) throw new Error("CORS test requires a completed run");
    const endpoint = `${base}/api/runs/${run.run_id}`;
    const snapshot = await fetch(endpoint);
    const etag = snapshot.headers.get("etag");
    if (!etag) throw new Error("ETag must be visible across origins");
    const value = await snapshot.json();
    const conditional = await fetch(endpoint, {headers:{"If-None-Match":etag}});
    const events = await fetch(`${endpoint}/events`, {headers:{"Last-Event-ID":String(value.seq)},signal:AbortSignal.timeout(5000)});
    await events.text(); // Terminal cursor closes after any unread audit records.
    const artifacts = (await (await fetch(`${endpoint}/artifacts`)).json()).artifacts;
    const artifact = artifacts?.[0];
    if (!artifact) throw new Error("CORS test requires an artifact");
    const download = await fetch(`${endpoint}/artifacts/${artifact.path.split('/').map(encodeURIComponent).join('/')}`, {headers:{Range:'bytes=0-3'}});
    const etagArtifact=download.headers.get('etag');
    const matched=await fetch(`${endpoint}/artifacts/${artifact.path.split('/').map(encodeURIComponent).join('/')}`, {headers:{Range:'bytes=0-3','If-Range':etagArtifact}});
    const unsatisfiable=await fetch(`${endpoint}/artifacts/${artifact.path.split('/').map(encodeURIComponent).join('/')}`, {headers:{Range:'bytes=999999999999-'}});
    if (matched.status!==206 || unsatisfiable.status!==416 || !unsatisfiable.headers.get('content-range')) throw new Error('If-Range/416 CORS failed');
    return {status:conditional.status, download:download.status, ranges:download.headers.get('accept-ranges'),range:download.headers.get('content-range'), disposition:download.headers.get('content-disposition')};
  }, apiBase);
  if (result.status !== 304 || result.download !== 206 || !result.range || !result.ranges || !result.disposition) throw new Error(`CORS response contract failed: ${JSON.stringify(result)}`);
}
