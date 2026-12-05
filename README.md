# qcg

qcg is a contract-driven harness for bounded, purpose-specialized generation.

## Core concepts

- **Generator:** A named, versioned package directory rooted at `qcg.toml`, with
  optional prompts, templates, resources, and assets.
- **Contract:** The generator's declarative `qcg.toml` manifest. It declares
  accepted inputs, flow steps, available resources, permissions and approval
  rules, budgets, and output collection; qcg validates and enforces these
  declarations.
- **Step:** A typed operation (flow node) in the contract's `[[flow]]`.
  Dependencies and conditions determine when it runs.
- **Resource:** A named content source declared by the contract, such as a
  package file or directory or a remote URL, that a run resolves for use by
  steps under the declared trust and visibility policy.
- **Run:** One execution of a selected generator with inputs. It has its own
  ID, workspace, and journal, which records its lifecycle and provenance.
- **Step output and artifact:** When a step declares an `output` alias, qcg
  exposes its value as `steps.<alias>.output` for later steps. An artifact is
  a file qcg collects from the run workspace under a step's
  `artifact` declaration or the `outputs.extras` list, then records with its path and
  SHA-256 in `outputs.json`. Artifacts can be source code, documents, media,
  archives, deployment inputs, or any other declared file.

See the [contract reference](docs/contract-reference.md) for manifest details,
the [DAG flow guide](docs/dag-flow-guide.md) for step execution, and the
[run-event reference](docs/run-event-reference.md) for durable run records.

LLM, web-search, and generic MCP connection profiles are configured in the
unified `providers.toml` registry. MCP tools are declared by a generator and
resolved at run time from the selected profile. The `exa-public` and
`parallel-public` Streamable HTTP profiles ship as configuration in
`providers.toml` and provide anonymous public search and fetch without setup;
their embedded defaults remain available even without a registry file. They
can be tuned or disabled through `[public_mcp_server.<id>]`; the demo offers
both together as its recommended research choice. The `tinyfish`
profile remains an OAuth alternative, and
`tinyfish-api` is a separate API-key-based REST profile. See the
[provider guide](docs/llm-provider-guide.md) and
[contract reference](docs/contract-reference.md).

Web search is never enabled implicitly. A contract may declare `web.search`
for a registry-defined REST mapping, `mcp` for a provider's MCP search tool,
or `provider_web_search` on an LLM call for provider-hosted search when the
selected model's registry row advertises the capability (currently supported
on Responses and Anthropic Messages). The contract's network or command
permissions govern REST and MCP calls; provider-hosted search runs at the
provider, so those generator permissions do not govern its egress.

## Quick start

### From a release bundle (no build required)

If a tagged release matching your platform is available on the
[official Releases page](https://github.com/t-koba/qcg/releases), start there:
each archive already contains the built SPA, so no Rust or frontend toolchain
is needed. Download the archive for your OS and architecture
(`qcg-<os>-<arch>.tar.gz`, or `qcg-<os>-<arch>.zip` on Windows) together with
its matching `SHA256SUMS-<os>-<arch>` file, and check the archive against the
published hash from the directory holding both:

```bash
sha256sum -c SHA256SUMS-linux-x86_64
```

On macOS use `shasum -a 256 -c`; on Windows compare
`Get-FileHash -Algorithm SHA256 <archive>` with the value in the checksum file.
The checksum confirms the downloaded bytes match the published hash: it checks
the file is intact, not who published it. Before extracting, use the GitHub
CLI (`gh`) with online access to verify the archive's signed provenance from
qcg's release workflow. Replace the example filename with your archive:

```bash
gh attestation verify qcg-linux-x86_64.tar.gz --repo t-koba/qcg --signer-workflow t-koba/qcg/.github/workflows/release.yml
```

Provenance identifies the workflow that attested to those bytes; it does not
show that the code is safe or that the build is reproducible. Releases are
published only from tags, so a green result on a development branch does not
prove a matching release exists.

Extract the archive and keep its layout: the executable is `bin/qcg`
(`bin\qcg.exe` on Windows), with the bundled demo and documents in the sibling
`share/qcg` directory. The executable discovers that demo relative to itself,
so keep `bin` and `share` together. From the extracted directory, start the
unauthenticated loopback server:

```bash
./bin/qcg serve --bind 127.0.0.1 --port 8080
```

On Windows, from PowerShell:

```powershell
.\bin\qcg.exe serve --bind 127.0.0.1 --port 8080
```

With no `--runs-dir` override, runs are kept in the relative `.data/runs`
directory under the writable extracted directory. Then open the demo:

```text
http://127.0.0.1:8080/api/generators/generator/assets/ui/index.html
```

The `generator` demo is served through its normal `[assets]` contract. This
startup path is exercised by `scripts/check-dist-bundle.sh`, which runs the
bundled executable outside the source tree and fetches the URL above.

### From a source checkout (fallback / development)

When no matching bundle is available, or when developing qcg, build the
generated SPA assets first:

```bash
# --ignore-scripts: dependency install scripts never execute (install-time
# execution is a supply-chain exfiltration vector; neither locked script is
# needed — the esbuild binary ships via optionalDependencies).
npm --prefix frontend/generator ci --ignore-scripts
npm --prefix frontend/generator run generate:api
npm --prefix frontend/generator run generate:wasm
npm --prefix frontend/generator run build
```

Then start the unauthenticated loopback server (the default execution limit is
eight active API runs):

```bash
cargo run -p cli -- serve --bind 127.0.0.1 --port 8080 \
  --runs-dir /tmp/runs \
  --max-active-runs 8
```

Open the same demo URL shown above after the server starts.

For frontend development, run the source SPA through Vite's API proxy:

```bash
npm --prefix frontend/generator ci --ignore-scripts
npm --prefix frontend/generator run generate:api
npm --prefix frontend/generator run generate:wasm
API_TARGET=http://127.0.0.1:8080 \
  npm --prefix frontend/generator run dev -- --host 127.0.0.1 --port 5173
```

Every selected bind address is used as requested. Authentication is optional;
set `--api-token` or `API_TOKEN` when instance-level bearer protection is
wanted. The token protects the whole instance and does not create per-user run
ownership. In production,
place qpx in front for TLS and identity enforcement,
with tokens issued by qid; qpx or a separate service boundary must enforce any
per-user or per-tenant separation. qcg has no build-time or runtime dependency on
either sister product.

OAuth-backed MCP profiles are authorized from the bundled SPA's Connections
panel while qcg is listening on loopback. The callback stores OAuth
credentials in the operating-system keyring; qcg does not put access or refresh
tokens in `providers.toml`, generator packages, prompts, journals, or
artifacts. Each run opens its own bounded MCP connection while the process-level
credential manager may share and refresh the profile token safely. Each MCP
profile selects `initialize` or `discover`; known public profiles are pinned to
their verified lifecycle. The client maps MCP task
and input-required flows onto cancellation-safe, durable run execution.

Each API run receives a UUID-based ID and its own workspace and journal below
`--runs-dir`. The default run store exclusively owns that directory;
`--run-store shared-filesystem` enables multiple services using run-level
execution leases and periodic abandoned-run recovery on storage with reliable
advisory locks. `--max-active-runs` (also `MAX_ACTIVE_RUNS`)
defaults to 8. Additional accepted runs enter a durable priority queue,
ordered by priority with FIFO ties among equal priorities, instead of failing
under temporary saturation (see the [HTTP server guide](docs/http-server-guide.md)
and [operations guide](docs/operations.md) for priority ordering and
preemption). A run waiting for human input or confirmation releases its
execution slot until it resumes. Queued and active runs resume from
their verified journal after a service restart.

`fixtures/generators/` contains test-only fixtures and is never bundled.
Installed generator packages under `--generators-dir` appear alongside the
bundled demo, with installed IDs taking precedence.

## Documentation

- [Project charter](PROJECT.md)
- [Contract reference](docs/contract-reference.md)
- [Built-in generator](docs/built-in-generators.md)
- [DAG flow guide](docs/dag-flow-guide.md)
- [Generator assets and custom UI guide](docs/dynamic-ui-guide.md)
- [HTTP server and proxy guide](docs/http-server-guide.md)
- [Security model](docs/security.md)
- [External process guide](docs/external-process-guide.md)
- [Tool backend guide](docs/tool-backend-guide.md)
- [LLM provider guide](docs/llm-provider-guide.md)
- [Agent and MCP verification matrix](docs/agent-mcp-verification.md)
- [Operations guide](docs/operations.md)
- [CLI reference](docs/cli-reference.md)
