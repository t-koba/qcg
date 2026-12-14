# Built-in Generator

qcg ships one generator named `generator`. It is both the standard browser
demo and a general generator-authoring application. Its SPA is an ordinary
`[assets]` directory and uses the same HTTP API available to any custom client.

The authoring flow collects the new generator's identity, complete package
manifest, typed source files, and operator authority. Permissions and secrets
are assembled deterministically from the explicit authority answer; the LLM
proposal schema rejects `permissions` and `secrets` inside its manifest while
requiring the core generator metadata fields. Credential variables from loaded LLM, search, or MCP provider
registry rows are reserved and cannot be reused as generator secrets.

The design stage has two modes:

- `manual` accepts a complete `package` in `ask_manual_form` and performs no
  LLM call.
- `llm` asks the configured model for a proposal, then validates the generated
  contract as the source of truth.

The LLM design vocabulary includes `ask_user`, dynamic `fields_from` forms,
explicit `needs`, conditional `when` branches, parallel groups, bounded nested
`foreach`, and checkpointed `llm.agent` tools. The design and research nodes
stream output, carry explicit context limits, and run under step, token, and
elapsed-time budgets with strict failure and journal policies. The trusted
authoring reference also teaches resource context, multimodal media, explicit
model fallbacks, isolation, validation gates, and artifact declarations.

Before LLM design, the demo offers `Exa + Parallel public MCP` as its first and
recommended research choice, followed by either provider alone or no external
research. The `exa-public` and `parallel-public` profiles are shipped registry
configuration; their embedded defaults need no registry file or API key and
expose only exact read-only search/fetch bindings with per-tool and agent-wide
call limits. A registry can tune or disable them under `[public_mcp_server.<id>]`.
Their network permissions are pinned to `mcp.exa.ai` and `mcp.parallel.ai`.
On `mcp.parallel.ai`, the first `web_search` omits `session_id`; any
`web_fetch` continuation must use the provider-issued `session_id` from the
successful search result. Search results remain untrusted model context. The
`tinyfish` OAuth profile and credentialed REST `[[search_provider]]` profiles
remain explicit alternatives rather than the no-setup default.

Local fixtures verify the generator bindings without contacting the providers.
To check the live contracts from the repository root, explicitly opt in:

```sh
# POSIX shell
QCG_LIVE_MCP_SMOKE=1 cargo test -p mcp --test live_public -- --ignored --nocapture

# PowerShell
$env:QCG_LIVE_MCP_SMOKE = "1"; cargo test -p mcp --test live_public -- --ignored --nocapture
```

The ignored check needs network access but no provider credentials. It uses the
shipped profiles for one search and one fetch of `https://example.com/` per
provider (60 seconds per provider, 256 KiB per response, two discovery pages).
Network errors, provider call failures, and contract mismatches fail the check.

Generated contracts fix MCP `server` and `tool` names; transport, runtime
schema, authentication, and credentials remain in the external provider
registry. The authoring model inserts HITL only where human judgment changes
the workflow and routes the downstream DAG from that answer. A side-effecting
MCP binding pauses at the ordinary confirmation boundary according to
`[permissions].side_effects`. The completed package is loaded by
`check.contract`, so an invalid or unsupported interactive graph is rejected
before delivery.

When the requested workflow does not need current external information, select
`none`; no research MCP session is opened. Likewise, a generated contract that
does not need current external information should contain no search or MCP tool
and no corresponding network permission.

The LLM mode requires a `package` design carrying a complete manifest body and
a path-to-typed-source map. Each source is `{encoding = "utf8"|"base64",
content = "..."}` with an optional canonical octal `unix_mode` from `0600`
through `0777`; base64 sources are decoded and their staging files removed.
Map keys make paths unique by construction; the package schema also rejects
unsafe paths and reserves the root `qcg.toml` for the deterministically
assembled manifest. Manual mode uses the same package form. This is a general
reproduction mechanism. Self-reproduction is only one test-supplied intent
used to verify it, not product behavior embedded in the generator.

Run the authoring flow directly:

```bash
qcg run generators/generator \
  --answer 'ask_purpose:ask_user:d334a65de4f45a9aa0ef33a23d19020d6f579dfd647c1180018c5cc9225e4527={"description":"Makes a small file"}' \
  --answer ask_design_mode:ask_user:c56e2588ba87dccdb2a232dbd3a3536e6bdca3fba6bbf2ee3a8ad5c5767de5cc=manual \
  --answer 'ask_manual_form:ask_user:cfb35af7507ce1c535b14dc0a5b605073cf27e420192ef2b6c4d074c510e3eb6={"package":{"manifest":{"generator":{"id":"my-generator","name":"My Generator","version":"0.1.0","description":"Makes a small file","authors":[]},"inputs":{"stages":[{"id":"main","fields":[{"id":"request","type":"natural_language","required":true}]}]},"flow":[{"id":"emit","type":"render","artifact":{"label":"Generated README","preview":"text","required":true},"params":{"template":"templates/readme.j2","output_file":"README.md"}}]},"sources":{"templates/readme.j2":{"encoding":"utf8","content":"# My Generator\\n{{ inputs.request }}"}}}}' \
  --answer 'ask_authority:ask_user:85bcc546274c9fde9ed86f57701f8d9afac56baf0c630e430a5fc85ec1258da6={"permissions":{"fs_read":[],"fs_write":["workspace"],"network":[],"commands":[],"containers":{"enabled":false,"images":[],"on_missing":"error"},"side_effects":"none","side_effects_scope":"invocation"},"secrets":{}}' \
  --output out \
  --yes
```

After building the frontend, the same application is available at
`/api/generators/generator/assets/ui/index.html` from `qcg serve`.

## Re-entering a previous package

A previously built package is re-entered as an ordinary `type = "file"`
input; there is no separate package-upload API. A `.pkg` ZIP, a
`blueprint-package.json`, or any other file travels through the standard
`FileValue` input, is materialized under the run workspace, and is expanded
or interpreted by the generator's own steps (for example a declared `command`
that unpacks the archive, plus `check.schema` / `check.contract` gates).
Additional information for re-editing arrives as further inputs or answers in
the same run. `fixtures/generators/package-reinput` demonstrates the pattern:

```bash
qcg package fixtures/generators/file-input -o /tmp/file-input.pkg
qcg run fixtures/generators/package-reinput \
  --input-file package_file=/tmp/file-input.pkg \
  --input extra_note="second edit" \
  --output /tmp/reinput-out \
  --yes
```

The Web UI follows the same path: attach the previous package to a `file`
field and fill in the extra fields. Size bounds are explicit-only: set
`[runtime] file_input_limit_bytes` in `qcg.toml` when a bound is wanted,
otherwise file inputs are unbounded.

Run the real-provider two-generation equivalence check with:

```bash
bash scripts/self-hosting-check.sh
```

The script requires `OPENROUTER_API_KEY` to be set in the environment; it
does not read credentials from other applications or print the key.
