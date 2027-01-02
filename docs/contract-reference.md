# Contract Reference

Every generator is rooted at a `qcg.toml` manifest. The parser rejects unknown
fields, so this file is the authoritative surface developers can rely on.

## Package Layout

```text
my-generator/
  qcg.toml
  prompts/
  templates/
  schemas/
  resources/
  assets/
```

Only `qcg.toml` is required. Other directories are conventional paths used by
steps and resources.

## `[generator]`

Required:

- `id`: safe generator id.
- `name`: display name.
- `version`: generator version.

Optional:

- `description`
- `authors`

## `[dependencies]`

Optional map of generator id to semver requirement, resolved at install time
from configured registries:

```toml
[dependencies]
report-charts = "^1.2"
```

Dependencies install as independent generators alongside the dependent; no
code or state is shared at runtime. Self-dependencies and invalid
requirements are rejected at validation.

## `[llm]`

The whole section is optional. If omitted, LLM steps are invalid and non-LLM
generators continue to work. It defines generator-wide defaults and resource
ceilings. Invocation policy belongs in each LLM node's `params.request`; an
agent-as-tool may add a final `request` layer. The deterministic order is
`[llm]` then node `request` then specialist `request`.

Fields:

- `model`: a single `{ provider, model }` entry declaring the default route.
  An LLM node can override it with `params.model` and declare an ordered
  `params.fallback_models` list. The provider registry transport policy must
  select `next_route` before a failed route advances through that list; qcg
  records `llm_route_failed` with the decision evidence and revalidates the
  unchanged request on the fallback model. When omitted, the `[default]`
  model declared in `providers.toml` is used; a run fails when neither is
  present. Provider IDs come from the `providers.toml` registry documented in
  `docs/llm-provider-guide.md`.
- `input_cost_per_million_usd` / `output_cost_per_million_usd` on `model`:
  required in every resolved base/tier row (after base inheritance, see
  `policy::CostRates::resolve`) when `budget.max_cost_usd` is set (capped
  admission, even without `require_pricing`); uncapped optional pricing
  dispatches without them. Each resolved row needs ordinary input and output
  (`Some`; explicit `0.0` counts) or admission refuses pre-dispatch; a dearer
  tier maximum cannot fill an unpriced resolved row. Remedy for a capped
  refusal is to supply the missing base pricing and use tiers only for
  overrides: a tier overriding only input is fine when the base prices output
  (no stale copied rates needed).
- `models`: additional priced model entries available to node-level routing.
- `temperature`: optional sampling temperature from `0` through `2`. Omit it
  when `reasoning_effort` is set.
- `top_p`: optional nucleus sampling value from `0` through `1`. It is mutually
  exclusive with `temperature` and `reasoning_effort`.
- `max_tokens`: required positive output limit. The Responses API protocol
  additionally requires at least 16 for `max_output_tokens`; qcg rejects smaller
  values before dispatch ([Responses API reference](https://developers.openai.com/api/reference/resources/responses/methods/create)).
  For reasoning models this includes both hidden reasoning tokens and visible
  output tokens; qcg maps it to the output-limit field required by the selected
  API. On Anthropic Messages the limit applies per model call; server tools can
  trigger multiple calls within one request, so `usage.output_tokens` can exceed
  `max_tokens`. qcg accounts reported usage but cannot cap provider-internal
  calls already dispatched.
- `cache_read_input_cost_per_million_usd` /
  `cache_creation_input_cost_per_million_usd` on `model`: optional USD/1M
  rates for cache reads and cache creation. Missing base cache rates use the
  base pricing row's ordinary input rate; explicit zero is valid. Explicit
  contract rates override catalog prices field by field; unspecified fields may
  use the catalog's matching model price. `require_pricing` requires ordinary
  input/output prices and resolved cache prices for any nonzero cache usage;
  an Extended TTL derives the creation price from the selected context tier's
  ordinary input rate times the configured `prompt_cache_ttl_write_multiplier`
  (a `retention_24h` row is a retention policy and keeps the
  selected row's resolved cache-write rate),
  so that derived price satisfies the requirement. Before dispatch, even without a cost
  cap or known cache usage, required pricing checks resolved cache reads and
  creation in every reachable base/tier row. A requested provider-hosted search
  with an unknown billable count or positive units without a rate fails after
  journaling known tokens, priced cost, and available search events/citations
  with a null search charge. `cost_microusd` then covers only priced components.
  The run budget persists/replays an unresolved-search-cost marker; required
  pricing refuses subsequent provider requests, even without a cost cap.
  An unrepresentable failed charge journals `llm_cost_unresolved` and sets
  `unresolved_llm_cost`, which refuses further LLM spend even after replay.
  The search-cost marker above refuses spend only when `require_pricing` is set.
  No request and known zero usage are distinct and do not set that marker. A configured
  Extended TTL may derive creation pricing instead, but then ordinary input pricing must exist
  in every row. With optional pricing, a missing cache price settles at its resolved rate
  (`policy::CostRates::resolve` falls back to the base row's ordinary input
  rate), not zero: for example, 100 cache-read tokens with ordinary input at 1
  microUSD/token and no cache-read rate settle as a 100 microUSD input charge.
  Zero applies only when the resolved rate itself is absent (no cache rate and
  no ordinary input rate). A cost cap (`budget.max_cost_usd`) requires ordinary
  input/output in every selectable resolved base/tier row (after base
  inheritance) but does not require cache rates; the resolved-cache
  completeness check in every reachable base/tier row stays
  `require_pricing`-only. Budgets are estimates, not invoices.
  No provider-specific discounts or separate TTL rate schedules are inferred; extended writes use the configured input-rate multiplier.
  See [usage and cost accounting](run-event-reference.md).
- `cost_tiers` on `model`: optional context tiers. Each tier names
  `threshold_tokens` (the prompt input from which the tier applies) and the
  rates that price a request at that tier:
  `input_cost_per_million_usd`,
  `cache_read_input_cost_per_million_usd`,
  `cache_creation_input_cost_per_million_usd`, and
  `output_cost_per_million_usd`. The tier whose threshold the request's whole
  prompt input reaches prices the whole request; the thresholds must strictly
  increase and every rate must be finite and non-negative. A tier rate that is
  omitted inherits the base row's rate for that category. A cache rate the tier
  does not name therefore inherits the base row's cache rate, never the tier's
  own ordinary input rate: an ordinary input price is not a cache price. An
  extended-TTL write is the one exception: it prices from the selected tier's
  own ordinary input rate (see the cache-rate bullet under `model`). A
  contract that declares tiers owns the whole schedule; otherwise the catalog's
  tiers apply, and a rate the contract pinned prices every tier.
- `max_context_bytes`
- `max_context_tokens`
- `max_media_bytes`: required aggregate byte limit when an LLM node declares
  image, audio, file, or video `params.media` input. Media paths remain confined to
  the run workspace and are encoded only after this bound is checked. Video
  inputs require a `video/` MIME type, request the `file_input` capability,
  and travel as file parts.
- `cache`: prompt-cache policy. Unset and `off` send no cache instructions;
  `auto` attaches the selected provider's declared cache mechanism
  (`prompt_cache_field`). A provider that does not advertise
  `capabilities.prompt_cache` refuses an `auto` request explicitly instead of
  dropping the policy. Cache reads are reported as `cached_input`, cache
  creation as `cache_creation_input`; both are disjoint subsets of total `input`.
  `off` only omits qcg cache instructions; it does not disable provider-side
  caching (see `cache_write_policy`).
- `cache_write_policy`: `allow` (default) leaves provider caching alone;
  `forbid` requires the selected route to disable cache reads/writes, not just
  omit qcg markers. A route must explicitly declare a documented mechanism
  such as `prompt_cache_explicit_mode = true`, which emits
  `prompt_cache_options: {"mode": "explicit"}` without qcg breakpoints.
  Anthropic Messages rejects `forbid`: automatic caching during thinking/tool
  continuations and server-tool results may create writes without markers.
  Unsupported requirements fail before dispatch on every route/fallback;
  `llm.decide` and `system_one` reject non-default cache policies too.
- `cache_retention`: optional retention tier; only `extended` is defined and
  absent means the provider default lifetime. Valid only with `cache = "auto"`
  and `cache_write_policy = "allow"`, and only when the selected model/row
  explicitly declares the tier mechanism in `prompt_cache_retention`
  (model-aware: a `[[provider.models]]` entry may declare or override the row
  value for that model; a row-level value is an operator claim that every model
  on the row honors it). The single `extended` tier maps to exactly one
  declared mechanism: older OpenAI/Azure models `prompt_cache_retention: "24h"`;
  OpenAI GPT-5.6+ Responses `prompt_cache_options: {"ttl": "12h"}` (Responses
  only); Anthropic Messages `cache_control: {"ttl": "1h"}` added to every cache
  marker the row emits (system and top-level automatic markers). Azure newer
  models support only `prompt_cache_options.ttl: "30m"`, which is not an
  extended-retention choice, so no `extended` mechanism is declared for them.
  These provider cache-lifetime/retention controls do not state a data-retention
  policy or guarantee deletion at any time. Usage normalization is unchanged.
  With `extended` on a TTL mechanism, qcg prices aggregate
  `cache_creation_input` at the selected context tier's ordinary input rate
  times the configured `prompt_cache_ttl_write_multiplier` (model entry
  overrides the row; absent means no TTL-derived price); `retention_24h`
  keeps the selected row's resolved cache-write rate. The meter does not use
  provider-specific TTL subcounters, which may be absent from streaming usage.
  Anthropic may also create default 5m writes during tool/thinking
  continuations alongside requested 1h markers, so the extended write-cost
  estimate can differ from provider charges. A max-cost budget reserves with
  the configured multiplier at the dearest context-tier input rate and refuses
  dispatch if the ordinary input rate needed for a possible tier is missing;
  an `extended` TTL without a multiplier is refused before dispatch when
  required pricing is enabled, and with optional pricing the settlement keeps
  the resolved cache-write rate while marking any billed creation share
  estimated.
- `context_overflow`: `error` by default, or explicitly `truncate_head` /
  `truncate_tail`. Truncation is UTF-8 safe, visibly marked, deterministic,
  and recorded as `context_compacted`; no silent compaction occurs.
- `fill_system_guardrail`: optional replacement for the system instruction
  prepended to `llm.generate`, `llm.fill`, `llm.choose`, and `llm.repair`
  requests. `agent_system_guardrail` does the same for `llm.agent` requests,
  including specialists. Omitting either field keeps the shipped `[llm]`
  default byte-for-byte. Like `retry_prompt`, each is
  bounded to 64 KiB in the manifest (`MAX_MODEL_INSTRUCTION_BYTES`); this is a
  format/resource bound on a manifest string, not a policy limit on model
  behavior, and the shipped defaults are far inside it. Empty or
  whitespace-only replacements are refused so a contract cannot silently
  delete the shipped instructions. Unknown `[llm]` keys are rejected. These
  fields choose instruction text only: the wording is shipped configuration
  text, not enforcement. Tool results and MCP output remain untrusted data in
  tool-role messages, and no instruction text is ever taken from model output.
- `system`: generator-specific system text appended after the `[llm]`
  fill/agent system instruction above (the contract replacement, or its
  shipped default). Node and specialist `request.system` values are appended
  in layer order; all are rendered against the node context. The mechanism
  guarantee does not depend on that wording: tool results and MCP output stay
  untrusted data in tool-role messages, and qcg never takes instruction text
  from model output.
- `retry_prompt`: minijinja text rendered per retry after `llm.fill` and
  `llm.choose` schema validation failures, in place of qcg's shipped default.
  Available variables are `error` (the validation-failure message text) and
  `attempt` (the zero-based attempt index, `0` for the first attempt). A
  node's `request.retry_prompt` value overrides it for that invocation; these
  steps have no specialist layer, and `llm.agent` final-response retries use
  a fixed message instead of this template. Transport, stream, and provider
  failures never render it.
- `seed`: optional best-effort deterministic seed passed only to providers
  that advertise it. It cannot be combined with `reasoning_effort`.
- `reasoning_effort`: optional `none`, `minimal`, `low`, `medium`, `high`,
  `xhigh`, or `max`. Supported values are model-specific and must also appear
  in the selected registry row. Omission means that qcg sends no effort value;
  it is distinct from the explicit value `none`. Node-level, specialist-level,
  and generator-wide values may be minijinja templates resolved from durable run
  variables immediately before each request; the resolved value is validated
  against the selected model's advertised list and follows the same
  incompatibility rules.
  A template that renders empty (for example when an optional `ask_user`
  effort selection was skipped) leaves that layer unset instead of sending an
  invalid value.
- `structured_output`: `auto` by default. `auto` uses strict native JSON Schema
  only when the Schema is compatible, otherwise uses the provider's compatible
  native mode, and falls back to prompt transport when the provider lacks
  native support for the Schema. In particular, `minLength` and `maxLength`
  require the provider or model capability `json_schema_string_length` for
  native transport. `native_strict`, `native_compatible`, and `prompt`
  are explicit overrides. Every mode is followed by qcg's own Schema
  validation, so provider transport never becomes the correctness boundary.
  An explicit `native_strict` contract is rejected locally when any object
  Schema is open or has optional properties; it is never sent as a knowingly
  incompatible strict request.
- `stop_sequences`: at most eight non-empty strings of at most 1024 bytes.
- `tool_choice`: `none`, `auto`, `required`, or `{ tool = "declared_name" }`.
  It is valid only for tool-enabled invocations.
- `parallel_tool_calls`: optional explicit permission for the provider to emit
  parallel tool calls. qcg still serializes side-effecting and interactive
  tools at execution time.
- `verbosity`: optional `low`, `medium`, or `high` response-detail policy for a
  provider that advertises the mechanism.
- `requires`: provider capabilities required by all LLM nodes. Known
  capabilities are `tool_use`, `json_schema`,
  `structured_output_with_tools`, `seed`, `reasoning_effort`, `image_input`,
  `audio_input`, `file_input`, `streaming`, `temperature`, `top_p`,
  `stop_sequences`, `tool_choice`, `parallel_tool_calls`, and `verbosity`.
  Configured controls automatically require their corresponding capability.

Every LLM node accepts `params.request` with `clear`, `system`, `temperature`, `top_p`,
`max_tokens`, `stop_sequences`, `seed`, `reasoning_effort`,
`structured_output`, `tool_choice`, `parallel_tool_calls`, `verbosity`,
`stream`, `requires`, `max_context_bytes`, `max_context_tokens`,
`max_media_bytes`, `context_overflow`, and `retry_prompt`. Node and specialist
limits may tighten, but never raise, generator-wide ceilings. An explicit
`stop_sequences = []` clears the inherited list. Sampling and reasoning
controls clear incompatible inherited controls rather than sending an invalid
combination. `clear` is a typed list containing any of `temperature`, `top_p`,
`stop_sequences`, `seed`, `reasoning_effort`, `tool_choice`,
`parallel_tool_calls`, or `verbosity`; it explicitly omits inherited optional
controls before applying the current layer. Safety ceilings, system policy,
and required capabilities cannot be cleared. Agent tools additionally own `model`, `fallback_models`, and the
same `request` object; an explicitly empty specialist `fallback_models` list
disables fallback instead of inheriting the parent node's routes.

Provider credentials and endpoint overrides are declared per row in
`providers.toml`; see `docs/llm-provider-guide.md`.

## `[[inputs.stages]]`

Stage fields:

- `id`
- `when`: optional boolean expression.
- `fields`: nested field array.

Input field fields:

- `id`
- `label`: optional default display label. Clients fall back to a humanized
  `id` when it is absent.
- `label_i18n`: optional locale-to-label map. Clients match the display locale
  exactly, then by its primary language, and finally use `label`.
- `description` / `description_i18n`: explanatory text displayed next to the
  control.
- `placeholder` / `placeholder_i18n`: localized input hint.
- `type`: `string`, `text`, `number`, `boolean`, `select`, `multiselect`,
  `list`, `file`, `json`, or `natural_language`. A `json` field holds any
  JSON value (object, array, scalar); the Web UI submits it as a
  pretty-printed JSON textarea and the engine validates that the value is
  well-formed JSON. Namespaced lowercase custom kinds are also preserved;
  their value shape is defined by `schema` instead of an implicit string
  fallback.
- `required`
- `default`
- `pattern`
- `options`
- `option_labels_i18n`: optional locale-to-option-label map. Its innermost keys
  are values from `options`; localized labels never change submitted values.
- `min_items`
- `item_type`
- `schema`: arbitrary JSON Schema applied after the canonical field-type
  conversion. This is the authoritative extension surface for constraints not
  represented by the convenience fields above. Under qcg's default JSON Schema
  configuration, `format` is an annotation only and is not asserted by the
  server or bundled form; use assertion keywords such as `pattern` when the
  contract must enforce a value. The bundled form does not execute schema
  regular expressions, so checks it cannot resolve remain advisory; the server
  performs final validation before using submitted values.
- `ui`: renderer-neutral metadata. The bundled Web UI understands `widget`,
  `input_type`, and `rows`; `input_type` selects a browser control and does not
  change server validation. Other clients may define additional keys without
  changing the execution contract.

Only active stages are resolved. A stage is active when `when` is absent or
evaluates true. Stages are evaluated in declaration order: each `when` sees
the current input values and defaults filled for earlier active stages. Only an
active stage fills missing field defaults; an inactive stage contributes no
fields or defaults during that resolution. The resulting input bag is also used
when the active fields are validated.

## `[resources.<name>]`

Fields:

- `type`: `file`, `dir`, `url`, `skill`, `skill_library`, `openapi`, `exec`, or `run_ref`
- `path`: local package-relative path
- `url`: remote URL, fetched through the network allowlist
- `trust`: `trusted` or `untrusted`
- `llm_visible`: required before an LLM context can include the resource
- `pin_sha256`: optional SHA-256 pin for `file`, `dir`, `url`, `skill`,
  `skill_library`, `openapi`, and `exec` resources. Directory resources
  (`dir`, `skill`, `skill_library`) hash all files by relative path and
  content, not just a selected file such as `SKILL.md`. For `run_ref`, use
  `params.require_sha256` to pin the selected artifact.
- `cache_ttl_seconds`: optional remote snapshot TTL
- `params`: optional explicit bounds for the selected built-in resource type.
  `file`, `url`, and `openapi` resources accept a positive
  `max_bytes` limit; built-in `dir`, `skill`, and `skill_library` resources
  accept positive `max_files`, `max_bytes`, `max_depth`, `max_entries`, and
  `max_selected_bytes`. Unset means no mechanistic limit. Reads stop
  at an explicit bound; limit violations and directory walk failures are
  explicit errors.

A `skill` resource is an Agent Skills directory containing `SKILL.md`. The
frontmatter follows the agentskills.io specification: required `name` and
`description`, optional `license`, `compatibility`, `metadata` (a string map),
and `allowed-tools`. `allowed-tools` is informational and never grants
permissions. Conformant YAML is parsed for plain, quoted, folded (`>`), and
literal (`|`) scalars; missing `name` or `description`, unparseable
frontmatter, and a missing `SKILL.md` fail explicitly for a `skill` resource.
Unknown top-level keys (ecosystem extensions) are ignored with a warning
diagnostic so skills authored
for other harnesses load without forking; a misspelled required field still
fails through the missing `name`/`description` check. Soft violations such as
a name that differs from the directory name are recorded as diagnostics in the
resource snapshot and logged instead of failing the run.

Skill reuse recipe (policy): a skill never carries permissions. Copy the
skill's required `permissions` (`commands`, `network`, `containers`), the
`resources.skill` or `resources.skill_library` declaration, and the agent
`skill` tool entry into each consuming generator, then review them as
deployment policy. `qcg skill validate` checks the `SKILL.md` shape only;
permission wiring stays explicit in `qcg.toml`.

A `skill_library` resource scans its `path` for direct subdirectories
containing `SKILL.md` and exposes each one as a skill. It is the opt-in way to
vendor a skill collection into a package: the declaration names the library
root, and the skills inside are discovered automatically. Non-directory
entries, `.git`, `node_modules`, and directories without `SKILL.md` are
ignored. A member whose `SKILL.md` has malformed content (unparseable
frontmatter or a missing/invalid `name` or `description`) is isolated: contract
validation accepts the remaining library, the snapshot logs a diagnostic
prefixed with the member directory, the catalog lists the member with
`skipped: true` and its diagnostic, and selecting it fails with the malformed
reason. Structural and safety defects are still hard errors: I/O and non-UTF-8
reads, oversized files, symlinks, unsupported entries, unsafe paths, and entry
count or `pin_sha256` violations fail the whole library. An explicit `skill`
resource still rejects the same malformed `SKILL.md`; `qcg skill validate --library`
remains a strict authoring check. Every directory and file in the library
subtree counts toward the
deployment ceiling `[operational_limits].max_skill_library_entries` (4096 by
default); contract validation and the execution-time directory walk use the
same recursive count, so a library that validates is not rejected later for
this reason. A resource `params.max_entries` can only tighten that scan
further.

An `exec` resource is the stock declarative extension boundary for an external
data source. It forbids `path` and `url`, requires
`params.command = ["program", "arg", ...]`, and accepts an optional positive
`params.max_bytes`. It overrides the runtime default and, when an explicit
`runtime.command_output_limit_bytes` is set, must not exceed it. Otherwise
the runtime limit applies, defaulting to 16 MiB combined stdout and stderr.
The complete command shape must also be present in `permissions.commands`.
qcg runs it through the ordinary isolated command gateway before the flow
starts, bounds the combined output, snapshots stdout under run metadata,
checks `pin_sha256` when declared, and then exposes the immutable UTF-8 snapshot
through ordinary resource context. Non-zero exit, non-UTF-8 output, permission
denial, and limit violations fail explicitly.

LLM context selectors:

- `resources.name`
- `resources.openapi#paths`
- `resources.openapi#operations`
- `resources.openapi#operations(tag=tag-name)`
- `resources.skill#meta`
- `resources.skill#instructions`
- `resources.skill#tree` / `resources.skill#files`: sorted file
  metadata and content hashes for the skill directory.
- `resources.skill#files/path`: one UTF-8 file from a `skill` resource,
  for example `references/guide.md`.
- `resources.library#catalog`: the `{name, description}` catalog for a
  `skill_library`.
- `resources.library#meta/skill` / `#instructions/skill` / `#tree/skill`:
  per-skill metadata, instructions, and file listing. Structured references
  use `{ resource = "library", select = "instructions", path = "skill" }`.
- `resources.library#files/skill/references/path`: one UTF-8 file from a
  library skill.
- `resources.directory#tree` / `resources.directory#files`: sorted file
  metadata and content hashes for a `dir` resource.
- `resources.directory#files/path`: one UTF-8 file from a `dir` resource.
  Parent traversal, absolute paths, and symlink escapes are rejected.

## `[permissions]`

Workspace reads and writes, network access, commands, containers, and side
effects are denied unless explicitly declared.

- `fs_read`: include `workspace` to allow steps to read generated workspace
  files. Paths are normalized and symlink escapes are rejected.
- `fs_write`: include `workspace` to allow workspace writes.
- `network`: allowed host names, matched as strings against the request URL host (`ensure_url_allowed` in `crates/engine/src/gateway/http.rs`). `"*"` allows every host including loopback, link-local, and cloud metadata endpoints; an explicit hostname does not pin DNS, so a name that resolves inward at connect time still connects. Prefer explicit hosts and avoid `"*"` on cloud or loopback-adjacent deployments.
- `network_deny_private_ips`: opt-in SSRF hardening for the HTTP fetch path (default `false`). When `true`, every hop resolve-then-checks ALL A/AAAA records, denies non-global IPs, and pins the connection to the validated addresses (single resolution per hop). Wildcard-DNS names such as `<169.254.169.254>.nip.io` (and `sslip.io`/`xip.io`/`traefik.me` equivalents) stay DNS names and pass the string allowlist when listed: only `true` denies them at resolve time — prefer `true` on cloud or loopback-adjacent deployments.
- `commands`: allowlisted `{ bin, args, purpose, isolation, image? }` shapes.
  `isolation` is mandatory. `container` requires an `image` pinned with
  `@sha256:` and present in `permissions.containers.images`; `trusted_host`
  explicitly grants execution under the qcg OS identity and cannot name an
  image.
- `containers`: `{ enabled, runtime, images, on_missing, network, resources }`.
  Enabled containers must select `docker`, `podman`, `docker_runsc`, `incus`, or `lxd`;
  runtime auto-detection is deliberately forbidden. Image pin forms follow
  the runtime: `docker`, `podman`, and `docker_runsc` require
  `name@sha256:<hex>`; `incus` and `lxd` require
  `<remote>:<path>@sha256:<fingerprint>` and launch by fingerprint so
  exactly the pinned bits run (pre-pull the fingerprint with
  `image copy`).
  `network` is `{ mode = "none" }` by default (fully isolated). Docker-family
  runtimes may declare `{ mode = "destination", host = "api.example.com" }`
  to use the pre-provisioned runner network dedicated to that one host; the
  host must also appear explicitly in `permissions.network`. See
  [security](security.md) for the network name and the operator's egress
  responsibilities.
  `resources` is `{ pids_limit, tmpfs_size, memory_limit, cpu_limit }` and
  is optional as a whole. Defaults reproduce the hardened runner argv:
  `pids_limit = 256`, `tmpfs_size = "64m"`, and no memory or CPU limit (no
  `--memory` / `--cpus` flag is emitted). Sizes are positive canonical
  `<digits><b|k|m|g>` strings (for example `"128m"` or `"2g"`) and CPU is a
  positive decimal core count with at most three fractional digits (for
  example `"2.5"`). `pids_limit` must be between 1 and 2147483647. Zero,
  negative, malformed units, overflow, and unknown keys are refused at
  contract load and again at the gateway. Non-default bounds require a
  Docker-family runtime; `incus` and `lxd` have no matching runner argv and
  refuse them rather than silently ignoring the declaration.
- `side_effects`: `none`, `confirm`, `dry_run_first`, or `allowed`.
- `side_effects_scope`: `invocation` (default) or `content`. The default
  applies at manifest-parse time only (`SideEffectScope::Invocation` when
  the key is omitted); every minted `ConfirmSpec` still carries an explicit
  `scope`, and a confirmation without one is corrupt (never silently
  invocation-scoped). `invocation`
  requires a fresh approval for every call; `content` reuses one approval for
  identical content until the run ends. Identical content means the same
  target plus the same canonical operation details: for HTTP, the method plus
  the full-URL digest (canonical URL with sorted query pairs, so undeclared
  query values also bind), the header digest, body digest, and
  `sensitive_query` digest
  (`http_operation_details` in
  `crates/engine/src/engine/run_context.rs`); for commands, the argv plus
  the stdin digest; secret values bind the digest but never enter the journal
  (see `docs/security.md` contract sandbox). URL query VALUES are redacted by
  default in journals (keys stay visible); `sensitive_query = ["name", ...]`
  additionally removes those values from the journaled target and step
  output, digests them into the approval, and passes them to the gateway so
  canary redaction covers the request and its final URL. The scope is
  recorded on the confirmation (`ConfirmSpec.scope`, required) so UI clients
  can show how far an approval reaches, and the digest is recorded on
  `ConfirmSpec.operation_digest` (required): a confirmation without either is
  corrupt and fails closed, never an invocation-scoped default. Approvals
  never cross runs: confirmations are stored per run, so an identical call
  in another run always requires its own approval. qcg's separate operation
  id also binds the run id and identifies its local operation journal/cache;
  it is not a cross-run receiver claim. For side-effecting `HttpStep` calls,
  a single case-insensitive `Idempotency-Key` entry in `params.headers` is the
  receiver transport key and suppresses the default remote key; absent it, the
  run-scoped operation id remains the default HTTP remote key. The rendered
  header value is included in the operation/approval digest and sent unchanged;
  empty or whitespace-only values are rejected. `GET`/`HEAD` retain their
  existing behavior: declared headers are sent, with no qcg fallback.
  Command steps have no operation-id environment ABI; a receiver needing
  cross-run deduplication must use its own protocol in the existing
  `params.input` JSON sent on stdin. The receiver owns deduplication,
  payload-conflict behavior, and retention. Identifiers are not authorization
  and must not contain secrets or personal data. qcg has no global cross-run
  store and guarantees no exactly-once effect. A started operation without a
  journaled completion has an unknown outcome and is refused automatic replay.
  MCP approvals live in two namespaces
  that never mix: single-shot `mcp.call` steps bind the node execution
  (`execution:<node>:<count>` invocation id), while agent `mcp` tool calls
  bind the model call id plus canonical redacted args (continuation key
  `<node>:agentmcp:<alias>:<invocation_hash>#__mcp_pending` in
  `crates/llm-steps/src/tool_events.rs`; the suffix marks stored
  continuations), so one can never authorize the
  other.

  Confirmation id forms (never the 2-element `<node>:<kind>` form):

  | scope | confirmation id form | authorizes |
  |---|---|---|
  | `content` | `<node>:<kind>:<operation_digest>` (3 parts) | identical content until the run ends |
  | `invocation` (default) | `<node>:<kind>:<operation_digest>:<invocation_hash>` (4 parts) | one call only |

  `operation_digest` is hex SHA-256 over `target + 0x00 + canonical details
  JSON`. `invocation_hash` is hex SHA-256 over the invocation id:
  `execution:<node>:<count>` for single-shot steps (finished-execution count;
  retries and crash resumes keep the current identity, while a repair or
  regenerate is a new invocation that re-confirms), or the stable model call
  id for agent tool calls. The operation id (`run:node:sha256(invocation)` in
  `crates/engine/src/state.rs`) is qcg's local journal/result-cache identity,
  never a confirmation id. It is the default remote HTTP key only when a
  declared `HttpStep` `Idempotency-Key` header is absent; an explicit header
  does not replace local operation identity or separate run-scoped
  confirmation IDs. Command receivers must use their own structured stdin
  protocol for a remote key.
  Predict confirmation ids from a prior `confirm_request`
  event or run snapshot `confirm.id` (both carry the full id including scope and invocation hash); `side_effect` events carry only the content digest and never predict invocation-scoped ids alone; a second
  approval for different content and native convergence across resends are
  covered by tests in `run_context.rs`.

Container commands run without a shell, with the isolated `none` network by
default or exactly one destination-scoped network when
`permissions.containers.network` declares it, and only the run workspace
mounted at `/work`. Docker-compatible runtimes add a read-only root, all
capabilities dropped, no-new-privileges, a PID limit, and a bounded `/tmp`.
Incus-like runtimes (`incus`, `lxd`) launch by image
fingerprint with no NIC, a workspace-only disk device, and unprivileged
confinement.
The declared runtime is recorded in the command plan, and every backend
family guarantees cleanup on cancel and timeout, including when the
awaiting future is dropped. Trusted-host commands run without a shell with
a cleared environment, timeout, process-tree cancellation, and output
limits. Stdio MCP processes use the same declared isolation mode.

## `[tools.<name>]`

`[tools.*]` entries declare named tools referenced by name from flow nodes,
in two supported kinds with different consumers. This section is mechanism
(named tool declarations) and is distinct from `llm.agent` inline `tools`
(policy): agent tools (`fs.write`, `command`, `http`, `ask_user`,
`web.search`, `mcp`, `agent`, `skill`) are declared inline under
`[flow.params]` per node with their own budgets and side-effect flags.
Conflating the two is rejected: a `[tools.*]` entry never grants agent
capabilities and an agent tool never selects a named-tool backend.

- `kind = "validator"`: logical validator tools consumed via `check.tool`
  (the `tool` param names the entry; `check.tool` rejects any other kind).
  Validator backends resolve through `resolution` across the `host`,
  `bundled`, and `container` backends below.
- `kind = "command"`: generator-packaged command tools consumed via the
  `command` step's `tool` param through bundled execution
  (`execute_bundled_tool` in `crates/steps/src/command.rs`). Host and
  container backends stay reserved for `check.tool`'s validator resolution.
  See the generator-packaged tools example in
  [external-process-guide](external-process-guide.md#generator-packaged-tools)
  for the required shape.

Common fields:

- `kind`: `validator` or `command`
- `input`: default input path for the tool
- `command`: logical command vector. `{input}` is replaced with the node input.
- `network`: `none`. The set is closed: no tool backend grants network access,
  so any other value is refused when the contract loads.
- `workspace`: `read_only`, `writable`, or `none`
- `timeout_seconds`
- `output_limit_bytes`

Resolution:

```toml
[tools.qpx_validate.resolution]
allowed_backends = ["bundled", "container", "host"]
preferred_backends = ["bundled", "container", "host"]
fallback = "explicit"
```

`fallback = "explicit"` is the default. If an earlier backend is unavailable,
the runtime requires user confirmation before falling back. Non-interactive runs
therefore fail instead of silently using a different backend.

Backends:

- `backends.host`: host binary. The resulting command must be allowed by
  `[permissions].commands`.
- `backends.bundled`: generator-relative binary path plus `sha256`.
- `backends.container`: pinned image and mount path. The image must be allowed
  by `[permissions].containers`.

Only `host`, `bundled`, and `container` are accepted backend fields.

## `[secrets.<name>]`

Each secret declares exactly one source. `env` reads a value directly:

```toml
[secrets.api_token]
env = "API_TOKEN"
```

`file_env` instead names an environment variable containing an absolute path
to a private, non-symlink UTF-8 file no larger than 64 KiB. This supports
Vault Agent and mounted-secret rotation at run boundaries without embedding a
secret in process configuration:

```toml
[secrets.api_token]
file_env = "API_TOKEN_FILE"
```

Secret values are loaded at runtime. They are not written into manifests,
journals, or LLM prompts; secret placeholders may be injected by the
`inject_secrets` transform.

## `[[flow]]`

Common node fields:

- `id`
- `type`
- `needs` (omission means the previous flow entry; roots omit it)
- `when`
- `on_deps`: `all_succeeded`, `any_succeeded`, or `none_failed` (skipped
  dependencies satisfy the policy; only failures block)
- `context`
- `output`
- `artifact`
- `on_fail`
- `failure`
- `retry` (optional execution retry policy, see below)
- `reuse` (optional, `matching` or `never`): whether a continuation may serve
  this step's recorded model responses to identical requests. Omitted means the
  step type's default: `matching` for `llm.generate`, `llm.fill`, `llm.choose`
  and `llm.repair`; `llm.agent` reuses only with an explicit `matching`; every
  other step type, including `llm.decide`, never reuses and rejects
  `reuse = "matching"` at contract load. Steps with external effects (commands,
  HTTP, MCP calls) are always repeated.
- `params` (closed, step-specific table)

Root-level `parallel = ["lint", "test"]` explicitly identifies a contiguous
parallel group; normal flow order is sequential. Expressions and templates can
inspect `steps.<output-name>.output` and `steps.<canonical-node-path>.status` or
`.reason`. Outputs use the declared `output` alias when present; status and
reason always use the canonical node path. Completed outcomes expose a
string `.status` with value `success`, `failed`, or `skipped`. Failed and
skipped outcomes expose `.reason` as the serialized `FailureDetail` object;
it is absent for success and outcomes that have not completed.

Blocks may contain nested `foreach` nodes. Every level consumes the global step
budget, applies its own required iteration bound, uses a fully qualified node
path, and restores the parent `item` after the nested block finishes.

Resource context supports a closed table form in addition to short strings:

```toml
context = [
  { resource = "todo_api", select = "operations", tag = "todos" },
  { resource = "guide", select = "file", path = "README.md" },
]
```

### `retry`

Declares per-node execution retries. Counts and waits are policy declared by
the generator; the engine only executes them:

```toml
[[flow]]
id = "fetch_report"
type = "http"
needs = []
retry = { max_attempts = 3, backoff_ms = 1000, timeout_secs = 60 }
```

- `max_attempts`: total attempts including the first, from 1 up to the
  deployment's `[operational_limits].retry_attempts` (default ceiling 16;
  default contract value 1, meaning no retry).
- `backoff_ms`: fixed wait between attempts, up to the deployment's
  `[operational_limits].retry_backoff_ms` (default ceiling 60000; default
  contract value 0).
- `timeout_secs`: per-attempt execution timeout, at least 1 when set
  (omitted means no timeout).

Only execution failures are retried. Contract, budget, and cancellation
errors fail fast, and cancellation during backoff aborts the wait. Each
failed attempt emits a `step_retry` journal event with `attempt`,
`max_attempts`, and `error`. Unified budget rule: every charged attempt
consumes the run-wide step budget, including ordinary retries; no path
gets a free retry while another pays. Repair/regenerate per-attempt
consumes follow the same rule through the shared retry wrapper
(`execute_node_with_retry`), including the private
`execute_node_after_budget` entry which is reachable only through that
wrapper so retry, timeout, and elapsed policies cannot be bypassed.
`retry` applies to scheduler-dispatched nodes
and to `foreach` children: every child runs through the same retry wrapper
with its own `max_attempts`, per-attempt `timeout_secs`, and the run-wide
elapsed deadline, for `parallel=1`, parallel, and nested iterations alike
(E10). Foreach budget follows the single-charge rule: the outer foreach
node is charged once total and children share that budget without
per-child consume. A fired node timeout or elapsed deadline cancels the node
scope and allows a 5 s cooperative grace. A parent cancellation already set
when grace starts returns cancellation for either deadline. During node-timeout
grace, a settled child result is retained even if parent cancellation arrives;
if no result settles, cancellation is returned. Without parent cancellation,
cooperative child cancellation or grace expiry yields retryable `TimedOut` for a
node timeout. For an elapsed deadline, a parent cancellation observed when
grace ends takes precedence over every settlement, including `NeedsUser` and
`NeedsConfirm`, and over `ElapsedExceeded`. Otherwise a `NeedsUser` or
`NeedsConfirm` settlement is delivered with an `elapsed_exceeded` journal
marker, which does not extend the elapsed budget; other settlements or grace
expiry report `ElapsedExceeded` (E11).
Repair/regenerate cycles keep their own admission semantics.
When elapsed-budget exhaustion is reported as a failure, its code remains
`ElapsedExceeded`; the reason states which scope fired, so a limit that expired
before the next step could start is reported as such and never as a step that
ran out of time while running (E11).

Step-specific fields such as `prompt`, `output_file`, `command`, or `expect`
must appear under `[flow.params]`. Unknown fields and invalid types are rejected
during contract loading with a source line.

### Provider web search

An `llm.*` node can ask the provider to run its own hosted web search. The
opt-in is closed and off by default: a node that does not name it never
asks the provider to search, and naming a model does not enable it.

```toml
[[flow]]
id = "research"
type = "llm.generate"

[flow.params]
prompt = "research.j2"
provider_web_search = { allowed_domains = ["example.com"], max_calls = 3 }
```

- `allowed_domains`, `blocked_domains`: at most 100 entries each, and a
  contract states one list or the other, never both.
- `search_context_size`: `low`, `medium` or `high` on Responses only.
- `user_location`: an approximate `country`, `region`, `city` and
  `timezone`.
- `max_calls`: the hosted-search bound, 3 by default and at least 1. It applies
  across requests continuing one Anthropic turn, including `pause_turn` and
  client-tool-result continuations. Anthropic receives the original cap on each
  continuation and counts prior requests; qcg omits the tool when the cap is
  spent unless a server call is still pending. Local function-tool calls have
  separate limits.

The search runs at the provider, so it is not a local HTTP tool and the
contract's network permissions do not govern it. The provider bills
hosted-search usage separately from tokens, so a run that wants it metered
prices each provider-billable unit with
`web_search_call_cost_usd` on the model's pricing row. This price is
per provider-billable unit, not per action event: OpenAI mode counts `search`
actions only; Azure uses the reported Bing request count and Anthropic uses
its reported web search request count. The provider row must select the
appropriate `web_search_billing` mapping. Unknown usage remains null and
unmetered, never an inferred zero or an output-item charge.
See the [provider guide](llm-provider-guide.md#provider-native-web-search) for the
capability matrix and the usage semantics.

### Expressions

`when` accepts a boolean expression over `inputs.*`,
`steps.<output-name>.output`, `steps.<canonical-node-path>.status` and `.reason`,
and (inside `foreach`) `item`. `.status` is a string for completed outcomes:
`success`, `failed`, or `skipped`. `.reason` is an optional `FailureDetail`
object for failed or skipped outcomes and can be inspected through fields such as
`.reason.code` and `.reason.message`. Status and reason paths use canonical
node IDs, not output aliases. In templates, paths containing separators such
as a foreach index can use map-key lookup, for example
`steps["each[0]/child"].status`. Paths resolve dotted fields with numeric
array indices (`inputs.sites.0`). Missing paths read as `null`. Operators are
`!`, `-` (unary), `||`, `&&`, `==`, `!=`, `>`, `<`,
`>=`, `<=`, `+`, `-`, `*`, `/`, `%`, with parentheses and array literals
(`[1, 2]`, including step references such as `[steps.render.output.count]`).
Available functions:

- predicates: `len`, `contains`, `empty`, `starts_with`, `ends_with`
- defaults: `default(value, fallback)` (fallback only for `null`)
- strings: `upper`, `lower`, `trim`, `split`, `join`, `replace`
- collections: `first`, `last`, `keys`, `values`, `reverse`, `flatten`,
  `unique`, `sort` (numbers, strings, or booleans only)
- numbers: `sum`, `min`, `max` (empty arrays yield `null` for `min`/`max`;
  `min` and `max` accept numbers, strings, or booleans, like `sort`)

`foreach.items` accepts a plain dotted path or any value-producing
expression such as `sort(inputs.tags)`. Unknown functions and type mismatches
are explicit errors.

Each expression evaluation has a cumulative logical materialization budget set
by `[operational_limits].max_expression_expansion_bytes` in `providers.toml`
(16 MiB by default). It covers generated UTF-8 strings, collection slots,
object entries and keys, temporary index entries, and cloned values, including
intermediate function results. Exceeding the budget is an evaluation error,
not truncation; the budget is a logical bound, not an RSS guarantee.

Equality is one relation everywhere: numbers compare by numeric value
across integer and float representations (`1 == 1.0`), and arrays and
objects compare recursively element by element, so `==`/`!=`, `contains`,
and `unique` always agree with each other. Values of distinct types never
compare equal.

Comparisons use the numbers' exact values: two integers are never rounded
into equality, so two distinct integers above 2^53 stay distinct, and an
integer equals a float only when the float denotes the same number. The raw JSON integer range for run data is [-2^63, 2^64-1]. QCG-owned
boundaries check tokens before conversion to `Value`: HTTP `StartRun.inputs`
and `StartRun.answers`, `ForkStatePatch.inputs` and `step_outputs`,
`ForkRun.answers`, and `AnswerPayload.values`; CLI JSON input files and eval
suites, `--input key=value` and `--answer key=value` scalars; and
LLM-generated JSON outputs, LLM response and specialist output schema files,
HTTP step responses with `output = "json"`,
structured command stdout (including bundled tools), command JSON input
files, `check.schema` workspace source documents and package schema files, and
JSON files read by `json_pretty`, `json_compact`, `json_merge` (both inputs),
and `json_to_toml` transforms before conversion to step values or output
files. Out-of-range
integer tokens are rejected, including inside arrays and objects, rather than
rounded to floats. Numeric-looking strings and keys are not treated as
numbers. Decimal/exponent tokens retain finite `f64` semantics; non-finite
values and out-of-range expression integer literals are refused. Any source
that supplies an already-parsed `serde_json::Value` (including MCP structured
outputs already deserialized by `rmcp`, or a tool adapter) has lost the token
spelling; an out-of-range integer already rounded to a
float is evaluated with that approximation, so exact equality is not
guaranteed for it. This evaluator guarantee is separate from JSON consumer
precision: JavaScript's `JSON.parse` converts numbers to IEEE-754 binary64,
which guarantees exact representation of every integer only within ±(2^53 - 1).
Above that range,
distinct integer tokens can round to the same value. The generated TypeScript
client uses `JSON.parse`; consumers that need larger exact integers must
preserve the JSON number token or use another exact representation.
The binary arithmetic operators (`+`, `-`, `*`, `/`,
`%`) and `sum` work in floating point, so their results are floats even
when their operands were integers. Unary minus negates integer operands
exactly; an integer whose negation the JSON number type cannot hold
exactly is refused rather than stated approximately. Float operands stay
floats, including whole-valued floats (`-3.0`) and negative zero (`-0.0`).
`min` and `max` return an element of the array they were given.

## Step Types

`render`
: Render a package template to `output_file`.

`write`
: Render inline `content` to `output_file`.

`copy`
: Copy workspace/package content from `source` to `target`.

`fail`
: Terminate the run with a failed status. The optional `content` field is
  accepted, but generator-controlled text is not included in failure events;
  those use static messages only. The optional `reason` field selects one
  closed-set category — `assertion`, `rejected`, or `unavailable` — and each
  maps to its own static failure message; when omitted the run fails with
  the static message `fail step reached`.

`read_anchored`
: Read a workspace file window with hash-anchored lines. Params are `path`
  plus optional `offset` (1-indexed, default `1`) and `limit`. The limit defaults
  to 200 lines or a tighter deployment ceiling and may not exceed
  `[operational_limits].anchored_read_lines_limit` (2,000 by default); the
  independent `[runtime].file_input_limit_bytes` still bounds bytes read. The
  output carries `file`, `base_sha256`, `total_lines`,
  and `lines` (`{anchor, text}` with `LINE:HASH` anchors). Use the returned
  `base_sha256` and anchors as the inputs of a later `patch` step.

`patch`
: Apply hash-anchored edits to an existing workspace file. Params are
  `target`, required `expected_base_sha256`, and `edits` (`{op, anchor,
  lines}` with `op` in `replace`, `append`, `prepend`). Every anchor is
  validated against one snapshot before anything is written; one stale
  anchor rejects the whole batch atomically and reports remaps. The base
  pin is the compare-and-swap: omitting it would let a racing patch lose
  updates on untouched lines, so it fails closed instead. Concurrent
  patches to one file serialize on that pin: the loser fails with a base
  mismatch instead of merging, so fan-out writes to one file must sequence
  or target disjoint files. A `base`
  mismatch also fails without modification. Uniform CRLF snapshots rejoin
  with CRLF so untouched endings survive; LF and mixed snapshots join
  with LF. Creation stays on
  `write`/`render`/`fs.write`; modification of existing files belongs on
  `patch`/`fs.patch`.

`transform`
: Requires `transform`, `source`, and `target`. Supported transforms are
  `inject_secrets`, `json_pretty`, `json_compact`, `toml_to_json`,
  `json_to_toml`, `json_merge`, and `zip`. `json_merge` also requires `with`;
  values from `source` win on key conflicts.

`command`
: Execute an allowlisted command vector.

`http`
: Execute an allowlisted HTTP request. Non-GET/HEAD methods are side effects.
  For those methods, a single `params.headers` entry named
  `Idempotency-Key` (case-insensitive) is sent unchanged as the receiver key
  and suppresses qcg's run-scoped HTTP fallback. Without the header, the local
  `operation_id` remains the default remote key; `GET`/`HEAD` behavior is
  unchanged and qcg adds no fallback. An empty or whitespace-only rendered
  key is rejected, while non-empty bytes are not normalized. Header values
  remain bound by the existing operation/approval digest. The local
  `operation_id` continues to identify qcg's journal and result cache, and
  fresh-run approvals are still required; it is not a cross-run dedup store.
  Command receivers must use their own existing structured `params.input`
  JSON stdin protocol for any stable remote key. Receiver-owned deduplication,
  key conflicts, and retention are required for cross-run behavior; keys are
  identifiers rather than credentials, so avoid secrets and personal data.
  qcg guarantees no exactly-once effect and refuses automatic replay when a
  started operation has an unknown outcome.

`ask_user`
: Ask for a scalar answer, a static multi-field form through `fields`, or a
  dynamic form loaded from `fields_from`. `options` restrict scalar answers.
  `default` may select one declared scalar option for form-capable clients and
  for an empty interactive CLI answer.
  `content_i18n` localizes the rendered question, while
  `option_labels_i18n` localizes scalar option labels without changing their
  values. Static and dynamic fields use the input-field localization members
  described above.

  A scalar `options_from` or a field-level `options_from` names a dotted run
  variable path (`inputs.*`, `steps.<id>.output.*`, or `item.*`) whose value
  supplies the options at run time. Entries are strings or
  `{ value, label?, label_i18n? }` objects; `label_i18n` is keyed by language
  then value. `options_from` is mutually exclusive with static `options`, never
  valid on pre-run `[inputs]` fields, and an empty result fails the step
  explicitly instead of becoming an unconstrained text field. When combined
  with the `llm.catalog` step this exposes the live provider/model/effort
  catalog as form choices without any catalog logic in the form engine.

`llm.catalog`
: Read the selectable provider/model/effort catalog as a step output. `select`
  is `providers`, `models`, or `efforts`; `models` requires `provider`,
  `efforts` requires `provider` and `model` (both may be templates).
  `enabled_only` (default `true`) hides disabled entries, and `require` filters
  models by capability. The output contains `options` (values only), `entries`
  (value, label, metadata), `count`, and a `catalog` slice. Use
  `options_from = "steps.<id>.output.options"` or `.entries` to bind it to an
  `ask_user` form. The step never calls an LLM and never grants permission.

`check.schema`
: Validate a workspace JSON file against a package JSON schema.

`check.format`
: Validate JSON or TOML syntax.

`check.command`
: Run a command and check `expect.exit_code` and/or
  `expect.stdout_contains`.

`check.tool`
: Resolve and run a logical validator tool. The flow declares only `tool` and
  `input`; backend choice is handled by runtime resolution.

`check.container`
: Run a container check when a container runtime exists and the manifest allows
  the image. `on_missing` controls missing-runtime behavior.

`check.contract`
: Load and validate a generated qcg package.

`await`
: Wait for other runs to reach a terminal state. Params: `runs` (run id
  array, at least one) and optional `timeout_secs` (at least 1 when set).
  Succeeds with an object mapping each run id to its terminal state; unknown
  runs and timeouts fail explicitly. Needs server execution with sibling run
  visibility.

`mcp.call`
: Call a tool on a configured MCP server. Transport failures (connect and
  call) fail the run unless `optional = true`, which degrades to a null
  output and records a `degraded` tool call. Validation, elicitation, and
  confirmation paths still fail. For a cleanup failure after a completed call
  or a request for user input, the node parameter `cleanup_failure` defaults to
  `"preserve_execution"`: return the result or suspend with the exact durable
  question. Cleanup failure does not prove that the remote effect failed or
  authorize repeating it. Set `cleanup_failure = "fail_fast"` to refuse settlement
  without ordinary execution retry or `on_fail` routing.
  Cleanup policy does not replace independent execution-error handling or
  optional execution-error degradation.

  Both execution and cleanup facts are recorded before applying cleanup policy
  in durable `mcp_cleanup_settled` and observation `tool_call` events. Their
  `status` describes execution, not the cleanup disposition. `cleanup_error`
  retains the close failure; `cleanup_settlement` carries the effective `policy`
  and its `source`: `"default"` when omitted or `"node_parameter"` when explicit.
  It is null when cleanup succeeded or execution itself failed. Historical null
  settlement facts remain null: the new default does not reinterpret an earlier
  refusal as authorization. Every disposition retains the exact
  completed result in the operation replay state and a bounded event result
  (`[audit].max_tool_value_bytes`, 64 KiB default for direct calls,
  `truncated` flag), and retains the exact continuation when the tool asked
  for input (`mcp_input_pending` references private run metadata for URL mode). Fail-fast does not turn a
  completed tool call into an execution failure or erase its pending question.
  The external-operation guard reuses completed results rather than
  redispatching the remote effect.

  OAuth prerequisites have a separate `on_authorization_required` policy:
  `fail`, `wait`, or `degrade`. Omission defaults to `degrade` when
  `optional = true` and `fail` otherwise. This policy applies only to the
  typed MCP authorization-required error, not arbitrary transport or HTTP
  failures. `wait` returns an empty form directing the user to authorize the
  server in Connections and then resume; the answer itself contains no
  credential or authorization proof. Resume reconnects and rechecks
  authorization before any tool dispatch. `degrade` returns a null output
  without dispatch only when no prior operation may have executed; otherwise it
  refuses rather than hiding an unresolved effect. `fail` reports the distinct
  `mcp_authorization_required` failure code and is not retried by node retry
  policy; choose `wait` to resume after authorizing in Connections.

`llm.generate`
: Produce text, optionally writing it to `output_file`.

For `llm.fill`, `llm.choose`, agents and specialists, `max_tokens_total`
counts known input and output usage within a node attempt or specialist
invocation. Once spent, it also blocks a chat retry, fallback or paused
turn continuation inside the same completion. It does not predict the next
response's usage; a call admitted below the limit can still exceed it. This
local cumulative allowance is distinct from the required positive per-request
`[llm].max_tokens` output limit, which qcg maps to the selected API's output
limit field. Aggregate token and cost budgets cannot cap an already-dispatched
call or guarantee provider charges; a route that cannot accept the per-request
limit cannot satisfy qcg's generation contract.

`llm.fill`
: Produce JSON and validate it against `schema`. On success, optionally write
  the validated JSON value to `output_file`. Invalid JSON/schema responses
  retry up to `max_iterations` attempts. `max_tokens_total` caps cumulative
  input and output tokens across these attempts, including failed-attempt
  usage the gateway already settled into the run budget (a superseded
  fallback route's streamed tokens). A valid value at equality is accepted, but
  an invalid response at equality cannot trigger another provider call. Each
  explicit `flow.retry` starts a new node attempt with a fresh local allowance.
  Exceeding it fails before accepting a value or writing output, with canonical
  `tokens_total` exhaustion details and code `execution_failed`. A replayed legacy memo whose
  failed-attempt usage is absent refuses instead with code `refused` and no
  numeric exhaustion: the usage is unknown and unprovable, so further provider
  dispatch is refused rather than inventing a `used` amount. Close object schemas with
  `additionalProperties: false`: an open schema accepts undeclared extra
  fields, so a passing validation proves field values only, not the absence
  of extras.

`llm.choose`
: Choose from the closed `options` list. Out-of-set responses retry up to
  `max_iterations` attempts. `max_tokens_total` caps cumulative input and
  output tokens across these attempts, including failed-attempt usage the
  gateway already settled into the run budget (a superseded fallback route's
  streamed tokens). A valid choice at equality is accepted, but an invalid
  response at equality cannot trigger another provider call. Each explicit
  `flow.retry` starts a new node attempt with a fresh local allowance.
  Exceeding it fails before accepting a choice or writing output; canonical
  failure details retain exact
  `exhaustion: {resource: "tokens_total", used, allowed}` with code
  `execution_failed`, not the distinct run-wide `budget_exceeded` token limit.
  A replayed legacy memo whose failed-attempt usage is absent refuses instead
  with code `refused` and no numeric exhaustion: the usage is unknown and
  unprovable, so further provider dispatch is refused rather than inventing a
  `used` amount.
  This does not change retry policy or authorize continuation.
  When `output_file` is set, the selected option is
  written as UTF-8 text and reported as an output file.

`llm.repair`
: Ask the LLM to rewrite `source` into `target` in one shot. `mode`
  selects the output contract: `text` (default) rewrites the whole file,
  best for small files; `patch` requires the model to return
  `{"edits": [...]}` anchored edits, best for large files where unrelated
  churn must not spread. `patch` mode requires `source` plus `target` or
  `output_file`, and malformed output fails the node with no silent
  fallback to full rewrite. The `source` snapshot shown to the model binds
  a self-repair write-back (`source == target`, compared insensitive to
  leading `./` spelling): a file changed since that
  snapshot fails the write explicitly instead of overwriting silently.
  Cross-file repair keeps the declared overwrite semantic. Iterative edits
  to large files belong on `llm.agent` with `fs.read`/`fs.patch`.

`llm.agent`
: Run a bounded tool loop. Requires `max_iterations`,
  `max_tokens_total`, and declared `tools`. The token allowance spans model
  turns in one node attempt: a valid final response at equality may finish, but
  another model turn is refused before dispatch. An explicit `flow.retry`
  starts a fresh node attempt and allowance. Optional `schema` validates final
  JSON responses; when `output_file` is set, the successful result is written
  as compact JSON and reported as an output file.

The response `schema` parameter is available only on `llm.fill` and
`llm.agent`; the other LLM steps reject it rather than silently ignoring it.
For these steps and specialist `output_schema`, a JSON object such as
`{"text":"42"}` that satisfies the schema is kept intact. Otherwise, QCG can
recover JSON encoded inside a single `text` field, including in fenced
responses. The recovered value must still satisfy the declared schema.

`foreach`
: Iterate over an array or object at `items` and execute the named `subflow`
  block. Array entries are `item`; object entries expose `item.key` and
  `item.value`. Requires `max_iterations`; its per-node iteration and parallel
  values must not exceed the deployment ceilings
  `[operational_limits].foreach_iterations` (10,000 by default) and
  `[operational_limits].foreach_parallelism` (256 by default). Parallel iterations
  share the workspace, the journal, and the run-wide budget atomics
  (shared-budget/shared-journal): there is no per-iteration isolation for
  side effects, only for the variable scope cloned per iteration. Budget
  follows the single-charge rule (outer charged once, children share
  without per-child consume).

## Generated Step Parameter Schemas

The following block is generated from the registered `StepExecutor::params_schema()`
metadata. Update it with `qcg docs step-schemas`.

<!-- step-schemas:start -->
### `ask_user`

```json
{
  "additionalProperties": false,
  "properties": {
    "content": {
      "type": "string"
    },
    "content_i18n": {
      "additionalProperties": {
        "type": "string"
      },
      "type": "object"
    },
    "default": {
      "type": "string"
    },
    "fields": {
      "items": {
        "type": "object"
      },
      "type": "array"
    },
    "fields_from": {
      "type": "string"
    },
    "option_labels_i18n": {
      "additionalProperties": {
        "additionalProperties": {
          "type": "string"
        },
        "type": "object"
      },
      "type": "object"
    },
    "options": {
      "items": {
        "type": "string"
      },
      "type": "array"
    },
    "options_from": {
      "type": "string"
    }
  },
  "required": [
    "content"
  ],
  "type": "object"
}
```

### `await`

```json
{
  "additionalProperties": false,
  "properties": {
    "runs": {
      "items": {
        "type": "string"
      },
      "minItems": 1,
      "type": "array"
    },
    "timeout_secs": {
      "minimum": 1,
      "type": "integer"
    }
  },
  "required": [
    "runs"
  ],
  "type": "object"
}
```

### `check.command`

```json
{
  "additionalProperties": false,
  "properties": {
    "command": {
      "items": {
        "type": "string"
      },
      "type": "array"
    },
    "expect": {
      "properties": {
        "exit_code": {
          "type": "integer"
        },
        "exit_code_in": {
          "items": {
            "type": "integer"
          },
          "type": "array"
        },
        "stderr_contains": {
          "type": "string"
        },
        "stdout_contains": {
          "type": "string"
        },
        "stdout_matches": {
          "type": "string"
        }
      },
      "type": "object"
    }
  },
  "required": [
    "command"
  ],
  "type": "object"
}
```

### `check.container`

```json
{
  "additionalProperties": false,
  "properties": {
    "command": {
      "items": {
        "type": "string"
      },
      "type": "array"
    },
    "expect": {
      "properties": {
        "exit_code": {
          "type": "integer"
        },
        "exit_code_in": {
          "items": {
            "type": "integer"
          },
          "type": "array"
        },
        "stderr_contains": {
          "type": "string"
        },
        "stdout_contains": {
          "type": "string"
        },
        "stdout_matches": {
          "type": "string"
        }
      },
      "type": "object"
    },
    "image": {
      "type": "string"
    },
    "mounts": {
      "items": {
        "properties": {
          "from": {
            "type": "string"
          },
          "mode": {
            "enum": [
              "ro",
              "rw"
            ],
            "type": "string"
          },
          "to": {
            "type": "string"
          }
        },
        "required": [
          "from",
          "to"
        ],
        "type": "object"
      },
      "type": "array"
    }
  },
  "required": [
    "command"
  ],
  "type": "object"
}
```

### `check.contract`

```json
{
  "additionalProperties": false,
  "properties": {
    "source": {
      "type": "string"
    }
  },
  "required": [
    "source"
  ],
  "type": "object"
}
```

### `check.format`

```json
{
  "additionalProperties": false,
  "properties": {
    "content": {
      "enum": [
        "json",
        "toml"
      ],
      "type": "string"
    },
    "source": {
      "type": "string"
    }
  },
  "required": [
    "source",
    "content"
  ],
  "type": "object"
}
```

### `check.schema`

```json
{
  "additionalProperties": false,
  "properties": {
    "schema": {
      "type": "string"
    },
    "source": {
      "type": "string"
    }
  },
  "required": [
    "source",
    "schema"
  ],
  "type": "object"
}
```

### `check.tool`

```json
{
  "additionalProperties": false,
  "properties": {
    "input": {
      "type": "string"
    },
    "tool": {
      "type": "string"
    }
  },
  "required": [
    "tool"
  ],
  "type": "object"
}
```

### `command`

```json
{
  "additionalProperties": false,
  "properties": {
    "command": {
      "items": {
        "type": "string"
      },
      "type": "array"
    },
    "input": {},
    "input_file": {
      "type": "string"
    },
    "input_file_scope": {
      "enum": [
        "workspace",
        "package"
      ],
      "type": "string"
    },
    "output_schema": {},
    "result": {
      "enum": [
        "process",
        "structured"
      ],
      "type": "string"
    },
    "tool": {
      "type": "string"
    }
  },
  "required": [],
  "type": "object"
}
```

### `copy`

```json
{
  "additionalProperties": false,
  "properties": {
    "source": {
      "type": "string"
    },
    "target": {
      "type": "string"
    }
  },
  "required": [
    "source",
    "target"
  ],
  "type": "object"
}
```

### `fail`

```json
{
  "additionalProperties": false,
  "properties": {
    "content": {
      "type": "string"
    },
    "reason": {
      "enum": [
        "assertion",
        "rejected",
        "unavailable"
      ],
      "type": "string"
    }
  },
  "required": [],
  "type": "object"
}
```

### `foreach`

```json
{
  "additionalProperties": false,
  "properties": {
    "items": {
      "type": "string"
    },
    "max_iterations": {
      "maximum": 10000,
      "minimum": 1,
      "type": "integer"
    },
    "parallel": {
      "maximum": 256,
      "minimum": 1,
      "type": "integer"
    },
    "subflow": {
      "type": "string"
    }
  },
  "required": [
    "items",
    "subflow",
    "max_iterations",
    "parallel"
  ],
  "type": "object"
}
```

### `http`

```json
{
  "additionalProperties": false,
  "properties": {
    "body_base64": {
      "type": "string"
    },
    "body_file": {
      "type": "string"
    },
    "body_file_scope": {
      "enum": [
        "workspace",
        "package"
      ],
      "type": "string"
    },
    "body_json": {},
    "body_text": {
      "type": "string"
    },
    "content_type": {
      "type": "string"
    },
    "headers": {
      "additionalProperties": {
        "type": "string"
      },
      "type": "object"
    },
    "method": {
      "type": "string"
    },
    "output": {
      "enum": [
        "text",
        "json",
        "base64",
        "file"
      ],
      "type": "string"
    },
    "output_file": {
      "type": "string"
    },
    "sensitive_query": {
      "items": {
        "type": "string"
      },
      "type": "array"
    },
    "url": {
      "type": "string"
    }
  },
  "required": [
    "url"
  ],
  "type": "object"
}
```

### `llm.agent`

```json
{
  "additionalProperties": false,
  "properties": {
    "context": {
      "items": {
        "oneOf": [
          {
            "type": "string"
          },
          {
            "additionalProperties": false,
            "properties": {
              "path": {
                "type": "string"
              },
              "resource": {
                "type": "string"
              },
              "select": {
                "type": "string"
              },
              "tag": {
                "type": "string"
              }
            },
            "required": [
              "resource"
            ],
            "type": "object"
          }
        ]
      },
      "type": "array"
    },
    "fallback_models": {
      "items": {
        "additionalProperties": false,
        "properties": {
          "cache_creation_input_cost_per_million_usd": {
            "minimum": 0,
            "type": "number"
          },
          "cache_read_input_cost_per_million_usd": {
            "minimum": 0,
            "type": "number"
          },
          "clear": {
            "items": {
              "enum": [
                "temperature",
                "top_p",
                "stop_sequences",
                "seed",
                "reasoning_effort",
                "tool_choice",
                "parallel_tool_calls",
                "verbosity"
              ]
            },
            "type": "array",
            "uniqueItems": true
          },
          "input_cost_per_million_usd": {
            "minimum": 0,
            "type": "number"
          },
          "model": {
            "minLength": 1,
            "type": "string"
          },
          "output_cost_per_million_usd": {
            "minimum": 0,
            "type": "number"
          },
          "provider": {
            "minLength": 1,
            "type": "string"
          },
          "web_search_call_cost_usd": {
            "minimum": 0,
            "type": "number"
          }
        },
        "required": [
          "provider",
          "model"
        ],
        "type": "object"
      },
      "maxItems": 8,
      "type": "array"
    },
    "guardrails": {
      "items": {
        "additionalProperties": false,
        "properties": {
          "kind": {
            "enum": [
              "regex_deny",
              "json_schema",
              "command"
            ]
          },
          "name": {
            "type": "string"
          },
          "on_error": {
            "enum": [
              "fail",
              "block"
            ]
          },
          "params": {},
          "stage": {
            "enum": [
              "input",
              "output",
              "tool_input",
              "tool_output"
            ]
          },
          "tool": {
            "type": "string"
          },
          "tripwire": {
            "type": "boolean"
          }
        },
        "required": [
          "name",
          "stage",
          "kind"
        ],
        "type": "object"
      },
      "type": "array"
    },
    "max_iterations": {
      "minimum": 1,
      "type": "integer"
    },
    "max_tokens_total": {
      "minimum": 1,
      "type": "integer"
    },
    "max_tool_calls_total": {
      "minimum": 1,
      "type": "integer"
    },
    "media": {
      "items": {
        "additionalProperties": false,
        "properties": {
          "detail": {
            "enum": [
              "auto",
              "low",
              "high"
            ]
          },
          "kind": {
            "enum": [
              "image",
              "audio",
              "file",
              "video"
            ]
          },
          "media_type": {
            "type": "string"
          },
          "path": {
            "type": "string"
          }
        },
        "required": [
          "kind",
          "path",
          "media_type"
        ],
        "type": "object"
      },
      "maxItems": 16,
      "type": "array"
    },
    "model": {
      "additionalProperties": false,
      "properties": {
        "cache_creation_input_cost_per_million_usd": {
          "minimum": 0,
          "type": "number"
        },
        "cache_read_input_cost_per_million_usd": {
          "minimum": 0,
          "type": "number"
        },
        "clear": {
          "items": {
            "enum": [
              "temperature",
              "top_p",
              "stop_sequences",
              "seed",
              "reasoning_effort",
              "tool_choice",
              "parallel_tool_calls",
              "verbosity"
            ]
          },
          "type": "array",
          "uniqueItems": true
        },
        "input_cost_per_million_usd": {
          "minimum": 0,
          "type": "number"
        },
        "model": {
          "minLength": 1,
          "type": "string"
        },
        "output_cost_per_million_usd": {
          "minimum": 0,
          "type": "number"
        },
        "provider": {
          "minLength": 1,
          "type": "string"
        },
        "web_search_call_cost_usd": {
          "minimum": 0,
          "type": "number"
        }
      },
      "required": [
        "provider",
        "model"
      ],
      "type": "object"
    },
    "on_authorization_required": {
      "enum": [
        "fail",
        "wait",
        "degrade"
      ],
      "type": "string"
    },
    "output_file": {
      "type": "string"
    },
    "prompt": {
      "type": "string"
    },
    "provider_web_search": {
      "additionalProperties": false,
      "properties": {
        "allowed_domains": {
          "items": {
            "type": "string"
          },
          "maxItems": 100,
          "type": "array"
        },
        "blocked_domains": {
          "items": {
            "type": "string"
          },
          "maxItems": 100,
          "type": "array"
        },
        "max_calls": {
          "description": "Hosted-search calls only; local function calls are excluded.",
          "minimum": 1,
          "type": "integer"
        },
        "search_context_size": {
          "enum": [
            "low",
            "medium",
            "high"
          ]
        },
        "user_location": {
          "additionalProperties": false,
          "properties": {
            "city": {
              "type": "string"
            },
            "country": {
              "type": "string"
            },
            "region": {
              "type": "string"
            },
            "timezone": {
              "type": "string"
            }
          },
          "type": "object"
        }
      },
      "type": "object"
    },
    "request": {
      "additionalProperties": false,
      "properties": {
        "context_overflow": {
          "enum": [
            "error",
            "truncate_head",
            "truncate_tail"
          ]
        },
        "max_context_bytes": {
          "minimum": 1,
          "type": "integer"
        },
        "max_context_tokens": {
          "minimum": 1,
          "type": "integer"
        },
        "max_media_bytes": {
          "minimum": 1,
          "type": "integer"
        },
        "max_tokens": {
          "minimum": 1,
          "type": "integer"
        },
        "parallel_tool_calls": {
          "type": "boolean"
        },
        "reasoning_effort": {
          "enum": [
            "none",
            "minimal",
            "low",
            "medium",
            "high",
            "xhigh",
            "max"
          ]
        },
        "requires": {
          "items": {
            "enum": [
              "tool_use",
              "json_schema",
              "structured_output_with_tools",
              "seed",
              "reasoning_effort",
              "image_input",
              "audio_input",
              "file_input",
              "streaming",
              "temperature",
              "top_p",
              "stop_sequences",
              "tool_choice",
              "parallel_tool_calls",
              "verbosity"
            ]
          },
          "type": "array",
          "uniqueItems": true
        },
        "retry_prompt": {
          "type": "string"
        },
        "seed": {
          "minimum": 0,
          "type": "integer"
        },
        "stop_sequences": {
          "items": {
            "maxLength": 1024,
            "minLength": 1,
            "type": "string"
          },
          "maxItems": 8,
          "type": "array"
        },
        "stream": {
          "type": "boolean"
        },
        "structured_output": {
          "enum": [
            "auto",
            "native_strict",
            "native_compatible",
            "prompt"
          ]
        },
        "system": {
          "type": "string"
        },
        "temperature": {
          "maximum": 2,
          "minimum": 0,
          "type": "number"
        },
        "tool_choice": {
          "oneOf": [
            {
              "enum": [
                "none",
                "auto",
                "required"
              ]
            },
            {
              "additionalProperties": false,
              "properties": {
                "tool": {
                  "minLength": 1,
                  "type": "string"
                }
              },
              "required": [
                "tool"
              ],
              "type": "object"
            }
          ]
        },
        "top_p": {
          "maximum": 1,
          "minimum": 0,
          "type": "number"
        },
        "verbosity": {
          "enum": [
            "low",
            "medium",
            "high"
          ]
        }
      },
      "type": "object"
    },
    "schema": {
      "type": "string"
    },
    "tools": {
      "items": {
        "oneOf": [
          {
            "additionalProperties": false,
            "properties": {
              "description": {
                "type": "string"
              },
              "input_schema": {
                "type": "object"
              },
              "kind": {
                "const": "fs.write"
              },
              "name": {
                "type": "string"
              },
              "path_prefix": {
                "type": "string"
              }
            },
            "required": [
              "name",
              "kind",
              "path_prefix"
            ],
            "type": "object"
          },
          {
            "additionalProperties": false,
            "properties": {
              "command": {
                "items": {
                  "type": "string"
                },
                "type": "array"
              },
              "description": {
                "type": "string"
              },
              "input_schema": {
                "type": "object"
              },
              "kind": {
                "const": "command"
              },
              "name": {
                "type": "string"
              }
            },
            "required": [
              "name",
              "kind",
              "command"
            ],
            "type": "object"
          },
          {
            "additionalProperties": false,
            "properties": {
              "description": {
                "type": "string"
              },
              "hosts": {
                "items": {
                  "type": "string"
                },
                "type": "array"
              },
              "input_schema": {
                "type": "object"
              },
              "kind": {
                "const": "http"
              },
              "methods": {
                "items": {
                  "type": "string"
                },
                "type": "array"
              },
              "name": {
                "type": "string"
              }
            },
            "required": [
              "name",
              "kind",
              "methods",
              "hosts"
            ],
            "type": "object"
          },
          {
            "additionalProperties": false,
            "properties": {
              "description": {
                "type": "string"
              },
              "input_schema": {
                "type": "object"
              },
              "kind": {
                "const": "ask_user"
              },
              "name": {
                "type": "string"
              }
            },
            "required": [
              "name",
              "kind"
            ],
            "type": "object"
          },
          {
            "additionalProperties": false,
            "properties": {
              "description": {
                "type": "string"
              },
              "kind": {
                "const": "web.search"
              },
              "max_calls": {
                "maximum": 10,
                "minimum": 1,
                "type": "integer"
              },
              "max_results": {
                "maximum": 20,
                "minimum": 1,
                "type": "integer"
              },
              "name": {
                "type": "string"
              },
              "provider": {
                "type": "string"
              }
            },
            "required": [
              "name",
              "kind"
            ],
            "type": "object"
          },
          {
            "additionalProperties": false,
            "properties": {
              "description": {
                "type": "string"
              },
              "destinations": {
                "items": {
                  "type": "string"
                },
                "type": "array"
              },
              "kind": {
                "const": "mcp"
              },
              "max_calls": {
                "maximum": 10,
                "minimum": 1,
                "type": "integer"
              },
              "name": {
                "type": "string"
              },
              "server": {
                "type": "string"
              },
              "side_effects": {
                "type": "boolean"
              },
              "tool": {
                "type": "string"
              }
            },
            "required": [
              "name",
              "kind",
              "server",
              "tool"
            ],
            "type": "object"
          },
          {
            "additionalProperties": false,
            "properties": {
              "description": {
                "type": "string"
              },
              "fallback_models": {
                "items": {
                  "additionalProperties": false,
                  "properties": {
                    "cache_creation_input_cost_per_million_usd": {
                      "minimum": 0,
                      "type": "number"
                    },
                    "cache_read_input_cost_per_million_usd": {
                      "minimum": 0,
                      "type": "number"
                    },
                    "clear": {
                      "items": {
                        "enum": [
                          "temperature",
                          "top_p",
                          "stop_sequences",
                          "seed",
                          "reasoning_effort",
                          "tool_choice",
                          "parallel_tool_calls",
                          "verbosity"
                        ]
                      },
                      "type": "array",
                      "uniqueItems": true
                    },
                    "input_cost_per_million_usd": {
                      "minimum": 0,
                      "type": "number"
                    },
                    "model": {
                      "minLength": 1,
                      "type": "string"
                    },
                    "output_cost_per_million_usd": {
                      "minimum": 0,
                      "type": "number"
                    },
                    "provider": {
                      "minLength": 1,
                      "type": "string"
                    },
                    "web_search_call_cost_usd": {
                      "minimum": 0,
                      "type": "number"
                    }
                  },
                  "required": [
                    "provider",
                    "model"
                  ],
                  "type": "object"
                },
                "maxItems": 8,
                "type": "array"
              },
              "handoff": {
                "type": "boolean"
              },
              "input_schema": {
                "type": "object"
              },
              "instructions": {
                "type": "string"
              },
              "kind": {
                "const": "agent"
              },
              "max_calls": {
                "maximum": 10,
                "minimum": 1,
                "type": "integer"
              },
              "max_iterations": {
                "maximum": 32,
                "minimum": 1,
                "type": "integer"
              },
              "max_tokens_total": {
                "minimum": 1,
                "type": "integer"
              },
              "max_tool_calls_total": {
                "minimum": 1,
                "type": "integer"
              },
              "model": {
                "additionalProperties": false,
                "properties": {
                  "cache_creation_input_cost_per_million_usd": {
                    "minimum": 0,
                    "type": "number"
                  },
                  "cache_read_input_cost_per_million_usd": {
                    "minimum": 0,
                    "type": "number"
                  },
                  "clear": {
                    "items": {
                      "enum": [
                        "temperature",
                        "top_p",
                        "stop_sequences",
                        "seed",
                        "reasoning_effort",
                        "tool_choice",
                        "parallel_tool_calls",
                        "verbosity"
                      ]
                    },
                    "type": "array",
                    "uniqueItems": true
                  },
                  "input_cost_per_million_usd": {
                    "minimum": 0,
                    "type": "number"
                  },
                  "model": {
                    "minLength": 1,
                    "type": "string"
                  },
                  "output_cost_per_million_usd": {
                    "minimum": 0,
                    "type": "number"
                  },
                  "provider": {
                    "minLength": 1,
                    "type": "string"
                  },
                  "web_search_call_cost_usd": {
                    "minimum": 0,
                    "type": "number"
                  }
                },
                "required": [
                  "provider",
                  "model"
                ],
                "type": "object"
              },
              "name": {
                "type": "string"
              },
              "on_failure": {
                "additionalProperties": false,
                "properties": {
                  "by_code": {
                    "additionalProperties": false,
                    "properties": {
                      "guardrail_rejected": {
                        "enum": [
                          "fail",
                          "return_error"
                        ]
                      },
                      "iteration_budget_exceeded": {
                        "enum": [
                          "fail",
                          "return_error"
                        ]
                      },
                      "provider_failed": {
                        "enum": [
                          "fail",
                          "return_error"
                        ]
                      },
                      "token_budget_exceeded": {
                        "enum": [
                          "fail",
                          "return_error"
                        ]
                      },
                      "tool_call_budget_exceeded": {
                        "enum": [
                          "fail",
                          "return_error"
                        ]
                      },
                      "tool_failed": {
                        "enum": [
                          "fail",
                          "return_error"
                        ]
                      },
                      "validation_failed": {
                        "enum": [
                          "fail",
                          "return_error"
                        ]
                      }
                    },
                    "type": "object"
                  },
                  "default": {
                    "enum": [
                      "fail",
                      "return_error"
                    ]
                  }
                },
                "type": "object"
              },
              "output_schema": {
                "type": "string"
              },
              "request": {
                "additionalProperties": false,
                "properties": {
                  "context_overflow": {
                    "enum": [
                      "error",
                      "truncate_head",
                      "truncate_tail"
                    ]
                  },
                  "max_context_bytes": {
                    "minimum": 1,
                    "type": "integer"
                  },
                  "max_context_tokens": {
                    "minimum": 1,
                    "type": "integer"
                  },
                  "max_media_bytes": {
                    "minimum": 1,
                    "type": "integer"
                  },
                  "max_tokens": {
                    "minimum": 1,
                    "type": "integer"
                  },
                  "parallel_tool_calls": {
                    "type": "boolean"
                  },
                  "reasoning_effort": {
                    "enum": [
                      "none",
                      "minimal",
                      "low",
                      "medium",
                      "high",
                      "xhigh",
                      "max"
                    ]
                  },
                  "requires": {
                    "items": {
                      "enum": [
                        "tool_use",
                        "json_schema",
                        "structured_output_with_tools",
                        "seed",
                        "reasoning_effort",
                        "image_input",
                        "audio_input",
                        "file_input",
                        "streaming",
                        "temperature",
                        "top_p",
                        "stop_sequences",
                        "tool_choice",
                        "parallel_tool_calls",
                        "verbosity"
                      ]
                    },
                    "type": "array",
                    "uniqueItems": true
                  },
                  "retry_prompt": {
                    "type": "string"
                  },
                  "seed": {
                    "minimum": 0,
                    "type": "integer"
                  },
                  "stop_sequences": {
                    "items": {
                      "maxLength": 1024,
                      "minLength": 1,
                      "type": "string"
                    },
                    "maxItems": 8,
                    "type": "array"
                  },
                  "stream": {
                    "type": "boolean"
                  },
                  "structured_output": {
                    "enum": [
                      "auto",
                      "native_strict",
                      "native_compatible",
                      "prompt"
                    ]
                  },
                  "system": {
                    "type": "string"
                  },
                  "temperature": {
                    "maximum": 2,
                    "minimum": 0,
                    "type": "number"
                  },
                  "tool_choice": {
                    "oneOf": [
                      {
                        "enum": [
                          "none",
                          "auto",
                          "required"
                        ]
                      },
                      {
                        "additionalProperties": false,
                        "properties": {
                          "tool": {
                            "minLength": 1,
                            "type": "string"
                          }
                        },
                        "required": [
                          "tool"
                        ],
                        "type": "object"
                      }
                    ]
                  },
                  "top_p": {
                    "maximum": 1,
                    "minimum": 0,
                    "type": "number"
                  },
                  "verbosity": {
                    "enum": [
                      "low",
                      "medium",
                      "high"
                    ]
                  }
                },
                "type": "object"
              },
              "tools": {
                "items": {
                  "type": "string"
                },
                "type": "array"
              }
            },
            "required": [
              "name",
              "kind",
              "instructions",
              "max_tool_calls_total"
            ],
            "type": "object"
          }
        ]
      },
      "type": "array"
    }
  },
  "required": [
    "prompt",
    "max_iterations",
    "max_tokens_total"
  ],
  "type": "object"
}
```

### `llm.catalog`

```json
{
  "additionalProperties": false,
  "properties": {
    "enabled_only": {
      "type": "boolean"
    },
    "model": {
      "type": "string"
    },
    "provider": {
      "type": "string"
    },
    "require": {
      "items": {
        "type": "string"
      },
      "type": "array"
    },
    "select": {
      "enum": [
        "providers",
        "models",
        "efforts"
      ]
    }
  },
  "required": [
    "select"
  ],
  "type": "object"
}
```

### `llm.choose`

```json
{
  "additionalProperties": false,
  "properties": {
    "context": {
      "items": {
        "oneOf": [
          {
            "type": "string"
          },
          {
            "additionalProperties": false,
            "properties": {
              "path": {
                "type": "string"
              },
              "resource": {
                "type": "string"
              },
              "select": {
                "type": "string"
              },
              "tag": {
                "type": "string"
              }
            },
            "required": [
              "resource"
            ],
            "type": "object"
          }
        ]
      },
      "type": "array"
    },
    "fallback_models": {
      "items": {
        "additionalProperties": false,
        "properties": {
          "cache_creation_input_cost_per_million_usd": {
            "minimum": 0,
            "type": "number"
          },
          "cache_read_input_cost_per_million_usd": {
            "minimum": 0,
            "type": "number"
          },
          "clear": {
            "items": {
              "enum": [
                "temperature",
                "top_p",
                "stop_sequences",
                "seed",
                "reasoning_effort",
                "tool_choice",
                "parallel_tool_calls",
                "verbosity"
              ]
            },
            "type": "array",
            "uniqueItems": true
          },
          "input_cost_per_million_usd": {
            "minimum": 0,
            "type": "number"
          },
          "model": {
            "minLength": 1,
            "type": "string"
          },
          "output_cost_per_million_usd": {
            "minimum": 0,
            "type": "number"
          },
          "provider": {
            "minLength": 1,
            "type": "string"
          },
          "web_search_call_cost_usd": {
            "minimum": 0,
            "type": "number"
          }
        },
        "required": [
          "provider",
          "model"
        ],
        "type": "object"
      },
      "maxItems": 8,
      "type": "array"
    },
    "max_iterations": {
      "minimum": 1,
      "type": "integer"
    },
    "max_tokens_total": {
      "minimum": 1,
      "type": "integer"
    },
    "media": {
      "items": {
        "additionalProperties": false,
        "properties": {
          "detail": {
            "enum": [
              "auto",
              "low",
              "high"
            ]
          },
          "kind": {
            "enum": [
              "image",
              "audio",
              "file",
              "video"
            ]
          },
          "media_type": {
            "type": "string"
          },
          "path": {
            "type": "string"
          }
        },
        "required": [
          "kind",
          "path",
          "media_type"
        ],
        "type": "object"
      },
      "maxItems": 16,
      "type": "array"
    },
    "model": {
      "additionalProperties": false,
      "properties": {
        "cache_creation_input_cost_per_million_usd": {
          "minimum": 0,
          "type": "number"
        },
        "cache_read_input_cost_per_million_usd": {
          "minimum": 0,
          "type": "number"
        },
        "clear": {
          "items": {
            "enum": [
              "temperature",
              "top_p",
              "stop_sequences",
              "seed",
              "reasoning_effort",
              "tool_choice",
              "parallel_tool_calls",
              "verbosity"
            ]
          },
          "type": "array",
          "uniqueItems": true
        },
        "input_cost_per_million_usd": {
          "minimum": 0,
          "type": "number"
        },
        "model": {
          "minLength": 1,
          "type": "string"
        },
        "output_cost_per_million_usd": {
          "minimum": 0,
          "type": "number"
        },
        "provider": {
          "minLength": 1,
          "type": "string"
        },
        "web_search_call_cost_usd": {
          "minimum": 0,
          "type": "number"
        }
      },
      "required": [
        "provider",
        "model"
      ],
      "type": "object"
    },
    "options": {
      "items": {
        "type": "string"
      },
      "type": "array"
    },
    "output_file": {
      "type": "string"
    },
    "prompt": {
      "type": "string"
    },
    "provider_web_search": {
      "additionalProperties": false,
      "properties": {
        "allowed_domains": {
          "items": {
            "type": "string"
          },
          "maxItems": 100,
          "type": "array"
        },
        "blocked_domains": {
          "items": {
            "type": "string"
          },
          "maxItems": 100,
          "type": "array"
        },
        "max_calls": {
          "description": "Hosted-search calls only; local function calls are excluded.",
          "minimum": 1,
          "type": "integer"
        },
        "search_context_size": {
          "enum": [
            "low",
            "medium",
            "high"
          ]
        },
        "user_location": {
          "additionalProperties": false,
          "properties": {
            "city": {
              "type": "string"
            },
            "country": {
              "type": "string"
            },
            "region": {
              "type": "string"
            },
            "timezone": {
              "type": "string"
            }
          },
          "type": "object"
        }
      },
      "type": "object"
    },
    "request": {
      "additionalProperties": false,
      "properties": {
        "context_overflow": {
          "enum": [
            "error",
            "truncate_head",
            "truncate_tail"
          ]
        },
        "max_context_bytes": {
          "minimum": 1,
          "type": "integer"
        },
        "max_context_tokens": {
          "minimum": 1,
          "type": "integer"
        },
        "max_media_bytes": {
          "minimum": 1,
          "type": "integer"
        },
        "max_tokens": {
          "minimum": 1,
          "type": "integer"
        },
        "parallel_tool_calls": {
          "type": "boolean"
        },
        "reasoning_effort": {
          "enum": [
            "none",
            "minimal",
            "low",
            "medium",
            "high",
            "xhigh",
            "max"
          ]
        },
        "requires": {
          "items": {
            "enum": [
              "tool_use",
              "json_schema",
              "structured_output_with_tools",
              "seed",
              "reasoning_effort",
              "image_input",
              "audio_input",
              "file_input",
              "streaming",
              "temperature",
              "top_p",
              "stop_sequences",
              "tool_choice",
              "parallel_tool_calls",
              "verbosity"
            ]
          },
          "type": "array",
          "uniqueItems": true
        },
        "retry_prompt": {
          "type": "string"
        },
        "seed": {
          "minimum": 0,
          "type": "integer"
        },
        "stop_sequences": {
          "items": {
            "maxLength": 1024,
            "minLength": 1,
            "type": "string"
          },
          "maxItems": 8,
          "type": "array"
        },
        "stream": {
          "type": "boolean"
        },
        "structured_output": {
          "enum": [
            "auto",
            "native_strict",
            "native_compatible",
            "prompt"
          ]
        },
        "system": {
          "type": "string"
        },
        "temperature": {
          "maximum": 2,
          "minimum": 0,
          "type": "number"
        },
        "tool_choice": {
          "oneOf": [
            {
              "enum": [
                "none",
                "auto",
                "required"
              ]
            },
            {
              "additionalProperties": false,
              "properties": {
                "tool": {
                  "minLength": 1,
                  "type": "string"
                }
              },
              "required": [
                "tool"
              ],
              "type": "object"
            }
          ]
        },
        "top_p": {
          "maximum": 1,
          "minimum": 0,
          "type": "number"
        },
        "verbosity": {
          "enum": [
            "low",
            "medium",
            "high"
          ]
        }
      },
      "type": "object"
    }
  },
  "required": [
    "prompt",
    "options",
    "max_iterations",
    "max_tokens_total"
  ],
  "type": "object"
}
```

### `llm.decide`

```json
{
  "$defs": {
    "content": {
      "allOf": [
        {
          "$ref": "#/$defs/literal"
        }
      ],
      "type": [
        "string",
        "object",
        "array"
      ]
    },
    "literal": {
      "anyOf": [
        {
          "$ref": "#/$defs/text"
        },
        {
          "type": [
            "null",
            "boolean",
            "number"
          ]
        },
        {
          "items": {
            "$ref": "#/$defs/literal"
          },
          "type": "array"
        },
        {
          "additionalProperties": {
            "$ref": "#/$defs/literal"
          },
          "propertyNames": {
            "$ref": "#/$defs/text"
          },
          "type": "object"
        }
      ]
    },
    "text": {
      "not": {
        "pattern": "\\{\\{|\\{%|\\{#"
      },
      "type": "string"
    }
  },
  "additionalProperties": false,
  "oneOf": [
    {
      "required": [
        "state"
      ]
    },
    {
      "required": [
        "state_from"
      ]
    }
  ],
  "properties": {
    "max_tokens": {
      "description": "Local total input plus output usage ceiling across decision attempts, not sent upstream. Validated failed-retry usage counts before another attempt. Independent of [llm].max_tokens, which limits chat output. No [llm] chat controls are inherited; run-wide budgets remain enforced.",
      "maximum": 4294967295,
      "minimum": 1,
      "type": "integer"
    },
    "model": {
      "additionalProperties": false,
      "properties": {
        "cache_creation_input_cost_per_million_usd": {
          "minimum": 0,
          "type": "number"
        },
        "cache_read_input_cost_per_million_usd": {
          "minimum": 0,
          "type": "number"
        },
        "input_cost_per_million_usd": {
          "minimum": 0,
          "type": "number"
        },
        "model": {
          "$ref": "#/$defs/text",
          "pattern": "\\S"
        },
        "output_cost_per_million_usd": {
          "minimum": 0,
          "type": "number"
        },
        "provider": {
          "$ref": "#/$defs/text",
          "pattern": "\\S"
        }
      },
      "required": [
        "provider",
        "model"
      ],
      "type": "object"
    },
    "questions": {
      "additionalProperties": {
        "oneOf": [
          {
            "additionalProperties": false,
            "properties": {
              "criteria": {
                "additionalProperties": false,
                "properties": {
                  "false": {
                    "$ref": "#/$defs/text"
                  },
                  "true": {
                    "$ref": "#/$defs/text"
                  }
                },
                "type": [
                  "object",
                  "null"
                ]
              },
              "instructions": {
                "$ref": "#/$defs/content"
              },
              "type": {
                "const": "noul"
              }
            },
            "required": [
              "type",
              "instructions"
            ],
            "type": "object"
          },
          {
            "additionalProperties": false,
            "properties": {
              "criteria": {
                "additionalProperties": {
                  "anyOf": [
                    {
                      "$ref": "#/$defs/text"
                    },
                    {
                      "type": "null"
                    }
                  ]
                },
                "maxProperties": 255,
                "minProperties": 2,
                "propertyNames": {
                  "$ref": "#/$defs/text"
                },
                "type": "object"
              },
              "instructions": {
                "$ref": "#/$defs/content"
              },
              "type": {
                "const": "choice"
              }
            },
            "required": [
              "type",
              "instructions",
              "criteria"
            ],
            "type": "object"
          },
          {
            "additionalProperties": false,
            "properties": {
              "criteria": {
                "items": {
                  "$ref": "#/$defs/text"
                },
                "maxItems": 255,
                "minItems": 2,
                "type": "array"
              },
              "instructions": {
                "$ref": "#/$defs/content"
              },
              "type": {
                "const": "score"
              }
            },
            "required": [
              "type",
              "instructions",
              "criteria"
            ],
            "type": "object"
          }
        ]
      },
      "minProperties": 1,
      "propertyNames": {
        "$ref": "#/$defs/text"
      },
      "type": "object"
    },
    "state": {
      "$ref": "#/$defs/content"
    },
    "state_from": {
      "$ref": "#/$defs/text",
      "description": "ValueBag path resolved at execution without template rendering.",
      "pattern": "^(inputs\\.[^.\\s]+(\\.[^.\\s]+)*|steps\\.[^.\\s]+\\.(output|status)(\\.[^.\\s]+)*|item(\\.[^.\\s]+)*)$"
    }
  },
  "required": [
    "model",
    "questions",
    "max_tokens"
  ],
  "type": "object"
}
```

### `llm.fill`

```json
{
  "additionalProperties": false,
  "properties": {
    "context": {
      "items": {
        "oneOf": [
          {
            "type": "string"
          },
          {
            "additionalProperties": false,
            "properties": {
              "path": {
                "type": "string"
              },
              "resource": {
                "type": "string"
              },
              "select": {
                "type": "string"
              },
              "tag": {
                "type": "string"
              }
            },
            "required": [
              "resource"
            ],
            "type": "object"
          }
        ]
      },
      "type": "array"
    },
    "fallback_models": {
      "items": {
        "additionalProperties": false,
        "properties": {
          "cache_creation_input_cost_per_million_usd": {
            "minimum": 0,
            "type": "number"
          },
          "cache_read_input_cost_per_million_usd": {
            "minimum": 0,
            "type": "number"
          },
          "clear": {
            "items": {
              "enum": [
                "temperature",
                "top_p",
                "stop_sequences",
                "seed",
                "reasoning_effort",
                "tool_choice",
                "parallel_tool_calls",
                "verbosity"
              ]
            },
            "type": "array",
            "uniqueItems": true
          },
          "input_cost_per_million_usd": {
            "minimum": 0,
            "type": "number"
          },
          "model": {
            "minLength": 1,
            "type": "string"
          },
          "output_cost_per_million_usd": {
            "minimum": 0,
            "type": "number"
          },
          "provider": {
            "minLength": 1,
            "type": "string"
          },
          "web_search_call_cost_usd": {
            "minimum": 0,
            "type": "number"
          }
        },
        "required": [
          "provider",
          "model"
        ],
        "type": "object"
      },
      "maxItems": 8,
      "type": "array"
    },
    "max_iterations": {
      "minimum": 1,
      "type": "integer"
    },
    "max_tokens_total": {
      "minimum": 1,
      "type": "integer"
    },
    "media": {
      "items": {
        "additionalProperties": false,
        "properties": {
          "detail": {
            "enum": [
              "auto",
              "low",
              "high"
            ]
          },
          "kind": {
            "enum": [
              "image",
              "audio",
              "file",
              "video"
            ]
          },
          "media_type": {
            "type": "string"
          },
          "path": {
            "type": "string"
          }
        },
        "required": [
          "kind",
          "path",
          "media_type"
        ],
        "type": "object"
      },
      "maxItems": 16,
      "type": "array"
    },
    "model": {
      "additionalProperties": false,
      "properties": {
        "cache_creation_input_cost_per_million_usd": {
          "minimum": 0,
          "type": "number"
        },
        "cache_read_input_cost_per_million_usd": {
          "minimum": 0,
          "type": "number"
        },
        "clear": {
          "items": {
            "enum": [
              "temperature",
              "top_p",
              "stop_sequences",
              "seed",
              "reasoning_effort",
              "tool_choice",
              "parallel_tool_calls",
              "verbosity"
            ]
          },
          "type": "array",
          "uniqueItems": true
        },
        "input_cost_per_million_usd": {
          "minimum": 0,
          "type": "number"
        },
        "model": {
          "minLength": 1,
          "type": "string"
        },
        "output_cost_per_million_usd": {
          "minimum": 0,
          "type": "number"
        },
        "provider": {
          "minLength": 1,
          "type": "string"
        },
        "web_search_call_cost_usd": {
          "minimum": 0,
          "type": "number"
        }
      },
      "required": [
        "provider",
        "model"
      ],
      "type": "object"
    },
    "output_file": {
      "type": "string"
    },
    "prompt": {
      "type": "string"
    },
    "provider_web_search": {
      "additionalProperties": false,
      "properties": {
        "allowed_domains": {
          "items": {
            "type": "string"
          },
          "maxItems": 100,
          "type": "array"
        },
        "blocked_domains": {
          "items": {
            "type": "string"
          },
          "maxItems": 100,
          "type": "array"
        },
        "max_calls": {
          "description": "Hosted-search calls only; local function calls are excluded.",
          "minimum": 1,
          "type": "integer"
        },
        "search_context_size": {
          "enum": [
            "low",
            "medium",
            "high"
          ]
        },
        "user_location": {
          "additionalProperties": false,
          "properties": {
            "city": {
              "type": "string"
            },
            "country": {
              "type": "string"
            },
            "region": {
              "type": "string"
            },
            "timezone": {
              "type": "string"
            }
          },
          "type": "object"
        }
      },
      "type": "object"
    },
    "request": {
      "additionalProperties": false,
      "properties": {
        "context_overflow": {
          "enum": [
            "error",
            "truncate_head",
            "truncate_tail"
          ]
        },
        "max_context_bytes": {
          "minimum": 1,
          "type": "integer"
        },
        "max_context_tokens": {
          "minimum": 1,
          "type": "integer"
        },
        "max_media_bytes": {
          "minimum": 1,
          "type": "integer"
        },
        "max_tokens": {
          "minimum": 1,
          "type": "integer"
        },
        "parallel_tool_calls": {
          "type": "boolean"
        },
        "reasoning_effort": {
          "enum": [
            "none",
            "minimal",
            "low",
            "medium",
            "high",
            "xhigh",
            "max"
          ]
        },
        "requires": {
          "items": {
            "enum": [
              "tool_use",
              "json_schema",
              "structured_output_with_tools",
              "seed",
              "reasoning_effort",
              "image_input",
              "audio_input",
              "file_input",
              "streaming",
              "temperature",
              "top_p",
              "stop_sequences",
              "tool_choice",
              "parallel_tool_calls",
              "verbosity"
            ]
          },
          "type": "array",
          "uniqueItems": true
        },
        "retry_prompt": {
          "type": "string"
        },
        "seed": {
          "minimum": 0,
          "type": "integer"
        },
        "stop_sequences": {
          "items": {
            "maxLength": 1024,
            "minLength": 1,
            "type": "string"
          },
          "maxItems": 8,
          "type": "array"
        },
        "stream": {
          "type": "boolean"
        },
        "structured_output": {
          "enum": [
            "auto",
            "native_strict",
            "native_compatible",
            "prompt"
          ]
        },
        "system": {
          "type": "string"
        },
        "temperature": {
          "maximum": 2,
          "minimum": 0,
          "type": "number"
        },
        "tool_choice": {
          "oneOf": [
            {
              "enum": [
                "none",
                "auto",
                "required"
              ]
            },
            {
              "additionalProperties": false,
              "properties": {
                "tool": {
                  "minLength": 1,
                  "type": "string"
                }
              },
              "required": [
                "tool"
              ],
              "type": "object"
            }
          ]
        },
        "top_p": {
          "maximum": 1,
          "minimum": 0,
          "type": "number"
        },
        "verbosity": {
          "enum": [
            "low",
            "medium",
            "high"
          ]
        }
      },
      "type": "object"
    },
    "schema": {
      "type": "string"
    }
  },
  "required": [
    "prompt",
    "max_iterations",
    "max_tokens_total"
  ],
  "type": "object"
}
```

### `llm.generate`

```json
{
  "additionalProperties": false,
  "properties": {
    "context": {
      "items": {
        "oneOf": [
          {
            "type": "string"
          },
          {
            "additionalProperties": false,
            "properties": {
              "path": {
                "type": "string"
              },
              "resource": {
                "type": "string"
              },
              "select": {
                "type": "string"
              },
              "tag": {
                "type": "string"
              }
            },
            "required": [
              "resource"
            ],
            "type": "object"
          }
        ]
      },
      "type": "array"
    },
    "fallback_models": {
      "items": {
        "additionalProperties": false,
        "properties": {
          "cache_creation_input_cost_per_million_usd": {
            "minimum": 0,
            "type": "number"
          },
          "cache_read_input_cost_per_million_usd": {
            "minimum": 0,
            "type": "number"
          },
          "clear": {
            "items": {
              "enum": [
                "temperature",
                "top_p",
                "stop_sequences",
                "seed",
                "reasoning_effort",
                "tool_choice",
                "parallel_tool_calls",
                "verbosity"
              ]
            },
            "type": "array",
            "uniqueItems": true
          },
          "input_cost_per_million_usd": {
            "minimum": 0,
            "type": "number"
          },
          "model": {
            "minLength": 1,
            "type": "string"
          },
          "output_cost_per_million_usd": {
            "minimum": 0,
            "type": "number"
          },
          "provider": {
            "minLength": 1,
            "type": "string"
          },
          "web_search_call_cost_usd": {
            "minimum": 0,
            "type": "number"
          }
        },
        "required": [
          "provider",
          "model"
        ],
        "type": "object"
      },
      "maxItems": 8,
      "type": "array"
    },
    "media": {
      "items": {
        "additionalProperties": false,
        "properties": {
          "detail": {
            "enum": [
              "auto",
              "low",
              "high"
            ]
          },
          "kind": {
            "enum": [
              "image",
              "audio",
              "file",
              "video"
            ]
          },
          "media_type": {
            "type": "string"
          },
          "path": {
            "type": "string"
          }
        },
        "required": [
          "kind",
          "path",
          "media_type"
        ],
        "type": "object"
      },
      "maxItems": 16,
      "type": "array"
    },
    "model": {
      "additionalProperties": false,
      "properties": {
        "cache_creation_input_cost_per_million_usd": {
          "minimum": 0,
          "type": "number"
        },
        "cache_read_input_cost_per_million_usd": {
          "minimum": 0,
          "type": "number"
        },
        "clear": {
          "items": {
            "enum": [
              "temperature",
              "top_p",
              "stop_sequences",
              "seed",
              "reasoning_effort",
              "tool_choice",
              "parallel_tool_calls",
              "verbosity"
            ]
          },
          "type": "array",
          "uniqueItems": true
        },
        "input_cost_per_million_usd": {
          "minimum": 0,
          "type": "number"
        },
        "model": {
          "minLength": 1,
          "type": "string"
        },
        "output_cost_per_million_usd": {
          "minimum": 0,
          "type": "number"
        },
        "provider": {
          "minLength": 1,
          "type": "string"
        },
        "web_search_call_cost_usd": {
          "minimum": 0,
          "type": "number"
        }
      },
      "required": [
        "provider",
        "model"
      ],
      "type": "object"
    },
    "output_file": {
      "type": "string"
    },
    "prompt": {
      "type": "string"
    },
    "provider_web_search": {
      "additionalProperties": false,
      "properties": {
        "allowed_domains": {
          "items": {
            "type": "string"
          },
          "maxItems": 100,
          "type": "array"
        },
        "blocked_domains": {
          "items": {
            "type": "string"
          },
          "maxItems": 100,
          "type": "array"
        },
        "max_calls": {
          "description": "Hosted-search calls only; local function calls are excluded.",
          "minimum": 1,
          "type": "integer"
        },
        "search_context_size": {
          "enum": [
            "low",
            "medium",
            "high"
          ]
        },
        "user_location": {
          "additionalProperties": false,
          "properties": {
            "city": {
              "type": "string"
            },
            "country": {
              "type": "string"
            },
            "region": {
              "type": "string"
            },
            "timezone": {
              "type": "string"
            }
          },
          "type": "object"
        }
      },
      "type": "object"
    },
    "request": {
      "additionalProperties": false,
      "properties": {
        "context_overflow": {
          "enum": [
            "error",
            "truncate_head",
            "truncate_tail"
          ]
        },
        "max_context_bytes": {
          "minimum": 1,
          "type": "integer"
        },
        "max_context_tokens": {
          "minimum": 1,
          "type": "integer"
        },
        "max_media_bytes": {
          "minimum": 1,
          "type": "integer"
        },
        "max_tokens": {
          "minimum": 1,
          "type": "integer"
        },
        "parallel_tool_calls": {
          "type": "boolean"
        },
        "reasoning_effort": {
          "enum": [
            "none",
            "minimal",
            "low",
            "medium",
            "high",
            "xhigh",
            "max"
          ]
        },
        "requires": {
          "items": {
            "enum": [
              "tool_use",
              "json_schema",
              "structured_output_with_tools",
              "seed",
              "reasoning_effort",
              "image_input",
              "audio_input",
              "file_input",
              "streaming",
              "temperature",
              "top_p",
              "stop_sequences",
              "tool_choice",
              "parallel_tool_calls",
              "verbosity"
            ]
          },
          "type": "array",
          "uniqueItems": true
        },
        "retry_prompt": {
          "type": "string"
        },
        "seed": {
          "minimum": 0,
          "type": "integer"
        },
        "stop_sequences": {
          "items": {
            "maxLength": 1024,
            "minLength": 1,
            "type": "string"
          },
          "maxItems": 8,
          "type": "array"
        },
        "stream": {
          "type": "boolean"
        },
        "structured_output": {
          "enum": [
            "auto",
            "native_strict",
            "native_compatible",
            "prompt"
          ]
        },
        "system": {
          "type": "string"
        },
        "temperature": {
          "maximum": 2,
          "minimum": 0,
          "type": "number"
        },
        "tool_choice": {
          "oneOf": [
            {
              "enum": [
                "none",
                "auto",
                "required"
              ]
            },
            {
              "additionalProperties": false,
              "properties": {
                "tool": {
                  "minLength": 1,
                  "type": "string"
                }
              },
              "required": [
                "tool"
              ],
              "type": "object"
            }
          ]
        },
        "top_p": {
          "maximum": 1,
          "minimum": 0,
          "type": "number"
        },
        "verbosity": {
          "enum": [
            "low",
            "medium",
            "high"
          ]
        }
      },
      "type": "object"
    }
  },
  "required": [
    "prompt"
  ],
  "type": "object"
}
```

### `llm.repair`

```json
{
  "additionalProperties": false,
  "properties": {
    "context": {
      "items": {
        "oneOf": [
          {
            "type": "string"
          },
          {
            "additionalProperties": false,
            "properties": {
              "path": {
                "type": "string"
              },
              "resource": {
                "type": "string"
              },
              "select": {
                "type": "string"
              },
              "tag": {
                "type": "string"
              }
            },
            "required": [
              "resource"
            ],
            "type": "object"
          }
        ]
      },
      "type": "array"
    },
    "fallback_models": {
      "items": {
        "additionalProperties": false,
        "properties": {
          "cache_creation_input_cost_per_million_usd": {
            "minimum": 0,
            "type": "number"
          },
          "cache_read_input_cost_per_million_usd": {
            "minimum": 0,
            "type": "number"
          },
          "clear": {
            "items": {
              "enum": [
                "temperature",
                "top_p",
                "stop_sequences",
                "seed",
                "reasoning_effort",
                "tool_choice",
                "parallel_tool_calls",
                "verbosity"
              ]
            },
            "type": "array",
            "uniqueItems": true
          },
          "input_cost_per_million_usd": {
            "minimum": 0,
            "type": "number"
          },
          "model": {
            "minLength": 1,
            "type": "string"
          },
          "output_cost_per_million_usd": {
            "minimum": 0,
            "type": "number"
          },
          "provider": {
            "minLength": 1,
            "type": "string"
          },
          "web_search_call_cost_usd": {
            "minimum": 0,
            "type": "number"
          }
        },
        "required": [
          "provider",
          "model"
        ],
        "type": "object"
      },
      "maxItems": 8,
      "type": "array"
    },
    "media": {
      "items": {
        "additionalProperties": false,
        "properties": {
          "detail": {
            "enum": [
              "auto",
              "low",
              "high"
            ]
          },
          "kind": {
            "enum": [
              "image",
              "audio",
              "file",
              "video"
            ]
          },
          "media_type": {
            "type": "string"
          },
          "path": {
            "type": "string"
          }
        },
        "required": [
          "kind",
          "path",
          "media_type"
        ],
        "type": "object"
      },
      "maxItems": 16,
      "type": "array"
    },
    "mode": {
      "enum": [
        "text",
        "patch"
      ],
      "type": "string"
    },
    "model": {
      "additionalProperties": false,
      "properties": {
        "cache_creation_input_cost_per_million_usd": {
          "minimum": 0,
          "type": "number"
        },
        "cache_read_input_cost_per_million_usd": {
          "minimum": 0,
          "type": "number"
        },
        "clear": {
          "items": {
            "enum": [
              "temperature",
              "top_p",
              "stop_sequences",
              "seed",
              "reasoning_effort",
              "tool_choice",
              "parallel_tool_calls",
              "verbosity"
            ]
          },
          "type": "array",
          "uniqueItems": true
        },
        "input_cost_per_million_usd": {
          "minimum": 0,
          "type": "number"
        },
        "model": {
          "minLength": 1,
          "type": "string"
        },
        "output_cost_per_million_usd": {
          "minimum": 0,
          "type": "number"
        },
        "provider": {
          "minLength": 1,
          "type": "string"
        },
        "web_search_call_cost_usd": {
          "minimum": 0,
          "type": "number"
        }
      },
      "required": [
        "provider",
        "model"
      ],
      "type": "object"
    },
    "output_file": {
      "type": "string"
    },
    "prompt": {
      "type": "string"
    },
    "provider_web_search": {
      "additionalProperties": false,
      "properties": {
        "allowed_domains": {
          "items": {
            "type": "string"
          },
          "maxItems": 100,
          "type": "array"
        },
        "blocked_domains": {
          "items": {
            "type": "string"
          },
          "maxItems": 100,
          "type": "array"
        },
        "max_calls": {
          "description": "Hosted-search calls only; local function calls are excluded.",
          "minimum": 1,
          "type": "integer"
        },
        "search_context_size": {
          "enum": [
            "low",
            "medium",
            "high"
          ]
        },
        "user_location": {
          "additionalProperties": false,
          "properties": {
            "city": {
              "type": "string"
            },
            "country": {
              "type": "string"
            },
            "region": {
              "type": "string"
            },
            "timezone": {
              "type": "string"
            }
          },
          "type": "object"
        }
      },
      "type": "object"
    },
    "request": {
      "additionalProperties": false,
      "properties": {
        "context_overflow": {
          "enum": [
            "error",
            "truncate_head",
            "truncate_tail"
          ]
        },
        "max_context_bytes": {
          "minimum": 1,
          "type": "integer"
        },
        "max_context_tokens": {
          "minimum": 1,
          "type": "integer"
        },
        "max_media_bytes": {
          "minimum": 1,
          "type": "integer"
        },
        "max_tokens": {
          "minimum": 1,
          "type": "integer"
        },
        "parallel_tool_calls": {
          "type": "boolean"
        },
        "reasoning_effort": {
          "enum": [
            "none",
            "minimal",
            "low",
            "medium",
            "high",
            "xhigh",
            "max"
          ]
        },
        "requires": {
          "items": {
            "enum": [
              "tool_use",
              "json_schema",
              "structured_output_with_tools",
              "seed",
              "reasoning_effort",
              "image_input",
              "audio_input",
              "file_input",
              "streaming",
              "temperature",
              "top_p",
              "stop_sequences",
              "tool_choice",
              "parallel_tool_calls",
              "verbosity"
            ]
          },
          "type": "array",
          "uniqueItems": true
        },
        "retry_prompt": {
          "type": "string"
        },
        "seed": {
          "minimum": 0,
          "type": "integer"
        },
        "stop_sequences": {
          "items": {
            "maxLength": 1024,
            "minLength": 1,
            "type": "string"
          },
          "maxItems": 8,
          "type": "array"
        },
        "stream": {
          "type": "boolean"
        },
        "structured_output": {
          "enum": [
            "auto",
            "native_strict",
            "native_compatible",
            "prompt"
          ]
        },
        "system": {
          "type": "string"
        },
        "temperature": {
          "maximum": 2,
          "minimum": 0,
          "type": "number"
        },
        "tool_choice": {
          "oneOf": [
            {
              "enum": [
                "none",
                "auto",
                "required"
              ]
            },
            {
              "additionalProperties": false,
              "properties": {
                "tool": {
                  "minLength": 1,
                  "type": "string"
                }
              },
              "required": [
                "tool"
              ],
              "type": "object"
            }
          ]
        },
        "top_p": {
          "maximum": 1,
          "minimum": 0,
          "type": "number"
        },
        "verbosity": {
          "enum": [
            "low",
            "medium",
            "high"
          ]
        }
      },
      "type": "object"
    },
    "source": {
      "type": "string"
    },
    "target": {
      "type": "string"
    }
  },
  "required": [
    "prompt"
  ],
  "type": "object"
}
```

### `mcp.call`

```json
{
  "additionalProperties": false,
  "properties": {
    "arguments": {
      "type": "object"
    },
    "cleanup_failure": {
      "default": "preserve_execution",
      "enum": [
        "preserve_execution",
        "fail_fast"
      ],
      "type": "string"
    },
    "input_schema": {},
    "on_authorization_required": {
      "enum": [
        "fail",
        "wait",
        "degrade"
      ],
      "type": "string"
    },
    "optional": {
      "type": "boolean"
    },
    "output_schema": {},
    "server": {
      "type": "string"
    },
    "side_effects": {
      "type": "boolean"
    },
    "timeout_seconds": {
      "minimum": 1,
      "type": "integer"
    },
    "tool": {
      "type": "string"
    }
  },
  "required": [
    "server",
    "tool"
  ],
  "type": "object"
}
```

### `patch`

```json
{
  "additionalProperties": false,
  "properties": {
    "edits": {
      "items": {
        "additionalProperties": false,
        "properties": {
          "anchor": {
            "type": "string"
          },
          "lines": {
            "items": {
              "type": "string"
            },
            "type": "array"
          },
          "op": {
            "enum": [
              "replace",
              "append",
              "prepend"
            ],
            "type": "string"
          }
        },
        "required": [
          "op",
          "anchor"
        ],
        "type": "object"
      },
      "maxItems": 128,
      "minItems": 1,
      "type": "array"
    },
    "expected_base_sha256": {
      "type": "string"
    },
    "target": {
      "type": "string"
    }
  },
  "required": [
    "target",
    "expected_base_sha256",
    "edits"
  ],
  "type": "object"
}
```

### `read_anchored`

```json
{
  "additionalProperties": false,
  "properties": {
    "limit": {
      "default": 200,
      "maximum": 2000,
      "minimum": 1,
      "type": "integer"
    },
    "offset": {
      "minimum": 1,
      "type": "integer"
    },
    "path": {
      "type": "string"
    }
  },
  "required": [
    "path"
  ],
  "type": "object"
}
```

### `render`

```json
{
  "additionalProperties": false,
  "properties": {
    "output_file": {
      "type": "string"
    },
    "template": {
      "type": "string"
    }
  },
  "required": [
    "template",
    "output_file"
  ],
  "type": "object"
}
```

### `transform`

```json
{
  "additionalProperties": false,
  "properties": {
    "remove_source": {
      "type": "boolean"
    },
    "secrets": {
      "items": {
        "type": "string"
      },
      "type": "array"
    },
    "source": {
      "type": "string"
    },
    "target": {
      "type": "string"
    },
    "transform": {
      "enum": [
        "inject_secrets",
        "json_pretty",
        "json_compact",
        "toml_to_json",
        "json_to_toml",
        "json_merge",
        "base64_decode",
        "base64_encode",
        "zip"
      ],
      "type": "string"
    },
    "unix_mode": {
      "pattern": "^0[6-7][0-7]{2}$",
      "type": "string"
    },
    "with": {
      "type": "string"
    }
  },
  "required": [
    "transform",
    "source",
    "target"
  ],
  "type": "object"
}
```

### `write`

```json
{
  "additionalProperties": false,
  "properties": {
    "content": {
      "type": "string"
    },
    "output_file": {
      "type": "string"
    },
    "unix_mode": {
      "pattern": "^0[6-7][0-7]{2}$",
      "type": "string"
    }
  },
  "required": [
    "output_file",
    "content"
  ],
  "type": "object"
}
```
<!-- step-schemas:end -->

`fail`
: Fail intentionally with `content`.

## `on_fail`

Supported strategies:

- `{ action = "fail" }`
- `{ action = "route", to = "node_id" }`
- `{ action = "ask_user" }`
- `{ action = "regenerate", max_attempts = 2, on_exhausted = { action = "fail" } }`
- `{ action = "repair", repair = "node_id", recheck = "node_id",
  max_attempts = 2, on_exhausted = { action = "fail" } }`

Repair and regenerate exhaustion support `fail`, `route`, and a typed
`ask_user` action. `ask_user` accepts an optional `title` and the same `fields`
array as normal input stages; when fields are omitted qcg supplies one required
text field. Answers are durable and resume through the normal run boundary.

## Agent Tools

Every declaration has a unique non-empty `name`, a `kind`, and an optional
`description`. `llm.agent` accepts these closed tool variants. `fs.read`
requires `permissions.fs_read` to include `workspace`, `fs.write` requires
`permissions.fs_write`, and `fs.patch` requires both because it anchors
against the current file contents.

- `fs.write`: `path_prefix`, plus an optional `input_schema`. Creates or
  replaces whole files; prefer `fs.patch` for edits to existing files.
- `fs.read`: `path_prefix`, plus an optional `input_schema`. Model-visible
  input is `{path, offset?, limit?}` and the result carries hash-anchored
  lines plus `base_sha256` for a later `fs.patch` call.
- `fs.patch`: `path_prefix`, plus an optional `input_schema`. Model-visible
  input is `{path, expected_base_sha256, edits}` with `edits` as
  `{op, anchor, lines}` items. Approval binds `path`, the expected base,
  and the canonical edits (`fspatch-v1`). The model's own edit mistakes come
  back as tool results instead of failing the node: a call with the wrong
  shape (a missing or unknown op, a missing anchor, missing or non-string
  lines), a malformed anchor, an empty edit list, two edits on one line, a
  stale anchor (with remaps), an anchor that names a missing line, and a
  file that changed under the model. Everything the call itself determines
  is checked before the approval — its shape, its anchors, its edit list,
  and the contract's limits — so a call that cannot apply never spends the
  user's confirmation; only the failures that need the file itself, such as
  a stale anchor or a changed file, are found when the patch applies. Limit
  violations stay fatal, because no correction satisfies them.
- `command`: a fixed `command`, plus an optional `input_schema`.
- `http`: fixed `methods` and `hosts`, plus an optional `input_schema`.
- `ask_user`: an optional `input_schema` for a runtime-generated form.
- `web.search`: an opt-in search profile selected from the unified
  `providers.toml` registry. Its model-visible input is always the closed
  `{query, limit?}` schema and cannot be replaced.
- `mcp`: a fixed tool binding into one generic `[[mcp_server]]` profile, plus an
  optional `destinations` narrowing list. Its optional contract `description`
  is the model-facing tool description; when omitted, qcg supplies a generic
  description naming the server and remote tool. Remote `tools/list` titles
  and descriptions are not forwarded. The model-visible input schema is
  discovered at run time and [refreshed on supported tool-list notifications](llm-provider-guide.md#agent-mcp-tool-catalogs).
  This binding and any qcg confirmation authorize the invocation, not the
  server's downstream object-level effects; those depend on server semantics
  and credential scope.
  Enforce object permissions with server-side authorization and least-privilege
  credentials ([MCP server profiles](llm-provider-guide.md#mcp-server-profiles)).
- `agent`: a bounded specialist with `instructions`, an allowlist of sibling
  `tools`, invocation bound `max_calls`, `max_iterations`, `max_tokens_total`, required
  `max_tool_calls_total`, optional `input_schema` and package-relative
  `output_schema`, an optional `model`, typed `on_failure`, and an optional
  `handoff`. Its token allowance spans model turns in one invocation; equality
  can finish the current valid response but cannot fund another turn. Each
  specialist invocation receives its own allowance; its spent total also
  blocks another model turn before dispatch. Specialist agents cannot delegate
  other agent tools. The optional specialist
  `request.system` is followed by `instructions` as system text, and delegated
  arguments are sent as user content. When `output_schema` is set, provider-native
  structured output is used when supported and the result is always validated
  locally; without a schema, plain-text final output is retained as `{text: ...}`.
  A normal result is returned to the parent as agent-as-tool data;
  `handoff = true` makes the specialist result the node's final output.
- `skill`: activates declared `skill` or `skill_library` resources by name.
  The tool description carries the `{name, description}` catalog, and the
  model-visible input is `{skill, file?}` where `skill` is an enum of the
  discovered names. Activation returns the skill instructions plus its
  bundled resource listing (paths only); `file` reads one skill-relative
  reference on demand. The tool is read-only, never grants permissions, and
  `max_calls` defaults to `4`.

`on_failure.default` and `on_failure.by_code` select `return_error` or `fail`.
The default is `return_error`, so a recoverable specialist failure becomes a
closed `{isError, agent, error: {code, message, retryable, call_number, limits}}`
tool result and the parent can
continue, retry, or choose another declared tool. The error also carries a
`retryable` flag and the effective specialist limits. Invalid specialist arguments,
specialist input guardrail rejection, and specialist execution failures use the same
policy-controlled result path. `max_calls` bounds
parent-driven retries independently; each invocation receives fresh iteration,
token, and tool-call budgets. `retryable` is true only while the failure is recoverable
and every relevant parent and specialist bound permits another invocation. Token, tool-call, iteration,
validation, provider, guardrail, and tool failures have distinct codes.
Run-wide budget exhaustion and cancellation always propagate; contracts cannot
override these execution boundaries. Resuming a run also requires the exact
contract digest recorded in its journal. A changed digest, including changed
resource limits, is refused before further execution; qcg has no supported
same-run budget-amendment mechanism, and this refusal does not reset spent
accounting or authorize continuation under new limits. A future amendment
requires an explicit, authenticated host-authorization mechanism; caller-supplied
contract changes are not authorization.

`max_tool_calls_total` bounds all tool calls made by one `llm.agent` node and
defaults to `32` when omitted.

An `llm.agent` node may also declare `schema`, using the same package-relative
JSON Schema path as `llm.fill`. Invalid final responses consume another bounded
agent turn with explicit validation feedback; token-limit and refusal stop
reasons are failures rather than partial successes.

`guardrails` is an ordered array of named checks for `input`, `output`,
`tool_input`, or `tool_output`. A tool-stage check may select one declared
tool. qcg ships `regex_deny` (`params.pattern`), `json_schema`
(`params.schema`), and `command` (`params.command`). The `command` kind is the
external extension boundary: it sends the inspected value as JSON on stdin and
accepts a typed pass, violation, or error JSON object on stdout. Every
evaluation is journaled without the inspected value. A
violating guardrail with `tripwire = true` terminates the node immediately.
Shape validation, secret scanning, and `tool_output` guardrails check shape
and secrecy, not correctness: a plausible-but-wrong tool value that satisfies
its schema passes undetected. Correctness verification stays generator policy:
add a mandatory check only where its cost is justified — a same-context
re-check, a bounded specialist verifier (`handoff = false`), or a `check.*`
step after side-effect-free tool calls. Once such a check flags a suspect
value, `on_failure = "return_error"` returns it as a tool error for the parent
to handle, while `fail`/`tripwire` stops the node; without such a check, a
schema-valid wrong value continues under either setting. Effect checks need state, not just shape: a duplicated non-idempotent write and an extra persisted file both pass closed-schema shape checks, a crash-after-commit restore that mints a fresh key duplicates the ledger while the same key dedups, and a reused single-use token passes stateless validation while a stateful revocation list rejects it. Where effect correctness matters, assert cardinality and consumption state (ledger count, revocation/consumption check) alongside field shape and bind retries to the same idempotency key.
Executors return typed configuration/evaluation errors and typed violations.
`on_error = "fail"` propagates an executor error; `on_error = "block"` converts
it into a policy violation. Both paths emit structured events with stable code,
kind, message, policy, and violation details so clients can handle them without
parsing strings.

Node-level `model.provider` and `model.model` may be templates. They are
resolved from the durable run variables immediately before each request, then
the selected provider and its required capabilities are validated. This lets a
contract ask the operator to select an explicitly configured model without an
implicit fallback.

### Web search

`web.search` is implemented by the qcg agent harness and is independent of the
selected LLM provider. The model decides whether to call it, but cannot select
the provider's HTTP method, endpoint, headers, response mapping, or request
body. Search is enabled only when the contract declares this tool. The
selected `[[search_provider]]` row is explicit; there is no implicit search
profile or fallback. Selection is either the tool's `provider` or an explicit
`[default].search` entry in the registry; when neither exists, validation fails.

```toml
[[flow.params.tools]]
name = "search_web"
kind = "web.search"
description = "Search public documentation when current information is needed"
provider = "tinyfish-api"
max_results = 5
max_calls = 3

[permissions]
network = ["api.search.tinyfish.ai"]
```

The search-specific contract fields are `provider`, `max_results`, and
`max_calls`. `provider` names a `[[search_provider]]` row; it is required when
no explicit default is configured. `max_results` defaults to `5` and is limited by the deployment's
`[operational_limits].web_search_results` (default ceiling `20`), and
`max_calls` defaults to `3` and is limited by
`[operational_limits].agent_tool_calls` (default ceiling `10`). The
selected registry row owns the endpoint, query parameters, fixed headers, RFC
6901 result mapping, and authentication. Those transport fields are not valid
inline contract fields. The bundled API-key REST profile is named
`tinyfish-api`; it is separate from the OAuth MCP profile named `tinyfish`.
The `exa-public` and `parallel-public` MCP profiles are anonymous public
research endpoints shipped in `providers.toml`; their embedded defaults remain
registered even when no `providers.toml` exists. A deployment can tune or
disable them under `[public_mcp_server.<id>]` without code changes. A contract
still binds exact MCP tools and grants the corresponding hosts explicitly.
Their ids are reserved and cannot be declared as ordinary `[[mcp_server]]`
rows.

The API key is read from the selected profile's `api_key_env` and injected into
its configured authentication header at run time. It is not a generator
secret and must not appear in `qcg.toml`, prompts, resources, URLs, query
parameters, or generated artifacts. A missing profile or credential fails
explicitly; qcg does not silently select another profile. Credentialed remote
profiles require HTTPS and do not follow redirects.

Results are reduced to `title`, `url`, and `snippet`, bounded by the declared
result limit, ranked in provider order, and marked with
`content_trust = "untrusted"`. Titles are limited to 512 characters and
snippets to 4096; oversized or incorrectly typed fields fail explicitly.
Search result URLs must be absolute HTTP(S) URLs without embedded credentials.
Search result URLs are citations, not an implicit permission to fetch those
pages; fetching page content requires a separately declared `http` tool and
network permission.

Each tool declaration must be a subset of `[permissions]`, and each tool call is
checked against the declared tool and the same runtime permission gateways as
deterministic steps.
Agent `http` calls do not follow redirects. Methods other than `GET` and `HEAD`
also pass through the declared side-effect confirmation policy.

### MCP tools

An MCP declaration binds one model-visible alias to one configured server and
one remote tool:

```toml
[[flow.params.tools]]
name = "lookup"
kind = "mcp"
description = "Look up a record when the request needs current data"
server = "my-tools"
tool = "lookup"
max_calls = 3
side_effects = false

[permissions]
network = ["mcp.example.com"]
side_effects = "none"
```

The required fields are `name`, `kind`, `server`, and `tool`. `server` must
match either a built-in public profile or an `[[mcp_server]]` row in the
selected `providers.toml`; `tool` is the remote MCP name and is never chosen by
the model. `max_calls` defaults to 3 and is limited by the deployment's
`[operational_limits].agent_tool_calls` (default ceiling 10). For OAuth discovery,
`llm.agent` accepts `on_authorization_required = "fail" | "wait" | "degrade"`;
the default is `fail`. The policy applies only to typed MCP authorization
prerequisites. `wait` returns an empty authorization form; resume repeats
server discovery and authorization checks, and the form answer is not
credentials or proof of authorization. `degrade` omits aliases for unavailable
servers; it refuses to continue if a saved checkpoint has a pending MCP call
to one of those servers. The durable `mcp_authorization_required` record
includes the affected server, phase, selected action, and provenance.
`side_effects`
defaults to `true`; set it to `false` only for a known read-only operation. A
true value routes the call through the
contract's `[permissions].side_effects` policy: `none` denies it, `confirm`
and `dry_run_first` create the normal HITL boundary, and `allowed` permits it.
Each confirmation id binds the exact operation digest plus scope:
`content` scope uses `<node>:<kind>:<operation_digest>` (3 parts),
`invocation` scope (default) uses
`<node>:<kind>:<operation_digest>:<invocation_hash>` (4 parts, with
`invocation_hash` = hex SHA-256 over the invocation id), so approving target
A never authorizes a regenerated target B. Node-wide
bulk approvals do not exist: every approval authorizes exactly one
operation digest (plus one invocation under `invocation` scope).

For Streamable HTTP, every host in the profile's `allowed_hosts` (hosts only; IPv6 literals in bracketed form `"[2001:db8::1]"`) must also be
listed in `permissions.network`. For stdio, the complete profile `command`
vector must be listed in `permissions.commands`. qcg opens a separate MCP
protocol session for each run, even though OAuth credentials and token refresh
state are shared by the process-level profile runtime.

Server-side fetch destinations are a second, independent ceiling: every
whole-value absolute HTTP(S), protocol-relative `//host/path`, and
schemeless hostname/IP target strings anywhere in the tool arguments contribute
their lowercased host. Known URL/URI/host/hostname/target and common
href/link/domain/endpoint/website/destination/site slots reject ambiguous values. Each extracted
host must be listed in the profile's operator-owned `allowed_destinations`
(exact match or `"*"`, hosts only with IPv6 literals in bracketed form
`"[2001:db8::1]"`, never full URLs). The default is empty, so genuine host-free
calls (for example `{"query":"rust"}`) pass while fetch targets are refused
until the operator allows their host
in `providers.toml`. The server endpoint host never implies destination rights:
listing `mcp.exa.ai` does not authorize fetching `example.com`. The check runs
both at argument validation and at execution before any guard or remote touch,
applies to stdio servers too, and is `Refused` (fail-closed) with the extracted
hosts journaled in plaintext alongside the existing argument summary; resume
recomputes the extraction and refuses on mismatch, and tightening the policy
applies retroactively to resumed calls.

The server row may also declare `non_network_tools` (default empty): exact
remote tool names the operator has verified never fetch URLs or hosts. Only
those tools skip destination extraction at validation and execution, bypassing
the ceiling, narrowing, decider, and ambiguity checks. This applies to both
agent `mcp` tools and direct `mcp.call` steps using the exact remote name;
all other tools keep the fail-closed path above. This is an operator
trust assertion about the remote tool implementation — qcg cannot re-check a
server-side fetch — so declare only verified tools; a dotted non-URL argument
such as `report.md` stays a classified host for undeclared tools.

An `mcp` tool may also declare `destinations = ["example.com"]` to narrow the
operator ceiling per tool. Absent (default) inherits the ceiling; an explicit
list allows only those hosts with an empty list meaning query-only (any
extracted host is refused). Entries are canonical hosts only, never `"*"` or
URLs, and each entry must sit within the server's `allowed_destinations`. The
narrowing is checked both at validation and at execution alongside the ceiling
with `Refused` denials naming the tool destinations; it is pinned to the run's
contract version while ceiling tightening still applies retroactively. When
enumeration cannot cover the reach, the row may configure a fallback-only
`destination_decider` command plus `destination_decider_timeout_seconds`
(default 5, bounded 1..=10): on a static miss the narrowing would still admit,
the execution gate hands hosts-only `{v,server,tool,hosts}` to operator policy
and requires strict `{v,allow}` on stdout, denying on unset, failure, timeout,
non-zero exit, or malformed output. The binary must itself be allowed through
`permissions.commands`; verdicts are journaled as `mcp_destination_decision`
and resumes re-invoke fresh. Both the agent `mcp` tool path and the
deterministic `mcp.call` step share this fallback; unset keeps the static
ceiling exactly.

Before the first model request, qcg connects to each declared MCP server and
discovers its `tools/list` schema. That input schema is authoritative for
argument validation; untrusted descriptions, titles, defaults, examples, and
comments are removed from the model-facing schema. If the server advertises an
`outputSchema`, qcg validates the returned `structuredContent` against it.
Internal JSON Schema references and composition keywords are supported;
external references are rejected instead of being resolved over the network
or from the filesystem.
MCP result text remains untrusted data and is scanned for declared secret
values before it is returned to the model. Discovery follows the profile's
`tools_list_page_limit` (default 100 pages, bounded 1..=1000); each input and
output schema is limited to 256 KiB, and `max_response_bytes` limits MCP
protocol and OAuth HTTP response bodies, including metadata,
client-registration, and token replies. The same profile limit covers the
cumulative UTF-8 size of cursor history retained for cycle detection during
tool discovery and the compact JSON byte size of outbound `tools/call`
`arguments` for both agent tools and direct `mcp.call` steps. Direct-step
arguments are measured after template rendering. Oversized objects are rejected
before sending `tools/call`; the argument limit excludes the surrounding
JSON-RPC request.

The profile's `timeout_seconds` (120 seconds by default) bounds MCP
connection setup and operations, which honor the run cancellation token.
`tools/list` shares one deadline across credential reads and pagination. A tool
call shares one deadline across credential reads, `tools/call`, and any task
polling. If the deadline expires with a known pending task, the call returns a
timeout and starts best-effort `tasks/cancel`; session close can wait up to 5
seconds for this cleanup. Protocol sessions close when the run ends; a run
cancelled through the API therefore cancels in-flight MCP discovery or calls as
well as the LLM loop.

Each MCP profile explicitly selects the `initialize` lifecycle or the 2026-07-28
`server/discover` lifecycle. Custom profiles default to `discover`, while known
public profiles are pinned to their verified lifecycle. Both advertise the Tasks
extension; only `server/discover` advertises form and URL elicitation because
URL requests use MRTR `input_required` results. Form and URL elicitation use the
ordinary durable pause/resume boundary, including in agent MCP tools. URL
requests require a live user choice and are never fetched or opened automatically
by qcg. Direct elicitation responses return to the original call. A polled Tasks
request uses a private owner-only sidecar to resume the same receiver-issued task
with `tasks/get`; the raw request and projected form question stay private
there, and the accepted answer is bound to the exact request shown to the user.
`tasks/update` is sent only if the current request is unchanged; a changed URL,
message, or form schema under the same ID becomes a new question.
qcg never reissues the tool call to recover a task. Missing, corrupt, expired, or
ambiguous task continuations fail closed without automatic replay. Other methods
and modes fail explicitly; client sampling and roots are not exposed. See the
[LLM provider guide](llm-provider-guide.md) for the consent flow.
Side-effect journals contain only argument names, encoded size, the argument
digest, and the extracted destination hosts — never raw MCP argument values.

## `[outputs]`

Declare primary artifacts on the producing flow node so the path has one source
of truth:

```toml
[[flow]]
id = "write_report"
type = "write"
artifact = { label = "Report", description = "Generated analysis report", preview = "text", required = true, mime = "text/markdown" }

[flow.params]
output_file = "report.md"
content = "..."
```

`artifact` metadata is valid only when the step has a statically identifiable
`output_file`, `target`, or `destination`. Use `[[outputs.extras]]` only for
additional files selected by a workspace-relative `glob`:

```toml
[[outputs.extras]]
glob = "reports/**/*.json"
label = "Report data"
required = false
```

Artifacts are collected from the run workspace and hashed in `outputs.json`.
The manifest lists unique collected paths in lexicographic order.
`description` is displayed by clients. `preview` is `auto`, `text`,
`image`, `html`, `json`, `markdown`, `pdf`, `audio`, `video`, or `none`; it controls
browser presentation and must be compatible with the artifact MIME type.
Symlinks and paths that resolve outside the workspace are rejected.

## `[runtime]`, `[budget]`, `[failure]`, `[journal]`, `[assets]`

These sections are parsed as policy/display surfaces for generators. Unknown
fields are rejected when their structs define a closed schema.

`[runtime]`
:: Single source for command, HTTP, file, and template limits:
   `command_timeout_seconds`, `command_input_limit_bytes`,
   `command_output_limit_bytes`, `http_timeout_seconds`,
   `http_body_limit_bytes`, `http_redirect_limit`, `file_input_limit_bytes`,
   `file_count_limit`, `input_total_limit_bytes`, `output_file_limit_bytes`,
   `output_total_limit_bytes`,
   `output_artifact_limit`, `patch_hunks_limit`, `patch_bytes_limit`,
   `template_source_limit_bytes`,
   `template_context_limit_bytes`, `journal_scan_window_bytes`,
   `journal_event_limit_bytes`, `journal_total_limit_bytes`,
   `journal_event_count_limit`,
   `state_limit_bytes`, `template_output_limit_bytes`, and `template_fuel`.
   For `file_count_limit`, `output_file_limit_bytes`, `output_total_limit_bytes`,
   and `output_artifact_limit`, omission inherits the matching
   [`[operational_limits]`](llm-provider-guide.md#operational-limits)
   value, if configured. Explicit values at or below it are used as written;
   a larger value is a contract validation error. If neither value is set,
   that particular bound is absent. Inheritance does not change the contract
   or its digest.

   - `file_count_limit` bounds supplied file inputs in active stages and
     directory entries visited per output glob walk (including the root,
     directories, and entries that do not match). It also bounds tool input
     trees and zip scans that use the runtime file-count limit.
   - `output_file_limit_bytes` bounds individual collected and checkpointed
     files and the serialized `outputs.json` file.
   - `output_total_limit_bytes` bounds the sum of output bytes, and
     `output_artifact_limit` bounds unique paths. Final artifact collection
     and checkpoint accounting apply these separately, not as a shared quota.
     Existing-run resumes and forks use admission-time output bounds for
     checkpoint validation and artifact collection; fresh admissions use
     current deployment ceilings. The file-count scan limit remains current.
     Output-manifest reads validate artifact sizes, totals, and counts. Reads
     without a contract use the deployment bounds.

   These are collection and checkpoint bounds, not a general filesystem
   quota. They do not cap files written outside those operations.

   `command_output_limit_bytes` bounds combined stdout and stderr for each
   ordinary command and check; omission uses 16 MiB. A limit violation fails
   rather than silently truncating output. `exec` resources and command
   guardrails may specify their own bounds, subject to an explicitly configured
   runtime ceiling; declared tools have their own output bounds.
   `command_input_limit_bytes` is a separate, explicit-only stdin bound.
   `http_body_limit_bytes` bounds one HTTP request body and one HTTP response
   body; omitted means the 16 MiB default, never an unbounded body.
   Template output is streamed through a bounded writer and each render gets a
   fresh fuel budget; exceeding either limit fails the render explicitly.
   Hash-anchored patch and repair targets larger than the effective patch
   target ceiling are refused even when `output_file_limit_bytes` /
   `output_total_limit_bytes` allow more: the ceiling defaults to 8 MiB and
   is the configured `[operational_limits].patch_target_bytes` in
   `providers.toml` (tightened or raised by the deployment); callers asking
   for more fail fast with the ceiling displayed (Q01).
   Template source and serialized context are bounded before compilation and
   evaluation. `file_input_limit_bytes` bounds every individual input value
   (including `file`, `json`, and schema-backed custom fields), while
   `input_total_limit_bytes` bounds the sum of encoded input values. These
   limits apply to initial inputs and interactive form answers.
   `journal_scan_window_bytes` bounds the in-memory tail/repair scan window
   for the run journal. Omitted uses 1048576 bytes (1 MiB); explicit values
   must be between 4096 and 67108864 bytes (inclusive). It bounds repair
   memory; total journal size remains governed by the `journal_*` limits.
   `patch_hunks_limit` defaults to 32 edits per call and accepts 1 through the
   deployment ceiling `[operational_limits].patch_hunks_limit` (128 by default).
   `patch_bytes_limit` defaults to 65536 bytes of replacement-line payload
   (excluding file content) and accepts 1 through the deployment ceiling
   `[operational_limits].patch_bytes_limit` (262144 by default). If a deployment
   ceiling is lower than the shipped runtime default, omission uses the lower
   deployment value; an explicit value above the ceiling is refused.
   `journal_event_limit_bytes` defaults to 8388608 bytes (8 MiB), and
   `journal_total_limit_bytes` to 67108864 bytes (64 MiB).
   The event byte limit also bounds charged in-memory read-trace metadata
   (owners, entries and path storage, plus allocator/tree overhead). Expression
   and template reads record a canonical node/iteration owner and path. Leaf
   values and whole-collection use carry SHA-256 identities; traversed collection
   ancestors record presence only, so unrelated siblings do not become
   dependencies. Missing and unsupported reads are explicit. Collection
   traversal and direct `inputs()`, `item()` and `to_json()` access depend on the
   full collection. File templates, artifact paths, host-derived template
   contexts and retry-local prompt values use scoped renderers. Unsupported
   operations invalidate the owning subtree; unscoped reads, overflow and mutex
   poison fail closed. Clones have independent logs; joins explicitly merge them
   without changing owners, even on task failure. Read values are never retained.
   Recorder state expires with the bag; bounded dependency evidence is persisted
   only in private run metadata, never in public results or events.
   `journal_event_count_limit` defaults to 1000000 events; `state_limit_bytes`
   defaults to 16777216 bytes (16 MiB) and also bounds operation-result
   sidecars. Explicit values override these defaults. `http_redirect_limit`
   defaults to 10 redirects; set it to `0` to follow no redirects or to another
   positive value for a different cap. Remaining optional byte/count limits
   are unbounded when omitted (`None`); the effective 8 MiB patch-target ceiling
   above still applies. Set an explicit max in `qcg.toml` `[runtime]` for
   remaining fields when a bound is wanted. Timeouts, `template_fuel`,
   and budget counters keep greater-than-zero sanity checks but no hard ceiling.
   Confirmation plans display the command limits used by execution.

`[budget]`
:: Run-wide limits that survive suspend/resume rounds: `max_steps`,
   `max_tokens`, `max_cost_usd`, and `max_elapsed_seconds`. A cost limit
   requires input/output pricing on the declared `[llm].model` entry.
   Guarantee strengths differ: `max_elapsed_seconds` is a hard deadline
   enforced monotonically (a running node is stopped and the finalization
   re-checks it before settling success). Deployment `ELAPSED_BUDGET_MODE`
   defaults to total wall-clock age measured from the run's enqueue, so the
   queue and HITL waits are charged: a run that waits behind a backlog can
   exhaust its budget before it executes a step, and a small budget on a
   loaded runner expires it that way. The `active_execution` alternative
   excludes normal waits, but conservatively charges downtime for an
   unclosed crashed episode. The mode is pinned at
   admission and inherited by forks; it is not a contract override (see
   [operations](operations.md#elapsed-budget-waiting-policy)). `max_tokens` and
   `max_cost_usd` are enforced at attempt entry (`StepContext::step_checkpoint`)
   plus per-tool-call checkpoints inside agent execution (never mid-token-stream,
   but checked on every tool call boundary as well as every attempt start) (E11).
   Token and cost budgets are local controls, not provider-enforced caps;
   estimated admission and post-hoc reported-usage accounting cannot guarantee
   that actual provider usage or charges stay below the declared ceilings. See
   [provider budget guidance](llm-provider-guide.md#budget-and-fallback-policy-guidance).
   Plan estimates (`--plan --diff` forecast/`estimates` in `crates/cli/src/cli/plan.rs`,
   FOREIGN) report these declared budgets read-only and enforce nothing themselves:
   they must be presented with the enforcement strengths above (elapsed is a hard
   deadline, tokens/cost are checkpoint-only), never as bounds the plan itself
   guarantees.

`[failure]`
:: Hierarchical policy with `default` plus `[failure.by_kind]` entries.
   `out_of_contract` is the only defined kind; every other engine failure is
   fatal by mechanism, so no policy entry exists for it. Supported actions are
   `reject`, `clarify`, `clamp`, and `fail`. A flow node may declare its own
   `failure` table to override the generator policy. `out_of_contract = true`
   LLM responses are journaled before the selected policy is applied.

`[retention].days`
:: Optional retention window in days, unset by default. When the contract
   declares one, the run records it in its journal when it starts, and every
   retention sweep — `qcg serve`'s periodic task, the sweep that precedes
   `qcg run`, and `qcg runs gc` — expires a run on that recorded window: a run
   past its window is collected even when the count budget would keep it,
   while a run inside its window is still governed by the count budgets.
   Without a declared window only the count budgets apply.

`[audit]`
:: Observation-stream policy (ADR 0001). Durable records are never filtered;
   this section only controls the observation records that live in
   `audit.jsonl`. `level = "standard"` (default) persists every observation
   record; `level = "minimal"` persists none unless a class override raises
   it. `[audit.classes]` maps an observation kind to `full`, `digest`, or
   `off`; `digest` replaces every string in the payload with its content
   digest so the record parses while the content is not retained. Durable
   kinds are rejected as class keys. `max_bytes` and `max_events` bound the
   observation stream; a breach or write failure degrades audit persistence
   for the run and records a durable `audit_degraded` event instead of
   failing the run. `max_tool_value_bytes` optionally sets the serialized
   per-value size threshold for `tool_call` arguments and results; it must be
   between 1 and the deployment ceiling
   (`[operational_limits].audit_tool_value_bytes` and
   `direct_mcp_tool_value_bytes`, 32 KiB and 64 KiB by default). Unset resolves
   to the lower of the shipped default and the corresponding deployment
   ceiling (32/64 KiB with default ceilings); an explicit value narrows or,
   when the deployment raises the ceiling, raises either path.
   Values above the configured ceiling are rejected. Values exceeding the effective
   threshold are replaced by the existing `{type, bytes, truncated}` marker;
   secret redaction and source extraction still happen before that replacement.
   A deployment `audit_floor` only raises per-kind observation modes; it
   does not raise the per-value threshold or the aggregate `max_bytes` /
   `max_events` limits.

`[[hooks.run_started]]`, `[[hooks.run_succeeded]]`, `[[hooks.run_failed]]`, `[[hooks.step_failed]]`
:: Contract-declared lifecycle nodes (ADR 0001). Each entry is an inline
   step (`id`, `type`, optional `[hooks.<event>.retry]`, and the required
   `on_error = "fail" | "warn"`) executed in declaration order through the
   normal bounded step path: hooks charge the run budget, pass the same
   permission gates, journal `step_started`/`step_finished`, and replay
   exactly once across resumes. `run_started` hooks run after input
   materialization and before the scheduler; `run_succeeded` hooks run after
   the final checkpoint and before outputs are collected, so a hook may
   write a declared artifact; `step_failed` hooks run once during failed
   settlement before `run_failed` hooks, with the failure list published as
   the reserved `hook_failures` step variable; `run_failed` hooks run after
   them and their `fail` policy adds to the recorded failure list.
   Hooks must not suspend: `ask_user`, `await`, and `foreach` are rejected at
   contract load, and a runtime suspension is a hook failure under
   `on_error`. A hook that cannot run because a step, token, or cost budget is
   exhausted is recorded as a durable `hook_skipped` event with
   `reason = "budget"` and is not a failure. The elapsed deadline remains hard:
   outside failed settlement an elapsed error is propagated and cannot be
   downgraded by `warn`. During failed settlement, failure hooks reached after
   the elapsed deadline, or interrupted by it, are recorded as skipped without
   adding a hook failure to the original run failure. A failure records a
   durable `hook_failed` event; `warn`
   continues the run, `fail` ends it with the hook error. Hook ids share the
   flow-node id namespace and must be unique.

`[resources.<name>]` type `run_ref`
:: Immutable, hash-pinned snapshot of another run's declared artifact. The
   selector is policy and must name exactly one strategy: `run_id`,
   `latest_success = "<generator-id>"`, or `latest_terminal =
   "<generator-id>"`. `latest_terminal` selects the newest terminal run
   (`success`, `failed`, `canceled`, or `interrupted`) and requires that run
   to have succeeded; it fails without falling back to an older successful
   run. `latest_success` explicitly selects the newest successful run even
   when a newer terminal run was unsuccessful. `artifact` is the declared
   output path in the source run's output manifest, `max_bytes` is the required explicit byte bound,
   and optional `require_sha256` pins the exact revision. Resolution happens
   once before execution: the bytes are verified against the source
   manifest, copied to the workspace at `run-refs/<name>/<file>`, and the
   resolution is persisted under the run metadata, so resume and replay
   never depend on the source run surviving retention. An unresolvable
   selector or a revision mismatch fails the run explicitly.

`[assets]`
:: Optional client assets declared by safe relative package paths. `files`
   lists regular files that must exist when the contract loads. `dirs` exposes
   declared subtrees whose files are resolved at request time, allowing an
   unbuilt derived UI directory to return 404 without invalidating the package.
   Files are served by `GET /api/generators/{id}/assets/{path}`; overlapping,
   nested, duplicate, and unsafe declarations are rejected, and canonical path
   containment prevents symlink escapes. `meta` is a free-form JSON object
   forwarded to clients without backend interpretation. File extensions and
   UI entry-point conventions are client responsibilities.

## Durability guarantees

The durability model targets process termination (including SIGKILL) and
restart. Host power loss and storage-media failure are outside the guaranteed
boundary; those would require synchronizing every external side effect behind
directory-entry durability.

Directory-entry durability means both the file bytes and the directory entry
that names them are durable: data reaches the disk and the parent directory
is fsynced so a crash cannot lose the rename that installed the file. qcg
applies this to run metadata (`state.json` atomic replace plus parent
directory sync on Unix only, via `write_sidecar_atomic`/`sync_parent_dir`,
which is a non-Unix no-op), workspace atomic
replacements and removals, idempotency records, fork journals and blobs, and
large operation-result sidecars (file plus parent directory sync on Unix
only);
journal line appends rely on sync-requesting fsync plus repair (below),
not on a per-append directory fsync. Host power loss and storage-media
failure stay outside the guaranteed boundary as stated above, so no test
fault-injects them.

At a high level, only sync-requesting journal appends fsync: file contents
via `sync_data`, plus the parent directory on Unix where applicable (a
non-Unix `sync_parent_dir` is a no-op). Other appends are not individually
fsynced and rely on the next sync-requesting append or clean shutdown.
`state.json` persists via atomic replace on every append (state always
follows the journal) with parent-directory sync on Unix only. The Journal
synchronization mapping in `docs/operations.md` (implemented in
`crates/engine/src/journal/writer.rs`) is the authoritative table; this
section summarizes it instead of mirroring it row-for-row.

A crash-truncated tail without a trailing
newline is repaired on the next open under the journal lock. Repair marker
semantics (tamper vs crash): a terminal event writes `.clean_shutdown` next
to the journal; any later non-terminal append clears it. A truncated tail
WITH the marker refuses repair as possible tampering; WITHOUT the marker it
repairs as crash residue. See `docs/operations.md` for operator guidance.

Admission records and run coordination locks are different mechanisms.
Admission records persist (idempotency mappings under `<runs-dir>/idempotency/`
with 24-hour TTL plus the durable `run_queued` journal event), while the
`.admission-shards/` and `.handoff-shards/` files are stateless fixed-shard
locks that are never unlinked and hold no run state. Large operation results
spill to a sidecar blob under
the run meta dir past 64 KiB (`OPERATION_RESULT_MAX_BYTES`); the journal
carries `result_ref` and the guard reloads the blob on resend. One shared
per-run journal poller serves all SSE subscribers (`journal_pollers`); live
snapshot `duration_ms` is quantized to whole seconds so exact-digest ETags
stay stable for conditional requests.

## Shutdown and restart semantics

Mirrors `docs/operations.md` shutdown section (normative operator text
lives there). On `SIGINT`/`SIGTERM` the server stops accepting new mutating
requests (they receive `503`); read requests (snapshots, events, artifacts)
stay admissible but their streams close as the drain proceeds, so only
mutating work is ever refused. SSE shutdown closes with an explicit
`shutdown` marker event so clients distinguish shutdown from truncation.
Startup order is resolve deployment policy once, build the service, build
the router, then start recovery before resident tasks; shutdown order is
signal, stop accepting mutating work, HTTP drain bounded by
`SHUTDOWN_DRAIN_SECS` (default 30 s, range 1..=3600), mark the service
shutting down, then resident-task shutdown and active-run settlement
concurrently under the configured `SHUTDOWN_SETTLE_SECS` outer deadline
(default 150 s, range 1..=3600, and at least the drain value). A timeout is
returned as `Err` to the embedding host by `serve_with_listener_and_deadline`;
see `docs/operations.md` for the normative shutdown contract. Total time from
signal to exit is the sum of configured phases: 180 s by default and at most
7200 s under validated ranges. In shared mode, stopping one peer settles only
that peer's tracked runs; other peers keep their own runs. The outer deadline
starts after the HTTP drain completes: in-flight requests that drain promptly
do not consume the settlement budget, while a wedged drain connection is cut
at its configured bound so shutdown proceeds (warned, never silent).

Shutdown settles a cancel race as `Interrupted` when shutdown is already in
effect, else `Canceled` (checked at settle time in `lifecycle.rs` and
`runs_api.rs`); settled runs journal `run_interrupted` and are terminal and
not auto-resumed by the next startup. Resume only applies to work that was
waiting on human input, was explicitly requeued, or was never tracked by the
stopping peer (a pre-existing adopted orphan with a durable `Queued` journal
admitted nowhere keeps its queue and resumes on the next boot). This tracked
vs durable-queue resume exception is stated normatively in
`docs/operations.md`; this mirror must match it. Explicitly-requeued work
(answered HITL suspensions re-entering the durable queue) is distinct from
preemption (a higher-priority arrival returning the lowest-priority running
run to `Queued` keeping its journal; equal priorities never preempt; already
finished steps replay on resume). Host error reporting: deadline overruns
and resident-task failures are returned to the embedding host instead of
being logged and ignored.
