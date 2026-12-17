# Release notes

## Journal integrity

Merged event and raw-journal views, along with checkpoint forks, now refuse
duplicate or reordered sequence records instead of normalizing corrupted
history into a plausible timeline.

## Run labels

Deployments can set `max_run_labels` and `max_run_label_bytes` under
`[operational_limits]` in `providers.toml`. The defaults remain 32 labels per
run and 256 UTF-8 bytes per key or value.

## Structured command outputs

Deployments can set `[operational_limits].max_command_result_files` in
`providers.toml` to tune how many files one structured command result may list;
the default remains 1,024.

## Interactive step inputs

Deployments can set `[operational_limits].max_interactive_input_bytes` to tune
one free-form `ask_user` response line; the default remains 65,536 bytes.

## API clients

The unused generated TypeScript and Python SDKs have been removed. The HTTP
API remains described by `docs/openapi.json`; the frontend keeps its own HTTP
client and generates its API declarations from that contract.

## Provider configuration

Every `anthropic_messages` provider row must explicitly set `api_version` in
`YYYY-MM-DD` form. Rows no longer silently inherit a built-in API version.

`qcg auth` reads its shipped issuer, resource, scopes and client identifiers
from the bundled provider registry. Deployment registries can override these
values; omitted fields inherit the shipped table, while issuer-anchored HTTPS
discovery and request validation remain enforced.

## Contract-driven generation

Specialist agents no longer receive fixed role or JSON prompt framing from qcg;
task text comes from the contract's `request.system` and `instructions`.
Configured schemas, tool grants and budgets continue to govern validation and
execution.

## Bounded file operations

Deployment policy sets maximum patch hunks and payload size, defaulting to 128
hunks and 256 KiB. Contracts retain defaults of 32 hunks and 64 KiB; omitted
limits fit tighter deployment ceilings, while explicit values above a ceiling
are rejected. The default agent `fs.patch` schema and argument validation match
execution's effective hunk limit.

The deployment also sets the maximum lines in one anchored-read window
(default 2,000) for `read_anchored` and agent `fs.read`. Their schemas and
execution use the same ceiling; omitted per-call limits default to 200 lines or
a tighter deployment ceiling. The existing byte limit remains independent.

## Run data and compatibility

Journal, summary and artifact reads use bounds recorded at admission, even
after a generator is edited, moved or removed or deployment defaults change.
Forked runs retain their admitted output file, total and artifact bounds when
current ceilings tighten; current file-scan limits and execution permissions
still apply. Resume and contract loading still verify the executable source.
Before upgrading, stop all qcg writers, create missing sidecars and rewrite
existing ones without `read_bounds` using the [offline identity
conversion](docs/operations.md#pre-install-journal-identity-conversion). Run
`qcg runs migrate-step-budget` on affected journals: supported schema-1/2
identity records are rewritten to the current schema, schema-1 absence is
recorded as historical `wall_clock`, and missing budget baselines are added
only when exact usage is provable. Ambiguous modes or histories are refused
unchanged. A conversion that would change a checkpoint fork's committed
journal prefix is also refused; keep that run outside the strict reader.

Before serving an existing idempotency store, stop its peers and run
`qcg runs migrate-idempotency-index --runs-dir <path>`; keyed requests return
503 until migration succeeds. New empty stores initialize automatically. Old
provider-wide warning caches, identity-less claims, pre-policy attempts,
unversioned forks, ownerless prompts, legacy MCP form continuations, and
pending MCP offers without a session epoch are not silently adopted or
resumed. See [operations](docs/operations.md) for required store conversions.

## Replay, costs, and diagnostics

OTLP traces are sent only to the configured collector endpoint; redirects are
not followed, so configure the final endpoint directly.

Replay sidecars require exact settled usage for failed model attempts, including
zero. Older sidecars are not replayed: ordinary calls go to the provider again,
while paused continuations are refused to avoid repeating billed work. Measured
overruns retain their exact amounts.

`runs costs` includes failed attempts, and cost-per-success uses the same total.
Known usage that cannot be priced remains unpriced rather than free; charges
that cannot be represented block further spending. When cache-read/write usage
is missing, charges use the highest possible configured rate and are marked
estimated when candidate prices differ or are incomplete. Extended prompt-cache
TTL write prices use `prompt_cache_ttl_write_multiplier`; required-pricing calls
refuse an extended TTL without it.

`runs compare` and `compare-set` verify each recorded generator package before
producing a report; malformed or changed snapshots are refused.

Selected cleanup, recovery, filesystem, MCP, container, and metrics warnings
now include actionable operation, cause, and affected-object context.
Credential-like paths stay redacted, and caller- and model-visible outputs
remain sanitized.
