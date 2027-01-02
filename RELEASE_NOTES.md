# Release notes

## Contract-driven generation

Describe a generator in `qcg.toml`: accepted inputs, workflow, resources,
permissions, approvals, schemas, budgets, and outputs. qcg validates the
contract before execution, runs its declared workflow, and checks structured
model results locally. Conditions can use step references directly inside array
literals. JSON run plans omit input values and list provided field names; text
and JSON plans include the complete permission policy. Confirmation hints report
matching node/kind ID prefixes without predicting runtime digest coverage. Plan
and install summaries use contract enum values. Runs retain their history,
artifacts, and usage for
inspection and comparison. Eval reports retain recorded terminal metrics even
when a case run fails, and baseline cost and duration comparisons use all
recorded case values. Eligible continuations preserve settled work; ambiguous
recovery is refused rather than risking duplicate effects. The bundled demo and
HTTP API expose generator inputs and run progress, results, and traces. JSON
Schema `format` is annotation-only in the default contract validation path; use
assertion keywords such as `pattern` for enforced values.
Browser checks for unsupported schema constraints are advisory; the server
decides final input acceptance. `ui.input_type` only chooses a browser control.

## Providers and integrations

Configure LLM, search, and MCP connections through the provider registry.
Requests fail closed when a provider cannot honor the declared capabilities or
controls; Responses requests also reject output limits below 16 before
dispatch. Anthropic server tools can make multiple model calls per request, so
aggregate output usage may exceed the per-call cap; local budgets cannot cap
provider-internal work already dispatched. Retries, fallbacks, and known usage
remain subject to the run's budgets. `llm.decide` counts validated failed-retry
usage against its local total-token ceiling and run budgets, whether later
attempts succeed or fail.
Cost reports retain journaled charges from terminal runs without aggregate
metrics, including cancellations and interruptions, and fail rather than omit
unreadable run journals from totals. Resumed active runs use current live
metrics rather than stale interruption totals, and active summaries do not
show an earlier finish timestamp. The run-cost API exposes
`known_cost_microusd` as that journaled subtotal while keeping incomplete totals
unpriced; totals and per-success figures identify known subtotals.
Possibly dispatched provider attempts with missing or invalid usage are also
unpriced, never zero. Admission budgets remain estimates, not provider spending
guarantees. Search and tool access must be declared in the contract.
qcg enforces network and command permissions for REST and MCP calls.
Provider-hosted search runs at the provider. MCP OAuth callback issuers are
checked against discovery metadata, and `iss` is required when the server
advertises issuer responses or the authorization endpoint is on another origin.
OAuth credentials are stored in the
operating-system keyring, while credential-like values are kept out of
public run records.

ChatGPT subscription sign-in and inference are not supported: the documented
route cannot enforce qcg's required per-request output limit. If an earlier
preview stored credentials, remove its `qcg.chatgpt.oauth` keyring entries and
`[subscription_auth]` registry sections; deleting them locally does not revoke
provider-side grants.

The Linux Secret Service keyring backend now resolves to patched zbus
6.12.0.

## Durable runs and upgrades

Each run has its own workspace and durable journal. Direct runs record their
output workspace so replay can refuse journal reuse, path aliases, and outputs
inside the source run. Direct sources without that record are not replayable.
Current journal identities, host-cgroup bindings, and idempotency records use
one qcg-owned format; older or malformed records are refused without being
rewritten. qcg provides no conversion commands for unreleased internal formats.
Keep such data outside an active store for operator handling. If graceful
shutdown cannot settle runs,
qcg returns an error and keeps its best-effort engine-task cleanup armed rather
than treating them as settled. Package installs reject ZIP entries with overlapping compressed data
and accept ZIP64 archives with prepended self-extracting data. Package manifest,
SBOM, and provenance files are limited to 8 MiB each by default, with a
configurable override. HTTP requests follow at most ten redirects by default;
the contract can set a different limit.
External formats and protocols remain supported where documented.

The HTTP API is described by the [published OpenAPI document](docs/openapi.json).
The optional API
bearer token protects an entire qcg instance; it does not provide per-user run
ownership. Deployments needing TLS or user and tenant separation must enforce
those boundaries at a trusted proxy or service boundary.
