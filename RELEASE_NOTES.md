# Release notes

## Generation and deployment

Contracts can replace shipped fill/agent guardrails and schema-retry prompts.
Registry installs refuse direct archive-verification flags instead of silently
ignoring an operator's requested digest or signature; registry packages use the
configured index digest and trusted-key policy. Signed registry rows authenticate
index metadata while the row digest verifies the archive bytes. The contract
reference now states capped-tier pricing requirements once, separately from
cache-rate rules. Deployment policy can tune
bounded file operations, anchored reads, run labels, structured command results,
interactive inputs and per-expression materialization (16 MiB by default);
expansion beyond the bound fails instead of truncating. Expression `unique`
keeps first-occurrence order without quadratic work on large arrays. Contract
limits remain within deployment ceilings. Resolved registry limits govern
contract validation, execution, run reads, package verification and uninstall;
independent runtimes do not share policy state. Specialist prompts are
contract-driven, while schemas,
tool grants and budgets continue to govern validation and execution.
`check.schema` compiles the schema once per read, shows all 64 findings
when they fit the byte budget and marks incomplete reports. Locations
distinguish array indices from numeric keys and quote names such as `a.b`.
LLM tool arguments, response schemas, specialist output schemas, WASM
expression contexts and `qcg eval` artifact schema checks reject out-of-range
JSON integers instead of rounding them.
Persisted model state, journal reads and writes, tail-sequence recovery,
service event streams, run-view reads and cancellation controls apply the same
exact JSON-number boundary.
Complete unsupported journal records are refused without altering durable bytes;
genuinely torn tails still repair. Invalid cancellation controls are discarded
rather than honored, and unusable state caches rebuild from the journal. MCP
tool results with out-of-range numbers are likewise refused instead of being
rounded.
MCP discovery journals a canonical digest of each server's listed
tools, so a server whose definitions change between runs leaves a
visible drift record. A matching `{"text":"42"}` response now keeps its
string instead of being reinterpreted as the number `42`.
Tool argument checks no longer format
private argument values into discarded diagnostics.

## Providers and accounting

Generation keeps all answer text blocks in order, without inserting line
breaks into split JSON strings. The combined text is screened before use.
Anthropic structured responses use the single `response` tool input rather
than accompanying prose. Missing inputs and competing calls are rejected.

The provider registry owns per-model capabilities and pricing, Anthropic API
versions and prompt-cache settings. Requests fail closed when a selected
provider cannot honor declared transport or request controls. ChatGPT
subscription sign-in and inference are not supported because the documented
route cannot accept qcg's required per-request output limit. If an earlier
preview stored credentials, remove its `qcg.chatgpt.oauth` entries from your OS
keyring and remove `[subscription_auth]` from custom provider registries; local
deletion does not revoke provider-side grants. Chat Completions now accepts
null usage breakdowns from servers such as vLLM without treating unreported
cache usage as zero.
Linux OS-keyring credentials use the Secret Service; malformed local bus
messages no longer risk exhausting memory or leaving the service stalled.

Run budgets, replay and cost reports count known chat usage once at each
attempt's pricing tier, including rejected replies and failed Responses
streams. Reports flag missing token prices even alongside a positive subtotal
or a free call to the same model. Each retry and fallback must fit the budget
at its own rates. `fallback_taken` records selection, not dispatch.

At `max_tokens_total`, qcg accepts a valid reply but stops further turns,
retries, fallbacks and paused-turn continuations. Explicit flow retries
start fresh allowances. `llm_call` reports cumulative step usage including
failed attempts alongside the limit. Step annotations cannot overwrite
provider or usage fields.

Streaming now checks each frame's text for provider credentials before
sending it directly to the gateway. Cancellation no longer loses a completed
reply's usage in transit. Canceling before dispatch incurs no hosted search
liability. An aborted parallel chat releases its unused reservation without
erasing known charges.

`qcg docs run-events` now lists optional fields and distinguishes the two
`context_compacted` payloads. Frontend API checks use the live Rust schema
without building the full CLI or writing a second OpenAPI file. Browser CI
can reuse compiled Rust dependencies across runs. Main promotion reuses only
the latest complete passing CI run for the same commit; newer failures or
incomplete evidence run the full suite. The frontend generator uses a patched
YAML parser.
The browser uses less memory when reading large live run events and resumes
from the last valid event after malformed JSON or a missing sequence number.
`runs compare` verifies recorded generator packages before reporting. OTLP
traces go to the configured endpoint without following redirects.

## Run history and recovery

Run views and checkpoint forks refuse duplicate or reordered journal events.
Run-data reads retain the bounds recorded at admission. Single-artifact range
responses budget only the selected bytes while verifying the complete file before
delivery. Replay requires exact settled usage; unsupported older sidecars and
ambiguous continuations are refused rather than risking duplicate billed work.
Audit-stream repair uses its own bounds and degrades without blocking a healthy
durable run. Operator-facing
warnings identify the operation, cause and affected object while redacting
credential-like values.

## Upgrade and API

Before upgrading an existing run store, stop its writers and follow the
[operations guide](docs/operations.md) for required journal-identity,
run-journal budget and idempotency conversions. Existing v1
`host-cgroup.json` records require the explicit offline
`qcg runs migrate-host-cgroup` conversion before the v2-only reader starts;
malformed, duplicate-field, and legacy `prepared: true` records remain
fail-closed. The idempotency conversion adds
missing Ready publication identities and upgrades its index without renewing
TTL. Older unsupported records are not silently adopted. Release uploads handle
GitHub-renamed assets and ambiguous publish responses on retry.
The HTTP API is documented by
[OpenAPI](docs/openapi.json); the unused generated TypeScript and Python SDKs
are no longer shipped. Feature-off MCP and server builds check their normal
dependency graphs, while targeted package tests avoid unrelated runtime and
server dependencies.
