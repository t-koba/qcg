# Release notes

## Generation and deployment

Contracts can replace shipped fill/agent guardrails and schema-retry prompts.
Deployment policy can tune bounded file operations, anchored reads, run labels,
structured command results and interactive inputs; contract limits remain within
deployment ceilings. Resolved registry limits govern contract validation,
execution, run reads, package verification and uninstall; independent runtimes
do not share policy state. Specialist prompts are contract-driven, while schemas,
tool grants and budgets continue to govern validation and execution.

## Providers and accounting

The provider registry owns per-model capabilities and pricing, Anthropic API
versions, prompt-cache settings and subscription-auth policy. Deployments can
override shipped authentication settings while issuer-anchored HTTPS discovery
and request validation remain enforced. Requests fail closed when a selected
provider cannot honor declared transport or request controls. Chat Completions
now accepts null usage breakdowns from servers such as vLLM without treating
unreported cache usage as zero.

Cost reports include failed attempts and flag missing token prices even when
other parts of the same call have a positive charge. A free call no longer
masks a later estimate for the same model.
Known usage from failed chat retries is charged once at each attempt's
pricing tier, included in run budgets and cost reports, and preserved on replay.
This includes valid usage on rejected non-streaming replies and failed
Responses stream terminals. A retry is refused if it would exceed the budget.
Once known usage reaches `max_tokens_total`, qcg stops further model turns,
chat retries, fallbacks and paused-turn continuations. Valid replies at
equality remain accepted; explicit flow retries start fresh step allowances.
`llm_call` reports cumulative step usage (`tokens_total`) including known
failed attempts alongside the configured limit (`max_tokens_total`).
Each fallback must fit the budget at its own rates, even when the previous
route reported no usage. `fallback_taken` means the next route was selected,
not that a request was sent. Canceling before a chat request starts now
prevents dispatch without recording a possible hosted search charge.
Streaming replies go straight to the gateway, so cancellation no longer
loses a completed reply's usage while the router forwards it.
When a parallel step aborts another chat, known charges still count, but
its unused reservation no longer blocks a retry.
Step annotations can no longer overwrite provider or usage fields.
`qcg docs run-events` now lists optional fields and distinguishes the two
`context_compacted` payloads. Frontend API checks use the live Rust schema
without building the full CLI or writing a second OpenAPI file. Browser CI
can reuse compiled Rust dependencies across runs.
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
run-journal budget and idempotency conversions. The idempotency conversion
adds missing Ready publication identities and upgrades its index without
renewing TTL. Older unsupported records are not silently adopted. The HTTP
API is documented by
[OpenAPI](docs/openapi.json); the unused generated TypeScript and Python SDKs
are no longer shipped.
