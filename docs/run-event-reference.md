# RunEvent Reference

This reference is generated from the OpenAPI `RunEvent` schema. Update it with
`qcg docs run-events`.

API-run identity events additionally carry `package_sha256`, the admitted full
package identity preserved across start, requeue, and fork. It is optional in the
schema for legacy/direct journals; the service refuses recovery or fork when it
is absent. `generator_path` remains the original source path, not the derived
per-run snapshot location. See [operations](operations.md#per-run-generator-package-snapshots).

Parallel waves emit a durable `parallel_task_joined` fact at each actual join,
using the stable `node` rather than Tokio's process-local task ID. Its
`classification` distinguishes completion, task error/cancellation, interaction,
panic, scheduler abort, and parent cancellation; `drain_cause` and
`cancellation_cause` retain why the task stopped. Wave join reports retain only
outcome and interaction IDs; they copy no prompt, answer, output, or raw error.
`foreach_iteration_settled` records the consumed foreach report (including
successes); `foreach_sibling_drained` records each sibling joined after abort.
Both name the numeric `index`, stable `iteration` path, and reporting child
`owner` when one completed. Typed `question_id` / `confirm_id` references and
concrete `continuation_owner` paths retain who can continue; they copy no prompt
or answer. Completed check/error `result` and workspace-relative `files` are
retained for reuse, subject to the journal's normal redaction and event/state
bounds; child events remain the source of pinned file revisions. The fold keeps
unreported owners unresolved rather than inventing a failed step. Resume first
surfaces their saved interactions, then refuses to re-enter an unresolved owner
unless its `StepExecutor` explicitly declares guarded replay. That admission emits
`parallel_replay_authorized` with the executor, capability, owner, and original
fact sequence; parallel safety alone does not authorize replay. An unresolved
foreach iteration is currently refused: its drain fact names the parent and
iteration, not the child executor whose effects are unknown, so the parent's
capability cannot authorize it. After join facts persist, parent cancellation and
wave-start failure still settle returned outcomes per owner before the run returns;
only tasks actually aborted remain interrupted with unknown effects. These facts
do not authorize retries. Foreach abort timing remains fail-fast, but selection
from the completed terminal reports is by lowest iteration index, independent of
join order (not failure-vs-interaction precedence). Unreported aborts are not
completed terminal outcomes. The state keeps the complete observed report set
keyed by stable iteration, separately from unresolved-effect guards. On an
answered-interaction resume, already completed checks and errors are reused,
while the answered owner re-enters its existing child path. Saved terminal facts
do not race to abort that re-entry; after fresh work settles, selection includes
the saved facts. Reuse retains spending and verified file evidence and grants no
retry or continuation authority. Reports from retries in the current execution
are not mistaken for saved resume results. State schema 7 requires this report
map; older/incomplete state sidecars fail closed rather than defaulting it away.
Legacy/incomplete terminal facts without a reusable `result` (and without a
resumable interaction reference) are retained but fail closed as unresolved
rather than re-executing the child.

Explicit continuation rule: a generic `StepError` from any node kind,
including `llm.agent`, settles as an ordinary failure and never synthesizes a
resumable continuation; node kind and checkpoint presence alone are not
continuation evidence. Typed interactions (`NeedsUser` / `NeedsConfirm`,
surfaced as `EngineError::NeedsUser` / `EngineError::NeedsConfirm`) retain
their stable question/confirmation identity across scheduler boundaries.
Unreported-task replay remains separately guarded by the executor's explicit
`replay_safe_after_interruption` capability; checkpoints alone never authorize
replay.

`llm_memo` records a model response kept beside the journal (`llm-memo/<memo_ref>.json`)
for steps whose reuse policy allows it, with the SHA-256 `request_digest` of the node
and request. In a continuation (`run_queued.reuse = "matching"`) a served response is
journaled as `llm_memo` with `reused_from` (`run_id`, `seq` of the source record) and no
`llm_call`, so it adds no tokens or cost. `anthropic_continuation: true` marks
an acknowledged Messages segment that can be reused by an exact matching
request even if the source step had not finished. If that memo cannot be
verified, qcg refuses to regenerate the segment. Journals without `llm_memo`
events reuse nothing.

Completion `llm_call` events carry optional `stop_reason` (absent in older
journals and decision calls). Anthropic `pause_turn` segments resume with the
exact assistant state and original search cap; Anthropic counts prior requests
in the same turn. Tool-result continuations keep that cap and any pending server
calls. `model_context_window_exceeded` retains Anthropic's
context-exhaustion terminal after its reported tokens and configured cost have
settled exactly once. Canonical failures use `provider_context_exhausted` with no
numeric `exhaustion`: Anthropic supplies no used/allowed capacity amounts.
Partial output is not a completed step or permission to dispatch tools; no
partial response text is added to this accounting or failure payload. Existing
stream deltas remain observations only. No automatic retry, fallback, compaction
or continuation is authorized by this terminal.

Canonical failure details in step summaries, `step_finished.reason`,
`run_finished.failures[].failure`, and `run_error.reason` may carry
`exhaustion: {resource, used, allowed}`. These are exact unsigned amounts
copied from typed enforcing errors, not parsed from their messages.
`cost_microusd` uses millionths of a US dollar; `tokens` retains the check's
scope, which can be a gateway call allowance or a run budget. The field does
not assert that every token error measures a run total. Step-local token caps
(including `llm.choose.max_tokens_total`) use `tokens_total`, not `tokens`,
and retain `execution_failed` settlement when the overrun is measured. A
replayed legacy memo whose failed-attempt usage is absent carries no numeric
`exhaustion` at all: the usage is unknown and unprovable, so the terminal
settles `refused` with further provider dispatch refused. Local tool-call caps use
`tool_calls_total` or `tool_calls_per_tool`. The `steps` resource
reports the run-wide step budget: `used` is the exact already-charged count
and `allowed` the configured maximum, refused once `used` reaches `allowed`.
Admission checks may report projected/reserved usage, not spent usage;
consult the unchanged run metrics for actual spending. The existing code and
message still identify the failure. Absent facts (including old histories,
joined generic errors, and non-typed foreach limits) remain absent, not
inferred. These facts neither authorize replay nor change retry, hooks,
accounting, or terminal failure settlement.

Elapsed failures (`elapsed_exceeded`, including expiry before the next step)
use `exhaustion.resource: "elapsed_seconds"`. `allowed` is the configured
whole-second limit. Exact usage is represented by two integer components:
`used` whole seconds **plus** `used_subsec_nanoseconds` (0–999,999,999).
For example, `{resource: "elapsed_seconds", used: 3, allowed: 3,
used_subsec_nanoseconds: 125000000}` reports 3.125 seconds used, not a
rounded four seconds. Keeping components avoids overflowing a `u64`
nanosecond total for large valid second limits. The fractional field is
present (even when zero) on new elapsed facts, absent on legacy/non-time
facts; no fractional value is inferred when absent.

Active-execution usage is the recovered durable active total plus the live
monotonic episode interval. Wall-clock usage is the exact nonnegative duration
from the durable queue/start anchor sampled at episode startup (including
queue and HITL time), plus the live monotonic interval. The existing skew
checks are unchanged; the wall-clock **deadline** is seeded from the exact,
unrounded fractional remaining duration, so queued and HITL time consume the
budget at sub-second precision. The reported usage is not rounded to
construct that deadline.
Subsequent wall-clock changes cannot alter either live enforcement or usage.
Amounts are sampled when the checkpoint/error or interaction marker is built,
including any elapsed cooperative grace already spent. They are observations,
not necessarily an amount strictly greater than the allowance: a timer can
fire exactly at the limit. Later finalization checks may report later usage.

The internal `elapsed_exceeded` journal marker emitted beside a preserved
grace-period interaction keeps `node`, `limit_secs`, and `during: "interaction"`
and adds the same `exhaustion` object. It remains an opaque API event payload.
Delivering the question/confirmation does not restore time, change terminal
settlement, or authorize continuation/replay. No elapsed accounting is reset.

Direct `mcp.call` cleanup failures emit a durable `mcp_cleanup_settled` record
before settlement, alongside the observation-only `tool_call`. Both retain the
execution `status` and a bounded result (64 KiB, `truncated` flag) independently
of `cleanup_error`; the exact result stays in the operation replay state for
redispatch-free replay. `cleanup_settlement` identifies the effective
`policy` (`preserve_execution` or `fail_fast`) and `source` (`default` when the
node parameter is omitted, `node_parameter` when explicit) for a completed call
or input request. The default preserves the result or suspends with the exact
durable question; explicit fail-fast refuses settlement without execution retry
or `on_fail` routing. Null means cleanup succeeded or execution itself failed;
historical null policy facts remain null and never authorize continuation or
replay of a previously refused settlement. The
operation result and `mcp_input_pending` continuation remain durable under
every disposition. Independent execution errors and optional degradation retain
their existing handling. See [`mcp.call`](contract-reference.md).

`tool_call` is QCG's observation of a call outcome, with bounded argument/result
data and any source links extracted from the result; it does not attest to a
downstream MCP server's internal data lineage or whether the server read, shared,
or cached its response. Its `id` is caller-specific: agent calls use the
model-issued tool-call ID, while direct `mcp.call` events use a stable
node/server/tool hash, not a unique execution ID.

<!-- run-events:start -->
## RunEvent Reference

Generated from the OpenAPI `RunEvent` schema. Every event uses the required envelope fields `seq`, `ts`, `run_id`, `trace_id`, `span_id`, `kind`, and `data`; `path` is present for node-scoped events. Trace and span IDs use W3C-compatible hexadecimal widths. Unknown `kind` values are preserved with opaque `data`.

| Event | `data` fields (required unless marked optional) |
|---|---|
| `elapsed_accounted` | `active_nanoseconds`, `active_started_at` |
| `run_queued` | `generator`, `generator_path`, `contract_sha256`, `inputs`, `schema_version`, `elapsed_budget_mode`; optional: `answers`, `audit_raise`, `confirmations`, `direct_output_dir`, `effective_max_total_steps`, `effective_policy_origin`, `labels`, `package_sha256`, `parallel_compatibility`, `parallel_compatibility_origin`, `parent_run_id`, `priority`, `queued_at`, `resource_hashes`, `retention_days`, `reuse` |
| `run_started` | `generator`, `generator_path`, `contract_sha256`, `inputs`, `schema_version`, `elapsed_budget_mode`, `step_budget_baseline`; optional: `answers`, `audit_raise`, `confirmations`, `direct_output_dir`, `effective_max_total_steps`, `effective_policy_origin`, `labels`, `package_sha256`, `parallel_compatibility`, `parallel_compatibility_origin`, `parent_run_id`, `priority`, `queued_at`, `resource_hashes`, `retention_days`, `reuse` |
| `run_resumed` | `step_budget_baseline` |
| `graph_resolved` | `nodes` |
| `resource` | `name`, `type`, `source`, `sha256`, `bytes`, `cache`, `trust`, `llm_visible`; optional: `diagnostics`, `files`, `pin_sha256`, `snapshot` |
| `skill_read` | `resource`, `skill`, `selector`, `already_active`, `exposure`; optional: `file` |
| `step_started` | `type`, `attempt`; optional: `parallel` |
| `step_retry` | `attempt`, `max_attempts`, `error` |
| `step_finished` | `status`; optional: `answer`, `failed_files`, `failed_output`, `files`, `findings`, `output`, `output_name`, `parallel`, `question`, `reason`, `to` |
| `step_replayed` | `status` |
| `step_skipped` | `reason`; optional: `metrics` |
| `foreach_iteration` | `index` |
| `foreach_budget_exhausted` | `requested_iterations`, `executed_iterations`, `max_iterations` |
| `repair_attempt_started` | `repair`, `recheck`, `attempt`, `max_attempts` |
| `repair_attempt_finished` | `attempt`, `status`; optional: `confirm`, `findings`, `question`, `reason` |
| `regenerate_attempt_started` | `attempt`, `max_attempts` |
| `regenerate_attempt_finished` | `attempt`, `status`; optional: `confirm`, `findings`, `question`, `reason` |
| `llm_call` | `provider`, `model`, `max_tokens`, `tokens`, `cost_microusd`; optional: `agent`, `attempt`, `cache_retention`, `cache_write_policy`, `cost_estimated`, `failed_retry_cost_microusd`, `failed_retry_tokens`, `inference`, `max_tokens_total`, `parallel_tool_calls`, `reasoning_effort`, `repair`, `retry_decisions`, `seed`, `stop_reason`, `stop_sequences`, `stream`, `structured_output`, `temperature`, `tokens_total`, `tool_choice`, `top_p`, `turn`, `verbosity`, `web_search` |
| `llm_delta` | `provider`, `model`, `index`, `text` |
| `llm_memo` | `request_digest`, `memo_ref`; optional: `anthropic_continuation`, `reused_from` |
| `agent_checkpoint` | `turn`, `phase`, `checkpoint` |
| `agent_file_changes` | `removed_files`, `written_files` |
| `agent_delegated` | `agent`, `tool_call_id`, `tools`, `max_calls`, `max_iterations`, `max_tokens_total`, `max_tool_calls_total` |
| `agent_completed` | `agent`, `tool_call_id`, `turn`, `tokens_total` |
| `agent_failed` | `agent`, `code`, `action`, `message`; optional: `resource_exhaustion`, `tool_call_id` |
| `agent_handoff` | `agent`, `tool_call_id` |
| `context_compacted` | `policy`, `original_bytes`, `final_bytes`, `limit_bytes` **or** `scope`, `policy`, `original_bytes`, `final_bytes`, `limit_bytes`, `compacted_tool_results`, `compacted_messages` |
| `llm_validation_failed` | `attempt`, `message` |
| `llm_route_failed` | `provider`, `model`, `attempt`, `kind`; optional: `cost_estimated`, `cost_microusd`, `fallback_index`, `fallback_taken`, `inference`, `retry_decisions`, `routes_total`, `tokens`, `web_search` |
| `llm_cost_unresolved` | `provider`, `model`, `tokens`, `liability`; optional: `web_search` |
| `tool_call` | `tool`, `id`, `status`, `phase`, `duration_ms`, `arguments`, `result`, `sources`, `truncated`; optional: `agent`, `cleanup_error`, `cleanup_settlement`, `error`, `server` |
| `mcp_cleanup_settled` | `tool`, `id`, `status`, `phase`, `duration_ms`, `arguments`, `result`, `sources`, `truncated`; optional: `agent`, `cleanup_error`, `cleanup_settlement`, `error`, `server` |
| `guardrail_evaluated` | `guardrail`, `kind`, `stage`, `passed`, `tripwire`; optional: `tool`, `violation` |
| `guardrail_error` | `guardrail`, `kind`, `stage`, `error_kind`, `code`, `message`, `policy`; optional: `tool` |
| `guardrail_tripwire` | `guardrail`, `kind`, `stage`, `violation`; optional: `tool` |
| `tool_backend_resolved` | `tool`, `backend`, `argv` |
| `user_interaction` | optional: `source` |
| `out_of_contract` | `policy`, `reason` |
| `confirm_request` | `confirm`; optional: `files`, `parallel` |
| `side_effect` | `kind`, `target`, `decision`; optional: `details`, `dry_run`, `operation_digest`, `policy` |
| `dry_run` | `kind`, `target`; optional: `details`, `operation_digest` |
| `artifact` | `path`, `sha256`, `bytes`, `label`, `required`; optional: `description`, `mime`, `preview` |
| `run_waiting` | `question_id`, `question` |
| `run_error` | `error`; optional: `metrics`, `reason`, `run_reference` |
| `run_canceled` | `reason`; optional: `metrics` |
| `run_interrupted` | `reason`; optional: `metrics` |
| `run_finished` | `status`; optional: `failures`, `metrics`, `reason` |
| `lagged` | `action` |

`agent_failed.tool_call_id` identifies a delegated call. `resource_exhaustion` records `resource`, `used` and `allowed`. An absent `llm_route_failed.cost_microusd` means no settled price is available, not that the provider charged zero. `cost_estimated` marks incomplete usage/pricing or an estimate; a possibly dispatched failure with missing or invalid usage keeps cost reports inexact. `llm_cost_unresolved.web_search` marks unresolved search liability with null `calls` and `cost_microusd`.

`run_error.run_reference` (`resource`, `selector_kind`, `selector_value`) is present only when a `run_ref` source selector fails to resolve and its resource and selector values are bounded identifiers (1–128 ASCII bytes matching `[A-Za-z0-9._-]+`). The context omits artifact names, paths, raw manifest text, and underlying errors; `run_error.error` remains generic.

Stored `run_queued` and `run_started` identities use the current journal schema and always carry `elapsed_budget_mode`; runtime folding refuses older qcg-owned identity formats without rewriting them. Engine-written `run_started` and `run_resumed` events always carry `step_budget_baseline` version 1: `used` is total consumed steps at the boundary and `charged` is the cumulative charge-ledger count. Missing or unsupported baselines and mismatches with folded usage or charges prevent execution.
<!-- run-events:end -->

## Durability records

`agent_file_changes` is a typed durable event emitted after agent removals and writes. Its `removed_files` and `written_files` are workspace-relative per-call facts folded into run-wide removal state. The event retains the acting node attribution and never carries pending side-effect payloads. `tool_call` remains observation-only and is not the durability carrier. An agent command records run-pinned paths that were present before the call and absent afterwards, including earlier steps’ outputs. A removal retracts the latest workspace pin (not its immutable history); replay requires that recorded absence. Missing outputs without such a removal still refuse resume. Later recorded writes or output pins supersede a removal; continuation checkpoints do not overwrite these workspace facts.

The following journal records are not typed `RunEvent` variants; they travel
as opaque `Unknown` kinds and exist so restarts and shared-store peers resume
identical work. `user_answered` carries `question_id` and `values`. If an
accepted MCP URL answer contains an exact known URL, `values` is the redacted public projection
and `private_mcp_answer_commitment` binds exact retries; the original answer
stays in private run metadata only until resume consumes it. Safe mixed-answer
fields remain in the projection. `user_confirmed` carries `confirmation_id`
and `approved`, and
`user_cancel_requested` carries `run_id`. `mcp_authorization_required` carries
`node`, `server`, `phase` (`connect` or `discovery`), `action` (`fail`, `wait`,
or `degrade`), and `source` (`default`, `agent_default`, or
`node_parameter`); it never carries credentials or tokens. Its selected action
records policy, not proof of authorization or an earlier effect.
`mcp_input_pending` carries `node`,
`pending_key`, `question_id`, `server`/`tool` (direct calls) or `alias`
(agent calls), and redacted `arguments`. Without private URL context it also
records `request_state` and `input_requests`; with that context it carries a
private-payload integrity pin instead. `url_consent` is true only for the
current URL-mode question (including mixed forms and manual retries), not a
subsequent form-only question. For URL-mode questions, `step_finished` and
`run_waiting` carry only a placeholder. Journal downloads, SSE, and run
bundles keep that placeholder; clients refresh the authorized run snapshot to
display the pending URL question.

## LLM transport decisions

`llm_call` and `llm_route_failed` can carry `inference`: the gateway's logical
`operation` (`chat`, including streaming, or `decision`), an RFC 3339 wall-clock
`started_at`, and monotonic `duration_ns`. These describe one provider route,
including its same-route retries and backoff, not an individual HTTP request.
Failed routes carry timing only when dispatch was established by transport or
stream evidence. Historical, non-dispatched, and unconfirmed failures can
lack timing; exporters keep those records as generic event spans. See
[trace export](operations.md#observability) for the span mapping.

`llm_call.retry_decisions` records failed provider attempts that preceded a
successful call (chat, streaming, or decision). `llm_route_failed.retry_decisions`
records attempts ending in a failed route. Both are optional on older journals
and decode as an empty array. Each entry contains `kind`, `facts.phase`
(`connect`, `response`, `unknown`), `facts.dispatch` (`not_sent`, `sent`, `unknown`),
`attempt` (one-based **within** the route), `stream`, `requested`/`action`
(`fail_fast`, `retry`, `next_route`), `source` (`default`, `rule:<index>`, or
`gateway` for a gateway terminal guard),
optional sanitized `provider_code` (bounded `error.code`, inert unless a rule
matches it), optional raw `retry_after_observed_secs` before policy clipping,
and optional `retry_after_secs`, the candidate clipped to the provider's
`retry_policy.max_retry_after_secs` (default 60, allowing 0). Both are present
when an observation exists, even without opt-in; their difference reveals
clipping. Missing, invalid, past, or unrepresentable HTTP header values yield no
observation. `retry_after_applied` is true only when a matching rule opts in,
an observation exists, and the effective action remains a same-route `retry`.
It means the candidate is used as a backoff floor, not necessarily extra wait:
ordinary backoff can be longer, and a zero candidate adds none. Fallback and
guards never wait for this delay. Each decision also carries a
nullable `guard` (`attempt_limit`, `circuit_open`, `terminal_error`,
`stream_emitted`, `admission_rejected`). Rule indexes are zero-based in the provider registry row.
The gateway uses `admission_rejected` when a step or run budget or cancellation
blocks a same-route retry; that attempt is not dispatched. If cancellation
wins before the first provider poll, dispatch is `not_sent`. A gateway
cancellation uses a null
`attempt`: it cannot distinguish backoff from an active
next attempt, and must not invent a dispatch count. A gateway
partial-stream wrapper retains the router's attempt rather than adding one.
The evidence never contains an error message, endpoint, request body, raw body,
or secret.

For steps with a local `max_tokens_total`, `llm_call.tokens_total` reports
known input and output tokens through this segment of the step attempt or
specialist invocation, including prior turns, paused segments, failed routes
and retries. This cumulative value is not an additional run charge. For
`llm.decide`, its local `max_tokens` ceiling is total input plus output across
attempts; known failed-retry usage is counted before dispatching the next retry.

On a successful chat or decision route, `llm_call.failed_retry_tokens` reports
the sum of known, validated usage from failed attempts retried on that route.
Missing or invalid usage is skipped; explicit zeros are retained. The field is
absent if no usage is known. Each known retry is priced at its own provider/model
context tier; `failed_retry_cost_microusd` is the sum of those settled charges
and is absent when no retry usage is known or its price cannot be established.
`cost_microusd` remains the successful response charge, while run budgets and
`runs costs` include both fields. `cost_estimated` is true if either settled
portion is partial or estimated, or any possibly dispatched attempt lacked
valid usage. Such missing usage stays out of token/cost totals but makes the
run inexact: the API reports `priced: false` and `runs costs` reports
`unpriced: true`, without inventing a charge. `tokens` still describes only
the successful attempt; `failed_retry_tokens` remains separate for attribution
and trace projection.
If known retry token totals overflow the journal's u64 counters, the gateway
records an `llm_cost_unresolved` liability with `retry_usage_unrepresentable`
and stops further budgeted work rather than treating the missing aggregate as
zero.

`llm_route_failed.attempt` remains the one-based route position, not an internal
transport-attempt count. A possibly dispatched failure with no valid usage is
journaled with `cost_estimated: true`; missing `cost_microusd` is not proof of
zero spend. The report stays unpriced while leaving token budgets and settled
cost totals unchanged. `fallback_index` is its zero-based equivalent;
`routes_total` counts declared routes. `fallback_taken` means the gateway
selected the next declared route, not that it sent a request. The gateway
records this choice when settling the failed attempt. Budget admission or
capability checks can still stop dispatch. A `next_route` decision with no
remaining route sets `fallback_taken` to false.

Once any stream event has been forwarded, a mechanism guard
refuses both retry and fallback regardless of policy. Ordinary route failures
are observation events subject to the contract's audit configuration, not
completion or continuation authorization. Failures with known token usage or
`web_search` liability are durable budget state and cannot be filtered.
See the provider guide's
[transport policy](llm-provider-guide.md#transport-retry-and-route-policy) for
defaults, matching, bounds, and duplicate-dispatch uncertainty.

## Cost metrics

`run_finished` may carry a `metrics` object with accumulated step counts,
`llm_calls`, `tokens_input`, `tokens_output`, `tokens_cached_input`,
`tokens_cache_creation_input`, `tokens_total`, `cost_microusd`, and
`duration_ms`. Terminal metric attachment is best-effort: a recorded
`run_finished` can omit `metrics` when synthesis fails, while its terminal
`status` remains readable. `run_error`, `run_canceled`, and `run_interrupted`
also include `metrics` when the writer can attach them. On any terminal event,
omission means unknown, never zero, and consumers do not fall back to earlier
terminal records. A terminal run with omitted metrics has unavailable totals
rather than fabricated accounting.

`llm_call.tokens` reports total `input`, `output`, `reasoning` (included in
`output`), `cached_input` (cache reads), and `cache_creation_input` (cache writes).
The two cache buckets are disjoint subsets of `input`, not extra tokens to add
to it. Missing optional cache counters decode as zero, but a missing cache split
is not a reported zero: it carries an omitted-split marker (`cached_input_omitted`,
`cache_creation_input_omitted`) recording that the zero is unattributed residual
inside `input`. Malformed counts, overlapping subsets, and arithmetic overflow
fail closed. OpenAI Chat/Responses already
report inclusive input totals; Anthropic's ordinary input, cache reads, and
cache creation counts are summed to obtain total input, including in streams.

Costs are rounded `microUSD` integers (`USD = cost_microusd / 1_000_000`).
For the selected provider/model pricing row, the per-call estimate is:

```text
ordinary_input = input - cached_input - cache_creation_input
microUSD = ordinary_input * input_cost_per_million_usd
         + cached_input * cache_read_input_cost_per_million_usd
         + cache_creation_input * cache_creation_input_cost_per_million_usd
         + output * output_cost_per_million_usd
         + web_search.calls * web_search_call_cost_usd * 1_000_000
```

A provider that omits a cache split leaves its share inside the unattributed
residual, which settles at the dearest configured candidate rate (the ordinary input rate
or the omitted split's own rate), so the journaled charge stays conservative
with respect to configured prices.
This cache uncertainty sets `cost_estimated` when the non-zero residual contains
an omitted share and that share's candidate differs from the ordinary input rate
in either direction or any candidate rate for that share is unconfigured under
optional pricing (an inherited ordinary fallback counts as unconfigured, so the
settlement may sit below the provider's actual charge); the journaled total is
then exact-or-higher with respect to configured prices. Shares whose configured
candidates agree settle at the ordinary rate exactly, as do explicitly reported
splits including explicit zeros. Failed-attempt charges (`llm_route_failed.cost_microusd`)
settle at the same per-attempt tier rates and carry the same marker.

A known zero count contributes zero. For a positive count, the final term
applies when its per-unit price is known. When pricing is optional, an unknown
count or positive count without a configured price remains unmetered, never
free. With required pricing, a requested search with unknown units or a known
positive count without a price fails the call **after** journaling its known token
usage, priced cost, and available search events/citations. The search charge is
explicitly null. `llm_call.cost_microusd` is the priced portion, not a complete
estimate when a component is explicitly unmetered. No request and known zero
are distinct and do not create an unresolved charge.

A streaming secret-scan rejection permanently suppresses further deltas and
clears withheld text while consuming the same provider operation. If a completion
arrives, its known usage/search accounting is recorded once via `llm_call`, without
response content or provider state, and the original rejection still fails the
call even if the final text is clean. No retry or fallback follows rejection.
If the operation fails, ends, or is canceled without a completion, a request
that enabled hosted search records one durable `llm_route_failed.web_search`
liability: `{"calls": null, "cost_microusd": null}`, with no text, events, citations,
token usage, or fabricated `llm_call`. Its `kind` is `partial_stream` and
`fallback_taken` is false. Calls without hosted search do not create a liability.
Anthropic Messages requests with a possibly dispatched failure and no metered
completion also record this liability and are not retried or sent to another
route.
Queued completions on terminal/cancel paths are settled at most once, without
also recording an unknown liability.

The run budget persists `unresolved_search_cost` when any completed call has an
unknown/unpriced search charge or a failure records that liability; journal
replay restores it. Required-pricing
reservations refuse further provider requests while that marker is set, even
without a token/cost cap or when the next request disables search. Supplying a
rate later does not settle unknown historical charges.

A completed call that requested provider-hosted search has
`llm_call.web_search` with
`calls`, `cost_microusd`, `events`, and `citations`. A null call count means
unknown, never zero; a null search `cost_microusd` means unmetered, never free.
The search cost field is the hosted-search component of the priced portion
`llm_call.cost_microusd` shown above. `calls` is the provider-billable unit count
selected by the provider row's `web_search_billing`: OpenAI counts `search`
actions (not `open_page`/`find_in_page`); Azure reads the nonnegative integer
`tool_usage.web_search.num_requests`; Anthropic reads the nonnegative integer
`usage.server_tool_use.web_search_requests` per Messages segment. Missing or
invalid Azure/Anthropic usage and the default `unknown` mapping leave `calls`
null, never guessed from output items. A Messages search event may include
`error_code` for a provider-reported tool result error.
Events and citations remain complete independently of billing. If a streamed
terminal response omits output, its usage still controls Azure billing; only
OpenAI mode may fall back to observed search actions. All modes retain the
streamed events and citations in that case.

Rates are USD per 1M tokens. On the base row, each omitted cache rate falls
back to that row's ordinary input rate; explicit zero is honored. A tier row
inherits the base row's cache rate instead for a default-lifetime request; an
extended-TTL write prices from the tier's ordinary input rate (see below).
`require_pricing` requires ordinary input/output rates and resolved cache
rates for any nonzero cache usage. Before dispatch, even without a cost cap, required pricing
checks cache-read and cache-creation completeness in every reachable base/tier
row. A requested provider-hosted search whose billable count is unknown fails
after the response instead of being silently excluded from the cost budget;
no request and known zero usage are distinct. A configured Extended TTL may
derive creation pricing from the selected context tier's ordinary input rate,
provided every row has that input price; tier maxima cannot hide an unpriced
row. Post-response checks remain defensive.
Totals remain estimates,
not provider invoices, especially unless all actual categories are configured.
No provider-specific discounts or separate TTL rate schedules are inferred; extended writes use the configured input-rate multiplier. Admission reservations
use prompt bytes/4, the maximum requested output, and the highest configured
input-category rate on the selected row; they remain heuristic because token
count and fallback usage are not known before the request. Reported usage drives
the post-call budget check.

A selected row may declare context tiers (`cost_tiers`). The tier is chosen by
the request's whole prompt input, that is `ordinary_input + cached_input +
cache_creation_input`, and the tier with the greatest threshold the request
reaches prices the whole request: no token is split across two tiers and no
token is counted twice. A tier rate wins over the base row's rate for the same
category; a rate the tier does not name inherits the base row's rate for that
category. For a default-lifetime request a cache rate the tier does not name
therefore inherits the base row's cache rate, never the tier's own ordinary
input rate: an ordinary input price is not a cache price. An output rate the
tier does not name falls back
to the base row's output rate. A request that stays below every threshold is
priced at the base row. Admission reservations cannot prove which tier a
request reaches, so they reserve at the dearest rate any tier on the row
names.

With optional pricing, a missing rate for billed tokens sets `cost_estimated`
even if other tokens have a known positive charge. Only the priced portion
contributes to the total, so it may understate spend. An explicit zero rate
is a known price. A cost cap requires complete pricing before dispatch.
