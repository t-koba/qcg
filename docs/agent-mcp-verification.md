# Agent and MCP verification matrix

This document defines the acceptance boundary for the bounded generation
harness. A successful browser demo or end-to-end run is not sufficient: every
layer below must pass independently before the feature is considered working.

## Agent contract and state machine

| Area | Required behavior | Verification |
|---|---|---|
| Final response | Plain text is accepted only without a schema. Schema-bound output must parse as JSON and pass local JSON Schema validation. | `agent_final_schema_is_locally_enforced_after_robust_json_parsing` |
| Validation retry | Invalid agent final output is journaled, returned to the model as explicit correction feedback with bounded schema-owned paths and violation categories, and checkpointed before the next bounded turn; schema-bound `llm.fill` retries use the same safe feedback. Exhaustion errors report a safe validation summary. Neither feedback nor errors echo response values or raw validator text. | `parse_agent_final`, agent checkpoint tests, package validation |
| Stop reason | `end_turn` requires no tool calls; `tool_use` requires tool calls. Token exhaustion and refusal fail explicitly. | `agent_stop_reason_must_match_the_response_shape` |
| Turn and token budgets | Parent and specialist agents have independent positive iteration and aggregate-token limits. | manifest validation and agent execution tests |
| Tool-call budgets | An aggregate limit and every declared per-tool limit are charged before execution. | `agent_resource_exhaustion_carries_typed_facts_without_numeric_parsing`, `agent_resource_exhaustion_emits_each_failure_exactly_once` |
| Delegation | A specialist can use only named sibling tools, cannot delegate recursively, and inherits side-effect restrictions. A deterministic integration fixture executes the complete parent-to-specialist-to-parent sequence. | `specialist_agents_are_bounded_and_inherit_delegated_side_effects`, `specialist_agents_reject_unknown_and_recursive_delegation`, `llm-agent-fake` fixture smoke |
| Skill activation | A `skill` agent tool exposes the declared skill catalog, activates only enumerated skills, returns instructions plus a path-only resource listing, reads requested references on demand, never grants permissions, and charges per-tool calls. | `agent_skill_tool_activates_a_skill_and_reads_references`, `skill_library_fixture_scans_child_skills` |
| Specialist schema | Specialist input and output schemas are package-relative, size/complexity bounded, compiled during validation, and output is validated locally. | manifest and step validation tests |
| Package paths | Prompt, response schema, specialist schema, resource, asset, and bundled executable paths are resolved through one canonical package boundary. Absolute paths, parent traversal, and symlink escapes fail before built-in loader dispatch or command execution. | `contract` path tests and `contract_load_rejects_resource_paths_before_loader_dispatch` |
| Specialist model | An override is resolved and capability-checked before the request; the parent model is not used as an intermediate validation target. | provider capability tests |
| Parallel calls | Multiple read-only calls may be returned in one model turn and are completed in deterministic order. Interactive or side-effectful calls in a parallel batch fail before execution. | specialist and side-effect tests |
| Interruption | Durable checkpoints preserve provider state, messages, token counts, and tool counts. An indeterminate side effect is never replayed automatically. | engine journal and agent checkpoint tests |
| HITL and handoff | User input, confirmation, MCP input-required, and handoff are distinct typed outcomes. Nested specialist handoff fails explicitly. | MCP form and specialist tests |

## Structured output and provider transports

| Area | Required behavior | Verification |
|---|---|---|
| Mode selection | `auto` selects native strict, native compatible, or prompt plus local validation from the schema and provider capabilities. | `native_schema_string_length_keeps_local_unicode_validation` (Auto selects native strict, then native compatible after the schema changes, with local unicode length validation) and `structured_output_mode_resolution_is_explicit_and_schema_aware` (Auto falls back to prompt for unsupported keywords while explicit native fails) |
| Structured output with tools | Native schema mode is used during tool-enabled turns only when the provider advertises `structured_output_with_tools`; otherwise `auto` selects prompt mode. An explicit unsupported native mode fails. | `structured_output_with_tools_respects_the_provider_capability` |
| Local validation | The complete supported JSON Schema dialect is compiled once per validation operation and reports every violation, including references, combinators, strings, numbers, arrays, and closed objects. Provider-native compatibility is a separate transport decision and never weakens local validation. | `engine` validation tests and response-schema step validation |
| OpenAI Chat | Tool call IDs, arguments, finish reasons, streaming deltas, and usage are normalized. | `llm` Chat request/response and stream tests |
| OpenAI Responses | Provider state is preserved across tool continuations and validated as an array. | `llm` Responses tests and agent checkpoint path |
| Anthropic Messages | Only the single structured-response tool input becomes final text, not accompanying commentary. Duplicate or mixed calls fail on both paths. | `anthropic_response_schema_tool_is_forced_and_text_on_both_paths` |
| Cancellation and limits | Requests have timeouts, bounded bodies, cancellation, and token accounting. | provider transport and engine gateway tests |

## MCP discovery and call contract

| Area | Required behavior | Verification |
|---|---|---|
| Lifecycle | Profiles choose `initialize` or `discover`; no implicit protocol fallback exists. Known public profiles are pinned to the lifecycle they actually implement. | `shipped_public_profiles_are_anonymous_and_pinned_to_exact_hosts` |
| Transport | Streamable HTTP and stdio perform real initialization, listing, calls, isolation, cancellation, timeout, and close/reap behavior. A malformed successful HTTP JSON body fails immediately instead of entering asynchronous task polling. | `mcp` HTTP and stdio integration tests, including `malformed_success_json_fails_immediately_instead_of_timing_out` |
| Endpoint transport policy | Non-loopback HTTP requires `allow_plaintext_private_http = true` on a regular `[[mcp_server]]` row, a literal RFC1918 IPv4 or bracketed IPv6 unique-local address (not a private DNS name), and no authentication, credential fields, static headers, or non-default OAuth settings. The host allowlist still applies. Stdio, OAuth, and public profiles cannot use the exception. | `plaintext_http_requires_opt_in_and_a_literal_private_ip`, `opted_in_plaintext_http_rejects_authentication_headers_and_oauth_settings`, `plaintext_http_opt_in_preserves_existing_url_and_schema_checks`, `public_profiles_require_https_and_cannot_opt_in` |
| Resolved IP policy | Operator `deny_private_ips` is off by default. When enabled, session and OAuth HTTP reject non-global literals and failed, empty, or mixed DNS answers; the connector uses the checked answer on each permitted hop. | `http_egress::tests`, `mcp_egress_*` |
| Discovery bounds | Pagination, response size, schema size, depth, node count, object width, and string length are bounded. | MCP schema and transport bound tests |
| Schema trust | Descriptions and annotations are sanitized, internal references/composition work, and external references are rejected. Discovery journals a canonical `mcp_catalog` digest per server, so between-runs definition drift stays detectable. | `mcp_schemas_are_sanitized_and_validated`, `catalog_record_digest_ignores_order_but_detects_definition_drift`, reference and complexity tests |
| Exact binding | A contract fixes profile ID, remote tool name, and optional per-tool `destinations` narrowing; the model sees only the declared alias. | manifest validation and `McpAgentTools::prepare` |
| Destination policy | Whole-value absolute, schemeless and protocol-relative targets are classified; ambiguous target slots refuse before static policy or decider. Operator `allowed_destinations` plus per-tool `destinations` narrowing (absent inherits, empty query-only) gate every execution, and resume reclassifies and refuses on mismatch. The sole exception is an exact remote tool name declared in the row's default-empty `non_network_tools`: its arguments skip extraction, ceiling, narrowing, decider and ambiguity checks at validation and execution. | `mcp_destination_classification`, `schemeless_destinations_obey_ceiling_and_narrowing`, `mcp_execution_checks_schemeless_policy_and_never_delegates_ambiguity`, `direct_schemeless_and_ambiguous_destinations`, `resumed_destinations_classify_schemeless_and_refuse_ambiguity`, `declared_non_network_tool_skips_extraction_but_undeclared_tools_do_not`, `direct_declared_non_network_tool_skips_extraction_but_undeclared_tools_do_not`, `non_network_tools_defaults_to_empty_when_omitted`, `non_network_tools_are_bounded_and_well_formed_on_both_transports` |
| Destination decider | Optional per-row `destination_decider` command (plus bounded `destination_decider_timeout_seconds`) consulted only on a static miss the narrowing admits; hosts-only stdin `{v,server,tool,hosts}`, strict boolean stdout `{v,allow}`, deny on unset/fail/timeout/malformed, binary gated by `permissions.commands`, verdict journaled as `mcp_destination_decision`, resume re-invokes fresh. Unset keeps the static ceiling exactly. | `destination_decider_is_optional_and_bounded`, `decider_defers_static_miss_but_never_widens_narrowing`, `decider_verdict_allows` cases in `policy::destination_decider`, engine `decide_destination` allow/deny/timeout tests, `resumed_destinations_recompute_and_compare` |
| Input | Model arguments are validated locally against the discovered input schema before transport. | `mcp_schemas_are_sanitized_and_validated` (local schema fixture) |
| Complete result | `content` must be an array. `isError` must be boolean when present. A successful typed result requires valid `structuredContent`; a typed tool error remains recoverable without it. | `mcp_result_requires_structured_content_only_for_successful_typed_results` |
| Direct CLI URL consent | A live terminal shows the full URL, host, requesting server/tool, and message without opening the URL. Only a live choice resumes the original tool call. Piped input, `--yes`, `--json`, and pre-provisioned URL answers cannot consent. Decline and cancel are protocol choices; Ctrl+C settles the run without submitting an answer. URLs remain private to the prompt and pending sidecar, not stdout, diagnostics, or the journal. | `terminal_url_choices_are_submitted_without_reissuing_the_original_call`, `noninteractive_run_refuses_url_consent_without_exposing_it` (Linux PTY and loopback MCP fixture) |
| Tasks and input-required | Task polling, cancellation, form and URL elicitation, and durable resume are bounded. The modern Discover lifecycle advertises both elicitation modes; URL rounds require explicit consent. Receiver-issued task handles and the exact pending request stay in the owner-only sidecar. Resuming the same task through `tasks/get` after restart or across sessions requires a stable receiver binding. OAuth and stdio handles have a private, nonserialized origin tied to the issuing live session; OAuth session recovery invalidates it, so these handles fail closed after restart, reconnect, or session replacement. `tasks/update` is sent only for the request the user saw. Opaque request state stays private; task failures and completed results that echo a private handle or raw request are withheld. A changed URL or form schema with the same request ID becomes a new question. No task is restarted with a fresh `tools/call`; missing, corrupt, expired, unsupported, or ambiguous continuations fail closed without automatic replay. | `modern_mrtr_is_exposed_for_durable_hitl_and_can_resume`, `streamable_http_task_starts_before_poll_and_resumes_across_sessions`, `streamable_http_task_resumes_input_through_update`, `streamable_http_task_update_refuses_changed_same_id_requests`, `streamable_http_task_update_refuses_missing_request_binding`, `streamable_http_task_expiry_does_not_restart_or_update`, `streamable_http_task_rejects_its_private_handle_in_tool_output`, `streamable_http_task_failure_does_not_expose_private_remote_details`, `completed_task_result_cannot_echo_its_private_input_request`, `form_request_state_stays_private_and_resumes_from_its_sidecar`, `mcp_bundle_excludes_private_url_and_form_question_state`, agent and direct MCP restart/input-required tests |
| Failure classification | Tool-declared errors return to the model. Transport, protocol, schema, credential-reflection, and cancellation errors fail the step explicitly. | `mcp_tool_error_is_recoverable_but_transport_error_is_not` and transport tests |
| Secret handling | Credentials never enter model-visible schemas/events, are scanned in results/errors, and are not printed by debug formatting; exact known prior URL echoes are redacted from follow-on forms, and same-round URL echoes are redacted from durable answer projections without changing schema validation or safe mixed answers. | mcp credential and reflection tests; `follow_on_form_redacts_display_echo_without_changing_its_schema`, `follow_on_form_refuses_to_redact_a_requested_validation_schema`, `mixed_follow_on_form_scrubs_prior_display_but_keeps_current_consent_target`, `mcp_url_mixed_answer_is_private_and_exact_retries_survive_restart` |

## Public Exa and Parallel profiles

The local tests verify the shipped anonymous profiles and exact host allowlists,
manifest bindings, and qcg's discovery, schema, and result handling using local
fixtures. They do not verify the live providers' availability or wire contracts.

From the repository root, opt in to the live check:

```sh
# POSIX shell
QCG_LIVE_MCP_SMOKE=1 cargo test -p mcp --test live_public -- --ignored --nocapture

# PowerShell
$env:QCG_LIVE_MCP_SMOKE = "1"; cargo test -p mcp --test live_public -- --ignored --nocapture
```

The ignored test fails before connecting if the opt-in is missing; ordinary CI
runs only offline tests. The live check uses the shipped qcg MCP profiles, with
no provider credentials or local registry overrides, and the built-in
`research_both` bindings. For each provider it checks the discovered tools and
input schemas, then makes one read-only search and one fetch of
`https://example.com/`, never a URL from the search results. Parallel's first
search omits `session_id`; the fetch reuses the provider-issued `session_id`
from that search result. Each provider has a 60-second deadline, a 256 KiB
response cap, and a two-page discovery limit.

The smoke check reports `UNAVAILABLE` when connection or transport does not
complete, `PROVIDER ERROR` when a reachable tool reports its own error, and
`CONTRACT MISMATCH` for missing tools or unexpected schemas, sessions, or
successful result shapes. Every category fails the test; none counts as a
passing contract check. Diagnostics do not print provider payloads, fetched
content, session IDs, or raw errors.

## Observability and demo UX

| Area | Required behavior | Verification |
|---|---|---|
| Tool events | Include tool ID/name, specialist name, typed status and phase, typed error, duration, bounded arguments/result, truncation, and sanitized source links. Every issued call reaches a terminal success, failure, input-required, or confirmation-required event even when validation, guardrails, budgets, execution, or output checks fail. | tool-event terminal-path tests, `tool_call_event_preserves_details_and_sanitizes_sources`, payload bound test |
| Specialist events | Start, handoff, completion, and failure are typed events with budgets, tools, turn, token totals, and stable failure codes. | run-event schema generation and frontend type checks |
| Browser display | The event log labels tool and specialist activity and renders public HTTP(S) sources as safe external links. | Svelte type check and browser E2E |
| Artifact UX | Artifact descriptions, preview metadata, safe inline preview, download, and deterministic archive behavior remain separate from agent/MCP output. | service/API/UI tests and distribution checks |
| Demo use | The built-in generator defaults to Exa plus Parallel, assigns schemas and explicit budgets to parent and specialist agents, and validates the generated package as the source of truth. | generator validation, fixture check, UI E2E |

## Performance and resource boundaries

No unbounded agent or MCP loop is accepted. Turns, aggregate tokens, aggregate
and per-tool calls, HTTP bodies, schemas, discovery pages, tool event payloads,
task polling, context size, command output, elapsed time, and parallel DAG work
all have explicit limits. Every serialized provider request and the complete
agent transcript are measured, not only the latest prompt. Truncation policies
compact tool results first, then textual message content with the configured
head/tail policy while preserving system instructions, tool-call identity, and
provider state; an impossible compaction fails explicitly. Sessions
and HTTP clients are shared only at the appropriate layer: process-level
credential/client state may be reused, while each run owns and closes its
protocol session. Resource behavior is checked by the concurrency, cancellation,
timeout, size-bound, workspace, and release distribution tests; correctness
limits do not rely on a timing-sensitive E2E assertion.

## Required validation order

1. Format, compile, generated-document, fixture, and contract validation.
2. `llm`, `mcp`, and `llm-steps` unit/integration suites.
3. The real anonymous Exa and Parallel contract test.
4. Full workspace tests and Clippy with warnings denied.
5. Frontend API generation check, Svelte check, and Vitest.
6. Distribution, server, and browser E2E checks.
7. GitHub CI on the pushed commit.

A failure at any layer blocks release; a later-layer pass never overrides an
earlier-layer failure.
