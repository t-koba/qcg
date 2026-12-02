# Capability Matrix

Each row maps a user-visible guarantee to the live test that covers it.
`scripts/check-capability-matrix.sh` fails when a named test no longer
is registered in Cargo’s test listing for the current build, so a guarantee cannot be silently dropped while its claim stays
behind (ADR 0001: no inert promises).

| ID | Guarantee | Test |
|----|-----------|------|
| F01 | Graceful drain keeps abort handles and releases the store lock | `abort_handles_survive_graceful_drain` `h04_graceful_join_keeps_guard_until_both_sides_done` |
| F02a | Approved POST sends the original body once | `approved_post_sends_original_body_once` |
| F02b | Approved fs.write executes the original content once | `approved_fs_write_executes_original_content_once` |
| F02c | Pending sidecar restores the non-secret payload with digest binding | `pending_sidecar_restores_nonsecret_payload_with_digest_binding` |
| F03 | Discovery reflection screening rejects credential echo | `discovery_reflection_screening_rejects_credential_echo` |
| F07a | Ordinary execution errors reach failure hooks | `ordinary_execution_errors_reach_failure_hooks` |
| F07b | Warned run-started hook does not rerun after HITL resume | `warned_run_started_hook_does_not_rerun_after_hitl_resume` |
| F08 | Digest truncation never panics on any UTF-8 boundary | `truncate_with_digest_never_panics_on_any_boundary` |
| F09a | Catalog staleness returns after TTL and the view agrees | `staleness_returns_after_ttl_and_view_agrees` |
| F09b | Cache entries from other sources are ignored | `cache_from_other_sources_is_ignored` |
| F09c | Cache save failures are reported, not silent | `cache_save_failures_are_reported_not_silent` |
| F09d | View matches the runtime overlay for partial explicit config | `view_matches_runtime_overlay_for_partial_explicit` |
| F10 | Rate limits bucket by trusted identity or verified bearer; unverified bearers share the anonymous budget; overflow at capacity never refills an exhausted bucket or demotes an established identity | `verified_identity_is_isolated_but_unverified_shares_anonymous` `trusted_identity_header_keys_before_the_bearer` `rotating_fake_bearers_share_the_anonymous_budget` `verified_identity_keeps_its_own_bucket` `overflow_identities_fold_into_anonymous_without_refill` `small_cap_fold_keeps_established_independent_without_churn_refill` `small_cap_reject_denies_newcomers_without_touching_established` |
| F10b | Rate-limit capacity denials answer 429 without Retry-After while refillable exhaustion still carries it | `capacity_denial_has_no_retry_after_but_exhaustion_does` |
| F11 | OTLP spans export durable failures, cancels and interrupts as ERROR with cause; partial_success is reported, not full success; retryable failures retain the batch, non-retryable responses discard it | `failed_outcomes_export_as_error_not_ok` `cancel_and_interrupt_export_as_error_with_cause` `partial_success_is_observed_not_full_success` `collector_http_errors_follow_otlp_retry_statuses` `trace_cursor_retries_transient_batch_and_skips_permanent_rejection` |
| F12 | Parallel HITL interruption resumes siblings | `parallel_hitl_interruption_resumes_siblings` |
| F13a | Budget charges match attempts live and after fold | `budget_charges_match_attempts_live_and_after_fold` |
| F13b | Foreach single charge matches live and fold | `foreach_single_charge_matches_live_and_fold` |
| F13c | Budget boundary exact succeeds and over fails | `budget_boundary_exact_succeeds_and_over_fails` |
| F14a | Backup with missing target recovers before sweep | `backup_with_missing_target_recovers_before_sweep` |
| F14b | Fresh marked backup survives foreign sweep | `fresh_marked_backup_survives_foreign_sweep` |
| F14c | Corrupt marked backup is never swept | `corrupt_marked_backup_is_never_swept` |
| F14d | Failed commit restores old version and converges on rerun | `failed_commit_restores_old_version_and_converges_on_rerun` |
| F14e | Backup recovery and sweeping exclude live commits; unknown ownership is retained | `backup_maintenance_excludes_live_commits_and_retains_unknown_ownership` |
| F14f | Lock-open failure refuses backup deletion | `backup_sweep_refuses_unavailable_lock` |
| F14g | Uninstall cannot be undone by backup recovery | `uninstall_removes_owned_backups_without_resurrecting_the_generator` |
| F14h | Prepared backup collisions survive retry, sweep and uninstall; preparation never restores a directory | `backup_prepared_collision_survives_retry_maintenance_and_uninstall` |
| F14i | Pre-ownership crash windows retain ambiguity; durable ownership permits recovery | `backup_crash_probes_cover_durable_sidecar_before_and_after_rename` |
| F14j | Post-restore interruptions never adopt a replanted backup basename on retry, sweep or uninstall | `backup_restoring_collision_survives_retry_maintenance_and_uninstall` |
| F14k | Pre-restore-rename interruption retains the original package without inferring ownership | `backup_restoring_interruption_before_rename_retains_original_package` |
| F14l | Restoring sidecars retire only with an absent backup path and verified current target | `backup_restoring_orphan_retirement_requires_verified_target` |
| F14m | Post-cleanup interruptions never adopt a replanted directory, file or symlink on retry, sweep or uninstall | `backup_cleaning_collision_survives_retry_maintenance_and_uninstall` |
| F14n | Cleaning sidecars retire only with an absent backup path and verified current target; no-collision retries converge | `backup_cleaning_orphan_retirement_requires_verified_target` |
| F14o | Durable cleaning precedes backup removal; interruption before removal retains the original package | `backup_cleaning_interruption_before_removal_retains_original_package` |
| F15 | No-follow reads reject FIFOs without waiting for a writer (Unix) | `nofollow_read_refuses_fifo_without_waiting_for_a_writer` |
| F16 | Local catalog and cache reads reject oversized files with visible errors | `oversized_local_catalog_and_cache_fail_with_visible_errors` |
| F17 | Fork execution uses its admission snapshot; ordinary start/resume read once | `fork_snapshot_derivations_work_after_journal_removal` |
| F19 | Artifact reopens keep the verified device/inode and manifest hash; same-path replacement or swapped parents fail closed | `bundle_artifact_changes_after_preparation_abort_archive` `dedicated_zip_same_length_mutation_after_preflight_aborts_archive` `artifact_parent_swap_never_reads_outside_sentinel` |
| F20 | Artifact paths reject trailing separators, empty components and dot segments before any no-follow open | `artifact_open_rejects_trailing_and_empty_components` |
| F21 | Confirmation specs require explicit scope and operation digest; missing fields fail closed at the API boundary | `confirm_spec_requires_scope_and_operation_digest` |
| F22 | Continuation traces bind each read owner to the executed type ID, semantics version, safety and coverage; v1/v2 records and changed or unknown executors cannot claim that proof | `continuation_attestation_canonically_binds_all_executor_declarations` `same_type_id_requires_the_executed_semantics_version` `read_only_and_unknown_executors_do_not_attest_complete_reads` `restart_refuses_unsafe_or_missing_file_identity` |
| F23 | On Unix, check.schema traces bind normalized source and package-schema paths to digests of the exact bytes read through no-follow handles; missing, over-limit, invalid, unretainable or unsafe inputs never claim complete evidence | `exact_source_and_schema_bytes_change_independently` `missing_over_limit_invalid_or_unretainable_inputs_fail_closed` `aliases_preserve_execution_but_never_claim_complete_evidence` `schema_reader_refuses_a_terminal_symlink_after_path_resolution` |
| F24 | check.format traces bind normalized workspace-relative source paths to digests of the exact bytes parsed; a valid-UTF-8 format rejection retains that complete evidence, while missing, over-limit, invalid UTF-8 or unretainable reads never claim it; aliases or nonportable identities stay incomplete, and Windows evidence reads and rechecks refuse reparse redirection | `windows_workspace_evidence_refuses_replaced_parent_even_with_matching_bytes` `file_identity_is_of_consumed_bytes_not_path_or_parsed_value` `missing_or_unretainable_evidence_does_not_change_execution` `symlink_alias_is_not_complete_dependency_evidence` `nonportable_file_identity_is_incomplete_not_a_step_failure` |
| F25 | SSE shutdown markers carry no reconnection id, so the browser keeps the last real run-event id and a durable event after it is replayed | `sse_idless_markers_keep_replay_cursor_at_last_real_event` |
| F26 | SSE lagged and stream_error markers remain visible but carry no reconnection id; only one unsigned Last-Event-ID cursor is accepted, and diagnostic marker seqs cannot replace the last real browser cursor | `sse_idless_markers_keep_replay_cursor_at_last_real_event` `run_events_lag_marker_keeps_cursor_at_last_real_event` `last_event_id_rejects_repeated_and_non_cursor_values` `lagged_never_fabricates_a_cursor_past_real_events` |
| F27 | Follow-on MCP forms redact exact prior URL echoes from display text, refuse when redaction would alter requested validation schemas, and preserve current URL targets for explicit consent while redacting prior echoes elsewhere | `follow_on_form_redacts_display_echo_without_changing_its_schema` `follow_on_form_refuses_to_redact_a_requested_validation_schema` `mixed_follow_on_form_scrubs_prior_display_but_keeps_current_consent_target` |
| F28 | Same-round MCP URL echoes in accepted answers are redacted from durable public projections while original-schema validation, safe mixed fields, MCP resume values and exact retries survive restart | `mcp_url_mixed_answer_is_private_and_exact_retries_survive_restart` `mcp_url_mixed_answers_and_journal_resume_use_ordered_bindings` `mcp_url_answer_recovery_reconciles_staged_and_committed_values` |
| F06a | Concurrent same-file patches fail closed on base drift | `concurrent_same_file_patches_fail_closed_on_base_drift` |
| F06b | Anchored-patch commit rechecks observed bytes before replacement; a foreign edit at that boundary is preserved and fails as base drift | `commit_time_recheck_refuses_a_foreign_writer` |
| H03 | Conditional snapshots use exact-body ETags; matching If-None-Match (including `*` and weak comma-separated lists) returns 304 and malformed validators fail closed with 400 | `body_etag_is_the_exact_body_digest` `conditional_json_handles_lists_and_weak_comparison` `conditional_json_star_matches_any_existing_snapshot` `snapshot_etag_reflects_queue_position_changes` |
| H04 | HTTP run-view and artifact responses share a byte budget released with their bodies; dedicated per-request bounds reject before conditional 304 | `buffered_run_views_share_budget_until_response_bytes_drop` `dedicated_list_and_single_bounds_reject_before_conditionals` |
| H05 | HTTP side effects send a declared Idempotency-Key unchanged without the local fallback; duplicate or empty declarations are refused and the header stays in the approval digest | `declared_idempotency_header_reaches_receiver_without_fallback` `explicit_receiver_key_suppresses_only_http_fallback` `idempotency_header_rejects_case_insensitive_duplicates` `rendered_empty_idempotency_header_is_rejected_without_echoing_value` `explicit_idempotency_header_remains_bound_to_approval_details` |
| H06 | Safe HTTP reads are not approval-bound and are re-executed without a resend cache | `safe_http_read_reexecutes_without_resend_cache` `safe_http_reads_take_no_guard_but_still_checkpoint` `http_details_digest_headers_without_exposing_values` |
| H07 | Single-artifact downloads honor valid single-byte ranges (206) and unsatisfiable ranges (416); one matching strong If-Range permits partial delivery, while mismatches, unknown units, multipart ranges, and repeated Range or If-Range fields return the full 200 representation | `single_artifact_strong_etag_names_verified_bytes` `dedicated_list_and_single_bounds_reject_before_conditionals` |
| G01-01 | Forced cancel settles without self-conflict (no 409 without a peer) | `g01_forced_cancel_settles_without_self_conflict` |
| G01-02 | Peer execution lease blocks false local settlement | `g01_peer_execution_lease_blocks_false_settlement` |
| G01-03 | Natural completion racing cancel commits exactly one terminal | `completion_racing_with_cancel_commits_exactly_one_terminal_state` |
| G02-01 | Patch vs ordinary write serializes without losing updates | `g02_patch_vs_ordinary_write_serializes_without_loss` |
| G02-02 | Repair-style verify plus preserving write serializes vs ordinary write | `g02_repair_style_verify_then_preserving_write_serializes` |
| G02-03 | Delete/recreate keeps presence expectations through commit | `g02_delete_recreate_keeps_presence_expectation` |
| G02-04 | Guarded writer does not self-deadlock; parallelism kept | `g02_guarded_writer_does_not_self_deadlock_and_keeps_parallelism` |
| G03-01 | Accumulated admissions do not exhaust the scan budget | `g03_accumulated_admissions_do_not_exhaust_scan_budget` |
| G03-01b | Real admit plus GC plus reboot recovers under a tiny budget | `g03_gc_then_restart_recovers_under_small_budget` |
| G03-02 | Store scans skip coordination in lists and GC | `g03_store_scans_skip_coordination_in_lists_and_gc` |
| G03-02b | Shared peer init and refresh recover despite legacy locks | `g03_shared_refresh_recovers_despite_legacy_locks` |
| G03-03 | Concurrent same-run admission stays exclusive | `g03_concurrent_same_run_admission_stays_exclusive` |
| F18a | Provider-hosted web search is off unless the contract opts in | `hosted_search_is_off_by_default` |
| F18b | Contract max_calls is hosted-only; Responses carries its built-in bound alongside custom functions | `provider_web_search_schema_states_the_hosted_only_call_cap` `responses_payload_sends_the_hosted_search_tool` `hosted_search_keeps_the_function_tools_and_the_call_bound` |
| F18c | Hosted-search billable units follow explicit provider modes; all action events and citations survive direct/stream parsing | `openai_search_count_is_zero_with_no_search_actions` `hosted_search_billing_modes_preserve_events_and_citations` `hosted_search_terminal_output_controls_stream_fallback` `hosted_search_billing_config_is_explicit_and_api_specific` `bundled_responses_profiles_declare_their_search_billing_units` |
| F18d | An endpoint or model that cannot host the search is refused before the request | `hosted_search_is_refused_on_chat_completions` `hosted_search_is_refused_without_the_capability` |
| F18e | The hosted call is replayed so a resumed turn does not repeat the search | `hosted_search_carries_provider_state_for_the_replay` |
| F18f | The contract opt-in reaches the request and an absent opt-in does not | `the_provider_web_search_opt_in_reaches_the_request` `a_node_without_the_opt_in_asks_for_no_provider_search` |
| F18g | Hosted-search cost budgets distinguish unknown, zero, and unpriced positive usage | `contract_hosted_search_price_reaches_the_invocation_route` `a_priced_hosted_search_is_charged_per_call` `a_known_zero_hosted_search_has_zero_cost_without_a_rate` `unresolved_search_is_journaled_before_failure_and_blocks_required_pricing_after_replay` `secret_rejected_completions_account_safely_and_block_unresolved_search_replay` `rejected_delta_drains_completion_and_accounts_once_without_publication` `rejected_delta_without_completion_records_search_liability_and_blocks_replay` `required_pricing_does_not_require_hosted_search_when_none_was_requested` `an_unpriced_hosted_search_is_unmetered_not_free` |
| F18h | Anthropic Messages requires explicit model capability; it maps first-party options and rejects unsupported options | `anthropic_web_search_requires_registry_capability_and_rejects_options` |
| F18i | Messages JSON/SSE preserve server-tool errors, citations, signed thinking and explicit usage; error codes are bounded | `anthropic_web_search_stream_retains_assistant_blocks_errors_and_citations` `anthropic_search_error_codes_are_bounded_and_safe` |
| F18j | A paused Messages turn resumes with exact assistant state and a cumulative cap; tool-result continuations retain the original cap and pending server tools, split search results reconcile in wire order, a turn cannot close with an unresolved search call, new user turns reset the cap, agent checkpoints keep state private and restorable, and matching replay never re-executes or rebills acknowledged searches | `anthropic_paused_search_resumes_from_the_acknowledged_segment_without_repeating_it` `anthropic_paused_search_rejects_repeated_uses_excess_uses_and_stalls` `anthropic_search_result_can_follow_its_use_in_a_later_pause_segment` `anthropic_search_budget_survives_tool_result_continuations_but_resets_after_user` `anthropic_client_tool_continuation_keeps_search_budget_and_durable_replay` `anthropic_provider_state_checkpoint_is_private_and_restorable` |
| H01 | Committed HTTP starts replay under the same key, body and package SHA after package change/removal or restart; changed content conflicts and concurrent identical starts admit one run | `idempotent_start_replays_after_package_changes_or_disappears` `idempotent_start_reuses_run_after_restart` `idempotent_conflict_starts_no_second_run` `concurrent_idempotent_start_creates_one_run` |
| H02 | Run invalidation records are immutable and delete-auth-equivalent; invalidated run refs are refused by pinned/latest_terminal selectors while latest_success falls back, and corrupt records fail closed | `invalidation_http_has_delete_auth_parity_and_immutable_json_record` `invalidation_selectors_refuse_or_fall_back_and_corruption_fails_closed` |
| G06-01 | Patch preserves the executable bit and the script still runs | `g06_patch_preserves_executable_bit_and_runs` |
| G06-02 | Data mode kept; special bits sanitized; new files owner-only | `g06_data_mode_and_special_bits_are_sanitized` |
| G06-03 | Rejected patch leaves content and mode untouched | `g06_rejected_patch_leaves_content_and_mode_untouched` |
| G04 | Python SSE dispatches a flushed event before EOF; Python and TypeScript parse every byte split consistently | See `scripts/sdk-behavior/test_sse_behavior.py::test_g04_01_immediate_delivery_over_real_http` and `scripts/sdk-behavior/test_sse_behavior.py::test_g04_02_split_positions_match_unsplit`; TypeScript split assertion `scripts/sdk-behavior/test_sse_redirect.mjs::G04-02`, run by `scripts/check-sdk-behavior.sh` |
| G05 | TypeScript redirects terminate on loops/limits, resolve relative locations, strip authorization across origins/downgrades, release intermediate responses, and apply 303 method rules | See `scripts/sdk-behavior/test_sse_redirect.mjs::G05-01`, `scripts/sdk-behavior/test_sse_redirect.mjs::G05-02`, `scripts/sdk-behavior/test_sse_redirect.mjs::G05-03`, `scripts/sdk-behavior/test_sse_redirect.mjs::G05-04`, and `scripts/sdk-behavior/test_sse_redirect.mjs::G05-05`, run by `scripts/check-sdk-behavior.sh` |
| G07 | Capability mapping, generated SDK freshness/strict typing, and SDK behavior are separate CI gates | See `scripts/check-capability-matrix.sh`, `scripts/check-sdk.sh`, and `scripts/check-sdk-behavior.sh`, invoked by `scripts/check-core.sh` in CI |

The gate reads `cargo test --workspace -- --list`, and CI separately runs the
listed suites. Unix mode tests G06 are constrained to Unix and are excluded on
Windows. Script guarantees are exercised by the named CI gates, rather than
inferred from Rust function names. See [verification scope](verification-scope.md)
for API, CLI, SDK, UI, distribution and feature/OS coverage.
