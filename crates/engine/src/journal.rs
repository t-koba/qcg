mod counters;
pub mod metrics_index;
mod migrate;
mod read;
mod serialize;
mod tail;
pub(crate) mod traces;
mod types;
mod writer;

/// Bounded metadata used to resolve contract limits before reading journal events.
pub const JOURNAL_IDENTITY_FILE: &str = "journal-identity.json";
pub const JOURNAL_IDENTITY_MAX_BYTES: usize = 1024 * 1024;

pub use counters::{select_series, with_selected_generator_counts};
pub use migrate::migrate_step_budget_baselines;
pub use read::*;
pub use serialize::*;
pub use tail::{
    read_last_seq_from_file_tail, read_last_seq_from_tail, repair_truncated_tail_locked,
};
#[doc(hidden)] // Service-only bridge; not part of the public continuation API.
pub use traces::ForkTraceProjection;
#[doc(hidden)]
pub use traces::{ContinuationRefusal, ResetPlanCandidate, plan_continuation};
pub use types::*;
pub(crate) use writer::sync_parent_dir;
pub use writer::{acquire_journal_read_lock, journal_lock_path};

#[cfg(test)]
mod tests {
    use super::*;
    use camino::{Utf8Path, Utf8PathBuf};
    use serde_json::{Value, json};
    use std::collections::BTreeSet;

    /// A real state-free durable kind for the bookkeeping tests below. The
    /// fold gate refuses invented kinds, and seq assignment, event counts,
    /// and tail windows behave identically for every durable record.
    const BOOKKEEPING_KIND: &str = "audit_degraded";

    fn test_limits(
        max_event_bytes: usize,
        max_total_bytes: usize,
        max_event_count: usize,
        max_state_bytes: usize,
    ) -> JournalLimits {
        JournalLimits {
            max_event_bytes: Some(max_event_bytes),
            max_total_bytes: Some(max_total_bytes),
            max_event_count: Some(max_event_count),
            max_state_bytes: Some(max_state_bytes),
            scan_window_bytes: None,
        }
    }

    #[test]
    fn audit_tail_uses_its_own_scan_window() {
        let (dir, path) = test_journal_paths("audit-read-bounds");
        let blob = "x".repeat(1_070_000);
        std::fs::write(&path, format!("{{\"seq\":7,\"blob\":\"{blob}\"}}\n")).unwrap();
        let bounds = RunReadBounds::from(JournalLimits {
            max_event_bytes: Some(1024),
            max_state_bytes: Some(1),
            scan_window_bytes: Some(1),
            ..JournalLimits::default()
        });
        assert_eq!(
            read_last_seq_from_file_tail(&path, bounds.audit()).unwrap(),
            7
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn admission_identity_records_the_audit_limits_used_by_the_writer() {
        let (dir, path) = test_journal_paths("audit-identity-bounds");
        let expected = policy::AuditLimits {
            max_event_bytes: Some(4096),
            max_total_bytes: Some(8192),
            max_event_count: Some(32),
        };
        let mut bounds = RunReadBounds::from(JournalLimits::default());
        bounds.set_audit_limits(expected).unwrap();
        let writer =
            JournalWriter::create_with_limits(&path, "audit-identity-bounds", false, None, bounds)
                .unwrap();
        writer
            .event("run_started", run_started_event("audit-bounds"))
            .unwrap();
        drop(writer);
        let identity: JournalIdentity = serde_json::from_slice(
            &std::fs::read(path.with_file_name(JOURNAL_IDENTITY_FILE)).unwrap(),
        )
        .unwrap();
        assert_eq!(identity.read_bounds.audit_limits(), expected);
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// A fresh temporary directory and the journal path inside it, named
    /// `journal-<label>` so a leftover from a crashed run is
    /// identifiable. The pid and a v7 uuid keep two concurrent runs of
    /// the same test from sharing a journal. The caller removes the
    /// directory when the test is done with it.
    fn test_journal_paths(label: &str) -> (std::path::PathBuf, Utf8PathBuf) {
        let dir = std::env::temp_dir().join(format!(
            "journal-{label}-{}-{}",
            std::process::id(),
            uuid::Uuid::now_v7()
        ));
        std::fs::create_dir_all(&dir).expect("test directory should be created");
        let path = Utf8PathBuf::from_path_buf(dir.join("journal.jsonl"))
            .expect("temporary path must be UTF-8");
        (dir, path)
    }

    /// The `run_started` payload the bookkeeping tests share: a complete
    /// generator descriptor for `label` plus the placeholder digests and
    /// envelope fields the fold copies through without inspecting. A test
    /// that needs a field beyond these keeps its own explicit payload.
    fn run_started_event(label: &str) -> Value {
        json!({
            "generator": format!("{label}@1.0.0"),
            "generator_path": label,
            "contract_sha256": "abc",
            "inputs": {},
            "resource_hashes": [],

            "step_budget_baseline":api::StepBudgetBaseline::INITIAL, "schema_version": api::JOURNAL_SCHEMA_VERSION, "elapsed_budget_mode":"wall_clock",
        })
    }

    /// One `step_started` record for `node`. The metrics fold counts these
    /// events, and `attempt` is the counter a retry would advance.
    fn step_started_event(node: &str) -> Value {
        json!({ "node": node, "type": "test", "attempt": 1 })
    }

    /// One `step_finished` record for `node`. `status` is the durable
    /// outcome the metrics fold splits succeeded from failed.
    fn step_finished_event(node: &str, status: &str) -> Value {
        json!({ "node": node, "status": status })
    }

    /// One `llm_call` record for `node` charging `input`, `output` and
    /// `cached_input` and `cache_creation_input` tokens plus `cost_microusd`. The budget fold sums
    /// these fields verbatim, so the caller's numbers are exactly what the
    /// assertions count.
    fn llm_call_event(
        node: &str,
        input: u64,
        output: u64,
        cached_input: u64,
        cache_creation_input: u64,
        cost_microusd: u64,
    ) -> Value {
        json!({
            "node": node,
            "provider": "fake",
            "model": "fake",
            "max_tokens": 128,
            "tokens": { "input": input, "output": output, "cached_input": cached_input, "cache_creation_input": cache_creation_input },
            "cost_microusd": cost_microusd,
        })
    }

    /// Appends a torn trailing line with no terminator, exactly what a
    /// crash between the payload write and its newline leaves behind.
    fn append_torn_tail(path: &Utf8Path) {
        use std::io::Write as _;
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(path)
            .expect("journal should open for append");
        file.write_all(b"{\"t\":\"step_started\",\"node\":")
            .expect("the torn tail should be written");
    }

    #[test]
    fn append_accepts_an_event_at_the_byte_limit() {
        let limits = test_limits(5, 32, 4, 64);
        let mut output = Vec::new();
        let mut stats = JournalStats::default();

        append_serialized_json_line(&mut output, b"12345".to_vec(), &mut stats, limits)
            .expect("an event exactly at the byte limit should be accepted");
        assert_eq!(output, b"12345\n");
        assert_eq!(
            stats,
            JournalStats {
                bytes: 6,
                events: 1
            }
        );

        let error =
            append_serialized_json_line(&mut output, b"123456".to_vec(), &mut stats, limits)
                .expect_err("an event over the byte limit should be rejected");
        assert!(matches!(
            error,
            JournalError::LimitExceeded {
                resource: "event",
                actual: 6,
                limit: 5,
            }
        ));
        assert_eq!(output, b"12345\n");
        assert_eq!(
            stats,
            JournalStats {
                bytes: 6,
                events: 1
            }
        );
    }

    #[test]
    fn append_accepts_total_bytes_at_the_limit() {
        let limits = test_limits(5, 12, 4, 64);
        let mut output = Vec::new();
        let mut stats = JournalStats::default();

        append_serialized_json_line(&mut output, b"12345".to_vec(), &mut stats, limits)
            .expect("the first event should fit within the total byte limit");
        append_serialized_json_line(&mut output, b"12345".to_vec(), &mut stats, limits)
            .expect("the total bytes exactly at the limit should be accepted");
        assert_eq!(
            stats,
            JournalStats {
                bytes: 12,
                events: 2
            }
        );

        let error = append_serialized_json_line(&mut output, b"x".to_vec(), &mut stats, limits)
            .expect_err("an event exceeding the total byte limit should be rejected");
        assert!(matches!(
            error,
            JournalError::LimitExceeded {
                resource: "total journal",
                actual: 14,
                limit: 12,
            }
        ));
        assert_eq!(output, b"12345\n12345\n");
        assert_eq!(
            stats,
            JournalStats {
                bytes: 12,
                events: 2
            }
        );
    }

    #[test]
    fn append_rejects_the_event_after_the_count_limit() {
        let limits = test_limits(8, 32, 2, 64);
        let mut output = Vec::new();
        let mut stats = JournalStats::default();

        append_serialized_json_line(&mut output, b"a".to_vec(), &mut stats, limits)
            .expect("the first event should fit within the count limit");
        append_serialized_json_line(&mut output, b"b".to_vec(), &mut stats, limits)
            .expect("the second event should fit within the count limit");

        let error = append_serialized_json_line(&mut output, b"c".to_vec(), &mut stats, limits)
            .expect_err("the event after the count limit should be rejected");
        assert!(matches!(
            error,
            JournalError::EventCountExceeded {
                actual: 3,
                limit: 2,
            }
        ));
        assert_eq!(output, b"a\nb\n");
        assert_eq!(
            stats,
            JournalStats {
                bytes: 4,
                events: 2
            }
        );
    }

    #[test]
    fn control_counts_only_durable_events() {
        check_durable_cap("control-stats", |path, id, limits, _| {
            JournalWriter::append_single_event(
                path,
                id,
                BOOKKEEPING_KIND,
                json!({"reason":"test"}),
                limits,
                None,
            )
            .map(|_| ())
        });
    }

    #[test]
    fn resync_counts_only_durable_events() {
        check_durable_cap("resync-stats", |_, _, _, writer| {
            writer.event(BOOKKEEPING_KIND, json!({"reason":"test"}))
        });
    }

    fn check_durable_cap(
        id: &str,
        append: impl Fn(&Utf8Path, &str, JournalLimits, &JournalWriter) -> Result<(), JournalError>,
    ) {
        let (dir, path) = test_journal_paths(id);
        let limits = test_limits(64 * 1024, 1024 * 1024, 3, 128 * 1024);
        let open = || JournalWriter::create_with_limits(&path, id, false, None, limits).unwrap();
        let writer = open();
        let peer = open();
        peer.event(BOOKKEEPING_KIND, json!({"reason":"test"}))
            .unwrap();
        peer.event("graph_resolved", json!({"nodes":[]})).unwrap();
        peer.event(BOOKKEEPING_KIND, json!({"reason":"test"}))
            .unwrap();
        let append = || append(&path, id, limits, &writer);
        append().expect("seq 4 is only the third durable event");
        assert!(matches!(
            append(),
            Err(JournalError::EventCountExceeded {
                actual: 4,
                limit: 3
            })
        ));
        let scan = read_journal_values(&path, limits).unwrap();
        assert_eq!(
            scan.events
                .iter()
                .map(|event| event["seq"].as_u64().unwrap())
                .collect::<Vec<_>>(),
            [1, 3, 4]
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn truncation_outside_the_lock_fails_closed() {
        // B09: durable history that shrinks outside the journal lock must
        // refuse seq assignment instead of reusing seq values on top of
        // the truncated file.
        let (dir, path) = test_journal_paths("truncate-guard");
        let writer = crate::JournalWriter::create(&path, "truncate-guard", false, None).unwrap();
        writer
            .event(BOOKKEEPING_KIND, json!({"reason": "test", "n": 1}))
            .expect("first event should append");
        writer
            .event(BOOKKEEPING_KIND, json!({"reason": "test", "n": 2}))
            .expect("second event should append");
        // External actor truncates committed history without the lock.
        std::fs::OpenOptions::new()
            .write(true)
            .open(&path)
            .expect("journal should open")
            .set_len(0)
            .expect("truncation should succeed");
        let error = writer
            .event(BOOKKEEPING_KIND, json!({"reason": "test", "n": 3}))
            .expect_err("append over truncated history must fail closed");
        assert!(
            error.to_string().contains("truncated"),
            "failure must identify truncation, got: {error}"
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn huge_tail_seq_follows_the_configured_event_limit() {
        // B09: the bounded backward scan honors the caller's event limit,
        // never a fixed default. A final line within the configured limit
        // resolves; one beyond it fails closed.
        let (dir, path) = test_journal_paths("huge-limit");
        let generous = test_limits(4 * 1024 * 1024, 64 * 1024 * 1024, 100, 128 * 1024);
        let writer =
            crate::JournalWriter::create_with_limits(&path, "huge-limit", false, None, generous)
                .expect("writer should open");
        writer
            .event(BOOKKEEPING_KIND, json!({"reason": "test", "n": 1}))
            .expect("first event should append");
        let big = "x".repeat(2 * 1024 * 1024);
        crate::JournalWriter::append_single_event(
            &path,
            "huge-limit",
            BOOKKEEPING_KIND,
            json!({"reason": "test", "blob": big}),
            generous,
            None,
        )
        .expect("huge peer event should append");
        assert_eq!(
            read_last_seq_from_tail(&path, generous).expect("generous limits must resolve"),
            2
        );
        // A narrowed event limit no longer covers the final line: the
        // backward scan exceeds its cap and the bounded full scan rejects
        // the oversized event, so resync fails closed instead of guessing.
        let narrow = test_limits(1024, 64 * 1024 * 1024, 100, 128 * 1024);
        let error = read_last_seq_from_tail(&path, narrow)
            .expect_err("narrowed limits must fail closed on the oversized tail");
        assert!(
            matches!(&error, JournalError::InvalidEvent(_)),
            "narrowed limits must fail closed on the oversized tail: {error:?}"
        );
        // A stale state.json must not stand in for the oversized tail: a
        // peer that appended then crashed before persisting state leaves
        // last_seq behind, and only the backward scan finds the truth.
        let state_path = path.with_file_name("state.json");
        let mut state: Value =
            serde_json::from_slice(&std::fs::read(&state_path).expect("state should exist"))
                .expect("state should parse");
        state["last_seq"] = Value::from(1);
        std::fs::write(
            &state_path,
            serde_json::to_vec(&state).expect("state should serialize"),
        )
        .expect("stale state should persist");
        assert_eq!(
            read_last_seq_from_tail(&path, generous).expect("stale state must not hide the tail"),
            2
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn resync_sees_huge_tail_events_for_seq_assignment() {
        // B09: a final event larger than the tail window must still count
        // for seq assignment; treating it as absent duplicates its seq.
        let (dir, path) = test_journal_paths("huge-tail");
        let limits = test_limits(4 * 1024 * 1024, 64 * 1024 * 1024, 100, 128 * 1024);
        let writer_a =
            crate::JournalWriter::create_with_limits(&path, "huge-tail", false, None, limits)
                .expect("writer A should open");
        writer_a
            .event(BOOKKEEPING_KIND, json!({"reason": "test", "n": 1}))
            .expect("first event should append");
        // Peer appends a single event larger than the tail window.
        let big = "x".repeat(2 * 1024 * 1024);
        crate::JournalWriter::append_single_event(
            &path,
            "huge-tail",
            BOOKKEEPING_KIND,
            json!({"reason": "test", "blob": big}),
            limits,
            None,
        )
        .expect("huge peer event should append");
        writer_a
            .event(BOOKKEEPING_KIND, json!({"reason": "test", "n": 3}))
            .expect("post-huge-tail append should succeed");
        let scan = read_journal_values(&path, JournalLimits::default())
            .expect("journal should be readable");
        let seqs = scan
            .events
            .iter()
            .filter_map(|event| event.get("seq").and_then(Value::as_u64))
            .collect::<Vec<_>>();
        assert_eq!(
            seqs,
            vec![1, 2, 3],
            "seq values must be unique and monotonic"
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn journal_event_rejects_state_at_the_byte_limit() {
        let (dir, path) = test_journal_paths("state-limit");
        // Creation seeds the writer run id into the persisted state, so
        // the exact-fit baseline carries it too.
        let seeded_state = crate::RunState {
            run_id: Some("state-limit-run".into()),
            ..crate::RunState::default()
        };
        let empty_state_bytes =
            serde_json::to_vec(&seeded_state).expect("the default run state should serialize");
        let limits = test_limits(64 * 1024, 128 * 1024, 8, empty_state_bytes.len());
        let journal =
            JournalWriter::create_with_limits(&path, "state-limit-run", false, None, limits)
                .expect("the empty state should fit exactly at the state limit");

        let error = journal
            .event("run_started", run_started_event("state-limit"))
            .expect_err("state growth over the limit should reject the event");
        assert!(matches!(
            error,
            JournalError::LimitExceeded {
                resource: "state",
                limit,
                ..
            } if limit == empty_state_bytes.len()
        ));
        let state = journal.state();
        assert_eq!(state.last_seq, 0);
        assert_eq!(state.contract_sha256, None);
        assert_eq!(
            std::fs::read(&path).expect("journal should be readable"),
            b""
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn read_rejects_a_large_newline_free_record_while_reading() {
        let (dir, path) = test_journal_paths("newline-free-limit");
        let limits = test_limits(8, 64, 4, 64);
        std::fs::write(&path, vec![b'x'; limits.max_event_bytes.unwrap_or(8) + 2])
            .expect("the oversized newline-free record should be written");

        let error = read_journal_values(&path, limits)
            .expect_err("an oversized newline-free record should be rejected");
        assert!(matches!(
            error,
            JournalError::LimitExceeded {
                resource: "event",
                actual: 10,
                limit: 8,
            }
        ));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn fold_journal_ignores_only_a_truncated_final_record() {
        let (_dir, path) = test_journal_paths("truncated-tail");
        std::fs::write(
            &path,
            concat!(
                "{\"t\":\"run_started\",\"run_id\":\"tail-test\",\"trace_id\":\"trace\",\"span_id\":\"span\",\"ts\":\"2026-01-01T00:00:00Z\",\"generator\":\"test@1\",\"generator_path\":\"test\",\"contract_sha256\":\"abc\",\"inputs\":{},\"resource_hashes\":[],\"step_budget_baseline\":{\"version\":1,\"used\":0,\"charged\":0},\"schema_version\":3,\"elapsed_budget_mode\":\"wall_clock\",\"seq\":1}\n",
                "{\"t\":\"step_started\",\"seq\":"
            ),
        )
        .expect("test journal should be written");
        let state = crate::RunState::fold_journal(&path)
            .expect("a truncated final record should be ignored");
        assert_eq!(state.run_id.as_deref(), Some("tail-test"));
        assert_eq!(state.contract_sha256.as_deref(), Some("abc"));
        assert_eq!(state.last_seq, 1);
    }

    #[test]
    fn run_finished_includes_accumulated_metrics() {
        let (dir, path) = test_journal_paths("metrics");
        let journal = JournalWriter::create(&path, "metrics-run", false, None).unwrap();
        journal
            .event("run_started", run_started_event("metrics"))
            .unwrap();
        journal
            .event("step_started", step_started_event("a"))
            .unwrap();
        journal
            .event("step_finished", step_finished_event("a", "success"))
            .unwrap();
        journal
            .event("step_started", step_started_event("b"))
            .unwrap();
        journal
            .event("step_finished", step_finished_event("b", "check_failed"))
            .unwrap();
        journal
            .event(
                "step_skipped",
                json!({
                    "node": "c",
                    "reason": model::FailureDetail::new(
                        model::FailureCode::DependencyUnsatisfied,
                        "dependency failed",
                    ),
                }),
            )
            .unwrap();
        journal
            .event(
                "repair_attempt_started",
                json!({ "node": "b", "repair": "r", "recheck": "c", "attempt": 1, "max_attempts": 2 }),
            )
            .unwrap();
        journal
            .event("llm_call", llm_call_event("r", 7, 3, 2, 1, 25))
            .unwrap();
        journal
            .event("run_finished", json!({ "status": "failed" }))
            .unwrap();

        let source = std::fs::read_to_string(&path).unwrap();
        let last = source.lines().last().unwrap();
        let event: Value = serde_json::from_str(last).unwrap();
        assert_eq!(event["t"], "run_finished");
        assert_eq!(event["metrics"]["steps_total"], 2);
        assert_eq!(event["metrics"]["steps_executed"], 2);
        assert_eq!(event["metrics"]["steps_succeeded"], 1);
        assert_eq!(event["metrics"]["steps_failed"], 1);
        assert_eq!(event["metrics"]["steps_skipped"], 1);
        assert_eq!(event["metrics"]["repair_attempts"], 1);
        assert_eq!(event["metrics"]["llm_calls"], 1);
        assert_eq!(event["metrics"]["tokens_input"], 7);
        assert_eq!(event["metrics"]["tokens_output"], 3);
        assert_eq!(event["metrics"]["tokens_cached_input"], 2);
        assert_eq!(event["metrics"]["tokens_cache_creation_input"], 1);
        assert_eq!(event["metrics"]["tokens_total"], 10);
        assert_eq!(event["metrics"]["cost_microusd"], 25);
        assert!(event["metrics"]["duration_ms"].as_u64().is_some());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn terminal_error_and_cancel_events_include_accumulated_metrics() {
        for (kind, payload) in [
            ("run_error", json!({ "error": "boom" })),
            (
                "run_canceled",
                json!({ "reason": model::FailureDetail::new(
                    model::FailureCode::Canceled,
                    "user canceled",
                ) }),
            ),
        ] {
            let (_dir, path) = test_journal_paths(&format!("terminal-{kind}"));
            let journal = JournalWriter::create(&path, "terminal-run", false, None).unwrap();
            journal
                .event("run_started", run_started_event("terminal"))
                .unwrap();
            journal
                .event("llm_call", llm_call_event("r", 7, 3, 2, 1, 25))
                .unwrap();
            journal.event(kind, payload).unwrap();

            let source = std::fs::read_to_string(&path).unwrap();
            let last = source.lines().last().unwrap();
            let event: Value = serde_json::from_str(last).unwrap();
            assert_eq!(event["t"], kind, "case {kind}");
            assert_eq!(event["metrics"]["llm_calls"], 1, "case {kind}");
            assert_eq!(event["metrics"]["tokens_input"], 7, "case {kind}");
            assert_eq!(event["metrics"]["tokens_output"], 3, "case {kind}");
            assert_eq!(event["metrics"]["tokens_cached_input"], 2, "case {kind}");
            assert_eq!(
                event["metrics"]["tokens_cache_creation_input"], 1,
                "case {kind}"
            );
            assert_eq!(event["metrics"]["tokens_total"], 10, "case {kind}");
            assert_eq!(event["metrics"]["cost_microusd"], 25, "case {kind}");
        }
    }

    #[test]
    fn poisoned_mutexes_do_not_leave_journal_unusable() {
        let (_dir, path) = test_journal_paths("poison");
        let journal = JournalWriter::create(&path, "poison-run", false, None).unwrap();

        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = journal.state.lock().unwrap();
            panic!("poison state mutex for recovery test");
        }));
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = journal.file.lock().unwrap();
            panic!("poison file mutex for recovery test");
        }));

        journal
            .event("run_error", json!({ "error": "recovered" }))
            .expect("poisoned journal locks should be recoverable");
    }

    #[test]
    fn budget_state_accumulates_across_journal_reopen() {
        let (_dir, path) = test_journal_paths("budget");
        {
            let journal = JournalWriter::create(&path, "budget-run", false, None)
                .expect("first journal round should open");
            journal
                .event("run_started", run_started_event("budget-run"))
                .expect("run should start");
            journal
                .event("step_started", step_started_event("first"))
                .expect("first step should start");
            journal
                .event("step_finished", step_finished_event("first", "success"))
                .expect("first step should finish");
            journal
                .event("llm_call", llm_call_event("first", 7, 3, 2, 1, 25))
                .expect("first LLM call should be recorded");
        }

        let journal = JournalWriter::create(&path, "budget-run", false, None)
            .expect("second journal round should open");
        journal
            .event(
                "run_resumed",
                json!({ "run_id": "budget-run", "step_budget_baseline": api::StepBudgetBaseline::INITIAL }),
            )
            .expect("run should resume");
        journal
            .event("step_started", step_started_event("second"))
            .expect("second step should start");
        journal
            .event("step_finished", step_finished_event("second", "success"))
            .expect("second step should finish");
        journal
            .event("llm_call", llm_call_event("second", 11, 5, 4, 1, 75))
            .expect("second LLM call should be recorded");
        journal
            .event("run_finished", json!({ "status": "success" }))
            .expect("run should finish");
        let state = journal.state();
        assert_eq!(state.budget.steps_executed, 2);
        assert_eq!(state.budget.steps_succeeded, 2);
        assert_eq!(state.budget.llm_calls, 2);
        assert_eq!(state.budget.tokens_input, 18);
        assert_eq!(state.budget.tokens_output, 8);
        assert_eq!(state.budget.tokens_cached_input, 6);
        assert_eq!(state.budget.tokens_cache_creation_input, 2);
        assert_eq!(state.budget.cost_microusd, 100);
        let source = std::fs::read_to_string(&path).expect("journal should be readable");
        let finished: Value = serde_json::from_str(source.lines().last().expect("finished event"))
            .expect("finished event should be JSON");
        assert_eq!(finished["metrics"]["steps_succeeded"], 2);
        assert_eq!(finished["metrics"]["llm_calls"], 2);
        assert_eq!(finished["metrics"]["tokens_total"], 26);
    }

    #[test]
    fn agent_checkpoint_is_durable_and_cleared_by_step_completion() {
        let (dir, path) = test_journal_paths("agent-checkpoint");
        let journal = JournalWriter::create(&path, "checkpoint-run", false, None).unwrap();
        journal
            .event(
                "agent_file_changes",
                json!({
                    "node": "agent", "removed_files": ["out/note.txt"], "written_files": []
                }),
            )
            .unwrap();
        journal
            .event(
                "agent_checkpoint",
                json!({
                    "node": "agent",
                    "turn": 1,
                    "phase": "turn_completed",
                    "checkpoint": {"next_turn": 2, "removed_files": ["out/note.txt"]}
                }),
            )
            .unwrap();
        assert!(
            journal
                .state()
                .checkpoints
                .contains_key(&model::NodePath::root("agent"))
        );
        journal
            .event(
                "step_finished",
                json!({"node":"agent","status":"success","files":[]}),
            )
            .unwrap();
        assert!(journal.state().checkpoints.is_empty());
        // The removal the agent's tools made outlives the checkpoint it
        // accompanies: the engine clears the checkpoint when the step
        // finishes, and a file the agent removed stays removed.
        assert_eq!(
            journal.state().removed_files,
            BTreeSet::from(["out/note.txt".to_string()]),
            "the removal must outlive the checkpoint the engine cleared"
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn truncated_tail_is_repaired_before_append() {
        let (dir, path) = test_journal_paths("truncate");
        {
            let journal = JournalWriter::create(&path, "truncate-run", false, None).unwrap();
            journal
                .event("run_started", run_started_event("truncate"))
                .unwrap();
        }
        // Simulate a crash leaving a torn trailing line without a newline.
        append_torn_tail(&path);
        let journal = JournalWriter::create(&path, "truncate-run", false, None)
            .expect("reopen must repair the torn tail");
        journal
            .event("step_started", step_started_event("after"))
            .expect("append after repair must succeed");
        let scan = read_journal_values(&path, JournalLimits::default())
            .expect("fold after repair must succeed");
        let kinds = scan
            .events
            .iter()
            .map(|event| event["t"].as_str().expect("event kind"))
            .collect::<Vec<_>>();
        assert_eq!(kinds, ["run_started", "step_started"]);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn terminal_event_writes_marker_and_continuation_clears_it() {
        // Sensitive-8: a graceful terminal event seals the journal with a
        // `.clean_shutdown` marker; a later non-terminal append clears it
        // so a continued run never carries a stale shutdown claim.
        let (dir, path) = test_journal_paths("marker");
        let marker = path.with_file_name(".clean_shutdown");
        let journal = JournalWriter::create(&path, "marker-run", false, None).unwrap();
        journal
            .event("run_started", run_started_event("marker"))
            .unwrap();
        assert!(
            !marker.exists(),
            "a non-terminal event must not leave a shutdown marker"
        );
        journal
            .event(
                "run_interrupted",
                json!({ "reason": {"code": "interrupted", "message": "grace"} }),
            )
            .unwrap();
        assert!(
            marker.exists(),
            "a graceful terminal event must write the shutdown marker"
        );
        journal
            .event("step_started", step_started_event("after"))
            .unwrap();
        assert!(
            !marker.exists(),
            "a continued run must clear the stale shutdown marker"
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn truncated_tail_with_marker_refuses_repair_as_tampering() {
        // Sensitive-8: a torn tail on a cleanly shut down journal is damage
        // to durable history, not a crash remnant, and refuses repair.
        let (dir, path) = test_journal_paths("tamper");
        {
            let journal = JournalWriter::create(&path, "tamper-run", false, None).unwrap();
            journal
                .event("run_started", run_started_event("tamper"))
                .unwrap();
            journal
                .event("run_finished", json!({ "status": "success" }))
                .unwrap();
        }
        // Damage durable history after the clean shutdown.
        append_torn_tail(&path);
        let error = match JournalWriter::create(&path, "tamper-run", false, None) {
            Ok(_) => panic!("a torn tail with a shutdown marker must refuse repair"),
            Err(error) => error,
        };
        assert!(
            error.to_string().contains("clean-shutdown marker"),
            "the refusal must name the tamper gate: {error}"
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn truncated_tail_without_marker_repairs_as_a_crash() {
        // Sensitive-8: without a shutdown marker the same torn tail is a
        // crash remnant and repairs as before.
        let (dir, path) = test_journal_paths("crash");
        {
            let journal = JournalWriter::create(&path, "crash-run", false, None).unwrap();
            journal
                .event("run_started", run_started_event("crash"))
                .unwrap();
        }
        assert!(
            !path.with_file_name(".clean_shutdown").exists(),
            "a crashed run must carry no shutdown marker"
        );
        append_torn_tail(&path);
        JournalWriter::create(&path, "crash-run", false, None)
            .expect("a torn tail without a marker must repair as a crash");
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn concurrent_single_appends_keep_seq_unique_and_monotonic() {
        // A01: service-side single appends and a live engine writer share
        // the cross-process journal lock, so seq values never duplicate even
        // when writers interleave create/event boundaries.
        let (dir, path) = test_journal_paths("concurrent");
        let engine = JournalWriter::create(&path, "concurrent-run", false, None).unwrap();
        engine
            .event("run_started", run_started_event("concurrent"))
            .unwrap();
        // Simulate a service control write racing the engine writer: the
        // single-append path re-folds under the same lock.
        JournalWriter::append_single_event(
            &path,
            "concurrent-run",
            "user_cancel_requested",
            json!({ "run_id": "concurrent-run", "operation_id": "op-1" }),
            JournalLimits::default(),
            None,
        )
        .unwrap();
        engine
            .event("step_started", step_started_event("n"))
            .unwrap();
        let scan = read_journal_values(&path, JournalLimits::default()).unwrap();
        let seqs: Vec<u64> = scan
            .events
            .iter()
            .map(|event| event["seq"].as_u64().unwrap())
            .collect();
        assert_eq!(
            seqs,
            vec![1, 2, 3],
            "seq values must be unique and monotonic"
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn complete_tail_without_newline_is_committed() {
        let (dir, path) = test_journal_paths("commit");
        {
            let journal = JournalWriter::create(&path, "commit-run", false, None).unwrap();
            journal
                .event("run_started", run_started_event("commit"))
                .unwrap();
            // Strip the final newline to simulate a committed event that
            // missed its terminator.
            let bytes = std::fs::read(&path).unwrap();
            assert_eq!(bytes.last(), Some(&b'\n'));
            std::fs::write(&path, &bytes[..bytes.len() - 1]).unwrap();
        }
        let journal = JournalWriter::create(&path, "commit-run", false, None)
            .expect("reopen must commit the complete tail");
        journal
            .event("step_started", step_started_event("after"))
            .unwrap();
        let scan = read_journal_values(&path, JournalLimits::default()).unwrap();
        assert_eq!(scan.events.len(), 2);
        let _ = std::fs::remove_dir_all(dir);
    }
    #[test]
    fn journal_reader_rejects_rounded_numbers_but_preserves_numeric_strings() {
        let (dir, path) = test_journal_paths("guarded-json-numbers");
        std::fs::write(
            &path,
            b"{\"t\":\"audit_degraded\",\"seq\":1,\"value\":{\"n\":18446744073709551616}}\n",
        )
        .unwrap();
        let error = read_journal_values(&path, JournalLimits::default())
            .expect_err("an oversized integer must not round while reading a journal");
        assert!(
            matches!(&error, JournalError::InvalidLine { .. })
                && error.to_string().contains("numbers must be integers"),
            "the reader should reject the raw numeric token: {error}"
        );

        std::fs::write(
            &path,
            b"{\"t\":\"audit_degraded\",\"seq\":1,\"value\":{\"n\":\"18446744073709551616\"}}\n",
        )
        .unwrap();
        let scan = read_journal_values(&path, JournalLimits::default())
            .expect("numeric-looking strings remain text");
        assert_eq!(scan.events[0]["value"]["n"], "18446744073709551616");
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn tail_reader_rejects_rounded_sequences_and_skips_only_a_torn_tail() {
        let (dir, path) = test_journal_paths("guarded-tail-seq");
        std::fs::write(&path, b"{\"seq\":1}\n{\"seq\":18446744073709551616}\n").unwrap();
        let error = read_last_seq_from_file_tail(&path, JournalLimits::default())
            .expect_err("an out-of-range seq must not be ignored");
        assert!(error.to_string().contains("numbers must be integers"));

        std::fs::write(&path, b"{\"seq\":1}\n{\"seq\":2").expect("torn tail should be written");
        assert_eq!(
            read_last_seq_from_file_tail(&path, JournalLimits::default())
                .expect("only an unterminated tail is skipped"),
            1
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn cache_creation_counter_is_optional_but_malformed_values_fail_closed() {
        let (dir, path) = test_journal_paths("cache-creation-counter");
        let writer = JournalWriter::create(&path, "cache-creation-counter", false, None)
            .expect("journal should open");
        let mut event = llm_call_event("n", 10, 1, 2, 3, 20);
        event["tokens"]
            .as_object_mut()
            .unwrap()
            .remove("cache_creation_input");
        writer
            .event("llm_call", event.clone())
            .expect("absent creation is zero");
        assert_eq!(writer.state().budget.tokens_cache_creation_input, 0);
        for (case, bad) in [
            ("null", json!(null)),
            ("negative", json!(-1)),
            ("fractional", json!(0.5)),
            ("string", json!("3")),
        ] {
            event["tokens"]["cache_creation_input"] = bad;
            let error = writer
                .event("llm_call", event.clone())
                .expect_err("malformed cache creation count must fail closed");
            assert!(
                matches!(&error, JournalError::InvalidEvent(_)),
                "case {case}: {error:?}"
            );
        }
        let _ = std::fs::remove_dir_all(dir);
    }
}
