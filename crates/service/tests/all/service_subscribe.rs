use api::RunStatus;
use camino::{Utf8Path, Utf8PathBuf};
use contract::Contract;
use engine::JournalWriter;
use futures_util::StreamExt as _;
use serde_json::json;
use service::LocalService;
use service::run_meta_dir;

/// Removes the temp root on drop so a failed assertion cannot leak test
/// directories (E04).
struct TempGuard(Utf8PathBuf);
impl Drop for TempGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(self.0.as_std_path());
    }
}

/// A unique temp root together with its drop guard.
fn temp_root(tag: &str) -> (TempGuard, Utf8PathBuf) {
    let root = Utf8PathBuf::from_path_buf(std::env::temp_dir())
        .expect("temporary directory path should be UTF-8")
        .join(format!("{tag}-{}", uuid::Uuid::now_v7()));
    (TempGuard(root.clone()), root)
}

/// Test-only service construction through the policy constructor (E04)
/// with explicit defaults.
fn test_service(
    generators_dir: Utf8PathBuf,
    runs_dir: Utf8PathBuf,
    providers_path: Option<Utf8PathBuf>,
) -> Result<LocalService, service::ServiceError> {
    test_service_with_deployment(
        generators_dir,
        runs_dir,
        providers_path,
        service::ServiceDeploymentPolicy::default(),
    )
}

/// The same construction with an explicit deployment policy, for tests that
/// need a smaller live event channel.
fn test_service_with_deployment(
    generators_dir: Utf8PathBuf,
    runs_dir: Utf8PathBuf,
    providers_path: Option<Utf8PathBuf>,
    deployment: service::ServiceDeploymentPolicy,
) -> Result<LocalService, service::ServiceError> {
    LocalService::with_generator_roots_policy_and_store_mode(
        vec![generators_dir],
        runs_dir,
        providers_path,
        policy::DEFAULT_MAX_ACTIVE_RUNS,
        policy::DEFAULT_MAX_TRACKED_RUNS,
        service::RunStoreMode::Exclusive,
        deployment,
    )
}

/// An isolated run root with a `generators/demo` tree, cleaned up on drop.
struct SubscribeFixture {
    _guard: TempGuard,
    run_id: String,
    generators_dir: Utf8PathBuf,
    generator_dir: Utf8PathBuf,
    runs_dir: Utf8PathBuf,
    run_dir: Utf8PathBuf,
}

impl SubscribeFixture {
    fn new(prefix: &str) -> Self {
        let (guard, root) = temp_root(&format!("service-subscribe-test/{prefix}"));
        let run_id = root.file_name().expect("temp root has a name").to_owned();
        let generators_dir = root.join("generators");
        let generator_dir = generators_dir.join("demo");
        let runs_dir = root.join("runs");
        let run_dir = runs_dir.join(&run_id);
        std::fs::create_dir_all(&generator_dir).unwrap();
        Self {
            _guard: guard,
            run_id,
            generators_dir,
            generator_dir,
            runs_dir,
            run_dir,
        }
    }

    fn service(&self) -> LocalService {
        test_service(self.generators_dir.clone(), self.runs_dir.clone(), None)
            .expect("service should initialize")
    }

    /// Writes the demo generator whose write flow emits `content`.
    fn write_generator(&self, content: &str) {
        std::fs::write(
            self.generator_dir.join(contract::MANIFEST_FILE),
            demo_manifest(content),
        )
        .unwrap();
    }

    /// Writes the demo generator and pins its package into the run directory.
    fn pin_generator(&self, content: &str) -> (Contract, String) {
        self.write_generator(content);
        pin_fixture_package(&self.generator_dir, &self.run_dir)
    }
}

/// The demo generator manifest: one write flow emitting `content`.
fn demo_manifest(content: &str) -> String {
    format!(
        r#"[generator]
id = "demo"
name = "Demo"
version = "0.1.0"

[permissions]
fs_read = []
network = []
commands = []
side_effects = "none"
side_effects_scope = "invocation"
fs_write = ["workspace"]

[permissions.containers]
enabled = false
[[flow]]
id = "write"
type = "write"
artifact = {{ label = "Result", required = true }}
[flow.params]
output_file = "result.txt"
content = "{content}""#
    )
}

fn pin_fixture_package(generator_dir: &Utf8PathBuf, run_dir: &Utf8PathBuf) -> (Contract, String) {
    let snapshot = run_dir.join("generator-package");
    std::fs::create_dir_all(&snapshot).unwrap();
    std::fs::copy(
        generator_dir.join(contract::MANIFEST_FILE),
        snapshot.join(contract::MANIFEST_FILE),
    )
    .unwrap();
    let contract =
        Contract::load_with_operational_limits(&snapshot, &policy::OperationalLimits::default())
            .unwrap();
    let package_sha256 =
        service::package::package_identity_sha256(&snapshot, &service::PackageLimits::default())
            .unwrap();
    (contract, package_sha256)
}

/// Appends one event to the run journal.
fn journal_event(run_dir: &Utf8Path, run_id: &str, kind: &str, data: serde_json::Value) {
    JournalWriter::create(
        &run_meta_dir(run_dir).join("journal.jsonl"),
        run_id,
        false,
        None,
    )
    .unwrap()
    .event(kind, data)
    .unwrap();
}

/// The durable admission event a recoverable run's journal starts with.
fn journal_run_queued(
    run_dir: &Utf8Path,
    run_id: &str,
    generator_dir: &Utf8Path,
    contract: &Contract,
    package_sha256: &str,
) {
    journal_event(
        run_dir,
        run_id,
        "run_queued",
        json!({
            "generator": "demo@0.1.0",
            "generator_path": generator_dir,
            "contract_sha256": &contract.sha256,
            "package_sha256": package_sha256,
            "inputs": {},
            "answers": {},
            "confirmations": {},
            "elapsed_budget_mode": "wall_clock",
            "schema_version": api::JOURNAL_SCHEMA_VERSION,
            "retention_days": 0,
            "priority": 0,
            "parent_run_id": null,
            "effective_max_total_steps": 64,
            "effective_policy_origin": "test",
        }),
    );
}

/// The `run_started` identity event for the demo generator.
fn journal_run_started(
    run_dir: &Utf8Path,
    run_id: &str,
    generator_dir: &Utf8Path,
    contract: &Contract,
    package_sha256: Option<&str>,
) {
    let mut data = json!({
        "generator": "demo",
        "generator_path": generator_dir,
        "contract_sha256": &contract.sha256,
        "inputs": {},
        "resource_hashes": [],
        "elapsed_budget_mode": "wall_clock",
        "step_budget_baseline": api::StepBudgetBaseline::INITIAL,
        "schema_version": api::JOURNAL_SCHEMA_VERSION,
    });
    if let Some(package_sha256) = package_sha256 {
        data["package_sha256"] = json!(package_sha256);
    }
    journal_event(run_dir, run_id, "run_started", data);
}

#[tokio::test]
async fn subscribe_replays_history_and_resumes_an_orphaned_run() {
    let fixture = SubscribeFixture::new("history");
    let (contract, package_sha256) = fixture.pin_generator("resumed");
    // A realistic orphaned journal starts with the durable admission event:
    // execution reuses the journaled ceiling and refuses to re-resolve one
    // (E04), so a journal without `run_queued` must fail closed, never run.
    journal_run_queued(
        &fixture.run_dir,
        &fixture.run_id,
        &fixture.generator_dir,
        &contract,
        &package_sha256,
    );
    journal_run_started(
        &fixture.run_dir,
        &fixture.run_id,
        &fixture.generator_dir,
        &contract,
        Some(&package_sha256),
    );

    let service = fixture.service();
    assert_eq!(
        service
            .snapshot(fixture.run_id.clone())
            .await
            .unwrap()
            .state,
        RunStatus::Queued
    );
    let mut events = service.subscribe(fixture.run_id.clone()).await.unwrap();
    let admitted = events.next().await.unwrap();
    assert_eq!(admitted.kind, "run_queued");
    let first = events.next().await.unwrap();
    assert_eq!(first.kind, "run_started");
    let started = first
        .data
        .run_started()
        .expect("run_started data should be typed");
    assert_eq!(started.generator, "demo");
    assert_eq!(started.contract_sha256, contract.sha256);
    service.resume_recovered_runs().await;
    let terminal = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let event = events.next().await.expect("resumed event stream closed");
            match event.kind.as_str() {
                "run_finished" => break event,
                "run_error" | "run_canceled" => {
                    panic!("resumed run terminated unexpectedly: {event:?}")
                }
                _ => {}
            }
        }
    })
    .await
    .expect("resumed run should finish");
    assert_eq!(terminal.kind, "run_finished");
    assert_eq!(
        service
            .snapshot(fixture.run_id.clone())
            .await
            .unwrap()
            .state,
        RunStatus::Succeeded
    );
    assert_eq!(
        std::fs::read_to_string(fixture.run_dir.join("workspace/result.txt")).unwrap(),
        "resumed"
    );
}

#[tokio::test]
async fn subscribe_cursor_semantics_never_skip_history() {
    // E12: history_last_seq is 1 here. Cursor 0 replays the single history
    // event; cursor 1 is exactly the history end and pends on the live tail;
    // cursors beyond the end (2 or a far-future value) fail closed toward
    // replay so an unseen event is never skipped. `Last-Event-ID` is
    // client-controlled (`run_detail` is FOREIGN): empty or garbage cursors
    // map to 0 and replay; a corrupt cursor can duplicate (filtered by seq)
    // but never lose real events.
    let fixture = SubscribeFixture::new("cursor");
    let (contract, package_sha256) = fixture.pin_generator("resumed");
    journal_run_started(
        &fixture.run_dir,
        &fixture.run_id,
        &fixture.generator_dir,
        &contract,
        Some(&package_sha256),
    );
    let service = fixture.service();

    let mut replay = service
        .subscribe_with_cursor(fixture.run_id.clone(), 0)
        .await
        .expect("cursor 0 should replay history");
    let first = tokio::time::timeout(std::time::Duration::from_secs(5), replay.next())
        .await
        .expect("history replay should arrive promptly")
        .expect("history must not end");
    assert_eq!(
        first.seq, 1,
        "cursor 0 must replay the single history event"
    );

    // Cursor 1 is exactly the history end: nothing to replay, pend on the
    // live tail.
    let mut live = service
        .subscribe_with_cursor(fixture.run_id.clone(), 1)
        .await
        .expect("boundary subscribe should succeed");
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(100), live.next())
            .await
            .is_err(),
        "cursor 1 must replay nothing and pend on live tail"
    );

    for cursor in [2, 999_999] {
        let mut future = service
            .subscribe_with_cursor(fixture.run_id.clone(), cursor)
            .await
            .expect("future cursor must clamp, not fail");
        let replayed = tokio::time::timeout(std::time::Duration::from_secs(5), future.next())
            .await
            .expect("future cursor replay should arrive promptly")
            .expect("future cursor stream must not end");
        assert_eq!(
            replayed.seq, 1,
            "a future cursor must replay from history, never skip it"
        );
    }

    // The HTTP layer maps empty/garbage to 0; prove 0 replays from start.
    for garbage in ["", "not-a-seq", "99999999999999999999999", "-1"] {
        let parsed: u64 = garbage.parse().unwrap_or(0);
        assert_eq!(parsed, 0, "garbage `{garbage}` must fail toward replay (0)");
        let mut stream = service
            .subscribe_with_cursor(fixture.run_id.clone(), parsed)
            .await
            .expect("garbage cursor must replay, not fail");
        let first = tokio::time::timeout(std::time::Duration::from_secs(5), stream.next())
            .await
            .expect("garbage replay should arrive promptly")
            .expect("garbage cursor stream must not end");
        assert_eq!(
            first.seq, 1,
            "a garbage cursor must replay from history start, never skip it"
        );
    }
}

#[tokio::test]
async fn subscribe_to_a_settled_run_ends_without_hanging() {
    // E12: subscribing to an already-terminal run must return history and
    // end, never pend on the live broadcast.
    let fixture = SubscribeFixture::new("settled");
    fixture.write_generator("done");
    let contract = Contract::load_with_operational_limits(
        &fixture.generator_dir,
        &policy::OperationalLimits::default(),
    )
    .unwrap();
    journal_run_started(
        &fixture.run_dir,
        &fixture.run_id,
        &fixture.generator_dir,
        &contract,
        None,
    );
    journal_event(
        &fixture.run_dir,
        &fixture.run_id,
        "run_finished",
        json!({"status": "success"}),
    );
    journal_event(
        &fixture.run_dir,
        &fixture.run_id,
        "graph_resolved",
        json!({"nodes": []}),
    );

    let service = fixture.service();
    let mut events = service.subscribe(fixture.run_id.clone()).await.unwrap();
    let kinds = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        let mut kinds = Vec::new();
        while let Some(event) = events.next().await {
            kinds.push(event.kind.clone());
        }
        kinds
    })
    .await
    .expect("a settled run must end its stream, not hang");
    assert!(
        kinds.iter().any(|kind| kind == "run_finished"),
        "history must include the terminal event: {kinds:?}"
    );
    for (cursor, expected) in [
        (1, vec![2, 3]),
        (2, vec![3]),
        (3, vec![]),
        (99, vec![1, 2, 3]),
    ] {
        let stream = service
            .subscribe_with_cursor(fixture.run_id.clone(), cursor)
            .await
            .unwrap();
        let seqs = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            stream.map(|e| e.seq).collect::<Vec<_>>(),
        )
        .await
        .expect("settled cursor must close");
        assert_eq!(seqs, expected);
    }
}

#[tokio::test]
async fn hitl_two_streams_continue_to_terminal_through_subscribe() {
    // E12: two live streams through the real subscribe path (not raw
    // broadcast) both continue past an HITL answer to the terminal event.
    use api::{AnswerPayload, StartRun};
    use std::collections::BTreeMap;

    let (_guard, root) = temp_root("subscribe-hitl");
    let generators_dir =
        Utf8PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/generators");
    let runs_dir = root.join("runs");
    let service = test_service(generators_dir, runs_dir, None).expect("service should initialize");
    let run_id = service
        .start_run(StartRun {
            generator_id: "ask-user".into(),
            inputs: BTreeMap::new(),
            ..Default::default()
        })
        .await
        .expect("interactive run should start");
    let mut first = service
        .subscribe(run_id.clone())
        .await
        .expect("first subscribe should succeed");
    let mut second = service
        .subscribe(run_id.clone())
        .await
        .expect("second subscribe should succeed");
    // Wait for Waiting through a snapshot (real service state, no mocks).
    for _ in 0..200 {
        if service
            .snapshot(run_id.clone())
            .await
            .is_ok_and(|snapshot| snapshot.state == api::RunStatus::Waiting)
        {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let question = service
        .snapshot(run_id.clone())
        .await
        .expect("snapshot should exist")
        .question
        .expect("run should expose its question");
    service
        .answer(
            run_id.clone(),
            question.id,
            AnswerPayload {
                values: BTreeMap::from([("answer".into(), serde_json::json!("brief"))]),
            },
        )
        .await
        .expect("answer should be accepted");
    for (index, stream) in [&mut first, &mut second].into_iter().enumerate() {
        let terminal = tokio::time::timeout(std::time::Duration::from_secs(15), async {
            loop {
                let event = stream.next().await.expect("HITL stream must continue");
                if api::is_terminal_event_kind(event.kind.as_str()) {
                    break event;
                }
            }
        })
        .await
        .unwrap_or_else(|_| panic!("stream {index} should reach a terminal event"));
        assert_eq!(terminal.kind, "run_finished");
    }
}

#[tokio::test]
async fn broadcast_overflow_continues_through_resubscribe() {
    // A small real live channel makes lag deterministic with eight writes.
    // The question is the synchronization point: subscribe before releasing
    // execution, leave the receiver unread, then resume from its lag cursor.
    let (_guard, root) = temp_root("subscribe-overflow");
    let generators = root.join("generators");
    let generator = generators.join("flood");
    std::fs::create_dir_all(&generator).unwrap();
    std::fs::write(
        generator.join(contract::MANIFEST_FILE),
        r#"[generator]
id = "flood"
name = "Flood"
version = "0.1.0"
[permissions]
fs_read = []
network = []
commands = []
side_effects = "none"
side_effects_scope = "invocation"
fs_write = ["workspace"]
[permissions.containers]
enabled = false
[[inputs.stages]]
id = "main"
[[inputs.stages.fields]]
id = "items"
required = true
type = "list"
item_type = "integer"
[[blocks.item]]
id = "write_item"
type = "write"
[blocks.item.params]
content = "item={{ item }}"
output_file = "items/{{ item }}.txt"
[[flow]]
id = "ready"
type = "ask_user"
[flow.params]
content = "Release the flood?"
options = ["yes"]
[[flow]]
id = "flood"
type = "foreach"
needs = ["ready"]
[flow.params]
items = "inputs.items"
max_iterations = 8
parallel = 2
subflow = "item"
[[flow]]
id = "done"
type = "write"
needs = ["flood"]
artifact = { label = "Done", required = true }
[flow.params]
content = "done"
output_file = "done.txt"
"#,
    )
    .unwrap();
    let service = test_service_with_deployment(
        generators,
        root.join("runs"),
        None,
        service::ServiceDeploymentPolicy {
            live_event_channel_capacity: 8,
            ..Default::default()
        },
    )
    .unwrap();
    let id = service
        .start_run(api::StartRun {
            generator_id: "flood".into(),
            inputs: std::collections::BTreeMap::from([(
                "items".into(),
                json!([0, 1, 2, 3, 4, 5, 6, 7]),
            )]),
            ..Default::default()
        })
        .await
        .unwrap();
    // Event-driven synchronization: wait for the journaled `run_waiting`
    // event itself instead of polling snapshot state against a wall-clock
    // bound. A slower runner only delays the event; it never fails the
    // test. The 60s timeout is a last-resort guard against a hung run, and
    // a terminal event first reports failure instead of being mistaken
    // for slowness.
    let mut waiter = service.subscribe(id.clone()).await.unwrap();
    let (waiting_seq, question_id) =
        tokio::time::timeout(std::time::Duration::from_secs(60), async {
            loop {
                let event = waiter.next().await.expect("waiting stream must continue");
                match &event.data {
                    api::RunEventData::RunWaiting(data) => {
                        break (event.seq, data.question.id.clone());
                    }
                    _ if api::is_terminal_event_kind(event.kind.as_str()) => {
                        panic!("run ended before waiting: {event:?}")
                    }
                    _ => {}
                }
            }
        })
        .await
        .expect("run must publish run_waiting");
    drop(waiter);
    let mut stream = service
        .subscribe_with_cursor(id.clone(), waiting_seq)
        .await
        .unwrap();
    service
        .answer(
            id.clone(),
            question_id,
            api::AnswerPayload {
                values: std::collections::BTreeMap::from([("answer".into(), json!("yes"))]),
            },
        )
        .await
        .unwrap();
    // The flood deterministically overflows the capacity-8 live channel
    // while this receiver stays unread. Let execution finish first through
    // a second, promptly-drained subscription (still event-driven: the
    // replayed `run_finished` is the completion signal, never a
    // wall-clock bound), so the lag marker below is the overflow signal
    // itself instead of a race with the flood. The bounds only guard a
    // hung run.
    tokio::time::timeout(std::time::Duration::from_secs(60), async {
        let mut cursor = waiting_seq;
        loop {
            let mut watch = service
                .subscribe_with_cursor(id.clone(), cursor)
                .await
                .unwrap();
            let mut progressed = false;
            while let Some(event) = watch.next().await {
                progressed = true;
                match event.kind.as_str() {
                    "run_finished" => return,
                    "lagged" => {
                        cursor = event.seq;
                        break;
                    }
                    _ if api::is_terminal_event_kind(event.kind.as_str()) => {
                        panic!("flood ended without success: {event:?}")
                    }
                    _ => {}
                }
            }
            if !progressed {
                panic!("completion watch ended without a terminal event");
            }
        }
    })
    .await
    .expect("flood must finish");
    let lag = tokio::time::timeout(std::time::Duration::from_secs(60), stream.next())
        .await
        .expect("lag marker must arrive")
        .expect("lag marker must be emitted");
    assert_eq!(lag.kind, "lagged", "overflow must exercise the lag path");
    assert_eq!(
        lag.seq, waiting_seq,
        "lag cannot advance past the last delivered event"
    );
    assert!(
        stream.next().await.is_none(),
        "lag marker ends the old tail"
    );
    let mut resumed = service.subscribe_with_cursor(id, lag.seq).await.unwrap();
    // Completion is the replayed `run_finished` event itself: draining
    // until the stream closes waits on journal truth, so a slower runner
    // only delays the terminal event instead of failing a wall-clock
    // bound. The timeout guards a hung run only.
    let replay = tokio::time::timeout(std::time::Duration::from_secs(60), async {
        let mut events = Vec::new();
        while let Some(event) = resumed.next().await {
            events.push(event);
        }
        events
    })
    .await
    .expect("resumed replay must end at the terminal event");
    assert!(!replay.is_empty());
    assert!(replay.iter().all(|event| event.seq > lag.seq));
    assert!(
        replay.windows(2).all(|pair| pair[0].seq < pair[1].seq),
        "replay cannot duplicate or reorder events"
    );
    assert_eq!(replay.last().unwrap().kind, "run_finished");
}

#[tokio::test]
async fn subscribe_serves_history_while_execution_lease_is_held() {
    // E12: subscribe is a read-only observation that joins neither the
    // store lock nor the per-run execution lease. Holding the execution
    // lease (exclusive writer contention, as a live peer would) must not
    // block history delivery.
    let fixture = SubscribeFixture::new("lease-contended");
    let (contract, package_sha256) = fixture.pin_generator("resumed");
    journal_run_queued(
        &fixture.run_dir,
        &fixture.run_id,
        &fixture.generator_dir,
        &contract,
        &package_sha256,
    );

    let service = fixture.service();
    // Exclusive writer contention: a peer holds the run execution lease
    // (`<meta>/execution.lock`, same file the engine locks). Subscribe
    // joins neither this lease nor the store lock, so history still serves.
    let meta = run_meta_dir(&fixture.run_dir);
    let lease = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(meta.join("execution.lock"))
        .unwrap();
    lease.try_lock().expect("execution lease should lock");
    let mut events = service.subscribe(fixture.run_id.clone()).await.unwrap();
    let admitted = tokio::time::timeout(std::time::Duration::from_secs(5), events.next())
        .await
        .expect("history must arrive despite the held lease")
        .expect("stream must yield");
    assert_eq!(admitted.kind, "run_queued");
}
