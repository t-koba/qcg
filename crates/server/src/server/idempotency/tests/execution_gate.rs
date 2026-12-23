//! Cross-process barriers exercise the real orchestration and service admission.
use super::*;
use camino::Utf8PathBuf;
use std::{
    fs,
    ops::AsyncFnMut,
    process::{Child, Command},
    time::{Duration, Instant},
};

const KEY: &str = "execution-gate-test";
// Bound hangs while allowing for process startup and recovery on loaded Windows runners.
const CRASH_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const CHILD: &str = "server::idempotency::execution_gate_tests::gate_process";
// Barrier and child-process waits: bound hangs without flaking on loaded runners.
const PROCESS_WAIT: Duration = Duration::from_secs(20);

struct Fixture(Utf8PathBuf);
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
fn fixture_dir(prefix: &str) -> Fixture {
    Fixture(
        Utf8PathBuf::from_path_buf(std::env::temp_dir())
            .unwrap()
            .join(format!("{prefix}-{}", uuid::Uuid::now_v7())),
    )
}
fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + PROCESS_WAIT;
    while !done() {
        assert!(Instant::now() < deadline, "{what} timed out");
        std::thread::sleep(Duration::from_millis(10));
    }
}

async fn wait_async(what: &str, timeout: Duration, mut done: impl AsyncFnMut() -> bool) {
    tokio::time::timeout(timeout, async {
        while !done().await {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{what}"));
}

struct Process(Child);
impl Process {
    fn success(&mut self) -> bool {
        let mut status = None;
        wait_until("child process", || match self.0.try_wait().unwrap() {
            Some(exit) => {
                status = Some(exit);
                true
            }
            None => false,
        });
        status.unwrap().success()
    }
    fn kill(&mut self) {
        self.0.kill().unwrap();
        self.0.wait().unwrap();
    }
}
impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
fn spawn(runs: &Utf8PathBuf, mode: &str) -> Process {
    Process(
        Command::new(std::env::current_exe().unwrap())
            .args(["--exact", CHILD, "--nocapture"])
            .env("QCG_GATE_TEST_RUNS", runs.as_str())
            .env("QCG_GATE_TEST_MODE", mode)
            .spawn()
            .unwrap(),
    )
}
fn wait_file(runs: &Utf8PathBuf, name: &str) {
    wait_until(&format!("barrier: {name}"), || runs.join(name).exists());
}
async fn barrier(runs: &Utf8PathBuf, name: &str) {
    fs::write(runs.join(name), b"").unwrap();
    let deadline = Instant::now() + PROCESS_WAIT;
    while !runs.join(format!("{name}-go")).exists() {
        assert!(Instant::now() < deadline, "child barrier timed out: {name}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}
/// All keys share one registry lock, and the retry polls that registry while
/// this probe runs. A one-shot `try_acquire` can therefore report contention
/// rather than a key that cannot progress; retry within a bound instead.
fn acquire_gate_within(runs: &Utf8PathBuf, key: &str) -> ExecutionGate {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(gate) = ExecutionGate::try_acquire(runs, key).unwrap() {
            return gate;
        }
        assert!(Instant::now() < deadline, "gate for {key} stayed contended");
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// Take the run's execution lease, waiting out the engine task's handoff.
async fn execution_lease(run_dir: &Utf8PathBuf) -> fs::File {
    let lease = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(run_dir.join("meta/execution.lock"))
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        match lease.try_lock() {
            Ok(()) => return lease,
            Err(fs::TryLockError::WouldBlock) => tokio::task::yield_now().await,
            Err(error) => panic!("lease failed: {error:?}"),
        }
        assert!(Instant::now() < deadline, "execution lease timed out");
    }
}

fn key_path(runs: &Utf8PathBuf, key: &str, suffix: &str) -> Utf8PathBuf {
    runs.join("idempotency").join(format!(
        "{}{suffix}",
        hex::encode(Sha256::digest(key.as_bytes()))
    ))
}
fn pending_for(runs: &Utf8PathBuf, key: &str) -> Utf8PathBuf {
    key_path(runs, key, ".pending.json")
}
fn pending(runs: &Utf8PathBuf) -> Utf8PathBuf {
    pending_for(runs, KEY)
}
fn ready_for(runs: &Utf8PathBuf, key: &str) -> Utf8PathBuf {
    key_path(runs, key, ".json")
}

fn ready_record(runs: &Utf8PathBuf, key: &str) -> Option<durable::DurableIdempotencyRecord> {
    durable::load_durable_ready_result(runs, key, policy::IDEMPOTENCY_TTL).unwrap()
}

fn durable_record(
    key: &str,
    digest: &str,
    run_id: &str,
    publication_id: &str,
) -> durable::DurableIdempotencyRecord {
    durable::DurableIdempotencyRecord {
        binding: None,
        key: key.into(),
        digest: digest.into(),
        run_id: run_id.into(),
        generation: 1,
        created_at_unix: durable::now_unix().unwrap(),
        publication_id: publication_id.into(),
    }
}

/// Take the metadata lock that guards Ready publication and expiry.
fn idempotency_metadata_lock(runs: &Utf8PathBuf) -> fs::File {
    let lock = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(runs.join("idempotency/.idempotency.lock"))
        .unwrap();
    lock.lock().unwrap();
    lock
}
fn age_claim_for(runs: &Utf8PathBuf, key: &str) -> Vec<u8> {
    // Controlled clock seam, never a product mutation: only the timestamp changes.
    let path = pending_for(runs, key);
    let original = fs::read(&path).unwrap();
    let mut record: serde_json::Value = serde_json::from_slice(&original).unwrap();
    record["created_at_unix"] = 1.into();
    fs::write(path, serde_json::to_vec(&record).unwrap()).unwrap();
    original
}
fn age_claim(runs: &Utf8PathBuf) -> Vec<u8> {
    age_claim_for(runs, KEY)
}

fn shared_service(runs: &Utf8PathBuf) -> service::LocalService {
    let workspace = Utf8PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .to_owned();
    service::LocalService::with_generator_roots_policy_and_store_mode(
        vec![workspace.join("fixtures/generators")],
        runs.clone(),
        None,
        policy::DEFAULT_MAX_ACTIVE_RUNS,
        policy::DEFAULT_MAX_TRACKED_RUNS,
        service::RunStoreMode::SharedFilesystem,
        service::ServiceDeploymentPolicy::default(),
    )
    .unwrap()
}
fn state_with(
    service: service::LocalService,
    runs: &Utf8PathBuf,
) -> Arc<crate::server::config::AppState> {
    Arc::new(crate::test_state(
        service,
        runs.clone(),
        None,
        tokio_util::sync::CancellationToken::new(),
    ))
}

fn shared_state(runs: &Utf8PathBuf) -> Arc<crate::server::config::AppState> {
    state_with(shared_service(runs), runs)
}

async fn wait_snapshot(
    service: &service::LocalService,
    id: &str,
    timeout: Duration,
    what: &str,
    mut done: impl FnMut(&api::RunSnapshot) -> bool,
) -> api::RunSnapshot {
    let mut last = None;
    tokio::time::timeout(timeout, async {
        loop {
            let snapshot = service.snapshot(id.to_owned()).await.unwrap();
            if done(&snapshot) {
                return snapshot;
            }
            last = Some((snapshot.state, snapshot.seq));
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("run {id} did not reach {what}; last status: {last:?}"))
}

async fn wait_for_status(service: &service::LocalService, id: &str, status: api::RunStatus) {
    wait_snapshot(
        service,
        id,
        Duration::from_secs(10),
        &format!("{status:?}"),
        |snapshot| snapshot.state == status,
    )
    .await;
}

async fn wait_terminal(service: &service::LocalService, id: &str, timeout: Duration) {
    wait_snapshot(service, id, timeout, "a terminal state", |snapshot| {
        snapshot.state.is_terminal()
    })
    .await;
}

async fn start_run(service: &service::LocalService, generator_id: &str) -> String {
    service
        .start_run(api::StartRun {
            generator_id: generator_id.into(),
            ..Default::default()
        })
        .await
        .unwrap()
}

fn generator_for(scope: &str) -> &'static str {
    if scope == "answer" {
        "ask-user"
    } else {
        "side-effect-confirm"
    }
}

fn idempotency_headers(key: &str) -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert(policy::IDEMPOTENCY_HEADER, key.parse().unwrap());
    headers
}

fn count_events(
    events: &[serde_json::Value],
    matches: impl Fn(&serde_json::Value) -> bool,
) -> usize {
    events.iter().filter(|event| matches(event)).count()
}

fn journal_events(path: &Utf8PathBuf) -> Vec<serde_json::Value> {
    engine::read_journal_values(path, engine::JournalLimits::default())
        .unwrap()
        .events
}

async fn response_snapshot(response: axum::response::Response) -> api::RunSnapshot {
    serde_json::from_slice(
        &axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap(),
    )
    .unwrap()
}

fn answer_payload() -> api::AnswerPayload {
    api::AnswerPayload {
        values: std::collections::BTreeMap::from([(
            "answer".into(),
            serde_json::json!("detailed"),
        )]),
    }
}
fn confirm_decision(deny: bool) -> api::ConfirmDecision {
    api::ConfirmDecision {
        decision: if deny {
            api::ConfirmationDecision::Deny
        } else {
            api::ConfirmationDecision::Approve
        },
    }
}
fn interaction_body(scope: &str, interaction: &str, deny: bool) -> Vec<u8> {
    // Match run_detail's digest: interaction id, NUL, then the typed JSON body.
    let mut body = interaction.as_bytes().to_vec();
    body.push(0);
    body.extend(if scope == "answer" {
        serde_json::to_vec(&answer_payload()).unwrap()
    } else {
        serde_json::to_vec(&confirm_decision(deny)).unwrap()
    });
    body
}

async fn accept_interaction(
    service: &service::LocalService,
    scope: &str,
    id: &str,
    interaction: &str,
    denied: bool,
) -> Result<(), api::ApiError> {
    if scope == "answer" {
        service
            .answer(id.to_owned(), interaction.to_owned(), answer_payload())
            .await
    } else {
        service
            .confirm(
                id.to_owned(),
                interaction.to_owned(),
                confirm_decision(denied),
            )
            .await
    }
}

/// Wait until the run publishes the interaction a `scope` mutation targets.
async fn wait_interaction(
    service: &service::LocalService,
    id: &str,
    scope: &str,
    timeout: Duration,
) -> String {
    let snapshot = wait_snapshot(
        service,
        id,
        timeout,
        &format!("the {scope} interaction"),
        |snapshot| {
            assert!(
                !snapshot.state.is_terminal(),
                "run {id} reached terminal state {:?} before the {scope} interaction",
                snapshot.state
            );
            (scope == "answer" && snapshot.state == api::RunStatus::Waiting)
                || (scope == "confirm" && snapshot.state == api::RunStatus::Confirming)
        },
    )
    .await;
    if scope == "answer" {
        snapshot.question.unwrap().id
    } else {
        snapshot.confirm.unwrap().id
    }
}

#[tokio::test]
async fn gate_process() {
    let Ok(root) = std::env::var("QCG_GATE_TEST_RUNS") else {
        return;
    };
    let runs = Utf8PathBuf::from(root);
    let mode = std::env::var("QCG_GATE_TEST_MODE").unwrap();
    if mode == "collision" {
        let gate = ExecutionGate::try_acquire(&runs, "customer-11")
            .unwrap()
            .unwrap();
        assert!(
            ExecutionGate::try_acquire(&runs, "customer-5")
                .unwrap()
                .is_none()
        );
        barrier(&runs, "collision-held").await;
        drop(gate);
        return;
    }
    if mode == "leftover" {
        let _gate = ExecutionGate::try_acquire(&runs, KEY).unwrap().unwrap();
        // Deliberately skip destructors: the OS releases locks, not directory entries.
        std::process::exit(0);
    }
    if let Some(phase) = mode.strip_prefix("probe-") {
        // This process cannot replace, release or commit the expired same-key
        // claim: it cannot obtain the capability required by those APIs.
        let before = fs::read(pending(&runs)).unwrap();
        let other = format!("other-key-{phase}");
        // Acquire a distinct key first as a bounded positive control: it can
        // claim and release while the same-key owner holds its gate.
        let gate = acquire_gate_within(&runs, &other);
        // A same-key try_acquire can report None on transient registry
        // contention before it opens the key file, so it cannot prove exclusion
        // while the retry polls. Inspect the known owner's key lock directly;
        // the shared registry is not involved in that observation.
        assert!(durable::key_lock_is_held(&runs, KEY).unwrap());
        // A distinct key can both claim and release: no metadata lock was
        // held while the same-key process was waiting at a barrier.
        let (owner, generation) = match durable::claim_durable_pending_gated(
            &gate,
            &other,
            "digest",
            None,
            policy::IDEMPOTENCY_TTL,
            &Default::default(),
        )
        .unwrap()
        {
            ClaimOutcome::Owner {
                owner, generation, ..
            } => (owner, generation),
            other => panic!("unexpected: {other:?}"),
        };
        durable::release_durable_pending_gated(&gate, &other, &owner, generation).unwrap();
        assert_eq!(fs::read(pending(&runs)).unwrap(), before);
        return;
    }
    let service = shared_service(&runs);
    let state = state_with(service, &runs);
    if let Some(scope @ ("start_run" | "fork_run")) = mode
        .strip_suffix("-pre-admission")
        .or_else(|| mode.strip_suffix("-post-acceptance"))
    {
        let body = fs::read(runs.join("creation-request")).unwrap();
        let target = fs::read_to_string(runs.join("creation-target")).unwrap();
        let package = fs::read_to_string(runs.join("creation-package")).unwrap();
        let reserved = if scope == "start_run" {
            let request: api::StartRun = serde_json::from_slice(&body).unwrap();
            state
                .service
                .reserve_start_run_id(&request.generator_id)
                .unwrap()
        } else {
            state.service.reserve_fork_run_id(&target).await.unwrap()
        };
        let headers = idempotency_headers(KEY);
        with_idempotency(IdempotentCall {
            state: &state,
            headers: &headers,
            scope,
            target: &target,
            body: &body,
            digest_context: (scope == "start_run").then_some(package.as_bytes()),
            created: true,
            reserved_run_id: Some(reserved.clone()),
            execute: |context| async {
                assert_eq!(context.reserved_run_id.as_ref(), Some(&reserved));
                assert!(!runs.join(&reserved).exists());
                if mode.ends_with("-pre-admission") {
                    // The gate and Pending reservation exist, but neither service
                    // admission API has been called. The parent kills us here.
                    barrier(&runs, "creation-before-admission").await;
                }
                let id = if scope == "start_run" {
                    state
                        .service
                        .start_run_with_package_identity(
                            serde_json::from_slice(&body).unwrap(),
                            context.reserved_run_id,
                            &package,
                        )
                        .await
                } else {
                    state
                        .service
                        .fork_run_with_id(
                            &target,
                            serde_json::from_slice(&body).unwrap(),
                            context.reserved_run_id,
                        )
                        .await
                }?;
                assert_eq!(id, reserved);
                if mode.ends_with("-post-acceptance") {
                    assert!(runs.join(&reserved).exists());
                    // Service admission returned the reserved run, but this
                    // closure has not returned, so Ready cannot be published.
                    barrier(&runs, "creation-after-acceptance").await;
                }
                Ok(id)
            },
        })
        .await
        .unwrap();
        panic!("parent must kill request at the creation barrier");
    }
    let denial_prefix = mode
        .strip_prefix("deny-")
        .and_then(|mode| mode.strip_suffix("-crash"))
        .map(|prefix| prefix.parse::<usize>().unwrap());
    if let Some(scope @ ("answer" | "confirm")) = denial_prefix
        .map(|_| "confirm")
        .or_else(|| mode.strip_suffix("-crash"))
    {
        let (id, interaction): (String, String) =
            serde_json::from_slice(&fs::read(runs.join("interaction-target")).unwrap()).unwrap();
        let body = interaction_body(scope, &interaction, denial_prefix.is_some());
        let headers = idempotency_headers(KEY);
        with_idempotency(IdempotentCall {
            state: &state,
            headers: &headers,
            scope,
            target: &id,
            body: &body,
            digest_context: None,
            created: false,
            reserved_run_id: Some(id.clone()),
            execute: |context| {
                let id = &id;
                let state = &state;
                let runs = &runs;
                async move {
                    assert_eq!(context.reserved_run_id.as_ref(), Some(id));
                    if let Some(prefix @ 0..=1) = denial_prefix {
                        // Materialize the exact durable service prefix at a
                        // deterministic crash boundary, inside a real Pending
                        // operation/gate. No timing race or power-loss claim.
                        let path = runs.join(id).join("meta/journal.jsonl");
                        let observed = engine::RunState::fold_journal(&path).unwrap();
                        let Some(engine::Interaction::Confirmation { confirm }) =
                            observed.settled_pending()
                        else {
                            panic!("missing prompt")
                        };
                        assert_eq!(confirm.id, interaction);
                        let mut events = vec![(
                            "user_confirmed",
                            serde_json::json!({
                                "confirmation_id": interaction, "approved": false,
                            }),
                        )];
                        if prefix == 1 {
                            events.push((
                                "side_effect",
                                serde_json::json!({
                                    "kind": confirm.kind, "target": confirm.target,
                                    "decision": "denied_by_user",
                                }),
                            ));
                        }
                        engine::JournalWriter::append_events_if(
                            &path,
                            id,
                            events,
                            engine::JournalLimits::default(),
                            None,
                            |state| {
                                assert_eq!(state.last_seq, observed.last_seq);
                                Ok(())
                            },
                        )
                        .unwrap();
                    } else {
                        accept_interaction(
                            &state.service,
                            scope,
                            id,
                            &interaction,
                            denial_prefix.is_some(),
                        )
                        .await?;
                    }
                    // The journal append has completed, but Ready cannot be stored
                    // until this closure returns. The parent holds execution.lock.
                    barrier(runs, "interaction-accepted").await;
                    Ok(id.clone())
                }
            },
        })
        .await
        .unwrap();
        panic!("parent must kill request before Ready");
    }
    if mode.starts_with("cancel-") {
        let id = fs::read_to_string(runs.join("cancel-target")).unwrap();
        let headers = idempotency_headers(KEY);
        if mode == "cancel-crash" {
            with_idempotency(IdempotentCall {
                state: &state,
                headers: &headers,
                scope: "cancel",
                target: &id,
                body: &[],
                digest_context: None,
                created: false,
                reserved_run_id: Some(id.clone()),
                execute: |context| {
                    let id = &id;
                    let state = &state;
                    let runs = &runs;
                    async move {
                        assert_eq!(context.reserved_run_id.as_ref(), Some(id));
                        let operation_id = context.operation_id.unwrap();
                        let accepted = state
                            .service
                            .cancel_with_operation_id(id.clone(), operation_id.clone())
                            .await;
                        assert!(matches!(accepted, Err(api::ApiError::Conflict { .. })));

                        fs::write(runs.join("cancel-operation"), operation_id).unwrap();
                        barrier(runs, "cancel-accepted").await;
                        Ok(id.clone())
                    }
                },
            })
            .await
            .unwrap();
            panic!("parent must kill request before Ready");
        }
        let response = crate::server::run_detail::cancel_run(
            axum::extract::State(state),
            headers,
            axum::extract::Path(id),
        )
        .await
        .unwrap();
        assert_eq!(response.status(), axum::http::StatusCode::OK);
        return;
    }
    let reserved = state
        .service
        .reserve_start_run_id("hello-template")
        .unwrap();
    let request = api::StartRun {
        generator_id: "hello-template".into(),
        inputs: std::collections::BTreeMap::from([("name".into(), serde_json::json!("gate"))]),
        ..Default::default()
    };
    let headers = idempotency_headers(KEY);
    if mode == "retry" {
        fs::write(runs.join("retry-start"), b"").unwrap();
    }
    let result = with_idempotency(IdempotentCall {
        state: &state,
        headers: &headers,
        scope: "start_run",
        target: "",
        body: b"gate",
        digest_context: None,
        created: true,
        reserved_run_id: Some(reserved),
        execute: |context| async {
            let reserved = context.reserved_run_id;
            assert_ne!(
                mode, "retry",
                "same-key successor must replay, never execute"
            );
            barrier(&runs, "before").await;
            let id = state.service.start_run_with_id(request, reserved).await?;
            fs::write(runs.join("accepted-run"), &id).unwrap();
            // Paused inside keyed execution, after durable service acceptance
            // but before returning to Ready publication.
            barrier(&runs, "accepted").await;
            Ok(id)
        },
    })
    .await;
    let response = result.unwrap();
    assert_eq!(response.status(), axum::http::StatusCode::CREATED);
    if mode == "retry" {
        let id = fs::read_to_string(runs.join("accepted-run")).unwrap();
        assert_eq!(
            response.headers()[axum::http::header::LOCATION],
            format!("/api/runs/{id}")
        );
        assert_eq!(state.service.list_run_items().await.unwrap().len(), 1);
    }
}

#[tokio::test]
async fn colliding_keys_hold_gates_concurrently_and_waiters_cancel_cleanly() {
    let fixture = fixture_dir("qcg-gate-collision");
    let runs = &fixture.0;
    let first = ExecutionGate::try_acquire(runs, "customer-5")
        .unwrap()
        .unwrap();
    let mut second = spawn(runs, "collision");
    let deadline = Instant::now() + Duration::from_secs(5);
    while !runs.join("collision-held").exists() {
        assert!(
            second.0.try_wait().unwrap().is_none(),
            "distinct-key child exited before reaching its gate barrier"
        );
        assert!(
            Instant::now() < deadline,
            "collision gate barrier timed out"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        ExecutionGate::try_acquire(runs, "customer-11")
            .unwrap()
            .is_none()
    );
    // An unrelated gate is not a capability for this key, even on the old shard.
    assert!(
        durable::claim_durable_pending_gated(
            &first,
            "customer-11",
            "digest",
            None,
            policy::IDEMPOTENCY_TTL,
            &Default::default()
        )
        .is_err()
    );
    for key in ["customer-5", "customer-11"] {
        let wait = acquire_execution_gate(
            runs.clone(),
            key.into(),
            "digest".into(),
            config::IdempotencyTiming::DEFAULT,
        );
        tokio::pin!(wait);
        assert!(
            tokio::time::timeout(Duration::from_millis(150), &mut wait)
                .await
                .is_err()
        );
    }
    // Canceled waiters have closed their probes. Each release may reclaim its
    // inode immediately; the next opener never sees an old waiter acquire it.
    drop(first);
    let reopened = ExecutionGate::try_acquire(runs, "customer-5")
        .unwrap()
        .unwrap();
    assert!(
        ExecutionGate::try_acquire(runs, "customer-5")
            .unwrap()
            .is_none()
    );
    fs::write(runs.join("collision-held-go"), b"").unwrap();
    assert!(second.success());
    drop(reopened);
    assert_eq!(
        fs::read_dir(runs.join("idempotency/.execution"))
            .unwrap()
            .count(),
        0
    );
}

#[test]
fn expired_owner_is_fenced_before_and_after_service_acceptance() {
    let fixture = fixture_dir("qcg-gate");
    let runs = &fixture.0;
    let mut owner = spawn(runs, "owner");
    wait_file(runs, "before");
    // Age only while the owner is paused and before starting concurrent reads.
    // Rewriting a live claim with fs::write briefly exposes an empty file to
    // the retry's read-only preflight. The claim stays expired in both phases.
    age_claim(runs);
    let aged = fs::read(pending(runs)).unwrap();
    let mut retry = spawn(runs, "retry");
    wait_file(runs, "retry-start");
    for phase in ["before", "accepted"] {
        wait_file(runs, phase);
        // Expiry is not ownership: the gate-aware holder remains current
        // before and after acceptance, and the same-key retry must wait.
        assert!(spawn(runs, &format!("probe-{phase}")).success());
        assert_eq!(fs::read(pending(runs)).unwrap(), aged);
        assert!(retry.0.try_wait().unwrap().is_none());
        fs::write(runs.join(format!("{phase}-go")), b"").unwrap();
    }
    assert!(owner.success());
    assert!(retry.success());
    let ready = ready_record(runs, KEY).unwrap();
    assert_eq!(
        ready.run_id,
        fs::read_to_string(runs.join("accepted-run")).unwrap()
    );
    assert!(!pending(runs).exists());
    // Process exit releases ownership; maintenance reclaims any deferred lock
    // files separately, so this assertion checks acquisition rather than timing
    // an asynchronous unlink from another process.
    assert!(ExecutionGate::try_acquire(runs, KEY).unwrap().is_some());
}

#[test]
fn process_death_releases_gate_but_preserves_pending_evidence() {
    for phase in ["before", "accepted"] {
        let fixture = fixture_dir("qcg-gate-death");
        let runs = &fixture.0;
        let mut owner = spawn(runs, "owner");
        wait_file(runs, "before");
        if phase == "accepted" {
            fs::write(runs.join("before-go"), b"").unwrap();
            wait_file(runs, "accepted");
        }
        age_claim(runs);
        let before = fs::read(pending(runs)).unwrap();
        assert!(ExecutionGate::try_acquire(runs, KEY).unwrap().is_none());
        owner.kill();
        let gate = ExecutionGate::try_acquire(runs, KEY).unwrap().unwrap();
        assert_eq!(fs::read(pending(runs)).unwrap(), before);
        // Preserve existing same-key adoption only; this is NOT evidence that
        // a death after acceptance can be safely replayed for every route.
        let old: serde_json::Value = serde_json::from_slice(&before).unwrap();
        match durable::claim_durable_pending_gated(
            &gate,
            KEY,
            &request_digest("start_run", "", b"gate", None),
            None,
            policy::IDEMPOTENCY_TTL,
            &Default::default(),
        )
        .unwrap()
        {
            ClaimOutcome::Owner {
                run_id, generation, ..
            } => {
                assert_eq!(run_id.as_deref(), old["run_id"].as_str());
                assert!(generation > old["generation"].as_u64().unwrap());
            }
            other => panic!("unexpected: {other:?}"),
        }
    }
}

#[tokio::test]
async fn gate_waiters_report_conflict_or_configured_expiry_without_stealing() {
    let fixture = fixture_dir("qcg-gate-conflict");
    let runs = &fixture.0;
    let timing = config::IdempotencyTiming {
        peer_wait: Duration::from_millis(30),
        peer_poll: Duration::from_secs(10),
        ..config::IdempotencyTiming::DEFAULT
    };
    let gate = ExecutionGate::try_acquire(runs, KEY).unwrap().unwrap();
    let error = tokio::time::timeout(
        Duration::from_secs(2),
        acquire_execution_gate(runs.clone(), KEY.into(), "digest".into(), timing),
    )
    .await
    .unwrap()
    .err()
    .expect("configured gate wait must expire");
    assert_eq!(error.problem.status, 503);
    assert!(ExecutionGate::try_acquire(runs, KEY).unwrap().is_none());
    drop(gate);
    let gate = acquire_execution_gate(runs.clone(), KEY.into(), "digest".into(), timing)
        .await
        .unwrap();
    durable::claim_durable_pending_gated(
        &gate,
        KEY,
        "original",
        None,
        policy::IDEMPOTENCY_TTL,
        &Default::default(),
    )
    .unwrap();
    let error = tokio::time::timeout(
        Duration::from_secs(5),
        acquire_execution_gate(
            runs.clone(),
            KEY.into(),
            "different".into(),
            config::IdempotencyTiming::DEFAULT,
        ),
    )
    .await
    .unwrap()
    .err()
    .unwrap();
    assert_eq!(error.problem.status, 409);
    // Dropping a waiter cannot leave a blocking lock acquisition alive.
    {
        let wait = acquire_execution_gate(
            runs.clone(),
            KEY.into(),
            "original".into(),
            config::IdempotencyTiming::DEFAULT,
        );
        tokio::pin!(wait);
        assert!(futures_util::poll!(&mut wait).is_pending());
    }
    drop(gate);
}

#[tokio::test]
async fn cancel_process_crash_before_ready_reuses_mailbox_identity() {
    let fixture = fixture_dir("qcg-cancel-crash");
    let runs = &fixture.0;
    let owner = shared_service(runs);
    let id = start_run(&owner, "ask-user").await;
    wait_for_status(&owner, &id, api::RunStatus::Waiting).await;
    let run_dir = owner.run_dir_for(&id).await.unwrap();
    let lease = execution_lease(&run_dir).await;
    fs::write(runs.join("cancel-target"), &id).unwrap();
    // This single-threaded runtime stays blocked at the process barriers, so
    // the owner cannot drain the mailbox before we inspect and kill the request.
    let mut request = spawn(runs, "cancel-crash");
    wait_file(runs, "cancel-accepted");
    let operation = fs::read_to_string(runs.join("cancel-operation")).unwrap();
    let claim: serde_json::Value =
        serde_json::from_slice(&fs::read(pending(runs)).unwrap()).unwrap();
    assert_eq!(claim["operation_id"], operation);
    let mailbox = run_dir
        .join("meta/control")
        .join(format!("cancel-{operation}.json"));
    let original = fs::read(&mailbox).unwrap();
    request.kill();
    assert_eq!(fs::read(&mailbox).unwrap(), original);
    age_claim(runs);
    drop(lease);
    let mut retry = spawn(runs, "cancel-retry");
    assert!(retry.success());
    assert!(
        !mailbox.exists(),
        "successful settlement consumes the accepted mailbox"
    );
    assert!(!pending(runs).exists());
    assert!(ready_record(runs, KEY).is_some());
    owner
        .cancel_with_operation_id(id.clone(), operation.clone())
        .await
        .unwrap();
    owner
        .cancel_with_operation_id(id.clone(), operation.clone())
        .await
        .unwrap();
    let events = journal_events(&run_dir.join("meta/journal.jsonl"));
    let accepted: Vec<&serde_json::Value> = events
        .iter()
        .filter(|event| event["t"] == "user_cancel_requested")
        .collect();
    assert_eq!(
        accepted.len(),
        1,
        "one logical cancel must journal once: {events:?}"
    );
    assert_eq!(accepted[0]["operation_id"], operation);
    assert!(
        !mailbox.exists(),
        "terminal retry must not leave phantom control"
    );
}

#[tokio::test]
async fn direct_and_unkeyed_cancel_keep_fresh_operation_ids() {
    let fixture = fixture_dir("qcg-cancel-fresh");
    let service = crate::test_service(
        Utf8PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/generators"),
        fixture.0.clone(),
        None,
    )
    .unwrap();
    let state = state_with(service, &fixture.0);
    let id = start_run(&state.service, "ask-user").await;
    wait_for_status(&state.service, &id, api::RunStatus::Waiting).await;
    let run_dir = state.service.run_dir_for(&id).await.unwrap();
    let lease = execution_lease(&run_dir).await;
    for _ in 0..2 {
        assert!(matches!(
            state.service.cancel(id.clone()).await,
            Err(api::ApiError::Conflict { .. })
        ));
        let error = crate::server::run_detail::cancel_run(
            axum::extract::State(state.clone()),
            HeaderMap::new(),
            axum::extract::Path(id.clone()),
        )
        .await
        .unwrap_err();
        assert_eq!(error.problem.status, 409);
    }
    let controls: Vec<serde_json::Value> = fs::read_dir(run_dir.join("meta/control"))
        .unwrap()
        .map(|entry| serde_json::from_slice(&fs::read(entry.unwrap().path()).unwrap()).unwrap())
        .collect();
    let ids: std::collections::BTreeSet<_> = controls
        .iter()
        .map(|control| control["operation_id"].as_str().unwrap())
        .collect();
    assert_eq!(
        ids.len(),
        4,
        "direct and unkeyed calls must each use fresh IDs"
    );
    drop(lease);
    state.service.cancel(id.clone()).await.unwrap();
    state.service.cancel(id.clone()).await.unwrap();
    assert_eq!(
        fs::read_dir(run_dir.join("meta/control")).unwrap().count(),
        0
    );
}

#[tokio::test]
async fn aborted_interaction_requests_after_acceptance_retry_to_ready() {
    for scope in ["answer", "confirm"] {
        aborted_interaction_request_after_acceptance(scope).await;
    }
}

async fn aborted_interaction_request_after_acceptance(scope: &str) {
    let fixture = fixture_dir(&format!("qcg-{scope}-abort"));
    let runs = fixture.0.clone();
    let state = shared_state(&runs);
    let id = start_run(&state.service, generator_for(scope)).await;
    let interaction = wait_interaction(&state.service, &id, scope, Duration::from_secs(30)).await;
    let key = format!("{scope}-abort-after-acceptance");
    let headers = idempotency_headers(&key);
    let body = interaction_body(scope, &interaction, scope == "confirm");
    let (accepted, accepted_rx) = tokio::sync::oneshot::channel();
    let (_resume_tx, resume_rx) = tokio::sync::oneshot::channel::<()>();
    let owner_state = state.clone();
    let owner_headers = headers.clone();
    let owner_id = id.clone();
    let owner_interaction = interaction.clone();
    let owner_body = body.clone();
    let owner_scope = scope.to_owned();
    let request = tokio::spawn(async move {
        with_idempotency(IdempotentCall {
            state: &owner_state,
            headers: &owner_headers,
            scope: &owner_scope,
            target: &owner_id,
            body: &owner_body,
            digest_context: None,
            created: false,
            reserved_run_id: Some(owner_id.clone()),
            execute: |context| {
                let state = &owner_state;
                let id = &owner_id;
                let interaction = &owner_interaction;
                let scope = &owner_scope;
                async move {
                    assert_eq!(context.reserved_run_id.as_ref(), Some(id));
                    accept_interaction(&state.service, scope, id, interaction, true).await?;
                    accepted.send(()).unwrap();
                    let _ = resume_rx.await;
                    Ok(id.clone())
                }
            },
        })
        .await
    });
    accepted_rx.await.unwrap();
    let pending_path = pending_for(&runs, &key);
    let original = fs::read(&pending_path).expect("accepted request should retain Pending");
    assert!(
        ready_record(&runs, &key).is_none(),
        "the request is paused before Ready publication"
    );
    request.abort();
    assert!(request.await.unwrap_err().is_cancelled());
    wait_async(
        "aborted request must withdraw its in-memory waiter",
        Duration::from_secs(5),
        async || !state.idempotency.lock().await.contains_key(&key),
    )
    .await;
    assert_eq!(fs::read(&pending_path).unwrap(), original);
    let released = ExecutionGate::try_acquire(&runs, &key).unwrap();
    assert!(released.is_some(), "aborted request must release its gate");
    drop(released);
    age_claim_for(&runs, &key);

    let retry = with_idempotency(IdempotentCall {
        state: &state,
        headers: &headers,
        scope,
        target: &id,
        body: &body,
        digest_context: None,
        created: false,
        reserved_run_id: Some(id.clone()),
        execute: |context| {
            let state = &state;
            let id = &id;
            let interaction = &interaction;
            async move {
                assert_eq!(context.reserved_run_id.as_ref(), Some(id));
                accept_interaction(&state.service, scope, id, interaction, true).await?;
                Ok(id.clone())
            }
        },
    })
    .await
    .unwrap();
    assert_eq!(retry.status(), axum::http::StatusCode::OK);
    let ready = ready_record(&runs, &key).unwrap();
    assert_eq!(ready.run_id, id);
    let journal = runs.join(&ready.run_id).join("meta/journal.jsonl");
    let events = journal_events(&journal);
    let accepted_event = if scope == "answer" {
        "user_answered"
    } else {
        "user_confirmed"
    };
    assert_eq!(
        count_events(&events, |event| event["t"] == accepted_event),
        1,
        "retry after request cancellation must reuse the accepted interaction"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn aborted_denial_request_keeps_pending_and_gate_until_settlement_finishes() {
    let fixture = fixture_dir("qcg-denial-settlement-abort");
    let runs = fixture.0.clone();
    let state = shared_state(&runs);
    let id = start_run(&state.service, "side-effect-confirm").await;
    let interaction =
        wait_interaction(&state.service, &id, "confirm", Duration::from_secs(10)).await;
    let key = "denial-settlement-abort";
    let headers = idempotency_headers(key);
    let entered = Arc::new(tokio::sync::Notify::new());
    let (release, blocked) = std::sync::mpsc::channel();
    let blocked = Arc::new(std::sync::Mutex::new(blocked));
    let hook = {
        let entered = entered.clone();
        Arc::new(move || {
            entered.notify_one();
            blocked.lock().unwrap().recv().unwrap();
        })
    };
    let settlement_entered = entered.notified();
    let owner_state = state.clone();
    let owner_headers = headers.clone();
    let owner_id = id.clone();
    let owner_interaction = interaction.clone();
    let request = tokio::spawn(service::denial_settlement_test_hooks::BEFORE_SETTLE.scope(
        Some(hook),
        async move {
            crate::server::confirm_run(
                axum::extract::State(owner_state),
                owner_headers,
                axum::extract::Path((owner_id, owner_interaction)),
                axum::Json(confirm_decision(true)),
            )
            .await
        },
    ));
    settlement_entered.await;

    let pending_path = pending_for(&runs, key);
    let pending = fs::read(&pending_path).expect("accepted denial must retain Pending");
    assert!(ready_record(&runs, key).is_none());
    let run_dir = state.service.run_dir_for(&id).await.unwrap();
    let events = journal_events(&run_dir.join("meta/journal.jsonl"));
    assert_eq!(
        count_events(&events, |event| event["t"] == "user_confirmed"),
        1
    );
    assert_eq!(
        count_events(&events, |event| event["decision"] == "denied_by_user"),
        0
    );

    request.abort();
    assert!(request.await.unwrap_err().is_cancelled());
    assert_eq!(fs::read(&pending_path).unwrap(), pending);
    assert!(ready_record(&runs, key).is_none());
    assert!(
        ExecutionGate::try_acquire(&runs, key).unwrap().is_none(),
        "the detached settlement writer must retain the keyed gate"
    );
    release.send(()).unwrap();
    wait_async(
        "settlement completion must release the keyed gate",
        Duration::from_secs(5),
        async || ExecutionGate::try_acquire(&runs, key).unwrap().is_some(),
    )
    .await;
    age_claim_for(&runs, key);

    let response = tokio::time::timeout(
        Duration::from_secs(5),
        crate::server::confirm_run(
            axum::extract::State(state.clone()),
            headers,
            axum::extract::Path((id.clone(), interaction)),
            axum::Json(confirm_decision(true)),
        ),
    )
    .await
    .expect("same-key retry should settle promptly after the detached writer exits")
    .unwrap();
    assert_eq!(response.status(), axum::http::StatusCode::OK);
    assert_eq!(ready_record(&runs, key).unwrap().run_id, id);
    let events = journal_events(&run_dir.join("meta/journal.jsonl"));
    assert_eq!(
        count_events(&events, |event| event["t"] == "user_confirmed"),
        1
    );
    assert_eq!(
        count_events(&events, |event| event["decision"] == "denied_by_user"),
        1
    );
    assert_eq!(
        count_events(&events, |event| event["t"] == "run_finished"
            && event["status"] == "failed"),
        1
    );
    assert!(!run_dir.join("workspace/after.txt").exists());
}

// Process termination on the shared filesystem only, not a power-loss test.
#[tokio::test]
async fn interaction_process_crash_modes_retry_to_ready() {
    // Accepted interaction with the peer still holding the execution lease.
    for scope in ["answer", "confirm"] {
        interaction_process_crash(scope, None).await;
    }
    // Denied confirmation prefixes: decision only, decision + side effect,
    // and fully settled before Ready.
    for prefix in 0..=2 {
        interaction_process_crash("confirm", Some(prefix)).await;
    }
    // Terminal run: the execution lease is released before the crash.
    for scope in ["answer", "confirm"] {
        interaction_process_crash_with_lease(scope, None, false).await;
    }
}

async fn interaction_process_crash(scope: &str, denial_prefix: Option<usize>) {
    interaction_process_crash_with_lease(scope, denial_prefix, true).await;
}

async fn interaction_process_crash_with_lease(
    scope: &str,
    denial_prefix: Option<usize>,
    hold_execution_lease: bool,
) {
    let fixture = fixture_dir(&format!("qcg-{scope}-crash"));
    let runs = &fixture.0;
    let owner = shared_service(runs);
    let id = start_run(&owner, generator_for(scope)).await;
    let interaction = wait_interaction(&owner, &id, scope, Duration::from_secs(10)).await;
    let run_dir = owner.run_dir_for(&id).await.unwrap();
    // Waiting/Confirming is published before the old engine task necessarily
    // drops its execution lease. Prove the handoff before the peer starts;
    // otherwise it can exhaust the service lease wait while this current-thread
    // test blocks at the child barrier, leaving no local resumer to drive it.
    let lease = execution_lease(&run_dir).await;
    let lease = if hold_execution_lease {
        Some(lease)
    } else {
        lease.unlock().unwrap();
        None
    };
    drop(owner);
    fs::write(
        runs.join("interaction-target"),
        serde_json::to_vec(&(&id, &interaction)).unwrap(),
    )
    .unwrap();
    let accepted_events = || {
        let accepted = if scope == "answer" {
            "user_answered"
        } else {
            "user_confirmed"
        };
        journal_events(&run_dir.join("meta/journal.jsonl"))
            .into_iter()
            .filter(|event| event["t"] == accepted)
            .collect::<Vec<_>>()
    };
    let mode = denial_prefix.map_or_else(
        || format!("{scope}-crash"),
        |prefix| format!("deny-{prefix}-crash"),
    );
    let mut request = spawn(runs, &mode);
    wait_file(runs, "interaction-accepted");
    let original = fs::read(pending(runs)).unwrap();
    let claim: serde_json::Value = serde_json::from_slice(&original).unwrap();
    assert_eq!(claim["run_id"], id);
    assert_eq!(
        claim["digest"],
        request_digest(
            scope,
            &id,
            &interaction_body(scope, &interaction, denial_prefix.is_some()),
            None
        )
    );
    assert!(ready_record(runs, KEY).is_none());
    let accepted = accepted_events();
    assert_eq!(accepted.len(), 1);
    if scope == "answer" {
        assert_eq!(accepted[0]["question_id"], interaction);
        assert_eq!(
            accepted[0]["values"],
            serde_json::json!(answer_payload().values)
        );
    } else {
        assert_eq!(accepted[0]["confirmation_id"], interaction);
        assert_eq!(accepted[0]["approved"], denial_prefix.is_none());
    }
    if !hold_execution_lease {
        let journal = run_dir.join("meta/journal.jsonl");
        wait_async(
            "accepted operation must finish before the request process is killed",
            Duration::from_secs(10),
            async || {
                // The writer may be mid-append: a torn last line folds as
                // an error until the append lands, so retry instead of
                // panicking; the timeout still bounds a corrupt journal.
                matches!(
                    engine::RunState::fold_journal(&journal),
                    Ok(state) if state.terminal.is_some()
                )
            },
        )
        .await;
        assert!(
            ready_record(runs, KEY).is_none(),
            "terminal run must still have no Ready while the request is blocked"
        );
    }
    request.kill();
    assert_eq!(
        fs::read(pending(runs)).unwrap(),
        original,
        "process death must preserve Pending"
    );
    assert_eq!(accepted_events(), accepted);
    assert!(ready_record(runs, KEY).is_none());
    // Controlled lease-expiry seam from the stable-key claim tests: only
    // created_at changes, not the digest, target, owner or reserved run.
    age_claim(runs);
    if denial_prefix.is_some() {
        lease.as_ref().unwrap().unlock().unwrap();
    }
    if !hold_execution_lease {
        let _maintenance = service::try_lock_store_maintenance(runs).unwrap().unwrap();
        let deleted = _maintenance.gc_run_directories(0, 0, 100).unwrap();
        assert!(
            !deleted.contains(&run_dir),
            "accepted Pending pins the terminal journal before restart"
        );
        assert!(run_dir.join("meta/journal.jsonl").is_file());
    }
    let aged_pending = fs::read(pending(runs)).unwrap();
    let state = shared_state(runs);
    if denial_prefix.is_some() {
        state.service.resume_recovered_runs().await;
        wait_async(
            "restart recovery must settle denial without a retry",
            Duration::from_secs(5),
            async || {
                let snapshot = state.service.snapshot(id.clone()).await.unwrap();
                let failed = snapshot.state == api::RunStatus::Failed;
                if failed {
                    assert!(snapshot.confirm.is_none());
                }
                failed
            },
        )
        .await;

        assert_eq!(
            fs::read(pending(runs)).unwrap(),
            aged_pending,
            "service recovery must retain Pending until Ready commits"
        );
        assert!(ready_record(runs, KEY).is_none());
    }
    let headers = idempotency_headers(KEY);
    let response = tokio::time::timeout(CRASH_REQUEST_TIMEOUT, async {
        let path = axum::extract::Path((id.clone(), interaction.clone()));
        if scope == "answer" {
            crate::server::run_detail::answer_run(
                axum::extract::State(state.clone()),
                headers,
                path,
                axum::Json(answer_payload()),
            )
            .await
        } else {
            crate::server::run_detail::confirm_run(
                axum::extract::State(state.clone()),
                headers,
                path,
                axum::Json(confirm_decision(denial_prefix.is_some())),
            )
            .await
        }
    })
    .await
    .unwrap()
    .unwrap();
    assert_eq!(response.status(), axum::http::StatusCode::OK);
    let snapshot = response_snapshot(response).await;
    assert_eq!(snapshot.run_id, id);
    if denial_prefix.is_some() {
        assert_eq!(snapshot.state, api::RunStatus::Failed);
        assert!(snapshot.confirm.is_none());
        assert!(!run_dir.join("workspace/after.txt").exists());
        let path = run_dir.join("meta/journal.jsonl");
        let settled = fs::read(&path).unwrap();
        let events = journal_events(&path);
        assert_eq!(
            count_events(&events, |e| e["decision"] == "denied_by_user"),
            1
        );
        assert_eq!(
            count_events(&events, |e| e["t"] == "run_finished"
                && e["status"] == "failed"),
            1
        );
        assert_eq!(count_events(&events, |e| e["t"] == "confirm_request"), 1);
        assert!(
            !events
                .iter()
                .any(|e| e["decision"] == "approved_by_user" || e["t"] == "command_started")
        );
        // In the fully settled prefix case, recovery omitted the terminal
        // run from its map. Durable replay must still work.
        state
            .service
            .confirm(id.clone(), interaction.clone(), confirm_decision(true))
            .await
            .unwrap();
        state.service.resume_recovered_runs().await;
        assert_eq!(fs::read(&path).unwrap(), settled);
    } else if !hold_execution_lease {
        assert_eq!(snapshot.state, api::RunStatus::Succeeded);
        if scope == "confirm" {
            assert!(run_dir.join("workspace/after.txt").exists());
            let events = journal_events(&run_dir.join("meta/journal.jsonl"));
            assert_eq!(
                count_events(&events, |event| event["t"] == "operation_started"),
                1,
                "terminal replay must not duplicate operation execution"
            );
            assert_eq!(
                count_events(&events, |event| event["t"] == "operation_finished"),
                1
            );
        }
        let journal = run_dir.join("meta/journal.jsonl");
        let settled = fs::read(&journal).unwrap();
        let conflict = if scope == "answer" {
            state
                .service
                .answer(
                    id.clone(),
                    interaction.clone(),
                    api::AnswerPayload {
                        values: std::collections::BTreeMap::from([(
                            "answer".into(),
                            serde_json::json!("different"),
                        )]),
                    },
                )
                .await
        } else {
            state
                .service
                .confirm(id.clone(), interaction.clone(), confirm_decision(true))
                .await
        };
        assert!(matches!(conflict, Err(api::ApiError::Conflict { .. })));
        assert_eq!(fs::read(&journal).unwrap(), settled);
        let missing = if scope == "answer" {
            state
                .service
                .answer(
                    id.clone(),
                    format!("{interaction}-missing"),
                    answer_payload(),
                )
                .await
        } else {
            state
                .service
                .confirm(
                    id.clone(),
                    format!("{interaction}-missing"),
                    confirm_decision(false),
                )
                .await
        };
        assert!(matches!(missing, Err(api::ApiError::Invalid { .. })));
        assert_eq!(fs::read(&journal).unwrap(), settled);
    }
    assert!(!pending(runs).exists());
    let ready = ready_record(runs, KEY).unwrap();
    assert_eq!(ready.run_id, id);
    assert_eq!(ready.digest, claim["digest"].as_str().unwrap());
    assert_eq!(
        accepted_events(),
        accepted,
        "retry must preserve the single original acceptance"
    );
    // Do not launch the approved command when releasing the test-owned lease.
    state.service.mark_shutting_down();
    drop(lease);
}

#[tokio::test]
async fn creation_process_crash_retries_or_adopts_reserved_run_to_ready() {
    for scope in ["start_run", "fork_run"] {
        // Before admission the reserved run is retried; after acceptance it is adopted.
        creation_process_crash(scope).await;
        creation_process_crash_at(scope, true).await;
    }
}

// Process termination on the shared filesystem only, not power-loss durability
// or evidence for general Pending retirement.
async fn creation_process_crash(scope: &str) {
    creation_process_crash_at(scope, false).await;
}

async fn creation_process_crash_at(scope: &str, accepted: bool) {
    let phase = if accepted {
        "post-acceptance"
    } else {
        "pre-admission"
    };
    let fixture = fixture_dir(&format!("qcg-{scope}-{phase}"));
    let runs = &fixture.0;
    let owner = shared_service(runs);
    let request = api::StartRun {
        generator_id: "hello-template".into(),
        inputs: std::collections::BTreeMap::from([("name".into(), serde_json::json!("gate"))]),
        ..Default::default()
    };
    let (target, body, package) = if scope == "start_run" {
        let package = owner
            .describe(&request.generator_id)
            .await
            .unwrap()
            .package_sha256;
        (
            String::new(),
            serde_json::to_vec(&request).unwrap(),
            package,
        )
    } else {
        let source = owner.start_run(request).await.unwrap();
        wait_terminal(&owner, &source, Duration::from_secs(10)).await;
        let journal = fs::read_to_string(
            owner
                .run_dir_for(&source)
                .await
                .unwrap()
                .join("meta/journal.jsonl"),
        )
        .unwrap();
        let at_seq = journal
            .lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
            .find(|event| event["t"] == "run_started")
            .unwrap()["seq"]
            .as_u64()
            .unwrap();
        let request = api::ForkRun {
            at_seq,
            state_patch: api::ForkStatePatch {
                inputs: std::collections::BTreeMap::from([(
                    "name".into(),
                    serde_json::json!("forked-gate"),
                )]),
                ..Default::default()
            },
            ..Default::default()
        };
        (source, serde_json::to_vec(&request).unwrap(), String::new())
    };
    // In particular, release the fork source's service before spawning a peer.
    owner.mark_shutting_down();
    drop(owner);
    fs::write(runs.join("creation-request"), &body).unwrap();
    fs::write(runs.join("creation-target"), &target).unwrap();
    fs::write(runs.join("creation-package"), &package).unwrap();
    let source_journal = (scope == "fork_run")
        .then(|| fs::read(runs.join(&target).join("meta/journal.jsonl")).unwrap());
    let mut child = spawn(runs, &format!("{scope}-{phase}"));
    wait_file(
        runs,
        if accepted {
            "creation-after-acceptance"
        } else {
            "creation-before-admission"
        },
    );
    let original = fs::read(pending(runs)).unwrap();
    let claim: serde_json::Value = serde_json::from_slice(&original).unwrap();
    let reserved = claim["run_id"].as_str().unwrap().to_owned();
    let digest = request_digest(
        scope,
        &target,
        &body,
        (scope == "start_run").then_some(package.as_bytes()),
    );
    assert_eq!(claim["digest"], digest);
    let admissions = || {
        let events = journal_events(&runs.join(&reserved).join("meta/journal.jsonl"));
        // A fork copies source history. Count only its own admission, after
        // the fork marker, not the source's queued/started events.
        let first = if scope == "fork_run" {
            events
                .iter()
                .rposition(|event| event["t"] == "run_forked")
                .unwrap()
                + 1
        } else {
            0
        };
        events
            .into_iter()
            .skip(first)
            .filter(|event| event["t"] == "run_queued")
            .collect::<Vec<_>>()
    };
    let original_admissions = accepted.then(|| {
        let events = admissions();
        assert_eq!(
            events.len(),
            1,
            "service durably admitted the reserved run once"
        );
        events
    });
    if accepted {
        assert!(runs.join(&reserved).exists(), "reserved run was admitted");
    } else {
        assert!(
            !runs.join(&reserved).exists(),
            "reserved run is not admitted"
        );
    }
    assert!(ready_record(runs, KEY).is_none());
    // No retry or concurrent claim read runs during this timestamp-only seam.
    // Age is not authority to steal the still-busy execution gate.
    age_claim(runs);
    let aged = fs::read(pending(runs)).unwrap();
    let mut expected = claim.clone();
    expected["created_at_unix"] = 1.into();
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&aged).unwrap(),
        expected
    );
    assert!(ExecutionGate::try_acquire(runs, KEY).unwrap().is_none());
    child.kill();
    assert_eq!(
        fs::read(pending(runs)).unwrap(),
        aged,
        "death retains Pending evidence"
    );
    if accepted {
        assert!(
            runs.join(&reserved).exists(),
            "death retains the admitted run"
        );
    } else {
        assert!(!runs.join(&reserved).exists());
    }
    assert!(ready_record(runs, KEY).is_none());
    let state = shared_state(runs);
    let before = state.service.list_run_items().await.unwrap();
    if accepted {
        assert_eq!(before.len(), 1 + usize::from(scope == "fork_run"));
        assert_eq!(
            before.iter().filter(|item| item.run_id == reserved).count(),
            1
        );
        if scope == "fork_run" {
            assert_eq!(
                before.iter().filter(|item| item.run_id == target).count(),
                1
            );
        }
    } else {
        assert_eq!(before.len(), usize::from(scope == "fork_run"));
        if scope == "fork_run" {
            assert_eq!(before[0].run_id, target);
        }
    }
    assert_eq!(
        fs::read(pending(runs)).unwrap(),
        aged,
        "restart retains Pending until retry"
    );
    let retry = || async {
        let mut headers = idempotency_headers(KEY);
        if scope == "start_run" {
            headers.insert("x-qcg-package-sha256", package.parse().unwrap());
            crate::server::runs::start_run(
                axum::extract::State(state.clone()),
                headers,
                axum::Json(serde_json::from_slice(&body).unwrap()),
            )
            .await
        } else {
            crate::server::runs::fork_run(
                axum::extract::State(state.clone()),
                headers,
                axum::extract::Path(target.clone()),
                axum::Json(serde_json::from_slice(&body).unwrap()),
            )
            .await
        }
    };
    let mut publication = None;
    for _ in 0..2 {
        let response = tokio::time::timeout(CRASH_REQUEST_TIMEOUT, retry())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(response.status(), axum::http::StatusCode::CREATED);
        assert_eq!(
            response.headers()[axum::http::header::LOCATION],
            format!("/api/runs/{reserved}")
        );
        let snapshot = response_snapshot(response).await;
        assert_eq!(snapshot.run_id, reserved);
        // Check the committed Ready mapping before checking Pending retirement.
        let ready = ready_record(runs, KEY).unwrap();
        assert_eq!(ready.run_id, reserved);
        assert_eq!(ready.digest, digest);
        assert!(ready.generation > claim["generation"].as_u64().unwrap());
        if let Some(previous) = &publication {
            assert_eq!(
                &ready.publication_id, previous,
                "replay must not republish Ready"
            );
        }
        publication = Some(ready.publication_id);
        assert!(!pending(runs).exists());
        let mappings = fs::read_dir(runs.join("idempotency"))
            .unwrap()
            .map(|entry| entry.unwrap())
            .filter(|entry| entry.path().extension().is_some_and(|ext| ext == "json"))
            .count();
        assert_eq!(mappings, 1, "exactly one Ready mapping");
        let after = state.service.list_run_items().await.unwrap();
        if accepted {
            assert_eq!(
                after.len(),
                before.len(),
                "retry must adopt, not admit a new run"
            );
            assert_eq!(
                admissions(),
                *original_admissions.as_ref().unwrap(),
                "retry must preserve the single original admission"
            );
        } else {
            assert_eq!(after.len(), before.len() + 1, "exactly one new admission");
        }
        assert_eq!(
            after.iter().filter(|item| item.run_id == reserved).count(),
            1
        );
        if scope == "fork_run" {
            assert_eq!(after.iter().filter(|item| item.run_id == target).count(), 1);
            assert_eq!(
                fs::read(runs.join(&target).join("meta/journal.jsonl")).unwrap(),
                *source_journal.as_ref().unwrap(),
                "fork retry leaves the source journal intact"
            );
        }
    }
}

// One path-scoped barrier; other concurrently running fixtures are untouched.
type SnapshotBarrier = (
    Utf8PathBuf,
    Arc<tokio::sync::Notify>,
    Arc<tokio::sync::Notify>,
);
static SNAPSHOT_BARRIER: std::sync::Mutex<Option<SnapshotBarrier>> = std::sync::Mutex::new(None);
pub(super) async fn snapshot_barrier(runs: &Utf8PathBuf) {
    let notifications = SNAPSHOT_BARRIER
        .lock()
        .unwrap()
        .as_ref()
        .filter(|(path, ..)| path == runs)
        .map(|(_, reached, resume)| (reached.clone(), resume.clone()));
    if let Some((reached, resume)) = notifications {
        reached.notify_one();
        resume.notified().await;
    }
}

#[tokio::test]
async fn initial_and_replay_snapshot_admission_survive_physical_ready_expiry() {
    let fixture = fixture_dir("qcg-snapshot-retention");
    let runs = &fixture.0;
    let state = shared_state(runs);
    for replay in [false, true] {
        let key = format!("{KEY}-{replay}");
        let headers = idempotency_headers(&key);
        let id = start_run(&state.service, "hello-template").await;
        wait_terminal(&state.service, &id, Duration::from_secs(10)).await;
        let ready = ready_for(runs, &key);
        if replay {
            drop(
                crate::server::run_detail::cancel_run(
                    axum::extract::State(state.clone()),
                    headers.clone(),
                    axum::extract::Path(id.clone()),
                )
                .await
                .unwrap(),
            );
        }
        let reached = Arc::new(tokio::sync::Notify::new());
        let resume = Arc::new(tokio::sync::Notify::new());
        *SNAPSHOT_BARRIER.lock().unwrap() = Some((runs.clone(), reached.clone(), resume.clone()));
        let request = {
            let state = state.clone();
            let headers = headers.clone();
            let id = id.clone();
            tokio::spawn(async move {
                crate::server::run_detail::cancel_run(
                    axum::extract::State(state),
                    headers,
                    axum::extract::Path(id),
                )
                .await
            })
        };
        tokio::time::timeout(Duration::from_secs(5), reached.notified())
            .await
            .unwrap();
        assert!(
            ready.is_file(),
            "Ready must be committed before snapshot materialization"
        );
        // Controlled expiry-worker seam, under its actual metadata lock.
        let metadata = idempotency_metadata_lock(runs);
        fs::remove_file(&ready).unwrap();
        metadata.unlock().unwrap();
        {
            let _maintenance = service::try_lock_store_maintenance(runs).unwrap().unwrap();
            let deleted = _maintenance.gc_run_directories(0, 0, 100).unwrap();
            assert!(
                !deleted.contains(&runs.join(&id)),
                "snapshot must hold admission beyond Ready retirement"
            );
        }
        resume.notify_one();
        let response = tokio::time::timeout(Duration::from_secs(5), request)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(response.status(), axum::http::StatusCode::OK);
        drop(response);
        *SNAPSHOT_BARRIER.lock().unwrap() = None;
        let _maintenance = service::try_lock_store_maintenance(runs).unwrap().unwrap();
        assert!(
            _maintenance
                .gc_run_directories(0, 0, 100)
                .unwrap()
                .contains(&runs.join(&id))
        );
    }
}

#[tokio::test]
async fn mutation_claim_rejects_busy_maintenance_deleted_target_and_unsafe_parent_paths() {
    let claim = |gate: &ExecutionGate, target: Option<&str>| {
        durable::claim_durable_pending_for_target_gated(
            gate,
            KEY,
            "d",
            target.map(str::to_owned),
            policy::IDEMPOTENCY_TTL,
            config::IdempotencyTiming::DEFAULT,
            true,
        )
    };
    let fixture = fixture_dir("qcg-target-retention");
    let runs = &fixture.0;
    fs::create_dir_all(runs.join("target/meta")).unwrap();
    fs::write(runs.join("target/meta/journal.jsonl"), b"journal").unwrap();
    let gate = ExecutionGate::try_acquire(runs, KEY).unwrap().unwrap();
    let maintenance = service::try_lock_store_maintenance(runs).unwrap().unwrap();
    // Holding metadata too proves the busy path never waits on it under the shard.
    let metadata = idempotency_metadata_lock(runs);
    assert_eq!(
        claim(&gate, Some("target")).unwrap_err().problem.status,
        503
    );
    assert!(!pending(runs).exists());
    fs::remove_dir_all(runs.join("target")).unwrap();
    metadata.unlock().unwrap();
    drop(maintenance);
    assert_eq!(
        claim(&gate, Some("target")).unwrap_err().problem.status,
        404
    );
    assert!(
        !pending(runs).exists(),
        "deleted target cannot receive dangling Pending"
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::symlink;
        for component in ["target", "target/meta", "target/meta/journal.jsonl"] {
            for linked in [false, true] {
                let fixture = fixture_dir("qcg-target-path");
                let runs = &fixture.0;
                fs::create_dir_all(runs.join("target/meta")).unwrap();
                fs::write(runs.join("target/meta/journal.jsonl"), b"journal").unwrap();
                let path = runs.join(component);
                let original = runs.join("original");
                fs::rename(&path, &original).unwrap();
                if linked {
                    symlink(&original, &path).unwrap();
                } else if component.ends_with("jsonl") {
                    fs::create_dir(&path).unwrap();
                } else {
                    fs::write(&path, b"not a directory").unwrap();
                }
                let gate = ExecutionGate::try_acquire(runs, KEY).unwrap().unwrap();
                assert!(
                    claim(&gate, Some("target")).is_err(),
                    "{component}, linked={linked}"
                );
                assert!(!pending(runs).exists());
            }
        }
    }
}

#[tokio::test]
async fn ready_replay_failure_does_not_execute_the_request() {
    let fixture = fixture_dir("qcg-ready-replay-failure");
    let runs = &fixture.0;
    let state = shared_state(runs);
    let record = durable_record(
        KEY,
        &request_digest("cancel_run", "target", b"", None),
        "target",
        "publication",
    );
    let headers = idempotency_headers(KEY);
    state
        .idempotency
        .lock()
        .await
        .insert(KEY.into(), IdempotencyEntry::ready(record));
    let called = std::sync::atomic::AtomicBool::new(false);
    let error = with_idempotency(IdempotentCall {
        state: &state,
        headers: &headers,
        scope: "cancel_run",
        target: "target",
        body: b"",
        digest_context: None,
        created: false,
        reserved_run_id: Some("target".into()),
        execute: |_| async {
            called.store(true, std::sync::atomic::Ordering::SeqCst);
            Ok("target".into())
        },
    })
    .await
    .unwrap_err();
    assert_eq!(error.problem.status, 500);
    assert!(!called.load(std::sync::atomic::Ordering::SeqCst));
}

#[derive(Debug, PartialEq, Eq)]
enum ReadyReplay {
    FallsThrough,
    Rejected(u16),
}

/// A cached Ready identity is served only while the canonical file still
/// matches it and it is unexpired. Every other shape falls through to a normal
/// claim, except that an unexpired record whose canonical file disappeared is an
/// internal error rather than a silent re-admission.
#[tokio::test]
async fn ready_replay_classifies_the_cached_record_against_the_canonical_ready() {
    let fixture = fixture_dir("qcg-ready-replay");
    let runs = &fixture.0;
    let state = shared_state(runs);
    let record = durable_record(
        KEY,
        &request_digest("cancel_run", "target", b"", None),
        "target",
        "publication",
    );
    let mut expired = record.clone();
    expired.created_at_unix = 0;
    let mut replaced = record.clone();
    replaced.publication_id = "replacement".into();
    let ready = ready_for(runs, KEY);
    fs::create_dir_all(ready.parent().unwrap()).unwrap();
    let cases: [(
        &str,
        Option<&durable::DurableIdempotencyRecord>,
        &durable::DurableIdempotencyRecord,
        &str,
        ReadyReplay,
    ); 5] = [
        (
            "unexpired record, canonical Ready absent",
            None,
            &record,
            record.digest.as_str(),
            ReadyReplay::Rejected(500),
        ),
        (
            "expired record, canonical Ready absent",
            None,
            &expired,
            expired.digest.as_str(),
            ReadyReplay::FallsThrough,
        ),
        (
            "canonical publication replaced",
            Some(&replaced),
            &record,
            record.digest.as_str(),
            ReadyReplay::FallsThrough,
        ),
        (
            "canonical Ready expired for this record",
            Some(&record),
            &expired,
            expired.digest.as_str(),
            ReadyReplay::FallsThrough,
        ),
        (
            "canonical Ready matches, different request digest",
            Some(&record),
            &record,
            "different",
            ReadyReplay::Rejected(409),
        ),
    ];
    for (case, canonical, cached, expected_digest, expected) in cases {
        match canonical {
            Some(canonical) => fs::write(&ready, serde_json::to_vec(canonical).unwrap()).unwrap(),
            None => {
                fs::remove_file(&ready).ok();
            }
        }
        let outcome = match replay_ready(&state, cached.clone(), false, expected_digest).await {
            Ok(None) => ReadyReplay::FallsThrough,
            Ok(Some(_)) => panic!("{case}: replay served a record it must not serve"),
            Err(error) => ReadyReplay::Rejected(error.problem.status),
        };
        assert_eq!(outcome, expected, "{case}");
    }
}

#[tokio::test]
async fn ready_replay_waits_for_admission_before_revalidating_the_cached_identity() {
    let fixture = fixture_dir("qcg-ready-replay-admission");
    let runs = &fixture.0;
    let state = shared_state(runs);
    let id = start_run(&state.service, "hello-template").await;
    let admission = state.service.lock_idempotency_snapshot(&id).await.unwrap();
    // No canonical Ready exists for this key: a stale cached/observed identity
    // must not be served after the admission wait.
    let publication = uuid::Uuid::now_v7().to_string();
    let stale = durable_record(KEY, "d", &id, &publication);
    let request = {
        let state = state.clone();
        tokio::spawn(async move { replay_ready(&state, stale, false, "d").await })
    };
    tokio::task::yield_now().await;
    assert!(!request.is_finished());
    drop(admission);
    assert!(
        tokio::time::timeout(Duration::from_secs(5), request)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err()
            .problem
            .status
            == 500
    );
}
