use super::*;
use crate::server::artifact_response::ArtifactResponseBudget;
use axum::response::Response;
use sha2::{Digest, Sha256};

const CAP: u64 = 1024 * 1024;

async fn open_state(generators: &Utf8PathBuf, runs: &Utf8PathBuf) -> Arc<AppState> {
    // Dropped service workers may briefly retain the exclusive store lock.
    tokio::time::timeout(TEST_LIVENESS_GUARD, async {
        loop {
            match crate::test_service(generators.clone(), runs.clone(), None) {
                Ok(service) => {
                    let mut state = test_state(
                        service,
                        runs.clone(),
                        None,
                        tokio_util::sync::CancellationToken::new(),
                    );
                    state.artifact_response_budget =
                        ArtifactResponseBudget::new(Some(CAP)).unwrap();
                    break Arc::new(state);
                }
                Err(error) => {
                    assert!(error.to_string().contains("lock"), "{error}");
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }
        }
    })
    .await
    .expect("service store lock should be released")
}

async fn setup() -> (IdempotencyTempGuard, Utf8PathBuf, Arc<AppState>, String) {
    let generators =
        Utf8PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/generators");
    let runs = Utf8PathBuf::from_path_buf(std::env::temp_dir())
        .unwrap()
        .join(format!("post-snapshot-budget-{}", uuid::Uuid::now_v7()));
    let guard = IdempotencyTempGuard(runs.clone());
    let state = open_state(&generators, &runs).await;
    let source = state
        .service
        .start_run(StartRun {
            generator_id: "hello-template".into(),
            ..Default::default()
        })
        .await
        .unwrap();
    wait_for_terminal(&state.service, &source).await;
    (guard, generators, state, source)
}

// Exercise the production handlers, including digest lookup, durable commit,
// snapshot fetching and HTTP body ownership, rather than a response helper.
async fn post(
    state: &Arc<AppState>,
    source: &str,
    fork: bool,
    key: Option<&str>,
) -> Result<Response, (u16, Option<HeaderValue>)> {
    let mut headers = HeaderMap::new();
    if let Some(key) = key {
        headers.insert(IDEMPOTENCY_HEADER, key.parse().unwrap());
    }
    let result = if fork {
        fork_run(
            State(state.clone()),
            headers,
            Path(source.into()),
            Json(ForkRun {
                at_seq: 1,
                ..Default::default()
            }),
        )
        .await
    } else {
        add_package_identity_header(&mut headers, &state.service, "hello-template").await;
        start_run(
            State(state.clone()),
            headers,
            Json(StartRun {
                generator_id: "hello-template".into(),
                ..Default::default()
            }),
        )
        .await
    };
    result.map_err(|error| (error.problem.status, error.location))
}

fn run_id(location: &HeaderValue) -> String {
    location
        .to_str()
        .unwrap()
        .rsplit('/')
        .next()
        .unwrap()
        .into()
}

async fn charged_bytes(
    state: &AppState,
    response: Response,
    status: StatusCode,
) -> axum::body::Bytes {
    assert_eq!(response.status(), status);
    assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
    assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
    let etag = response.headers()[header::ETAG].clone();
    let bytes = axum::body::to_bytes(response.into_body(), CAP as usize)
        .await
        .unwrap();
    assert_eq!(etag, body_etag(&bytes));
    let rest = state
        .artifact_response_budget
        .reserve(CAP - bytes.len() as u64)
        .unwrap();
    assert_eq!(
        state
            .artifact_response_budget
            .reserve(1)
            .unwrap_err()
            .problem
            .status,
        503
    );
    drop(rest);
    bytes
}

#[test]
fn initial_post_snapshots_charge_and_keep_ready_after_exhaustion() {
    run_with_bounded_stack(initial_post_snapshots);
}

async fn initial_post_snapshots() {
    let (_guard, _, state, source) = setup().await;
    for fork in [false, true] {
        // Unkeyed creation must take the same charged path.
        let response = post(&state, &source, fork, None).await.unwrap();
        let id = run_id(&response.headers()[header::LOCATION]);
        let bytes = charged_bytes(&state, response, StatusCode::CREATED).await;
        drop(bytes);
        drop(state.artifact_response_budget.reserve(CAP).unwrap());
        wait_for_terminal(&state.service, &id).await;

        let key = if fork {
            "initial-fork"
        } else {
            "initial-start"
        };
        let count = state.service.list_run_items().await.unwrap().len();
        let full = state.artifact_response_budget.reserve(CAP).unwrap();
        let (status, location) = post(&state, &source, fork, Some(key)).await.unwrap_err();
        assert_eq!(status, 503);
        let location = location.expect("committed run location survives response failure");
        let id = run_id(&location);
        wait_for_terminal(&state.service, &id).await;
        assert_eq!(
            state.service.list_run_items().await.unwrap().len(),
            count + 1
        );
        state.idempotency.lock().await.clear(); // Retry must find durable Ready.
        assert_eq!(
            post(&state, &source, fork, Some(key)).await.unwrap_err().0,
            503
        );
        drop(full);
        let response = post(&state, &source, fork, Some(key)).await.unwrap();
        assert_eq!(response.headers()[header::LOCATION], location);
        let bytes = charged_bytes(&state, response, StatusCode::CREATED).await;
        assert_eq!(
            &bytes[..],
            state
                .service
                .snapshot_json(id, &state.artifact_limits)
                .await
                .unwrap()
        );
        drop(bytes);
        drop(state.artifact_response_budget.reserve(CAP).unwrap());
        assert_eq!(
            state.service.list_run_items().await.unwrap().len(),
            count + 1
        );
    }
}

#[test]
fn ready_post_snapshots_share_budget_across_routes_and_restart() {
    run_with_bounded_stack(ready_post_snapshots);
}

async fn ready_post_snapshots() {
    let (guard, generators, mut state, source) = setup().await;
    let mut locations = Vec::new();
    for fork in [false, true] {
        let response = post(
            &state,
            &source,
            fork,
            Some(if fork { "fork" } else { "start" }),
        )
        .await
        .unwrap();
        let location = response.headers()[header::LOCATION].clone();
        let id = run_id(&location);
        // A successful initial keyed response is charged too.
        drop(charged_bytes(&state, response, StatusCode::CREATED).await);
        wait_for_terminal(&state.service, &id).await;
        locations.push(location);
    }
    let mut expected = Vec::new();
    for location in &locations {
        expected.push(
            state
                .service
                .snapshot_json(run_id(location), &state.artifact_limits)
                .await
                .unwrap(),
        );
    }
    let artifact_size = std::fs::metadata(guard.0.join(&source).join("workspace/README.md"))
        .unwrap()
        .len();
    let cap = expected.iter().map(|bytes| bytes.len() as u64).sum::<u64>() + artifact_size;
    for mode in ["memory", "durable", "restart"] {
        match mode {
            "durable" => state.idempotency.lock().await.clear(),
            "restart" => {
                drop(state);
                state = open_state(&generators, &guard.0).await;
                assert!(state.idempotency.lock().await.is_empty());
            }
            _ => {}
        }
        Arc::get_mut(&mut state).unwrap().artifact_response_budget =
            ArtifactResponseBudget::new(Some(cap)).unwrap();
        let (start, fork, artifact) = tokio::join!(
            post(&state, &source, false, Some("start")),
            post(&state, &source, true, Some("fork")),
            read_artifact(
                State(state.clone()),
                Path((source.clone(), "README.md".into())),
                HeaderMap::new()
            ),
        );
        let start = start.unwrap();
        let fork = fork.unwrap();
        let artifact = artifact.unwrap();
        for (response, location, bytes) in [
            (&start, &locations[0], &expected[0]),
            (&fork, &locations[1], &expected[1]),
        ] {
            assert_eq!(response.status(), StatusCode::CREATED);
            assert_eq!(&response.headers()[header::LOCATION], location);
            assert_eq!(response.headers()[header::ETAG], body_etag(bytes));
        }
        assert_eq!(
            state
                .artifact_response_budget
                .reserve(1)
                .unwrap_err()
                .problem
                .status,
            503
        );
        assert_eq!(
            post(&state, &source, false, Some("start"))
                .await
                .unwrap_err()
                .0,
            503
        );
        assert_eq!(
            post(&state, &source, true, Some("fork"))
                .await
                .unwrap_err()
                .0,
            503
        );
        assert_eq!(
            run_artifacts(State(state.clone()), Path(source.clone()), HeaderMap::new())
                .await
                .unwrap_err()
                .problem
                .status,
            503
        );
        drop(artifact);
        drop(
            state
                .artifact_response_budget
                .reserve(artifact_size)
                .unwrap(),
        );
        // Dropping an unpolled POST body admits a GET snapshot of identical size.
        drop(start);
        let get = run_snapshot(
            State(state.clone()),
            Path(run_id(&locations[0])),
            HeaderMap::new(),
        )
        .await
        .unwrap();
        drop(get);
        let bytes = axum::body::to_bytes(fork.into_body(), CAP as usize)
            .await
            .unwrap();
        assert_eq!(&bytes[..], expected[1]);
        let rest = state
            .artifact_response_budget
            .reserve(cap - bytes.len() as u64)
            .unwrap();
        assert_eq!(
            state
                .artifact_response_budget
                .reserve(1)
                .unwrap_err()
                .problem
                .status,
            503
        );
        drop(rest);
        drop(bytes);
        drop(state.artifact_response_budget.reserve(cap).unwrap());

        // Both aggregate and per-response rejection release all capacity and
        // leave Ready intact. Exact retry succeeds after restoring capacity.
        for fork in [false, true] {
            let key = if fork { "fork" } else { "start" };
            let size = expected[usize::from(fork)].len() as u64;
            Arc::get_mut(&mut state).unwrap().artifact_response_budget =
                ArtifactResponseBudget::new(Some(size - 1)).unwrap();
            assert_eq!(
                post(&state, &source, fork, Some(key)).await.unwrap_err().0,
                413
            );
            drop(state.artifact_response_budget.reserve(size - 1).unwrap());
            Arc::get_mut(&mut state).unwrap().artifact_response_budget =
                ArtifactResponseBudget::new(Some(cap)).unwrap();
            Arc::get_mut(&mut state).unwrap().artifact_limits.max_bytes = Some(size - 1);
            assert_eq!(
                post(&state, &source, fork, Some(key)).await.unwrap_err().0,
                413
            );
            Arc::get_mut(&mut state).unwrap().artifact_limits.max_bytes = None;
            drop(state.artifact_response_budget.reserve(cap).unwrap());
            drop(post(&state, &source, fork, Some(key)).await.unwrap());
            drop(state.artifact_response_budget.reserve(cap).unwrap());
        }
        assert_eq!(state.service.list_run_items().await.unwrap().len(), 3);
    }
}

#[test]
fn artifact_range_reserves_only_selected_bytes() {
    run_with_bounded_stack(artifact_range_budget);
}

async fn artifact_range_budget() {
    let (guard, _, mut state, source) = setup().await;
    let full = std::fs::read(guard.0.join(&source).join("workspace/README.md")).unwrap();
    let size = full.len() as u64;
    let (start, end) = (2_usize, 5_usize);
    let length = (end - start + 1) as u64;
    assert!(size > length, "artifact must exceed the selected range");
    let cap = length;
    Arc::get_mut(&mut state).unwrap().artifact_response_budget =
        ArtifactResponseBudget::new(Some(cap)).unwrap();
    let mut headers = HeaderMap::new();
    headers.insert(
        header::RANGE,
        format!("bytes={start}-{end}").parse().unwrap(),
    );
    let response = read_artifact(
        State(state.clone()),
        Path((source.clone(), "README.md".into())),
        headers,
    )
    .await
    .expect("range below the artifact size fits the response budget");
    assert_eq!(response.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(response.headers()[header::CONTENT_TYPE], "text/markdown");
    assert_eq!(
        response.headers()[header::CONTENT_LENGTH],
        length.to_string().as_str()
    );
    assert_eq!(
        response.headers()[header::CONTENT_RANGE],
        format!("bytes {start}-{end}/{size}").as_str()
    );
    assert_eq!(response.headers()[header::ACCEPT_RANGES], "bytes");
    let strong_etag = format!("\"{}\"", hex::encode(Sha256::digest(&full)));
    assert_eq!(response.headers()[header::ETAG], strong_etag.as_str());
    assert_eq!(
        state
            .artifact_response_budget
            .reserve(1)
            .unwrap_err()
            .problem
            .status,
        503
    );
    let bytes = axum::body::to_bytes(response.into_body(), CAP as usize)
        .await
        .unwrap();
    assert_eq!(&bytes[..], &full[start..=end]);
    drop(state.artifact_response_budget.reserve(cap).unwrap());
    let full_response = read_artifact(
        State(state.clone()),
        Path((source, "README.md".into())),
        HeaderMap::new(),
    )
    .await
    .expect_err("full response under the same cap must fail");
    assert_eq!(full_response.problem.status, 413);
    drop(state.artifact_response_budget.reserve(cap).unwrap());
}

#[test]
fn snapshot_builder_error_releases_reservation() {
    let budget = ArtifactResponseBudget::new(Some(4)).unwrap();
    let result = json_response_with_etag(
        StatusCode::CREATED,
        b"null".to_vec(),
        Some(budget.reserve(4).unwrap()),
        Some("invalid\nlocation".into()),
    );
    assert_eq!(result.unwrap_err().problem.status, 500);
    drop(budget.reserve(4).unwrap());
}

struct Mutation {
    route: &'static str,
    id: String,
    interaction: String,
}

impl Mutation {
    async fn new(state: &AppState, route: &'static str) -> Self {
        let id = state
            .service
            .start_run(StartRun {
                generator_id: if route == "confirm" {
                    "side-effect-confirm"
                } else {
                    "ask-user"
                }
                .into(),
                ..Default::default()
            })
            .await
            .unwrap();
        let interaction = if route == "confirm" {
            tokio::time::timeout(TEST_LIVENESS_GUARD, async {
                loop {
                    if let Some(confirm) = state.service.snapshot(id.clone()).await.unwrap().confirm
                    {
                        break confirm.id;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap()
        } else {
            wait_for_question(&state.service, &id).await
        };
        Self {
            route,
            id,
            interaction,
        }
    }

    async fn call(
        &self,
        state: &Arc<AppState>,
        keyed: bool,
    ) -> Result<Response, (u16, Option<HeaderValue>)> {
        let mut headers = HeaderMap::new();
        if keyed {
            headers.insert(
                IDEMPOTENCY_HEADER,
                format!("{}-{}", self.route, self.id).parse().unwrap(),
            );
        }
        let path = Path((self.id.clone(), self.interaction.clone()));
        let result = match self.route {
            "answer" => {
                answer_run(
                    State(state.clone()),
                    headers,
                    path,
                    Json(AnswerPayload {
                        values: BTreeMap::from([("answer".into(), json!("brief"))]),
                    }),
                )
                .await
            }
            "confirm" => {
                confirm_run(
                    State(state.clone()),
                    headers,
                    path,
                    // Denial settles deterministically without launching an external command.
                    Json(api::ConfirmDecision {
                        decision: api::ConfirmationDecision::Deny,
                    }),
                )
                .await
            }
            "cancel" => cancel_run(State(state.clone()), headers, Path(self.id.clone())).await,
            _ => unreachable!(),
        };
        result.map_err(|error| (error.problem.status, error.location))
    }

    async fn snapshot(&self, state: &AppState) -> Vec<u8> {
        state
            .service
            .snapshot_json(self.id.clone(), &state.artifact_limits)
            .await
            .unwrap()
    }

    fn journal(&self, state: &AppState) -> Vec<u8> {
        std::fs::read(state.runs_dir.join(&self.id).join("meta/journal.jsonl")).unwrap()
    }
}

#[test]
fn initial_mutation_snapshots_charge_and_preserve_ready_on_rejection() {
    run_with_bounded_stack(initial_mutation_snapshots);
}

async fn initial_mutation_snapshots() {
    let (guard, generators, mut state, _) = setup().await;
    for route in ["answer", "confirm", "cancel"] {
        let unkeyed = Mutation::new(&state, route).await;
        let response = unkeyed.call(&state, false).await.unwrap();
        assert!(!response.headers().contains_key(header::LOCATION));
        drop(charged_bytes(&state, response, StatusCode::OK).await);
        drop(state.artifact_response_budget.reserve(CAP).unwrap());
        wait_for_terminal(&state.service, &unkeyed.id).await;

        // Admission happens after execution and Ready commit. Neither temporary
        // exhaustion nor an individually oversized response may discard Ready.
        for status in [503, 413] {
            let mutation = Mutation::new(&state, route).await;
            Arc::get_mut(&mut state).unwrap().artifact_response_budget =
                ArtifactResponseBudget::new(Some(if status == 413 { 1 } else { CAP })).unwrap();
            let occupied =
                (status == 503).then(|| state.artifact_response_budget.reserve(CAP).unwrap());
            let error = mutation.call(&state, true).await.unwrap_err();
            assert_eq!(error.0, status);
            assert!(error.1.is_none());
            wait_for_terminal(&state.service, &mutation.id).await;
            let journal = mutation.journal(&state);
            let expected = mutation.snapshot(&state).await;
            assert_eq!(mutation.call(&state, true).await.unwrap_err().0, status);
            assert_eq!(mutation.journal(&state), journal);
            drop(occupied);

            // Reopen the actual store, not merely the in-memory idempotency map.
            drop(state);
            state = open_state(&generators, &guard.0).await;
            let response = mutation.call(&state, true).await.unwrap();
            assert!(!response.headers().contains_key(header::LOCATION));
            let bytes = charged_bytes(&state, response, StatusCode::OK).await;
            assert_eq!(&bytes[..], expected);
            assert_eq!(
                mutation.journal(&state),
                journal,
                "retry must not re-execute"
            );
            drop(bytes);
            drop(state.artifact_response_budget.reserve(CAP).unwrap());
        }
    }
}

#[test]
fn ready_mutation_snapshots_share_budget_across_routes_and_restart() {
    run_with_bounded_stack(ready_mutation_snapshots);
}

async fn ready_mutation_snapshots() {
    let (guard, generators, mut state, source) = setup().await;
    let mut mutations = Vec::new();
    let mut expected = Vec::new();
    let mut journals = Vec::new();
    for route in ["answer", "confirm", "cancel"] {
        let mutation = Mutation::new(&state, route).await;
        // Successful keyed initial responses take exactly the same charged path.
        let response = mutation.call(&state, true).await.unwrap();
        drop(charged_bytes(&state, response, StatusCode::OK).await);
        wait_for_terminal(&state.service, &mutation.id).await;
        expected.push(mutation.snapshot(&state).await);
        journals.push(mutation.journal(&state));
        mutations.push(mutation);
    }
    let cap = expected.iter().map(|bytes| bytes.len() as u64).sum();
    for mode in ["memory", "durable", "restart"] {
        match mode {
            "durable" => state.idempotency.lock().await.clear(),
            "restart" => {
                drop(state);
                state = open_state(&generators, &guard.0).await;
            }
            _ => {}
        }
        Arc::get_mut(&mut state).unwrap().artifact_response_budget =
            ArtifactResponseBudget::new(Some(cap)).unwrap();
        let (answer, confirm, cancel) = tokio::join!(
            mutations[0].call(&state, true),
            mutations[1].call(&state, true),
            mutations[2].call(&state, true),
        );
        let held = [answer.unwrap(), confirm.unwrap(), cancel.unwrap()];
        assert_eq!(
            state
                .artifact_response_budget
                .reserve(1)
                .unwrap_err()
                .problem
                .status,
            503
        );
        for mutation in &mutations {
            assert_eq!(mutation.call(&state, true).await.unwrap_err().0, 503);
        }
        // The same budget also prevents an unrelated covered GET from buffering.
        assert_eq!(
            run_snapshot(State(state.clone()), Path(source.clone()), HeaderMap::new())
                .await
                .unwrap_err()
                .problem
                .status,
            503
        );
        let mut released = Vec::new();
        for (i, response) in held.into_iter().enumerate() {
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
            assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
            assert_eq!(response.headers()[header::ETAG], body_etag(&expected[i]));
            assert!(!response.headers().contains_key(header::LOCATION));
            let size = expected[i].len() as u64;
            if i == 0 {
                // An unpolled body releases its exact reservation on drop.
                drop(response);
            } else {
                let bytes = axum::body::to_bytes(response.into_body(), CAP as usize)
                    .await
                    .unwrap();
                assert_eq!(&bytes[..], expected[i]);
                assert_eq!(
                    state
                        .artifact_response_budget
                        .reserve(1)
                        .unwrap_err()
                        .problem
                        .status,
                    503
                );
                drop(bytes);
            }
            released.push(state.artifact_response_budget.reserve(size).unwrap());
            assert_eq!(
                state
                    .artifact_response_budget
                    .reserve(1)
                    .unwrap_err()
                    .problem
                    .status,
                503
            );
        }
        drop(released);
        drop(state.artifact_response_budget.reserve(cap).unwrap());
        for (i, mutation) in mutations.iter().enumerate() {
            // The aggregate ceiling and the per-response ceiling both fail 413
            // without leaking permits or changing the durable result.
            let size = expected[i].len() as u64;
            Arc::get_mut(&mut state).unwrap().artifact_response_budget =
                ArtifactResponseBudget::new(Some(size - 1)).unwrap();
            assert_eq!(mutation.call(&state, true).await.unwrap_err().0, 413);
            drop(state.artifact_response_budget.reserve(size - 1).unwrap());
            Arc::get_mut(&mut state).unwrap().artifact_response_budget =
                ArtifactResponseBudget::new(Some(cap)).unwrap();
            Arc::get_mut(&mut state).unwrap().artifact_limits.max_bytes = Some(size - 1);
            assert_eq!(mutation.call(&state, true).await.unwrap_err().0, 413);
            Arc::get_mut(&mut state).unwrap().artifact_limits.max_bytes = None;
            drop(mutation.call(&state, true).await.unwrap());
            drop(state.artifact_response_budget.reserve(cap).unwrap());
            assert_eq!(mutation.journal(&state), journals[i]);
        }
    }
}

#[test]
fn ready_records_pin_gc_and_explicit_delete_across_restart() {
    run_with_bounded_stack(ready_retention);
}

async fn ready_retention() {
    let (_guard, generators, state, source) = setup().await;
    let runs = state.runs_dir.clone();
    let response = post(&state, &source, false, Some("retained-start"))
        .await
        .unwrap();
    let id = run_id(&response.headers()[header::LOCATION]);
    drop(response);
    wait_for_terminal(&state.service, &id).await;
    // A second key maps to the same run (terminal cancel is a settled no-op).
    let mut headers = HeaderMap::new();
    headers.insert(IDEMPOTENCY_HEADER, "retained-cancel".parse().unwrap());
    drop(
        cancel_run(State(state.clone()), headers.clone(), Path(id.clone()))
            .await
            .unwrap(),
    );
    let journal = std::fs::read(runs.join(&id).join("meta/journal.jsonl")).unwrap();
    state.service.mark_shutting_down();
    drop(state);
    let state = open_state(&generators, &runs).await;
    let paths: Vec<_> = ["retained-start", "retained-cancel"]
        .iter()
        .map(|key| {
            runs.join("idempotency").join(format!(
                "{}.json",
                hex::encode(Sha256::digest(key.as_bytes()))
            ))
        })
        .collect();
    // Replayed actual handlers preserve journal and original run identity.
    let replay = post(&state, &source, false, Some("retained-start"))
        .await
        .unwrap();
    assert_eq!(run_id(&replay.headers()[header::LOCATION]), id);
    drop(replay);
    drop(
        cancel_run(State(state.clone()), headers.clone(), Path(id.clone()))
            .await
            .unwrap(),
    );
    for path in &paths {
        let _maintenance = service::try_lock_store_maintenance(&runs).unwrap().unwrap();
        let deleted = _maintenance.gc_run_directories(0, 0, 100).unwrap();
        assert!(!deleted.contains(&runs.join(&id)));
        drop(_maintenance);
        let error = crate::delete_run(State(state.clone()), Path(id.clone()))
            .await
            .unwrap_err();
        assert_eq!(error.problem.status, 409);
        // Controlled physical expiry seam: deleting one key must not unpin the other.
        std::fs::remove_file(path).unwrap();
    }
    assert_eq!(
        std::fs::read(runs.join(&id).join("meta/journal.jsonl")).unwrap(),
        journal
    );
    // A corrupt canonical association stops all destructive work, not just
    // deletion of a guessed target. No partial snapshot may authorize GC.
    std::fs::write(&paths[0], b"{torn").unwrap();
    {
        let _maintenance = service::try_lock_store_maintenance(&runs).unwrap().unwrap();
        assert!(_maintenance.gc_run_directories(0, 0, 100).is_err());
        assert!(runs.join(&id).is_dir());
    }
    assert_eq!(
        crate::delete_run(State(state.clone()), Path(id.clone()))
            .await
            .unwrap_err()
            .problem
            .status,
        409
    );
    std::fs::remove_file(&paths[0]).unwrap();
    assert_eq!(
        crate::delete_run(State(state.clone()), Path(id.clone()))
            .await
            .unwrap(),
        StatusCode::NO_CONTENT
    );
}
