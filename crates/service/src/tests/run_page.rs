use super::support::*;
use crate::read_store::IndexScope;
use crate::*;
use api::{RunListItem, RunStatus};
use camino::Utf8Path;
use serde_json::json;
use std::sync::atomic::Ordering;

/// Writes one run whose identity event carries the given `started_at` and
/// generator; `status` is `None` for a run that is still active.
fn write_run(
    runs: &Utf8Path,
    id: &str,
    started_at: &str,
    generator: &str,
    status: Option<&str>,
) -> engine::JournalWriter {
    let meta = runs.join(id).join("meta");
    std::fs::create_dir_all(&meta).unwrap();
    let path = meta.join("journal.jsonl");
    let journal = engine::JournalWriter::create(&path, id, false, None).unwrap();
    journal
        .event(
            "run_started",
            json!({
                "generator": format!("{generator}@1.0.0"), "generator_path": crate::DIRECT_FIXTURE.root,
                "contract_sha256": crate::DIRECT_FIXTURE.sha256, "inputs": {}, "resource_hashes": [],
                "step_budget_baseline": api::StepBudgetBaseline::INITIAL,
                "schema_version": api::JOURNAL_SCHEMA_VERSION,
                "elapsed_budget_mode": policy::ElapsedBudgetMode::WallClock,
            }),
        )
        .unwrap();
    if let Some(status) = status {
        journal
            .event("run_finished", json!({"status": status}))
            .unwrap();
    }
    // The writer stamps the current time; rewrite the identity event's ts.
    // A live run keeps its stamp so its open writer's checkpoint stays valid.
    if status.is_none() {
        return journal;
    }
    let text = std::fs::read_to_string(&path).unwrap();
    let (first, rest) = text.split_once('\n').unwrap();
    let mut event: serde_json::Value = serde_json::from_str(first).unwrap();
    event["ts"] = json!(started_at);
    std::fs::write(&path, format!("{event}\n{rest}")).unwrap();
    journal
}

fn service(runs: &Utf8Path) -> LocalService {
    service_mode(runs, RunStoreMode::SharedFilesystem)
}

fn service_mode(runs: &Utf8Path, mode: RunStoreMode) -> LocalService {
    LocalService::with_generator_roots_policy_and_store_mode(
        vec![],
        runs.to_owned(),
        None,
        policy::DEFAULT_MAX_ACTIVE_RUNS,
        policy::DEFAULT_MAX_TRACKED_RUNS,
        mode,
        ServiceDeploymentPolicy::default(),
    )
    .unwrap()
}

fn page(limit: usize) -> RunPage {
    RunPage {
        limit,
        ..Default::default()
    }
}

async fn ids(service: &LocalService, page: RunPage) -> Vec<String> {
    let response = service.list_run_page(page).await.unwrap();
    response.items.into_iter().map(|item| item.run_id).collect()
}

fn corrupt(runs: &Utf8Path, id: &str) {
    use std::io::Write;
    std::fs::OpenOptions::new()
        .append(true)
        .open(runs.join(id).join("meta/journal.jsonl"))
        .unwrap()
        .write_all(b"broken\n")
        .unwrap();
}

#[tokio::test]
async fn incomplete_fork_is_hidden_until_its_own_queue_is_committed() {
    for mode in [RunStoreMode::Exclusive, RunStoreMode::SharedFilesystem] {
        let root = temp_run_dir("run-page-incomplete-fork");
        let _guard = TempGuard(root.clone());
        let service = service_mode(&root, mode);
        let run_dir = root.join("child");
        let meta = run_dir.join("meta");
        std::fs::create_dir_all(&meta).unwrap();
        let package_sha256 =
            crate::tests::support::pin_test_package(&crate::DIRECT_FIXTURE.root, &run_dir);
        crate::run_dirs::mark_fork_admission_pending(&run_dir).unwrap();
        let journal =
            engine::JournalWriter::create(&meta.join("journal.jsonl"), "child", false, None)
                .unwrap();
        journal
            .event(
                "run_started",
                json!({
                    "generator": "demo@1.0.0", "generator_path": crate::DIRECT_FIXTURE.root,
                    "contract_sha256": crate::DIRECT_FIXTURE.sha256, "package_sha256": package_sha256,
                    "inputs": {}, "resource_hashes": [],
                    "step_budget_baseline": api::StepBudgetBaseline::INITIAL,
                    "schema_version": api::JOURNAL_SCHEMA_VERSION,
                    "elapsed_budget_mode": policy::ElapsedBudgetMode::WallClock,
                }),
            )
            .unwrap();
        journal
            .event(
                "run_forked",
                json!({
                    "source_run_id": "source", "source_seq": 1,
                    "fork_tree_commit_version": crate::fork_commit::VERSION,
                }),
            )
            .unwrap();

        // Force an authoritative directory census: even a partial journal
        // that already looks like a running child is not a visible run.
        service.inner.read_store.invalidate_index();
        assert!(ids(&service, page(10)).await.is_empty());
        assert!(service.run_dir_for("child").await.is_err());

        {
            let _membership = crate::run_dirs::change_run_membership(&run_dir).unwrap();
            journal
                .event(
                    "run_queued",
                    json!({
                        "generator": "demo@1.0.0", "generator_path": crate::DIRECT_FIXTURE.root,
                        "contract_sha256": crate::DIRECT_FIXTURE.sha256, "package_sha256": package_sha256,
                        "inputs": {},
                        "schema_version": api::JOURNAL_SCHEMA_VERSION,
                        "elapsed_budget_mode": policy::ElapsedBudgetMode::WallClock,
                        "priority": 0, "parent_run_id": "source",
                    }),
                )
                .unwrap();
            let queue_seq = engine::read_last_seq_from_tail(
                &meta.join("journal.jsonl"),
                engine::JournalLimits::default(),
            )
            .unwrap();
            crate::fork_commit::publish(&run_dir, "child", queue_seq, false).unwrap();
        }
        // Crash between the child's durable queue and its visibility commit.
        // Another reader can rebuild and cache the hidden child during this window.
        assert!(ids(&service, page(10)).await.is_empty());
        let _admission = crate::run_dirs::try_lock_run_admission(&run_dir)
            .unwrap()
            .unwrap();
        assert!(
            crate::run_dirs::try_adopt_run_dir_with_snapshot(&run_dir, "child")
                .unwrap()
                .adopted
        );
        // Exclusive has no shared generation to invalidate the hidden census;
        // the adopting service inserts via its in-memory barrier in production.
        // Force the authoritative re-census the direct file adoption implies.
        if mode == RunStoreMode::Exclusive {
            service.inner.read_store.invalidate_index();
        }
        assert_eq!(ids(&service, page(10)).await, ["child"]);
        assert_eq!(service.run_dir_for("child").await.unwrap(), run_dir);
    }
}

#[tokio::test]
async fn a_page_validates_the_runs_it_examines_not_unrelated_history() {
    for mode in [RunStoreMode::Exclusive, RunStoreMode::SharedFilesystem] {
        let root = temp_run_dir("run-page-validation");
        let _guard = TempGuard(root.clone());
        for (index, id) in ["r1", "r2", "r3", "r4"].into_iter().enumerate() {
            write_run(
                &root,
                id,
                &format!("2026-01-0{}T00:00:00Z", index + 1),
                "demo",
                Some("success"),
            );
        }
        let service = service_mode(&root, mode);
        assert_eq!(ids(&service, page(4)).await.len(), 4);
        corrupt(&root, "r4");
        // The page examines limit + 1 runs, so r4 is off the first page only
        // while it is not the run that decides `next_cursor`.
        assert_eq!(ids(&service, page(2)).await, ["r1", "r2"]);
        assert_eq!(
            ids(
                &service,
                RunPage {
                    cursor: Some(("2026-01-01T00:00:00Z".into(), "r1".into())),
                    ..page(1)
                }
            )
            .await,
            ["r2"]
        );
        // The same run fails every page that includes it, and detail reads.
        assert!(service.list_run_page(page(3)).await.is_err());
        assert!(service.list_run_items().await.is_err());
        let newest_first = RunPage {
            descending: true,
            ..page(1)
        };
        assert!(service.list_run_page(newest_first).await.is_err());
        assert!(service.snapshot("r4".into()).await.is_err());
    }
}

#[tokio::test]
async fn warm_page_requests_do_no_journal_reads_proportional_to_history() {
    let root = temp_run_dir("run-page-bounded");
    let _guard = TempGuard(root.clone());
    for index in 0..60 {
        write_run(
            &root,
            &format!("run-{index:03}"),
            &format!("2026-01-01T00:00:{index:02}Z"),
            "demo",
            Some("success"),
        );
    }
    for mode in [RunStoreMode::Exclusive, RunStoreMode::SharedFilesystem] {
        let make = || {
            LocalService::with_generator_roots_policy_and_store_mode(
                vec![],
                root.clone(),
                None,
                policy::DEFAULT_MAX_ACTIVE_RUNS,
                policy::DEFAULT_MAX_TRACKED_RUNS,
                mode,
                ServiceDeploymentPolicy::default(),
            )
            .unwrap()
        };
        let service = make();
        let store = service.inner.read_store.clone();
        // The first request after start learns every run's ordering facts once.
        assert_eq!(ids(&service, page(1)).await, ["run-000"]);
        let learned = store.applied.load(Ordering::Relaxed);
        assert!(learned >= 60);
        let (applied, bytes) = (
            store.applied.load(Ordering::Relaxed),
            store.bytes_read.load(Ordering::Relaxed),
        );
        let enumerated = store.enumerated.load(Ordering::Relaxed);
        let reads = store.list_reads.load(Ordering::Relaxed);
        for descending in [false, true] {
            assert_eq!(
                ids(
                    &service,
                    RunPage {
                        descending,
                        ..page(1)
                    }
                )
                .await
                .len(),
                1
            );
        }
        assert_eq!(store.list_reads.load(Ordering::Relaxed) - reads, 4);
        assert_eq!(store.enumerated.load(Ordering::Relaxed), enumerated);
        assert_eq!(store.applied.load(Ordering::Relaxed), applied);
        assert_eq!(store.bytes_read.load(Ordering::Relaxed), bytes);
        // A restarted service re-learns the facts lazily from the same store.
        drop(service);
        let restarted = make();
        ids(&restarted, page(1)).await;
        assert_eq!(
            restarted.inner.read_store.applied.load(Ordering::Relaxed),
            learned
        );
    }
}

#[tokio::test]
async fn shared_generation_failures_and_interrupted_writes_force_capped_censuses() {
    use crate::run_dirs::{change_run_membership, init_membership_generation};

    let root = temp_run_dir("run-page-membership-failures");
    let _guard = TempGuard(root.clone());
    write_run(&root, "a", "2026-01-02T00:00:00Z", "demo", Some("success"));
    let reader = service(&root);
    let store = &reader.inner.read_store;
    let scanned = || store.enumerated.load(Ordering::Relaxed);
    assert_eq!(ids(&reader, page(1)).await, ["a"]);

    // Simulate a writer crash after the generation is durable but before it
    // changes membership. Once the OS releases its lease, the next page must
    // census the unchanged store and rebuild under the advanced generation.
    let lease = change_run_membership(&root.join("b")).unwrap();
    let before = scanned();
    drop(lease);
    assert_eq!(ids(&reader, page(1)).await, ["a"]);
    assert_eq!(scanned() - before, 1);
    assert_eq!(ids(&reader, page(1)).await, ["a"]);
    assert_eq!(scanned() - before, 1);

    let generation = root.join(".membership.generation");
    let before = scanned();
    std::fs::remove_file(&generation).unwrap();
    assert_eq!(ids(&reader, page(1)).await, ["a"]);
    init_membership_generation(&root).unwrap();
    assert_eq!(ids(&reader, page(1)).await, ["a"]);
    let mut record = std::fs::read(&generation).unwrap();
    record[0] ^= 1;
    std::fs::write(&generation, record).unwrap();
    assert_eq!(ids(&reader, page(1)).await, ["a"]);
    assert_eq!(ids(&reader, page(1)).await, ["a"]);
    assert_eq!(scanned() - before, 4);

    // A generation write failure must leave the run itself intact.
    std::fs::remove_file(&generation).unwrap();
    std::fs::create_dir(&generation).unwrap();
    let error = reader.delete_run("a").await.unwrap_err();
    assert!(
        error.to_string().contains(".membership.generation"),
        "{error}"
    );
    assert_eq!(ids(&reader, page(1)).await, ["a"]);
    std::fs::remove_dir(&generation).unwrap();

    // An unadmitted directory still counts against the entry cap.
    let capped = || crate::summaries::shared_items_page(&root, 1, store, &page(1));
    init_membership_generation(&root).unwrap();
    assert_eq!(capped().unwrap().items[0].run_id, "a");
    crate::run_dirs::prepare_api_run_directory(&root.join("b")).unwrap();
    assert!(
        capped()
            .unwrap_err()
            .to_string()
            .contains("more than 1 entries")
    );
}

#[tokio::test]
async fn a_peer_process_exit_after_advancing_generation_invalidates_a_warm_index() {
    const CHILD_ROOT: &str = "QCG_TEST_MEMBERSHIP_EXIT_ROOT";
    if let Ok(root) = std::env::var(CHILD_ROOT) {
        let _lease =
            crate::run_dirs::change_run_membership(&Utf8Path::new(&root).join("unused")).unwrap();
        // The OS releases the lock without running the guard destructor.
        std::process::exit(74);
    }
    let root = temp_run_dir("run-page-membership-process-exit");
    let _guard = TempGuard(root.clone());
    write_run(&root, "a", "2026-01-02T00:00:00Z", "demo", Some("success"));
    let reader = service(&root);
    let scanned = || reader.inner.read_store.enumerated.load(Ordering::Relaxed);
    assert_eq!(ids(&reader, page(1)).await, ["a"]);
    assert_eq!(scanned(), 1);
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "tests::run_page::a_peer_process_exit_after_advancing_generation_invalidates_a_warm_index"])
        .env(CHILD_ROOT, &root)
        .output().unwrap();
    assert_eq!(status.status.code(), Some(74), "{status:?}");
    assert_eq!(ids(&reader, page(1)).await, ["a"]);
    assert_eq!(scanned(), 2);
    assert_eq!(ids(&reader, page(1)).await, ["a"]);
    assert_eq!(scanned(), 2);
}

#[tokio::test]
async fn peer_service_list_observes_membership_and_state_changes() {
    let root = temp_run_dir("run-page-shared-peers");
    let _guard = TempGuard(root.clone());
    let runs = root.join("runs");
    let generators = Utf8Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../fixtures/generators")
        .to_owned();
    let make_service = || {
        LocalService::with_generator_roots_policy_and_store_mode(
            vec![generators.clone()],
            runs.clone(),
            None,
            policy::DEFAULT_MAX_ACTIVE_RUNS,
            policy::DEFAULT_MAX_TRACKED_RUNS,
            RunStoreMode::SharedFilesystem,
            ServiceDeploymentPolicy::default(),
        )
        .unwrap()
    };
    let owner = make_service();
    let peer = make_service();
    let scanned = || peer.inner.read_store.enumerated.load(Ordering::Relaxed);
    let filtered = || RunPage {
        generator_id: Some("ask-user".into()),
        ..page(10)
    };
    assert!(ids(&peer, filtered()).await.is_empty());

    let id = owner
        .start_run(api::StartRun {
            generator_id: "ask-user".into(),
            ..Default::default()
        })
        .await
        .unwrap();
    wait_for_snapshot(&owner, &id, RunStatus::Waiting).await;
    let listed = peer.list_run_page(filtered()).await.unwrap().items;
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].run_id, id);
    assert_eq!(listed[0].state, RunStatus::Waiting);
    assert_eq!(scanned(), 1); // Exactly one census after peer admission.

    let question = owner
        .snapshot(id.clone())
        .await
        .unwrap()
        .question
        .expect("owner should observe the durable question");
    owner
        .answer(
            id.clone(),
            question.id,
            api::AnswerPayload {
                values: std::collections::BTreeMap::from([("answer".into(), json!("brief"))]),
            },
        )
        .await
        .unwrap();
    wait_for_terminal_snapshot(&owner, &id).await;
    let listed = peer.list_run_page(filtered()).await.unwrap().items;
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].state, RunStatus::Succeeded);
    assert_eq!(scanned(), 1); // State-only appends refresh rows without a census.

    wait_for_run_execution_lease(&runs.join(&id)).await;
    let child = owner
        .fork_run(
            &id,
            api::ForkRun {
                at_seq: owner.snapshot(id.clone()).await.unwrap().seq,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let listed = ids(&peer, filtered()).await;
    assert!(listed.len() == 2 && listed.contains(&id) && listed.contains(&child));
    assert_eq!(scanned(), 3);

    owner.delete_run(&id).await.unwrap();
    assert_eq!(ids(&peer, filtered()).await, std::slice::from_ref(&child));
    assert_eq!(scanned(), 4);
    // The warm generator index visits the child, not the deleted run.
    let keys = &peer.inner.read_store.filtered_keys_scanned;
    let before = keys.load(Ordering::Relaxed);
    assert_eq!(ids(&peer, filtered()).await, std::slice::from_ref(&child));
    assert_eq!(keys.load(Ordering::Relaxed) - before, 1);
    assert_eq!(scanned(), 4);
    wait_for_terminal_snapshot(&owner, &child).await;
    wait_for_run_execution_lease(&runs.join(&child)).await;
    assert_eq!(
        gc_run_directories(&runs, 0, 0, true, 100).unwrap(),
        [runs.join(&child)]
    );
    assert!(ids(&peer, filtered()).await.is_empty());
}

#[tokio::test]
async fn a_replaced_journal_reorders_the_page_it_is_listed_on() {
    for mode in [RunStoreMode::Exclusive, RunStoreMode::SharedFilesystem] {
        let root = temp_run_dir("run-page-replaced");
        let _guard = TempGuard(root.clone());
        write_run(&root, "a", "2026-01-01T00:00:00Z", "demo", Some("success"));
        write_run(&root, "b", "2026-01-02T00:00:00Z", "demo", Some("success"));
        let service = service_mode(&root, mode);
        assert_eq!(ids(&service, page(10)).await, ["a", "b"]);
        std::fs::remove_dir_all(root.join("a")).unwrap();
        write_run(&root, "a", "2026-01-03T00:00:00Z", "other", Some("success"));
        let query = RunPage {
            generator_id: (mode == RunStoreMode::SharedFilesystem).then(|| "demo".into()),
            ..page(1)
        };
        assert_eq!(ids(&service, query).await, ["b"]);
        assert_eq!(ids(&service, page(10)).await, ["b", "a"]);
        let other = RunPage {
            generator_id: Some("other".into()),
            ..page(10)
        };
        assert_eq!(ids(&service, other).await, ["a"]);
    }
}

#[tokio::test]
async fn shared_new_generator_first_finds_replaced_journal() {
    let root = temp_run_dir("run-page-new-generator-first");
    let _guard = TempGuard(root.clone());
    write_run(&root, "a", "2026-01-01T00:00:00Z", "demo", Some("success"));
    let reader = service(&root);
    // Warm the complete shared index under the old generator: only `demo`
    // has a secondary-order bucket afterwards.
    let demo = || RunPage {
        generator_id: Some("demo".into()),
        ..page(10)
    };
    assert_eq!(ids(&reader, demo()).await, ["a"]);
    // Replace the journal at the same run ID with a different generator.
    // Membership is untouched, so the cached facts still point at `demo`.
    std::fs::remove_dir_all(root.join("a")).unwrap();
    write_run(&root, "a", "2026-01-02T00:00:00Z", "other", Some("success"));
    // The new generator has no bucket yet: querying it first must still find
    // the replaced run via the census stamp-check fallback, not an
    // authoritative empty page.
    let other = || RunPage {
        generator_id: Some("other".into()),
        ..page(10)
    };
    assert_eq!(ids(&reader, other()).await, ["a"]);
    // The old generator no longer matches, and the unfiltered page sees the
    // replacement's fresh identity.
    assert!(ids(&reader, demo()).await.is_empty());
    assert_eq!(ids(&reader, page(10)).await, ["a"]);
}

#[tokio::test]
async fn populated_bucket_replacement_found_without_state_filter() {
    let root = temp_run_dir("run-page-populated-bucket");
    let _guard = TempGuard(root.clone());
    write_run(&root, "a", "2026-01-01T00:00:00Z", "old", Some("success"));
    write_run(
        &root,
        "b",
        "2026-01-02T00:00:00Z",
        "target",
        Some("success"),
    );
    let reader = service(&root);
    let target = |limit| RunPage {
        generator_id: Some("target".into()),
        descending: true,
        ..page(limit)
    };
    // Warm the complete shared index: both generator buckets exist.
    assert_eq!(ids(&reader, target(10)).await, ["b"]);
    // A warm cursor-free page stays page-proportional: no census
    // re-enumeration on an unchanged store, including across a background
    // rescan that finds no moved stamps.
    {
        let store = &reader.inner.read_store;
        let enumerated = store.enumerated.load(Ordering::Relaxed);
        assert_eq!(ids(&reader, target(10)).await, ["b"]);
        assert_eq!(store.enumerated.load(Ordering::Relaxed), enumerated);
        reader.refresh_shared_runs().await.unwrap();
        assert_eq!(ids(&reader, target(10)).await, ["b"]);
        assert_eq!(store.enumerated.load(Ordering::Relaxed), enumerated);
    }
    // Replace `a` in place with a newer `target` journal; membership is
    // untouched, so the cached facts still point at `old`.
    std::fs::remove_dir_all(root.join("a")).unwrap();
    write_run(
        &root,
        "a",
        "2026-01-03T00:00:00Z",
        "target",
        Some("success"),
    );
    // The background shared rescan stamp-validates cached facts and
    // invalidates the index when the replacement moved the stamp; the next
    // filtered page then censuses and finds both runs.
    reader.refresh_shared_runs().await.unwrap();
    let response = reader.list_run_page(target(10)).await.unwrap();
    let got: Vec<_> = response
        .items
        .iter()
        .map(|item| item.run_id.as_str())
        .collect();
    assert_eq!(got, ["a", "b"]);
    assert_eq!(response.next_cursor, None);
    let first = reader.list_run_page(target(1)).await.unwrap();
    assert_eq!(first.items[0].run_id, "a");
    let cursor = first.next_cursor.clone().expect("lookahead sets a cursor");
    assert_eq!(cursor, format!("{}|a", first.items[0].started_at));
    let (at, id) = cursor.split_once('|').unwrap();
    let second = reader
        .list_run_page(RunPage {
            cursor: Some((at.into(), id.into())),
            ..target(1)
        })
        .await
        .unwrap();
    assert_eq!(
        second
            .items
            .iter()
            .map(|item| item.run_id.as_str())
            .collect::<Vec<_>>(),
        ["b"]
    );
    assert_eq!(second.next_cursor, None);
}

#[tokio::test]
async fn populated_bucket_limit_one_first_page_finds_newer_replacement() {
    let root = temp_run_dir("run-page-populated-bucket-limit-one");
    let _guard = TempGuard(root.clone());
    write_run(&root, "old", "2026-01-01T00:00:00Z", "A", Some("success"));
    write_run(&root, "b", "2026-01-02T00:00:00Z", "B", Some("success"));
    write_run(&root, "c", "2026-01-03T00:00:00Z", "B", Some("success"));
    let reader = service(&root);
    let target = |limit| RunPage {
        generator_id: Some("B".into()),
        descending: true,
        ..page(limit)
    };
    // Warm the complete shared index: the `B` bucket holds `b` and `c`
    // while `old` still names `A`.
    assert_eq!(ids(&reader, target(10)).await, ["c", "b"]);
    // A warm cursor-free page stays page-proportional: no census
    // re-enumeration on an unchanged store, including across a background
    // rescan that finds no moved stamps.
    {
        let store = &reader.inner.read_store;
        let enumerated = store.enumerated.load(Ordering::Relaxed);
        assert_eq!(ids(&reader, target(1)).await, ["c"]);
        assert_eq!(store.enumerated.load(Ordering::Relaxed), enumerated);
        reader.refresh_shared_runs().await.unwrap();
        assert_eq!(ids(&reader, target(1)).await, ["c"]);
        assert_eq!(store.enumerated.load(Ordering::Relaxed), enumerated);
    }
    // Replace `old` in place with the newest `B` journal; membership is
    // untouched, so the cached facts still point at `A`.
    std::fs::remove_dir_all(root.join("old")).unwrap();
    write_run(&root, "old", "2026-01-04T00:00:00Z", "B", Some("success"));
    // With limit=1 the stale `B` bucket alone would serve `c` with a
    // continuation past the replacement; the background shared rescan
    // stamp-validates and invalidates, so the next census finds `old` first
    // with `b` and `c` after it.
    reader.refresh_shared_runs().await.unwrap();
    let first = reader.list_run_page(target(1)).await.unwrap();
    assert_eq!(
        first
            .items
            .iter()
            .map(|item| item.run_id.as_str())
            .collect::<Vec<_>>(),
        ["old"]
    );
    assert!(first.next_cursor.is_some());
}

#[tokio::test]
async fn populated_bucket_replacement_found_with_state_filter() {
    let root = temp_run_dir("run-page-populated-bucket-state");
    let _guard = TempGuard(root.clone());
    write_run(&root, "a", "2026-01-01T00:00:00Z", "old", Some("success"));
    write_run(
        &root,
        "b",
        "2026-01-02T00:00:00Z",
        "target",
        Some("success"),
    );
    let reader = service(&root);
    let target = || RunPage {
        generator_id: Some("target".into()),
        ..page(10)
    };
    // Warm the complete shared index: both generator buckets exist, and
    // `b` still matches the stale generator+cursor probe below.
    assert_eq!(ids(&reader, target()).await, ["b"]);
    // Replace `a` in place with a newer failed `target` journal; membership
    // is untouched, so the cached facts still point at `old`/succeeded.
    std::fs::remove_dir_all(root.join("a")).unwrap();
    write_run(&root, "a", "2026-01-03T00:00:00Z", "target", Some("failed"));
    // Only the background rescan's stamp check finds the replaced failed
    // run; the stale probe would conclude empty because `b` still matches.
    reader.refresh_shared_runs().await.unwrap();
    let failed = reader
        .list_run_page(RunPage {
            state: Some(RunStatus::Failed),
            ..target()
        })
        .await
        .unwrap();
    assert_eq!(
        failed
            .items
            .iter()
            .map(|item| item.run_id.as_str())
            .collect::<Vec<_>>(),
        ["a"]
    );
    assert_eq!(failed.next_cursor, None);
    let succeeded = reader
        .list_run_page(RunPage {
            state: Some(RunStatus::Succeeded),
            ..target()
        })
        .await
        .unwrap();
    assert_eq!(
        succeeded
            .items
            .iter()
            .map(|item| item.run_id.as_str())
            .collect::<Vec<_>>(),
        ["b"]
    );
}

#[tokio::test]
async fn populated_bucket_replacement_found_with_since_filter() {
    let root = temp_run_dir("run-page-populated-bucket-since");
    let _guard = TempGuard(root.clone());
    write_run(&root, "old", "2026-01-01T00:00:00Z", "A", Some("success"));
    write_run(&root, "guard", "2026-01-02T00:00:00Z", "B", Some("success"));
    let reader = service(&root);
    let target = |since: Option<chrono::DateTime<chrono::FixedOffset>>| RunPage {
        generator_id: Some("B".into()),
        since,
        descending: true,
        ..page(10)
    };
    // Warm the complete shared index: the `B` bucket exists via `guard`.
    assert_eq!(ids(&reader, target(None)).await, ["guard"]);
    // Replace `old` in place with a newer `B` journal; membership is
    // untouched, so the cached facts still point at `A`.
    std::fs::remove_dir_all(root.join("old")).unwrap();
    write_run(&root, "old", "2026-01-03T00:00:00Z", "B", Some("success"));
    // `guard` falls below the since bound, so the stale `B` bucket alone
    // would serve an empty first page. The background shared rescan
    // invalidates the moved stamp so the next census finds the replacement.
    reader.refresh_shared_runs().await.unwrap();
    let since = chrono::DateTime::parse_from_rfc3339("2026-01-02T12:00:00Z").unwrap();
    let response = reader.list_run_page(target(Some(since))).await.unwrap();
    let got: Vec<_> = response
        .items
        .iter()
        .map(|item| item.run_id.as_str())
        .collect();
    assert_eq!(got, ["old"]);
    assert_eq!(response.next_cursor, None);
}

#[tokio::test]
async fn same_bucket_replacement_found_after_rescan_with_since_filter() {
    let root = temp_run_dir("run-page-same-bucket-since");
    let _guard = TempGuard(root.clone());
    write_run(&root, "old", "2026-01-01T00:00:00Z", "B", Some("success"));
    write_run(&root, "guard", "2026-01-03T00:00:00Z", "B", Some("success"));
    let reader = service(&root);
    let target = |since: Option<chrono::DateTime<chrono::FixedOffset>>| RunPage {
        generator_id: Some("B".into()),
        since,
        descending: true,
        ..page(10)
    };
    // Warm the complete shared index: both runs already share the `B` bucket,
    // with `old` below the since bound and `guard` above it.
    assert_eq!(ids(&reader, target(None)).await, ["guard", "old"]);
    // Atomically replace `old` out of band with a newer `B` journal above the
    // since bound. Same run ID and generator, so the stale fact still names
    // `B` with the old started_at; only the stamp moved.
    std::fs::remove_dir_all(root.join("old")).unwrap();
    write_run(&root, "old", "2026-01-04T00:00:00Z", "B", Some("success"));
    // The real rescan path stamp-validates cached facts and invalidates the
    // index when the stamp moved; the next filtered page then censuses.
    reader.refresh_shared_runs().await.unwrap();
    let since = chrono::DateTime::parse_from_rfc3339("2026-01-02T12:00:00Z").unwrap();
    let response = reader.list_run_page(target(Some(since))).await.unwrap();
    let got: Vec<_> = response
        .items
        .iter()
        .map(|item| item.run_id.as_str())
        .collect();
    assert_eq!(got, ["old", "guard"]);
    assert_eq!(response.next_cursor, None);
}

#[tokio::test]
async fn skipped_validation_rescan_drops_completeness_for_since_filtered_page() {
    let root = temp_run_dir("run-page-skipped-validation-rescan");
    let _guard = TempGuard(root.clone());
    write_run(&root, "old", "2026-01-01T00:00:00Z", "B", Some("success"));
    write_run(&root, "guard", "2026-01-03T00:00:00Z", "B", Some("success"));
    let reader = service(&root);
    let target = |since: Option<chrono::DateTime<chrono::FixedOffset>>| RunPage {
        generator_id: Some("B".into()),
        since,
        descending: true,
        ..page(10)
    };
    // Warm the complete shared index: both runs already share the `B` bucket,
    // with `old` below the since bound and `guard` above it.
    assert_eq!(ids(&reader, target(None)).await, ["guard", "old"]);
    // Replace `old` out of band with a newer `B` journal above the since
    // bound. Same run ID and generator, so the stale fact still names `B`
    // with the old started_at; only the stamp moved.
    std::fs::remove_dir_all(root.join("old")).unwrap();
    write_run(&root, "old", "2026-01-04T00:00:00Z", "B", Some("success"));
    // Hold an unrelated membership writer across the rescan. The writers
    // counter alone orders the overlap on this thread: no sleeps, no
    // channels. Stamp validation is skipped, so the pass must drop
    // completeness instead of leaving the stale `B` bucket authoritative;
    // the admitted writer retains only its own `other`-generator fact.
    let mut writer = reader.inner.read_store.membership_write();
    write_run(&root, "c", "2026-01-05T00:00:00Z", "other", Some("success"));
    reader.refresh_shared_runs().await.unwrap();
    writer.admitted(&root.join("c"));
    drop(writer);
    // The stale bucket would serve only `guard` here (`old` still sorts
    // below the bound on its stale fact). The census after the invalidated
    // rescan finds the replacement first.
    let since = chrono::DateTime::parse_from_rfc3339("2026-01-02T12:00:00Z").unwrap();
    let response = reader.list_run_page(target(Some(since))).await.unwrap();
    let got: Vec<_> = response
        .items
        .iter()
        .map(|item| item.run_id.as_str())
        .collect();
    assert_eq!(got, ["old", "guard"]);
    assert_eq!(response.next_cursor, None);
}

#[tokio::test]
async fn rescan_snapshot_drop_covers_writer_released_mid_pass() {
    // Boundary (A): the snapshot observes active writers and drops the
    // complete index under the same lock, so a writer admitted and dropped
    // between the old gate and its separate invalidating lock can no longer
    // leave completeness stale. The hook drops the held writer after the
    // snapshot decision but before the fenced completion.
    let root = temp_run_dir("run-page-rescan-mid-pass-release");
    let _guard = TempGuard(root.clone());
    write_run(&root, "old", "2026-01-01T00:00:00Z", "B", Some("success"));
    write_run(&root, "guard", "2026-01-03T00:00:00Z", "B", Some("success"));
    let reader = service(&root);
    let target = |since: Option<chrono::DateTime<chrono::FixedOffset>>| RunPage {
        generator_id: Some("B".into()),
        since,
        descending: true,
        ..page(10)
    };
    assert_eq!(ids(&reader, target(None)).await, ["guard", "old"]);
    // Same out-of-band replacement as the held-writer test: only the stamp
    // moved, so stale facts still sort `old` below the since bound.
    std::fs::remove_dir_all(root.join("old")).unwrap();
    write_run(&root, "old", "2026-01-04T00:00:00Z", "B", Some("success"));
    write_run(&root, "c", "2026-01-05T00:00:00Z", "other", Some("success"));
    let writer = reader.inner.read_store.membership_write();
    let hook_slot = std::sync::Arc::new(std::sync::Mutex::new(Some(writer)));
    let hook_root = root.clone();
    reader
        .inner
        .read_store
        .set_rescan_race_hook(Some(crate::read_store::RescanRaceHook::new(move || {
            let mut slot = hook_slot
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(mut writer) = slot.take() {
                writer.admitted(&hook_root.join("c"));
            }
        })));
    reader.refresh_shared_runs().await.unwrap();
    reader.inner.read_store.set_rescan_race_hook(None);
    assert!(
        !reader.inner.read_store.has_any_complete_index(),
        "snapshot drop under one lock must survive the mid-pass release"
    );
    let since = chrono::DateTime::parse_from_rfc3339("2026-01-02T12:00:00Z").unwrap();
    let response = reader.list_run_page(target(Some(since))).await.unwrap();
    let got: Vec<_> = response
        .items
        .iter()
        .map(|item| item.run_id.as_str())
        .collect();
    assert_eq!(got, ["old", "guard"]);
    assert_eq!(response.next_cursor, None);
}

#[tokio::test]
async fn rescan_completion_fences_writer_admitted_in_stats_window() {
    // Boundary (B): no writer at the snapshot, then one admits and drops
    // inside the stats window. The completing lock fences on the cache
    // revision (bumped by the membership begin and drop bracketing the
    // admission), so completeness is dropped even though no writer is active
    // at completion and no stamp moved. Deterministic: no sleeps, the hook
    // orders the overlap on this thread.
    let root = temp_run_dir("run-page-rescan-stats-window-admit");
    let _guard = TempGuard(root.clone());
    write_run(&root, "old", "2026-01-01T00:00:00Z", "B", Some("success"));
    write_run(&root, "guard", "2026-01-03T00:00:00Z", "B", Some("success"));
    let reader = service(&root);
    let target = |since: Option<chrono::DateTime<chrono::FixedOffset>>| RunPage {
        generator_id: Some("B".into()),
        since,
        descending: true,
        ..page(10)
    };
    assert_eq!(ids(&reader, target(None)).await, ["guard", "old"]);
    // The admitted writer's own run exists before the rescan so the hook's
    // admission reads a complete journal.
    write_run(&root, "c", "2026-01-05T00:00:00Z", "other", Some("success"));
    let store = reader.inner.read_store.clone();
    let hook_root = root.clone();
    let hook_store = store.clone();
    store.set_rescan_race_hook(Some(crate::read_store::RescanRaceHook::new(move || {
        let mut writer = hook_store.membership_write();
        writer.admitted(&hook_root.join("c"));
    })));
    reader.refresh_shared_runs().await.unwrap();
    reader.inner.read_store.set_rescan_race_hook(None);
    assert!(
        !reader.inner.read_store.has_any_complete_index(),
        "admit-and-drop inside the stats window must drop completeness"
    );
    // Nothing moved, so the next census serves the same rows; completeness
    // was rebuilt by that census rather than retained unvalidated.
    assert_eq!(ids(&reader, target(None)).await, ["guard", "old"]);
}

#[tokio::test]
async fn shared_absent_generator_returns_empty_without_journal_reads() {
    let root = temp_run_dir("run-page-absent-generator");
    let _guard = TempGuard(root.clone());
    write_run(&root, "a", "2026-01-01T00:00:00Z", "demo", Some("success"));
    write_run(&root, "b", "2026-01-02T00:00:00Z", "demo", Some("success"));
    let reader = service(&root);
    let store = &reader.inner.read_store;
    assert_eq!(ids(&reader, page(10)).await, ["a", "b"]);
    let missing = || RunPage {
        generator_id: Some("nobody".into()),
        ..page(10)
    };
    for _ in 0..2 {
        let (reads, bytes, applied) = (
            store.list_reads.load(Ordering::Relaxed),
            store.bytes_read.load(Ordering::Relaxed),
            store.applied.load(Ordering::Relaxed),
        );
        let response = reader.list_run_page(missing()).await.unwrap();
        assert!(response.items.is_empty());
        assert!(response.next_cursor.is_none());
        // An unchanged store concludes empty from metadata stats and map
        // filtering only: no journal is read or folded.
        assert_eq!(store.list_reads.load(Ordering::Relaxed), reads);
        assert_eq!(store.bytes_read.load(Ordering::Relaxed), bytes);
        assert_eq!(store.applied.load(Ordering::Relaxed), applied);
    }
}

#[tokio::test]
async fn budget_dropped_new_generator_first_finds_replaced_journal() {
    let root = temp_run_dir("run-page-budget-new-generator-first");
    let _guard = TempGuard(root.clone());
    for index in 0..6 {
        write_run(
            &root,
            &format!("r{index}"),
            &format!("2026-01-{:02}T00:00:00Z", index + 1),
            "demo",
            Some("success"),
        );
    }
    // Same tight budget as the secondary-overflow test: global order warm,
    // generator order dropped, so filtered queries scan global facts.
    let reader = LocalService::with_generator_roots_policy_and_store_mode(
        vec![],
        root.clone(),
        None,
        policy::DEFAULT_MAX_ACTIVE_RUNS,
        policy::DEFAULT_MAX_TRACKED_RUNS,
        RunStoreMode::SharedFilesystem,
        ServiceDeploymentPolicy {
            read_cache_max_bytes: 16 * 1024,
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(ids(&reader, page(10)).await.len(), 6);
    assert!(
        !reader.inner.read_store.has_generator_order(),
        "secondary order must be dropped for this scenario"
    );
    // Replace r0 at the same ID with a never-censused generator, membership
    // unchanged; query it FIRST. The global scan sees only the stale fact,
    // so the empty first page must route to the stamp-checking census.
    std::fs::remove_dir_all(root.join("r0")).unwrap();
    write_run(
        &root,
        "r0",
        "2026-01-07T00:00:00Z",
        "newgen",
        Some("success"),
    );
    let newgen = RunPage {
        generator_id: Some("newgen".into()),
        ..page(10)
    };
    assert_eq!(ids(&reader, newgen).await, ["r0"]);
}

#[tokio::test]
async fn same_length_and_mtime_replacement_found_by_new_generator_first() {
    let root = temp_run_dir("run-page-same-stamp-replacement");
    let _guard = TempGuard(root.clone());
    write_run(&root, "a", "2026-01-01T00:00:00Z", "test", Some("success"));
    let reader = service(&root);
    let test_page = || RunPage {
        generator_id: Some("test".into()),
        ..page(10)
    };
    assert_eq!(ids(&reader, test_page()).await, ["a"]);
    // Atomically replace the journal with same-length bytes naming another
    // generator and the original mtime: length+mtime alone cannot tell this
    // apart, file identity can (same construction as
    // `replacement_with_same_length_and_mtime_refreshes_cached_list`).
    let path = root.join("a").join("meta").join("journal.jsonl");
    let metadata = std::fs::metadata(&path).unwrap();
    let original = std::fs::read_to_string(&path).unwrap();
    let replacement_bytes = original.replace("\"test@1.0.0\"", "\"demo@1.0.0\"");
    assert_eq!(replacement_bytes.len(), original.len());
    assert_ne!(replacement_bytes, original);
    let replacement = path.with_extension("replacement");
    std::fs::write(&replacement, replacement_bytes).unwrap();
    std::fs::File::options()
        .write(true)
        .open(&replacement)
        .unwrap()
        .set_times(std::fs::FileTimes::new().set_modified(metadata.modified().unwrap()))
        .unwrap();
    std::fs::rename(replacement, &path).unwrap();
    let demo_page = RunPage {
        generator_id: Some("demo".into()),
        ..page(10)
    };
    assert_eq!(ids(&reader, demo_page).await, ["a"]);
}

/// The previous implementation: filter, order and cut a full census.
fn reference(mut items: Vec<RunListItem>, page: &RunPage) -> api::RunListResponse {
    items.retain(|item| {
        page.state.is_none_or(|state| item.state == state)
            && page
                .generator_id
                .as_ref()
                .is_none_or(|id| &item.generator_id == id)
            && page.since.is_none_or(|since| {
                chrono::DateTime::parse_from_rfc3339(&item.started_at).is_ok_and(|at| at >= since)
            })
            && page.cursor.as_ref().is_none_or(|(at, id)| {
                if page.descending {
                    (&item.started_at, &item.run_id) < (at, id)
                } else {
                    (&item.started_at, &item.run_id) > (at, id)
                }
            })
    });
    if page.descending {
        items.reverse();
    }
    let next_cursor = (items.len() > page.limit).then(|| {
        let last = &items[page.limit - 1];
        format!("{}|{}", last.started_at, last.run_id)
    });
    items.truncate(page.limit);
    api::RunListResponse { items, next_cursor }
}

#[tokio::test]
async fn shared_state_filter_observes_failure_after_running_census() {
    let root = temp_run_dir("run-page-state-transition");
    let _guard = TempGuard(root.clone());
    let reader = service(&root);
    let journal = write_run(&root, "live", "", "demo", None);
    let initial = reader.list_run_page(page(1)).await.unwrap();
    assert_eq!(initial.items[0].state, RunStatus::Running);
    let store = &reader.inner.read_store;
    let enumerated = store.enumerated.load(Ordering::Relaxed);
    journal
        .event("run_finished", json!({"status": "failed"}))
        .unwrap();
    let filtered = |state| RunPage {
        state: Some(state),
        ..page(1)
    };
    assert_eq!(ids(&reader, filtered(RunStatus::Failed)).await, ["live"]);
    assert!(
        ids(&reader, filtered(RunStatus::Succeeded))
            .await
            .is_empty()
    );
    assert_eq!(store.enumerated.load(Ordering::Relaxed), enumerated);
}

#[tokio::test]
async fn shared_state_filter_finds_replaced_failed_journal() {
    let root = temp_run_dir("run-page-state-replaced");
    let _guard = TempGuard(root.clone());
    write_run(&root, "a", "2026-01-01T00:00:00Z", "demo", Some("success"));
    write_run(&root, "b", "2026-01-02T00:00:00Z", "demo", Some("success"));
    let reader = service(&root);
    assert_eq!(ids(&reader, page(10)).await, ["a", "b"]);
    std::fs::remove_dir_all(root.join("a")).unwrap();
    write_run(&root, "a", "2026-01-03T00:00:00Z", "demo", Some("failed"));
    let filtered = |state| RunPage {
        state: Some(state),
        ..page(10)
    };
    assert_eq!(ids(&reader, filtered(RunStatus::Failed)).await, ["a"]);
    assert_eq!(ids(&reader, filtered(RunStatus::Succeeded)).await, ["b"]);
}

#[tokio::test]
async fn pages_match_the_full_census_reference_on_a_randomized_store() {
    for mode in [RunStoreMode::Exclusive, RunStoreMode::SharedFilesystem] {
        let root = temp_run_dir("run-page-reference");
        let _guard = TempGuard(root.clone());
        let service = service_mode(&root, mode);
        let mut seed = 0x2545_f491_4f6c_dd1d_u64;
        let mut next = |bound: u64| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed % bound
        };
        let zones = ["+00:00", "+09:00", "-05:00", "Z"];
        let mut writers = Vec::new();
        for index in 0..48 {
            // Few distinct instants and mixed offsets force ties and
            // textual order that differs from chronological order.
            let started_at = format!(
                "2026-01-0{}T{:02}:00:00{}",
                1 + next(3),
                next(4) * 6,
                zones[next(4) as usize]
            );
            let generator = ["alpha", "beta", "gamma"][next(3) as usize];
            let status = [None, Some("success"), Some("failed")][next(3) as usize];
            writers.push(write_run(
                &root,
                &format!("run-{index:02}"),
                &started_at,
                generator,
                status,
            ));
        }
        let census = service.list_run_items().await.unwrap();
        assert_eq!(census.len(), 48);
        assert_eq!(service.list_run_page(page(1)).await.unwrap().items.len(), 1);
        let since = chrono::DateTime::parse_from_rfc3339("2026-01-02T00:00:00+00:00").unwrap();
        for descending in [false, true] {
            for generator_id in [None, Some("beta".to_string())] {
                for state in [None, Some(RunStatus::Succeeded), Some(RunStatus::Running)] {
                    for since in [None, Some(since)] {
                        for limit in [1, 5, 100] {
                            let mut query = RunPage {
                                limit,
                                since,
                                cursor: None,
                                state,
                                generator_id: generator_id.clone(),
                                descending,
                            };
                            let (mut got, mut want) = (Vec::new(), Vec::new());
                            loop {
                                let page = service
                                    .list_run_page(RunPage {
                                        cursor: query.cursor.clone(),
                                        generator_id: generator_id.clone(),
                                        ..query
                                    })
                                    .await
                                    .unwrap();
                                let expected = reference(census.clone(), &query);
                                // HTTP ETags hash these exact serialized bytes.
                                assert_eq!(
                                    serde_json::to_vec(&page).unwrap(),
                                    serde_json::to_vec(&expected).unwrap()
                                );
                                got.extend(page.items);
                                want.extend(expected.items);
                                let Some(cursor) = expected.next_cursor else {
                                    break;
                                };
                                let (at, id) = cursor.split_once('|').unwrap();
                                query.cursor = Some((at.into(), id.into()));
                            }
                            assert_eq!(got.len(), want.len());
                        }
                    }
                }
            }
        }
        drop(writers);
    }
}

#[tokio::test]
async fn exclusive_candidates_refresh_updates_deletion_and_gc() {
    let root = temp_run_dir("page-exclusive-changes");
    let _guard = TempGuard(root.clone());
    let service = service_mode(&root, RunStoreMode::Exclusive);
    let active = write_run(&root, "a", "2026-01-01T00:00:00Z", "demo", None);
    write_run(&root, "b", "2099-01-02T00:00:00Z", "demo", Some("success"));
    let before = service.list_run_page(page(10)).await.unwrap();
    active
        .event("run_finished", json!({"status": "success"}))
        .unwrap();
    let after = service.list_run_page(page(10)).await.unwrap();
    assert_eq!(after.items[0].state, RunStatus::Succeeded);
    assert_ne!(
        serde_json::to_vec(&before).unwrap(),
        serde_json::to_vec(&after).unwrap()
    );
    let record = service
        .invalidate_run(
            "b",
            api::InvalidateRun {
                reason: "review".into(),
                actor_label: "test".into(),
            },
        )
        .await
        .unwrap();
    let invalidated = service.list_run_page(page(10)).await.unwrap();
    assert_eq!(invalidated.items[1].invalidation.as_ref(), Some(&record));
    assert_eq!(invalidated.items[1].seq, after.items[1].seq);
    assert_ne!(
        serde_json::to_vec(&after).unwrap(),
        serde_json::to_vec(&invalidated).unwrap()
    );
    // The lookahead, not only the returned row, must invalidate on removal.
    std::fs::remove_dir_all(root.join("b")).unwrap();
    assert_eq!(ids(&service, page(1)).await, ["a"]);
    assert!(
        service
            .inner
            .read_store
            .candidates(&page(1), IndexScope::Exclusive)
            .is_some()
    );
    // The service's GC invalidates even if the removed keys are off-page.
    service.collect_retained_runs().await.unwrap();
    assert!(
        service
            .inner
            .read_store
            .candidates(&page(1), IndexScope::Exclusive)
            .is_none()
    );
    drop(active);
    gc_run_directories(&root, 0, 0, true, 100).unwrap();
    assert!(ids(&service, page(10)).await.is_empty());
}

#[tokio::test]
async fn exclusive_falls_back_for_filters_maintenance_and_untracked_writers() {
    let root = temp_run_dir("page-fallbacks");
    let _guard = TempGuard(root.clone());
    write_run(&root, "a", "2026-01-01T00:00:00Z", "demo", Some("success"));
    let service = service_mode(&root, RunStoreMode::Exclusive);
    let store = &service.inner.read_store;
    ids(&service, page(1)).await;
    for query in [
        RunPage {
            state: Some(RunStatus::Succeeded),
            ..page(1)
        },
        RunPage {
            generator_id: Some("demo".into()),
            ..page(1)
        },
        RunPage {
            since: Some(chrono::DateTime::parse_from_rfc3339("2020-01-01T00:00:00Z").unwrap()),
            ..page(1)
        },
    ] {
        let before = store.enumerated.load(Ordering::Relaxed);
        assert_eq!(ids(&service, query).await, ["a"]);
        assert!(store.enumerated.load(Ordering::Relaxed) > before);
        assert!(store.candidates(&page(1), IndexScope::Exclusive).is_some());
    }
    let before = store.enumerated.load(Ordering::Relaxed);
    assert_eq!(ids(&service, page(1)).await, ["a"]);
    assert_eq!(store.enumerated.load(Ordering::Relaxed), before);
    let lease = try_lock_store_maintenance(&root).unwrap().unwrap();
    let before = store.enumerated.load(Ordering::Relaxed);
    assert_eq!(ids(&service, page(1)).await, ["a"]);
    assert!(store.enumerated.load(Ordering::Relaxed) > before);
    assert!(store.candidates(&page(1), IndexScope::Exclusive).is_none());
    drop(lease);
    ids(&service, page(1)).await;
    assert!(store.candidates(&page(1), IndexScope::Exclusive).is_some());
    // The real direct-run entry disables membership before even loading a
    // contract, including when admission fails or the caller is cancelled.
    assert!(
        service
            .run_generator_path(DirectRun {
                generator_path: root.join("absent"),
                output_dir: root.join("direct"),
                inputs: Default::default(),
                answers: Default::default(),
                confirmations: Default::default(),
                json_events: false,
                interactive: false,
                llm_seed_override: None,
                cancellation: tokio_util::sync::CancellationToken::new(),
            })
            .await
            .is_err()
    );
    write_run(&root, "b", "2026-01-02T00:00:00Z", "demo", Some("success"));
    assert_eq!(ids(&service, page(10)).await, ["a", "b"]);
    assert!(store.candidates(&page(1), IndexScope::Exclusive).is_none());
}

#[tokio::test]
async fn membership_barriers_reject_racing_rebuilds_and_cancelled_admissions() {
    let root = temp_run_dir("page-membership-races");
    let _guard = TempGuard(root.clone());
    write_run(&root, "a", "2026-01-01T00:00:00Z", "demo", Some("success"));
    let service = service_mode(&root, RunStoreMode::Exclusive);
    let store = &service.inner.read_store;
    ids(&service, page(1)).await;
    let old_revision = store.index_revision();
    let old_facts = store.known_facts(None);
    let mut writer = store.membership_write();
    write_run(&root, "b", "2026-01-02T00:00:00Z", "demo", Some("success"));
    assert!(store.candidates(&page(1), IndexScope::Exclusive).is_none());
    assert_eq!(ids(&service, page(10)).await, ["a", "b"]);
    assert!(store.candidates(&page(1), IndexScope::Exclusive).is_none());
    writer.admitted(&root.join("b"));
    drop(writer);
    // A census started before admission cannot replace the inserted identity.
    store.rebuild_index(old_facts, old_revision, Some(IndexScope::Exclusive));
    let before = store.enumerated.load(Ordering::Relaxed);
    assert_eq!(ids(&service, page(10)).await, ["a", "b"]);
    assert_eq!(store.enumerated.load(Ordering::Relaxed), before);
    let writer = store.membership_write();
    write_run(&root, "c", "2026-01-03T00:00:00Z", "demo", Some("success"));
    drop(writer); // Cancelled after durable preparation: invalidate, then rebuild.
    assert!(store.candidates(&page(1), IndexScope::Exclusive).is_none());
    assert_eq!(ids(&service, page(10)).await, ["a", "b", "c"]);
}

#[tokio::test]
async fn index_budget_exhaustion_uses_the_capped_census_without_losing_rows() {
    let root = temp_run_dir("page-index-budget");
    let _guard = TempGuard(root.clone());
    for index in 0..6 {
        write_run(
            &root,
            &format!("r{index}"),
            "2026-01-01T00:00:00Z",
            "demo",
            Some("success"),
        );
    }
    // True base-index exhaustion stays fail-closed: the global order itself
    // cannot fit, so every page re-censuses and a tight scan cap errors.
    let service = LocalService::with_generator_roots_policy_and_store_mode(
        vec![],
        root.clone(),
        None,
        policy::DEFAULT_MAX_ACTIVE_RUNS,
        policy::DEFAULT_MAX_TRACKED_RUNS,
        RunStoreMode::Exclusive,
        ServiceDeploymentPolicy {
            read_cache_max_bytes: 4096,
            ..Default::default()
        },
    )
    .unwrap();
    let store = &service.inner.read_store;
    for _ in 0..2 {
        let before = store.enumerated.load(Ordering::Relaxed);
        assert_eq!(ids(&service, page(10)).await.len(), 6);
        assert_eq!(store.enumerated.load(Ordering::Relaxed) - before, 6);
        assert!(store.retained_bytes() <= 4096);
    }
    // Cache/index exhaustion does not turn the scan cap into a partial result.
    assert!(crate::summaries::indexed_items_page(&root, 2, store, &page(1)).is_err());
}

#[tokio::test]
async fn shared_secondary_budget_overflow_keeps_global_order_warm() {
    let root = temp_run_dir("page-index-secondary-budget");
    let _guard = TempGuard(root.clone());
    for index in 0..6 {
        let generator = if matches!(index, 2 | 4) {
            "demo"
        } else {
            "other"
        };
        write_run(
            &root,
            &format!("r{index}"),
            &format!("2026-01-{:02}T00:00:00Z", index + 1),
            generator,
            Some("success"),
        );
    }
    // The shared budget fits the global index alone but not both orders: the
    // secondary generator order is dropped while the complete global
    // facts/order stay warm.
    let service = LocalService::with_generator_roots_policy_and_store_mode(
        vec![],
        root.clone(),
        None,
        policy::DEFAULT_MAX_ACTIVE_RUNS,
        policy::DEFAULT_MAX_TRACKED_RUNS,
        RunStoreMode::SharedFilesystem,
        ServiceDeploymentPolicy {
            read_cache_max_bytes: 16 * 1024,
            ..Default::default()
        },
    )
    .unwrap();
    let store = &service.inner.read_store;
    let before = store.enumerated.load(Ordering::Relaxed);
    assert_eq!(ids(&service, page(10)).await.len(), 6);
    assert_eq!(store.enumerated.load(Ordering::Relaxed) - before, 6);
    assert!(store.retained_bytes() <= 16 * 1024);
    assert!(
        !store.has_generator_order(),
        "combined overflow must drop only the secondary order"
    );
    // After one census, unfiltered/state/since pages reuse the global order
    // without further enumeration, and generator-filtered results stay
    // correct by scanning the warm global order.
    let since = chrono::DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z").unwrap();
    let queries = [
        page(10),
        RunPage {
            state: Some(RunStatus::Succeeded),
            ..page(10)
        },
        RunPage {
            since: Some(since),
            ..page(10)
        },
        RunPage {
            generator_id: Some("demo".into()),
            ..page(10)
        },
        RunPage {
            generator_id: Some("absent".into()),
            ..page(10)
        },
    ];
    for query in queries {
        let generator_filtered = query.generator_id.is_some();
        let demo_filtered = query.generator_id.as_deref() == Some("demo");
        let before_keys = store.filtered_keys_scanned.load(Ordering::Relaxed);
        let want = match query.generator_id.as_deref() {
            Some("demo") => 2,
            Some("absent") => 0,
            _ => 6,
        };
        let before = store.enumerated.load(Ordering::Relaxed);
        let absent_filtered = query.generator_id.as_deref() == Some("absent");
        let items = service.list_run_page(query).await.unwrap().items;
        assert_eq!(items.len(), want);
        if demo_filtered {
            assert!(
                items.iter().all(|item| item.generator_id == "demo"),
                "fallback scan must return the correct generator rows"
            );
        }
        // Warm queries never re-enumerate — except a first-page generator
        // filter with no matches, which routes to the census once so a
        // same-ID replacement hiding behind stale facts is stamp-checked
        // before the page concludes empty.
        let want_enumerated = if absent_filtered { 6 } else { 0 };
        assert_eq!(
            store.enumerated.load(Ordering::Relaxed) - before,
            want_enumerated,
            "warm global order must not re-enumerate the directory"
        );
        if generator_filtered {
            assert_eq!(
                store.filtered_keys_scanned.load(Ordering::Relaxed) - before_keys,
                6,
                "without a secondary order, generator filters scan the global keys"
            );
        }
        assert!(store.retained_bytes() <= 16 * 1024);
    }
    // A tighter scan cap remains fail-closed: the retained scope pins its
    // own cap, so a smaller cap must re-enumerate and error rather than
    // return a partial page.
    assert!(crate::summaries::shared_items_page(&root, 2, store, &page(10)).is_err());
    assert!(
        !store.has_generator_order(),
        "a changed scan cap must not bypass the global-order fallback"
    );

    // The first two global keys do not match; fallback must advance past that
    // batch, keep global ordering, and return a cursor for the last match.
    let generator_page = |cursor| RunPage {
        generator_id: Some("demo".into()),
        cursor,
        ..page(1)
    };
    let before_scanned = store.filtered_keys_scanned.load(Ordering::Relaxed);
    let before_reads = store.list_reads.load(Ordering::Relaxed);
    let before_enumerated = store.enumerated.load(Ordering::Relaxed);
    let first = service.list_run_page(generator_page(None)).await.unwrap();
    assert_eq!(
        first
            .items
            .iter()
            .map(|item| item.run_id.as_str())
            .collect::<Vec<_>>(),
        ["r2"]
    );
    let cursor = first
        .next_cursor
        .expect("the matching lookahead needs a cursor");
    assert_eq!(cursor, format!("{}|r2", first.items[0].started_at));
    let scanned = store.filtered_keys_scanned.load(Ordering::Relaxed) - before_scanned;
    assert!(
        (5..=6).contains(&scanned),
        "fallback should scan the nonmatching batch once and continue to its lookahead, got {scanned}"
    );
    assert_eq!(store.list_reads.load(Ordering::Relaxed) - before_reads, 2);
    assert_eq!(store.enumerated.load(Ordering::Relaxed), before_enumerated);
    let (started_at, run_id) = cursor.split_once('|').unwrap();

    let before_scanned = store.filtered_keys_scanned.load(Ordering::Relaxed);
    let before_enumerated = store.enumerated.load(Ordering::Relaxed);
    let second = service
        .list_run_page(generator_page(Some((started_at.into(), run_id.into()))))
        .await
        .unwrap();
    assert_eq!(
        second
            .items
            .iter()
            .map(|item| item.run_id.as_str())
            .collect::<Vec<_>>(),
        ["r4"]
    );
    assert!(second.next_cursor.is_none());
    assert_eq!(
        store.filtered_keys_scanned.load(Ordering::Relaxed) - before_scanned,
        3,
        "continuation resumes after the prior match without replaying earlier keys"
    );
    assert_eq!(store.enumerated.load(Ordering::Relaxed), before_enumerated);

    // A matching limit+1 lookahead must be read freshly, not served from cache.
    corrupt(&root, "r4");
    assert!(
        service.list_run_page(generator_page(None)).await.is_err(),
        "corrupt matching lookahead must fail rather than return a partial page"
    );
}

#[tokio::test]
async fn api_start_and_fork_insert_durable_identities_without_a_rebuild() {
    let root = temp_run_dir("page-api-insertion");
    let _guard = TempGuard(root.clone());
    let generators =
        camino::Utf8PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/generators");
    let runs = root.join("runs");
    let service = test_service(vec![generators], runs.clone());
    assert!(ids(&service, page(10)).await.is_empty()); // Warm the empty index.
    let store = &service.inner.read_store;
    let before = store.enumerated.load(Ordering::Relaxed);
    let source = service
        .start_run(api::StartRun {
            generator_id: "ask-user".into(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(ids(&service, page(10)).await, std::slice::from_ref(&source));
    assert_eq!(store.enumerated.load(Ordering::Relaxed), before);
    wait_for_snapshot(&service, &source, RunStatus::Waiting).await;
    wait_for_run_execution_lease(&runs.join(&source)).await;
    let at_seq = service.snapshot(source.clone()).await.unwrap().seq;
    let child = service
        .fork_run(
            &source,
            api::ForkRun {
                at_seq,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let listed = ids(&service, page(10)).await;
    assert!(listed.contains(&source) && listed.contains(&child));
    assert_eq!(listed.len(), 2);
    assert_eq!(store.enumerated.load(Ordering::Relaxed), before);
    service.shutdown_token().cancel();
}

/// Bounded single-reader shared paging measurement; fixture setup is not timed.
#[tokio::test]
#[ignore = "creates 10,000 run directories for a targeted performance measurement"]
async fn shared_limit_one_measurement() {
    const RUNS: u64 = 10_000;
    const PAGES: usize = 21;
    let root = temp_run_dir("run-page-measurement");
    let _guard = TempGuard(root.clone());
    for i in 0..RUNS {
        let tail = i + 1 == RUNS;
        write_run(
            &root,
            &format!("run-{i:05}"),
            "2026-01-01T00:00:00Z",
            if tail { "rare" } else { "demo" },
            Some(if tail { "failed" } else { "success" }),
        );
    }
    let reader = service(&root);
    let store = &reader.inner.read_store;
    let cold = std::time::Instant::now();
    assert_eq!(ids(&reader, page(1)).await, ["run-00000"]);
    let cold = cold.elapsed().as_micros();
    let initial = store.enumerated.load(Ordering::Relaxed);
    assert_eq!(initial, RUNS);
    let mut warm = Vec::new();
    for _ in 0..PAGES {
        let start = std::time::Instant::now();
        assert_eq!(ids(&reader, page(1)).await, ["run-00000"]);
        warm.push(start.elapsed().as_micros());
    }
    warm.sort_unstable();
    println!(
        "shared unfiltered limit=1: cold {cold} us ({initial} entries); warm p50 {} us, p95 {} us ({} entries over {PAGES} pages)",
        warm[PAGES / 2],
        warm[(PAGES * 95).div_ceil(100) - 1],
        store.enumerated.load(Ordering::Relaxed) - initial,
    );
    type MeasurementQuery = (&'static str, fn() -> RunPage);
    type SparseMeasurementQuery = (&'static str, fn() -> RunPage, u64);
    let queries: [MeasurementQuery; 3] = [
        ("state", || RunPage {
            state: Some(RunStatus::Succeeded),
            ..page(1)
        }),
        ("generator_id", || RunPage {
            generator_id: Some("demo".into()),
            ..page(1)
        }),
        ("since", || RunPage {
            since: Some(chrono::DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z").unwrap()),
            ..page(1)
        }),
    ];
    for (name, query) in queries {
        let before = store.enumerated.load(Ordering::Relaxed);
        let mut warm = Vec::new();
        for _ in 0..PAGES {
            let start = std::time::Instant::now();
            assert_eq!(ids(&reader, query()).await, ["run-00000"]);
            warm.push(start.elapsed().as_micros());
        }
        warm.sort_unstable();
        let enumerated = store.enumerated.load(Ordering::Relaxed) - before;
        assert_eq!(enumerated, 0);
        println!(
            "shared filtered {name} limit=1: warm p50 {} us, p95 {} us ({enumerated} entries over {PAGES} pages)",
            warm[PAGES / 2],
            warm[(PAGES * 95).div_ceil(100) - 1],
        );
    }
    let sparse_queries: [SparseMeasurementQuery; 2] = [
        (
            "state=failed",
            || RunPage {
                state: Some(RunStatus::Failed),
                ..page(1)
            },
            RUNS,
        ),
        (
            "generator_id=rare",
            || RunPage {
                generator_id: Some("rare".into()),
                ..page(1)
            },
            1,
        ),
    ];
    for (name, query, keys_per_page) in sparse_queries {
        let before_scanned = store.filtered_keys_scanned.load(Ordering::Relaxed);
        let before_reads = store.list_reads.load(Ordering::Relaxed);
        let before_enumerated = store.enumerated.load(Ordering::Relaxed);
        let mut warm = Vec::new();
        for _ in 0..PAGES {
            let start = std::time::Instant::now();
            assert_eq!(ids(&reader, query()).await, ["run-09999"]);
            warm.push(start.elapsed().as_micros());
        }
        warm.sort_unstable();
        let scanned = store.filtered_keys_scanned.load(Ordering::Relaxed) - before_scanned;
        let reads = store.list_reads.load(Ordering::Relaxed) - before_reads;
        assert_eq!(scanned, keys_per_page * PAGES as u64);
        assert_eq!(reads, keys_per_page * PAGES as u64);
        assert_eq!(
            store.enumerated.load(Ordering::Relaxed) - before_enumerated,
            0
        );
        println!(
            "shared sparse filtered {name} limit=1: warm p50 {} us, p95 {} us ({scanned} ordered keys scanned; {reads} fresh list reads over {PAGES} pages)",
            warm[PAGES / 2],
            warm[(PAGES * 95).div_ceil(100) - 1],
        );
    }
}

#[tokio::test]
async fn shared_filtered_pages_reuse_generation_checked_membership() {
    let root = temp_run_dir("run-page-shared-filtered-cache");
    let _guard = TempGuard(root.clone());
    for index in 0..8 {
        let generator = if index % 2 == 0 { "demo" } else { "other" };
        let status = [
            "success", "failed", "success", "success", "failed", "success", "success", "failed",
        ][index];
        write_run(
            &root,
            &format!("run-{index:03}"),
            &format!(
                "2026-01-{:02}T00:00:00Z",
                if index == 5 { 8 } else { index + 1 }
            ),
            generator,
            Some(status),
        );
    }
    let reader = service(&root);
    assert_eq!(ids(&reader, page(1)).await, ["run-000"]);
    let store = &reader.inner.read_store;
    let enumerated = store.enumerated.load(Ordering::Relaxed);
    assert_eq!(enumerated, 8);

    let invalidation = reader
        .invalidate_run(
            "run-002",
            api::InvalidateRun {
                reason: "review".into(),
                actor_label: "test".into(),
            },
        )
        .await
        .unwrap();
    let descending = |cursor| RunPage {
        generator_id: Some("other".into()),
        descending: true,
        cursor,
        ..page(1)
    };
    let queries = [
        (
            RunPage {
                state: Some(RunStatus::Succeeded),
                ..page(1)
            },
            "run-000",
            3,
        ),
        (
            RunPage {
                generator_id: Some("other".into()),
                ..page(1)
            },
            "run-001",
            2,
        ),
        (descending(None), "run-007", 2),
        (
            descending(Some(("2026-01-08T00:00:00Z".into(), "run-007".into()))),
            "run-005",
            2,
        ),
        (
            RunPage {
                since: Some(chrono::DateTime::parse_from_rfc3339("2026-01-05T00:00:00Z").unwrap()),
                ..page(1)
            },
            "run-004",
            2,
        ),
        (
            RunPage {
                state: Some(RunStatus::Succeeded),
                cursor: Some(("2026-01-01T00:00:00Z".into(), "run-000".into())),
                ..page(1)
            },
            "run-002",
            3,
        ),
    ];
    for (query, expected, examined) in queries {
        let reads = store.list_reads.load(Ordering::Relaxed);
        let scanned = store.filtered_keys_scanned.load(Ordering::Relaxed);
        let generator_filtered = query.generator_id.is_some();
        let response = reader.list_run_page(query).await.unwrap();
        let [item] = response.items.as_slice() else {
            panic!("expected one run");
        };
        assert_eq!(item.run_id, expected);
        assert_eq!(
            item.invalidation.as_ref(),
            (expected == "run-002").then_some(&invalidation)
        );
        assert_eq!(
            response.next_cursor,
            Some(format!("{}|{expected}", item.started_at))
        );
        assert_eq!(store.list_reads.load(Ordering::Relaxed) - reads, examined);
        if generator_filtered {
            assert_eq!(
                store.filtered_keys_scanned.load(Ordering::Relaxed) - scanned,
                examined
            );
        }
        assert_eq!(store.enumerated.load(Ordering::Relaxed), enumerated);
    }

    // The generator-filtered lookahead is freshly validated, not a cached answer.
    corrupt(&root, "run-002");
    assert!(
        reader
            .list_run_page(RunPage {
                generator_id: Some("demo".into()),
                ..page(1)
            })
            .await
            .is_err()
    );
}

#[tokio::test]
async fn shared_page_waits_for_membership_writer_before_censusing() {
    let root = temp_run_dir("run-page-reader-waits-for-writer");
    let _guard = TempGuard(root.clone());
    write_run(&root, "a", "2026-01-01T00:00:00Z", "demo", Some("success"));
    let service = service(&root);
    assert_eq!(ids(&service, page(10)).await, ["a"]);

    let child = root.join("b");
    let lease = crate::run_dirs::change_run_membership(&child)
        .unwrap()
        .expect("shared root has membership coordination");
    std::fs::create_dir(&child).unwrap();
    // Simulate the interval between durable directory creation and journal
    // publication. A page must wait for the writer rather than census this
    // incomplete candidate without the lease.
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let release = std::thread::spawn(move || {
        let _ = release_rx.recv_timeout(std::time::Duration::from_secs(5));
        drop(lease);
    });
    let mut listing = Box::pin(service.list_run_page(page(10)));
    let pending = tokio::time::timeout(std::time::Duration::from_millis(50), &mut listing)
        .await
        .is_err();
    write_run(&root, "b", "2026-01-02T00:00:00Z", "demo", Some("success"));
    let _ = release_tx.send(());
    let result = tokio::time::timeout(std::time::Duration::from_secs(5), &mut listing).await;
    release
        .join()
        .expect("membership writer releaser should exit");

    assert!(
        pending,
        "shared page must wait for an active membership writer"
    );
    let response = result
        .expect("page should complete after the writer releases the lease")
        .expect("stable shared census should succeed");
    assert_eq!(
        response
            .items
            .iter()
            .map(|item| item.run_id.as_str())
            .collect::<Vec<_>>(),
        ["a", "b"]
    );
}

#[tokio::test]
async fn shared_writer_waits_off_executor_thread() {
    // A cold 10k census can hold the shared lease for seconds. A writer that
    // waited with `File::lock()` on a Tokio worker would stall timers on a
    // current-thread runtime; the fixed paths wait on a blocking thread.
    let root = temp_run_dir("run-page-writer-off-thread");
    let _guard = TempGuard(root.clone());
    write_run(&root, "a", "2026-01-02T00:00:00Z", "demo", Some("success"));
    let service = service(&root);
    // The shared service initializer must have created the stable lock inode.
    assert!(
        crate::run_dirs::try_read_membership(&root).is_some(),
        "shared membership should be initialized"
    );
    let (reader_lease, _) =
        crate::run_dirs::try_read_membership(&root).expect("membership should be readable");
    // Release from another OS thread as a deadlock guard: if a regression
    // blocks the current-thread executor, the lock eventually clears and the
    // test reports the stalled timer instead of hanging indefinitely.
    let release = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(250));
        drop(reader_lease);
    });
    let probe = root.join("writer-probe");
    let writer_service = service.clone();
    let mut writer = Box::pin(writer_service.blocking_work(move || {
        let Some(_lease) = crate::run_dirs::change_run_membership(&probe)? else {
            return Ok(false);
        };
        Ok(true)
    }));
    let timer_start = std::time::Instant::now();
    let pending = tokio::time::timeout(std::time::Duration::from_millis(50), &mut writer)
        .await
        .is_err();
    let timer = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        tokio::time::sleep(std::time::Duration::from_millis(50)),
    )
    .await;
    let timer_elapsed = timer_start.elapsed();
    let completed = tokio::time::timeout(std::time::Duration::from_secs(5), &mut writer)
        .await
        .expect("writer should complete after the reader is released")
        .expect("blocking writer should not fail");
    release.join().expect("reader lease releaser should exit");
    assert!(
        pending,
        "shared writer should wait while the reader lease is held"
    );
    assert!(
        timer.is_ok(),
        "current-thread timer must progress while writer waits"
    );
    assert!(
        timer_elapsed < std::time::Duration::from_millis(200),
        "timer stalled while writer waited: {timer_elapsed:?}"
    );
    assert!(
        completed,
        "shared writer should bump the generation while coordinated"
    );
}

#[tokio::test]
async fn exclusive_helpers_avoid_creating_shared_coordination() {
    let root = temp_run_dir("run-page-exclusive-no-coordination");
    let _guard = TempGuard(root.clone());
    let _service = service_mode(&root, RunStoreMode::Exclusive);
    // Exclusive-only roots start without the stable lock inode.
    assert!(
        !root.join(".membership.lock").exists(),
        "exclusive root should not create a membership lock"
    );
    // Membership helpers must not create shared coordination when none exists.
    let bumped = crate::run_dirs::change_run_membership(&root.join("a")).unwrap();
    assert!(
        bumped.is_none(),
        "exclusive change without a lock should not bump"
    );
    assert!(!root.join(".membership.lock").exists());
    assert!(!root.join(".membership.generation").exists());
    crate::run_dirs::prepare_api_run_directory(&root.join("b")).unwrap();
    assert!(root.join("b").is_dir());
    assert!(
        !root.join(".membership.lock").exists(),
        "prepare must not create a membership lock in an exclusive root"
    );
    crate::run_dirs::remove_run_directory(&root.join("b")).unwrap();
    assert!(!root.join(".membership.lock").exists());
    // Malformed present coordination must still fail closed.
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink("target", root.join(".membership.lock")).unwrap();
        assert!(
            crate::run_dirs::change_run_membership(&root.join("c")).is_err(),
            "symlinked lock must fail closed"
        );
        std::fs::remove_file(root.join(".membership.lock")).unwrap();
        std::fs::create_dir(root.join(".membership.lock")).unwrap();
        assert!(
            crate::run_dirs::change_run_membership(&root.join("c")).is_err(),
            "directory lock must fail closed"
        );
        std::fs::remove_dir(root.join(".membership.lock")).unwrap();
    }
    // A page with no stable lock can only use a capped census, without caching.
    let shared_root = temp_run_dir("run-page-shared-unavailable");
    let _shared_guard = TempGuard(shared_root.clone());
    write_run(
        &shared_root,
        "a",
        "2026-01-02T00:00:00Z",
        "demo",
        Some("success"),
    );
    assert!(
        crate::run_dirs::try_read_membership(&shared_root).is_none(),
        "uninitialized root should have no membership proof"
    );
    let store = crate::read_store::ReadStore::new(100, 10 * 1024 * 1024);
    let response =
        crate::summaries::shared_items_page(&shared_root, 100, &store, &page(10)).unwrap();
    assert_eq!(
        response
            .items
            .iter()
            .map(|item| &item.run_id)
            .collect::<Vec<_>>(),
        ["a"]
    );
    // A shared service must not start if it cannot establish the stable lock.
    std::fs::create_dir(shared_root.join(".membership.lock")).unwrap();
    assert!(
        LocalService::with_generator_roots_policy_and_store_mode(
            vec![],
            shared_root.clone(),
            None,
            policy::DEFAULT_MAX_ACTIVE_RUNS,
            policy::DEFAULT_MAX_TRACKED_RUNS,
            RunStoreMode::SharedFilesystem,
            ServiceDeploymentPolicy::default(),
        )
        .is_err()
    );
}
