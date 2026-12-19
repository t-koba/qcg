use super::*;

#[cfg(target_os = "linux")]
use super::cancel::open_control_dir_pinned;
use super::cancel::publish_cancel_control;
use super::coordination::*;
use super::settlement::UNRESOLVED_EFFECT_DETAIL;
use super::settlement::map_settle_denial_error;
use crate::summaries::read_events_from_meta;
use tokio_util::sync::CancellationToken;

/// Test-only fault injection for `remove_run_directory`: an armed run
/// directory fails its directory removal while the directory (and its
/// journal) stays in place, like a real removal failure. Root ignores
/// permission bits, so no chmod can fail a removal in this test suite;
/// this seam models that failure structurally instead. Keyed by run
/// directory so parallel tests cannot interfere; the guard disarms an
/// unconsumed injection when its test ends.
static INJECTED_REMOVAL_FAILURES: std::sync::Mutex<std::collections::BTreeSet<String>> =
    std::sync::Mutex::new(std::collections::BTreeSet::new());

struct InjectedRemovalFailureGuard {
    run_dir: String,
}

impl Drop for InjectedRemovalFailureGuard {
    fn drop(&mut self) {
        INJECTED_REMOVAL_FAILURES
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&self.run_dir);
    }
}

#[must_use = "keep the guard alive until the injected removal runs"]
fn inject_remove_dir_failure_for_test(run_dir: &Utf8Path) -> impl Drop {
    INJECTED_REMOVAL_FAILURES
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(run_dir.as_str().to_owned());
    InjectedRemovalFailureGuard {
        run_dir: run_dir.as_str().to_owned(),
    }
}

pub(super) fn take_remove_dir_failure_for_test(run_dir: &Utf8Path) -> bool {
    INJECTED_REMOVAL_FAILURES
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .remove(run_dir.as_str())
}

static CLEANUP_REMOVE_FAILURES: std::sync::Mutex<
    std::collections::BTreeMap<(String, bool), std::io::ErrorKind>,
> = std::sync::Mutex::new(std::collections::BTreeMap::new());

/// Deterministic per-run fault injection for the wipe-site empty-directory
/// removal: the next `try_remove_empty_dir` for `(run_dir, is_meta)` fails
/// with `kind` instead of touching the filesystem. Scoped by run path like
/// the cancel-observation faults, so concurrent tests cannot consume another
/// test's failure; no permission or chmod tricks are used.
pub(crate) fn inject_cleanup_remove_failure(
    run_dir: &Utf8Path,
    is_meta: bool,
    kind: std::io::ErrorKind,
) {
    CLEANUP_REMOVE_FAILURES
        .lock()
        .unwrap()
        .insert((run_dir.as_str().to_owned(), is_meta), kind);
}

pub(super) fn take_cleanup_remove_failure(
    run_dir: &Utf8Path,
    is_meta: bool,
) -> Option<std::io::ErrorKind> {
    CLEANUP_REMOVE_FAILURES
        .lock()
        .unwrap()
        .remove(&(run_dir.as_str().to_owned(), is_meta))
}

/// Removes the temp root on drop so a failed assertion cannot leak test
/// directories (E04). A removal failure warns instead of being silently
/// ignored (E01).
struct TempGuard(Utf8PathBuf);
impl Drop for TempGuard {
    fn drop(&mut self) {
        if let Err(error) = std::fs::remove_dir_all(self.0.as_std_path()) {
            tracing::warn!(path = %self.0, %error, "test temp cleanup failed");
        }
    }
}

fn temp_root(name: &str) -> Utf8PathBuf {
    let root = Utf8PathBuf::from_path_buf(
        std::env::temp_dir().join(format!("run-dirs-{name}-{}", uuid::Uuid::now_v7())),
    )
    .expect("temporary path must be UTF-8");
    std::fs::create_dir_all(root.as_std_path()).expect("temp root should be created");
    root
}

#[test]
fn handoff_shards_are_bounded_independent_and_explicitly_released() {
    let root = temp_root("handoff-shards");
    let _temp = TempGuard(root.clone());
    let run_dir = root.join("victim");
    let handoff = try_lock_run_handoff(&run_dir).unwrap().unwrap();
    let inherited = handoff.0.try_clone().unwrap();
    assert!(try_lock_run_handoff(&run_dir).unwrap().is_none());
    let _admission = try_lock_run_admission(&run_dir).unwrap().unwrap();
    assert!(
        !run_dir.exists(),
        "coordination must not create run metadata"
    );
    drop(handoff);
    let next = try_lock_run_handoff(&run_dir).unwrap().unwrap();
    drop(inherited);
    assert!(try_lock_run_handoff(&run_dir).unwrap().is_none());
    drop(next);
    for id in 0..1000 {
        drop(try_lock_run_handoff(&root.join(format!("run-{id}"))).unwrap());
    }
    assert!(
        std::fs::read_dir(root.join(".handoff-shards"))
            .unwrap()
            .count()
            <= RUN_COORDINATION_SHARD_COUNT
    );
    assert_eq!(std::fs::read_dir(&root).unwrap().count(), 2);
}

#[tokio::test]
async fn handoff_wait_is_shutdown_cancellable() {
    let root = temp_root("handoff-shutdown");
    let _temp = TempGuard(root.clone());
    let run_dir = root.join("victim");
    let _held = try_lock_run_handoff(&run_dir).unwrap().unwrap();
    let shutdown = CancellationToken::new();
    let wait = lock_run_handoff(&run_dir, &shutdown);
    tokio::pin!(wait);
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(25), &mut wait)
            .await
            .is_err()
    );
    shutdown.cancel();
    assert!(
        tokio::time::timeout(std::time::Duration::from_secs(1), wait)
            .await
            .unwrap()
            .unwrap()
            .is_none()
    );
}

#[cfg(unix)]
#[test]
fn execution_lease_release_does_not_wait_for_inherited_descriptors() {
    let root = temp_root("execution-lease-inheritance");
    let lease = try_lock_run_execution(&root).unwrap().unwrap();
    // dup shares the open file description just as fork does before exec
    // closes CLOEXEC descriptors in a concurrently spawning command.
    let inherited = lease.0.try_clone().unwrap();
    assert!(try_lock_run_execution(&root).unwrap().is_none());
    drop(lease);
    let next = try_lock_run_execution(&root).unwrap();
    assert!(
        next.is_some(),
        "a finished execution owner must release its lease even while a fork/exec retains a descriptor"
    );
    drop(inherited);
    assert!(
        try_lock_run_execution(&root).unwrap().is_none(),
        "closing an inherited descriptor must not release the next owner's lease"
    );
    drop(next);
    assert!(try_lock_run_execution(&root).unwrap().is_some());
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn execution_lease_waiter_retries_transient_contention() {
    let root = temp_root("execution-lease-contention");
    let held = try_lock_run_execution(&root).unwrap().unwrap();
    let waiter_root = root.clone();
    let shutdown = CancellationToken::new();
    let waiter_shutdown = shutdown.clone();
    let mut waiter = tokio::spawn(async move {
        lock_run_execution(&waiter_root, &waiter_shutdown)
            .await
            .unwrap()
    });
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(30), &mut waiter)
            .await
            .is_err(),
        "the waiter must not claim a lease while another owner holds it"
    );
    drop(held);
    let acquired = tokio::time::timeout(std::time::Duration::from_secs(1), waiter)
        .await
        .expect("the waiter should acquire after the prior owner releases")
        .expect("the waiter task should complete");
    assert!(acquired.is_some());
    drop(acquired);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn acquired_execution_lease_remains_held_after_shutdown() {
    let root = temp_root("execution-lease-acquired-shutdown");
    let shutdown = CancellationToken::new();
    let lease = lock_run_execution(&root, &shutdown)
        .await
        .unwrap()
        .expect("a live service should acquire a free lease");
    shutdown.cancel();
    assert!(
        try_lock_run_execution(&root).unwrap().is_none(),
        "shutdown cannot release a lease after ownership has transferred to its caller"
    );
    drop(lease);
    drop(try_lock_run_execution(&root).unwrap().unwrap());
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn execution_lease_waiter_stops_on_shutdown() {
    let root = temp_root("execution-lease-shutdown");
    let held = try_lock_run_execution(&root).unwrap().unwrap();
    let shutdown = CancellationToken::new();
    let waiter_root = root.clone();
    let waiter_shutdown = shutdown.clone();
    let mut waiter = tokio::spawn(async move {
        lock_run_execution(&waiter_root, &waiter_shutdown)
            .await
            .unwrap()
    });
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(30), &mut waiter)
            .await
            .is_err(),
        "the waiter must remain blocked while another owner holds the lease"
    );
    shutdown.cancel();
    let stopped = tokio::time::timeout(std::time::Duration::from_secs(1), waiter)
        .await
        .expect("shutdown must cancel the lease wait")
        .expect("the waiter task should complete");
    assert!(stopped.is_none());
    assert!(try_lock_run_execution(&root).unwrap().is_none());
    drop(held);
    drop(try_lock_run_execution(&root).unwrap().unwrap());
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(unix)]
#[test]
fn maintenance_lease_release_does_not_wait_for_inherited_descriptors() {
    let root = temp_root("maintenance-lease-inheritance");
    let lease = try_lock_store_maintenance(&root).unwrap().unwrap();
    // dup shares the open file description just as fork does before exec
    // closes CLOEXEC descriptors in a concurrently spawning command.
    let inherited = lease.0.try_clone().unwrap();
    assert!(try_lock_store_maintenance(&root).unwrap().is_none());
    drop(lease);
    let next = try_lock_store_maintenance(&root).unwrap();
    assert!(
        next.is_some(),
        "a finished maintenance owner must release its lease while an inherited descriptor remains open"
    );
    drop(inherited);
    assert!(
        try_lock_store_maintenance(&root).unwrap().is_none(),
        "closing an inherited descriptor must not release the next owner's lease"
    );
    drop(next);
    assert!(try_lock_store_maintenance(&root).unwrap().is_some());
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(unix)]
#[test]
fn service_store_lock_release_does_not_wait_for_inherited_descriptors() {
    let root = temp_root("service-store-lock-inheritance");
    let _temp_guard = TempGuard(root.clone());
    let runs = root.join("runs");
    let owner = lock_runs_directory(&runs).unwrap();
    // dup shares the open file description just as fork does before exec
    // closes CLOEXEC descriptors in a concurrently spawning command.
    let inherited = owner.0.try_clone().unwrap();
    assert!(lock_runs_directory_shared(&runs).is_err());
    drop(owner);
    let next = lock_runs_directory_shared(&runs).unwrap();
    drop(inherited);
    assert!(lock_runs_directory(&runs).is_err());
    drop(next);
    lock_runs_directory(&runs).unwrap();
}

#[test]
fn acquired_locks_retain_concrete_lock_paths() {
    let root = temp_root("lock-paths");
    let _temp = TempGuard(root.clone());
    let runs = root.join("runs");
    let store = lock_runs_directory(&runs).unwrap();
    assert_eq!(store.1, runs.join(".service.lock"));
    drop(store);
    let run_dir = runs.join("victim");
    let admission = try_lock_run_admission(&run_dir).unwrap().unwrap();
    assert_eq!(
        admission.1,
        runs.join(ADMISSION_SHARDS).join(shard_name("victim"))
    );
    assert!(
        admission
            .1
            .file_name()
            .is_some_and(|name| name.starts_with("shard-")),
        "admission shard path should retain the shard file name"
    );
    drop(admission);
    let handoff = try_lock_run_handoff(&run_dir).unwrap().unwrap();
    assert_eq!(
        handoff.1,
        runs.join(".handoff-shards").join(shard_name("victim"))
    );
    assert!(
        handoff
            .1
            .file_name()
            .is_some_and(|name| name.starts_with("shard-")),
        "handoff shard path should retain the shard file name"
    );
    drop(handoff);
    let execution = try_lock_run_execution(&run_dir).unwrap().unwrap();
    assert_eq!(execution.1, run_meta_dir(&run_dir).join("execution.lock"));
    drop(execution);
    init_membership_generation(&runs).unwrap();
    let membership = read_membership(&runs).unwrap().unwrap().0;
    assert_eq!(membership.1, runs.join(MEMBERSHIP_LOCK));
    drop(membership);
    let maintenance = try_lock_store_maintenance(&runs).unwrap().unwrap();
    assert_eq!(maintenance.1, runs);
    assert_eq!(
        maintenance.1.join(".maintenance.lock").as_str(),
        runs.join(".maintenance.lock").as_str()
    );
    drop(maintenance);
}

#[test]
fn direct_run_warning_skips_its_store_and_alias_but_keeps_foreign_lock_warning() {
    let root = temp_root("direct-run-store-warning");
    let _temp = TempGuard(root.clone());

    let owned_project = root.join("owned");
    let owned_runs = owned_project.join(".data/runs");
    std::fs::create_dir_all(owned_runs.as_std_path()).unwrap();
    std::fs::create_dir_all(owned_project.join("nested")).unwrap();
    let _owned_lock = lock_runs_directory(&owned_runs).unwrap();
    assert!(
        !warn_if_shared_runs_dir_owned(&owned_project.join("output"), &owned_runs),
        "a standalone run must not report its service's own store as another server"
    );
    assert!(
        !warn_if_shared_runs_dir_owned(&owned_project.join("nested/../output"), &owned_runs),
        "a path alias of the service's own store must also be excluded"
    );

    let foreign_project = root.join("foreign");
    let foreign_runs = foreign_project.join(".data/runs");
    std::fs::create_dir_all(foreign_runs.as_std_path()).unwrap();
    let foreign_workspace = foreign_project.join("output");
    assert!(
        !warn_if_shared_runs_dir_owned(&foreign_workspace, &owned_runs),
        "an unlocked distinct store must not warn"
    );
    let _foreign_lock = lock_runs_directory(&foreign_runs).unwrap();
    assert!(
        warn_if_shared_runs_dir_owned(&foreign_workspace, &owned_runs),
        "a genuinely distinct locked store must retain the warning"
    );
}

#[test]
fn store_lock_modes_are_mutually_exclusive() {
    // E12c: Exclusive and SharedFilesystem participate in the same
    // lock: shared peers coexist, but any Exclusive contender is
    // refused while a shared peer holds the store and vice versa.
    let root = temp_root("store-lock");
    let _temp_guard = TempGuard(root.clone());
    let runs = root.join("runs");
    let shared_a = lock_runs_directory_shared(&runs).expect("first shared lock");
    let _shared_b = lock_runs_directory_shared(&runs).expect("shared peers coexist");
    assert!(
        lock_runs_directory(&runs).is_err(),
        "exclusive must be refused while shared peers hold the store"
    );
    drop(shared_a);
    drop(_shared_b);
    let exclusive = lock_runs_directory(&runs).expect("exclusive after release");
    assert!(
        lock_runs_directory_shared(&runs).is_err(),
        "shared must be refused while exclusive holds the store"
    );
    drop(exclusive);
    lock_runs_directory_shared(&runs).expect("shared after release");
}

#[test]
fn stable_cancel_mailbox_reuses_exact_identity_and_refuses_damage() {
    let root = temp_root("stable-cancel");
    let _guard = TempGuard(root.clone());
    let run_dir = root.join("run-1");
    std::fs::create_dir_all(run_meta_dir(&run_dir)).unwrap();
    std::fs::write(run_meta_dir(&run_dir).join("journal.jsonl"), b"").unwrap();
    let operation = uuid::Uuid::now_v7().to_string();
    let path = control_dir(&run_dir).join(format!("cancel-{operation}.json"));
    assert!(
        request_remote_cancel_with_id(
            &run_dir,
            "run-1",
            "original",
            &operation,
            engine::JournalLimits::default(),
            None,
            false
        )
        .unwrap()
    );
    let original = std::fs::read(&path).unwrap();
    assert!(
        !request_remote_cancel_with_id(
            &run_dir,
            "run-1",
            "retry",
            &operation,
            engine::JournalLimits::default(),
            None,
            true
        )
        .unwrap()
    );
    assert_eq!(std::fs::read(&path).unwrap(), original);
    let journal = std::fs::read_to_string(run_meta_dir(&run_dir).join("journal.jsonl")).unwrap();
    let events: Vec<Value> = journal
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0]["requester"], "original");
    for field in ["op", "run_id", "operation_id"] {
        let mut damaged: Value = serde_json::from_slice(&original).unwrap();
        damaged[field] = "mismatch".into();
        let bytes = serde_json::to_vec(&damaged).unwrap();
        std::fs::write(&path, &bytes).unwrap();
        assert!(
            request_remote_cancel_with_id(
                &run_dir,
                "run-1",
                "retry",
                &operation,
                engine::JournalLimits::default(),
                None,
                false
            )
            .is_err()
        );
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
    }
    std::fs::write(&path, b"{").unwrap();
    assert!(
        request_remote_cancel_with_id(
            &run_dir,
            "run-1",
            "retry",
            &operation,
            engine::JournalLimits::default(),
            None,
            false
        )
        .is_err()
    );
    assert_eq!(std::fs::read(&path).unwrap(), b"{");
    #[cfg(unix)]
    {
        std::fs::remove_file(&path).unwrap();
        let target = root.join("target");
        std::fs::write(&target, &original).unwrap();
        std::os::unix::fs::symlink(&target, &path).unwrap();
        assert!(
            request_remote_cancel_with_id(
                &run_dir,
                "run-1",
                "retry",
                &operation,
                engine::JournalLimits::default(),
                None,
                false
            )
            .is_err()
        );
        assert_eq!(std::fs::read(&target).unwrap(), original);
    }
    assert!(
        request_remote_cancel_with_id(
            &run_dir,
            "run-1",
            "retry",
            "../bad",
            engine::JournalLimits::default(),
            None,
            false
        )
        .is_err()
    );
    assert_eq!(
        std::fs::read_dir(control_dir(&run_dir)).unwrap().count(),
        1,
        "fresh staging temps must not leak on refusal or reuse"
    );
}

#[test]
fn unconfirmed_cancel_temps_are_not_scanned_or_reaped() {
    // E01: a publisher stopped before the rename leaves only a temp
    // that the scanner must ignore instead of treating as corruption.
    let root = temp_root("cancel-temp");
    let _temp_guard = TempGuard(root.clone());
    let run_dir = root.join("run");
    let dir = control_dir(&run_dir);
    std::fs::create_dir_all(dir.as_std_path()).expect("control dir should be created");
    let temporary = dir.join(".cancel-11111111-1111-7111-8111-111111111111.tmp");
    std::fs::write(temporary.as_std_path(), b"{\"op\":\"cancel\"")
        .expect("partial temp should be written");
    let pending = list_pending_cancel_controls(&run_dir).expect("scan should succeed");
    assert!(
        pending.is_empty(),
        "an unconfirmed temp must not become a pending request"
    );
    assert!(
        temporary.exists(),
        "a consumer must not delete another publisher's live temp"
    );
}

#[test]
fn misnamed_cancel_control_never_consumes_a_legit_request() {
    // E01: a `cancel-evil.json` carrying `operation_id=legit` is
    // planted damage. It must be removed without honoring or
    // consuming the legit request published under its own name.
    let root = temp_root("cancel-plant");
    let _temp_guard = TempGuard(root.clone());
    let run_dir = root.join("run-1");
    let legit = request_remote_cancel(
        &run_dir,
        "run-1",
        "tester",
        engine::JournalLimits::default(),
    )
    .expect("publish");
    let dir = control_dir(&run_dir);
    std::fs::write(
        dir.join("cancel-evil.json").as_std_path(),
        serde_json::to_vec(&serde_json::json!({
            "op": "cancel",
            "operation_id": legit,
            "run_id": "run-1",
            "requester": "attacker",
        }))
        .expect("plant should serialize"),
    )
    .expect("plant should write");
    let pending = list_pending_cancel_controls(&run_dir).expect("scan should succeed");
    assert_eq!(
        pending.len(),
        1,
        "only the correctly named control must be honored"
    );
    assert_eq!(pending[0].0, legit);
    assert!(
        !dir.join("cancel-evil.json").exists(),
        "the planted file must be reaped"
    );
    assert!(
        dir.join(format!("cancel-{legit}.json")).exists(),
        "the legit request must survive the planted file"
    );
}

#[test]
fn incomplete_wipe_preserves_the_cancel_mailbox() {
    // E01/E03 intersection: a cancel that landed before any journal
    // existed must survive the partial-directory wipe (mailbox side)
    // and drain into the fresh run (adopt side).
    let root = temp_root("wipe-mailbox");
    let _temp_guard = TempGuard(root.clone());
    let run_dir = root.join("run-1");
    let dir = control_dir(&run_dir);
    std::fs::create_dir_all(dir.as_std_path()).expect("control dir should be created");
    std::fs::write(run_dir.join("partial-output.txt"), b"junk")
        .expect("partial artifact should be written");
    std::fs::write(
        dir.join("cancel-op-1.json").as_std_path(),
        serde_json::to_vec(&serde_json::json!({
            "op": "cancel",
            "operation_id": "op-1",
            "run_id": "run-1",
            "requester": "tester",
        }))
        .expect("control should serialize"),
    )
    .expect("control should be written");
    assert!(
        !try_adopt_run_dir_with_snapshot(&run_dir, "run-1")
            .expect("adopt check should succeed")
            .adopted,
        "a journal-less directory must not adopt"
    );
    assert!(
        !run_dir.join("partial-output.txt").exists(),
        "partial artifacts must be wiped"
    );
    assert!(
        dir.join("cancel-op-1.json").exists(),
        "the cancel mailbox must survive the wipe"
    );
    let pending = list_pending_cancel_controls(&run_dir).expect("mailbox should still scan");
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].0, "op-1");
}

#[test]
fn remove_run_directory_reclaims_only_the_deleted_runs_metrics_markers() {
    // Retention/explicit deletion must not strand OTLP pending markers
    // for a deleted run when an exporter stops with a backlog and is
    // never re-enabled: the deleted run's pending+staged slots go away
    // under the membership lease while other runs' markers are
    // untouched. No exporter is active here (no metrics lock is held).
    use engine::metrics_index::{DIRECTORY, Marker};

    let root = temp_root("metrics-reclaim");
    let _temp_guard = TempGuard(root.clone());
    init_membership_generation(&root).expect("membership should initialize");
    for id in ["run-a", "run-b"] {
        std::fs::create_dir_all(root.join(id).join("meta").as_std_path())
            .expect("run dir should be created");
    }
    let index = root.join(DIRECTORY);
    std::fs::create_dir_all(index.as_std_path()).expect("index dir should be created");
    std::fs::write(index.join("run-a.pending").as_std_path(), "1 3\n")
        .expect("pending marker should be written");
    std::fs::write(index.join("run-a.staged").as_std_path(), "1 2\n")
        .expect("staged marker should be written");
    std::fs::write(index.join("run-b.pending").as_std_path(), "1 1\n")
        .expect("other marker should be written");
    assert_eq!(
        Marker::new(&root, "run-a")
            .expect("marker should open")
            .read()
            .expect("marker should parse"),
        Some(1..=3),
        "fixture must be a real unconsumed marker for the deleted run"
    );

    remove_run_directory(&root.join("run-a")).expect("deletion should succeed");

    assert!(!root.join("run-a").exists(), "run dir must be gone");
    assert!(
        !index.join("run-a.pending").exists(),
        "deleted run's pending marker must be reclaimed"
    );
    assert!(
        !index.join("run-a.staged").exists(),
        "deleted run's staged marker must be reclaimed"
    );
    assert_eq!(
        std::fs::read_to_string(index.join("run-b.pending").as_std_path())
            .expect("other marker should survive"),
        "1 1\n",
        "other runs' markers must be untouched"
    );
}

#[test]
fn remove_run_directory_without_markers_still_succeeds() {
    // Deleting a run that was never indexed (or whose slots are already
    // gone) is success: a missing index directory and missing slots are
    // not failures.
    let root = temp_root("metrics-reclaim-absent");
    let _temp_guard = TempGuard(root.clone());
    let run_dir = root.join("run-c");
    std::fs::create_dir_all(run_dir.join("meta").as_std_path()).expect("run dir should be created");
    remove_run_directory(&run_dir).expect("deletion without an index should succeed");
    assert!(!run_dir.exists(), "run dir must be gone");

    let run_dir = root.join("run-d");
    std::fs::create_dir_all(run_dir.join("meta").as_std_path()).expect("run dir should be created");
    let index = root.join(engine::metrics_index::DIRECTORY);
    std::fs::create_dir_all(index.as_std_path()).expect("index dir should be created");
    remove_run_directory(&run_dir).expect("deletion without slots should succeed");
    assert!(!run_dir.exists(), "run dir must be gone");
    assert!(index.exists(), "the shared index dir must survive");
}

#[test]
fn remove_run_directory_failure_preserves_markers_for_retry() {
    // A removal that fails with the run still in place must not strand
    // its unconsumed metrics observations: markers are reclaimed only
    // after the directory removal is established, so the surviving run's
    // journal stays readable, its pending marker stays consumable, and a
    // retry once the fault clears reclaims them.
    use engine::metrics_index::{DIRECTORY, Marker};

    let root = temp_root("metrics-reclaim-failure");
    let _temp_guard = TempGuard(root.clone());
    init_membership_generation(&root).expect("membership should initialize");
    let run_dir = root.join("run-a");
    std::fs::create_dir_all(run_dir.join("meta").as_std_path()).expect("run dir should be created");
    let journal = run_dir.join("meta").join("journal.jsonl");
    std::fs::write(journal.as_std_path(), "{\"t\":\"run_started\",\"seq\":1}\n")
        .expect("journal should be written");
    let index = root.join(DIRECTORY);
    std::fs::create_dir_all(index.as_std_path()).expect("index dir should be created");
    std::fs::write(index.join("run-a.pending").as_std_path(), "1 3\n")
        .expect("pending marker should be written");
    assert_eq!(
        Marker::new(&root, "run-a")
            .expect("marker should open")
            .read()
            .expect("marker should parse"),
        Some(1..=3),
        "fixture must be a real unconsumed marker for the surviving run"
    );

    let fault = inject_remove_dir_failure_for_test(&run_dir);
    let error = remove_run_directory(&run_dir).expect_err("injected removal failure must surface");
    assert!(
        matches!(error, ServiceError::Io(_)),
        "deletion error surface is unchanged: {error:?}"
    );
    assert!(
        std::fs::read_to_string(journal.as_std_path())
            .expect("journal should stay readable")
            .contains("run_started"),
        "the surviving run's journal must stay readable"
    );
    assert!(
        index.join("run-a.pending").exists(),
        "the surviving run's pending marker file must stay in place"
    );
    assert_eq!(
        Marker::new(&root, "run-a")
            .expect("marker should open")
            .read()
            .expect("marker should parse"),
        Some(1..=3),
        "the surviving run's observation must stay consumable"
    );

    drop(fault);
    remove_run_directory(&run_dir).expect("retry after the fault clears should succeed");
    assert!(!run_dir.exists(), "run dir must be gone");
    assert!(
        !index.join("run-a.pending").exists(),
        "the deleted run's pending marker must be reclaimed"
    );
}

#[test]
fn torn_write_crash_tmps_are_never_listed() {
    // E01: a publisher crashed mid-write leaves a partial temp (fresh
    // mtime, torn JSON). The drain must neither list it as a request
    // nor mistake it for corruption: it is ignored while fresh and
    // reaped only once stale and proven idle.
    use std::time::{Duration, SystemTime};
    let root = temp_root("cancel-torn");
    let _temp_guard = TempGuard(root.clone());
    let run_dir = root.join("run");
    let dir = control_dir(&run_dir);
    std::fs::create_dir_all(dir.as_std_path()).expect("control dir should be created");
    let torn = dir.join(".cancel-torn.tmp");
    std::fs::write(torn.as_std_path(), b"{\"op\":\"cancel\",\"operation_id\":")
        .expect("torn temp should be written");
    let pending = list_pending_cancel_controls(&run_dir).expect("drain scan should succeed");
    assert!(
        pending.is_empty(),
        "a torn temp must never become a pending request"
    );
    assert!(
        torn.exists(),
        "a fresh torn temp must survive the drain for its publisher's TTL"
    );
    let aged = SystemTime::now()
        .checked_sub(Duration::from_secs(3600))
        .expect("aged time should exist");
    std::fs::File::options()
        .write(true)
        .open(torn.as_std_path())
        .expect("torn temp should open")
        .set_modified(aged)
        .expect("torn temp should age");
    let pending = list_pending_cancel_controls(&run_dir).expect("drain scan should succeed");
    assert!(
        pending.is_empty(),
        "an aged torn temp must still never be listed"
    );
    assert!(
        !torn.exists(),
        "an aged torn temp must be reaped once proven idle"
    );
}

#[test]
fn stale_cancel_temps_reap_by_age_only() {
    // E01: only abandoned (>60s) publisher temps are reaped; a fresh
    // temp from a live publisher is never touched. Drives the
    // PRODUCTION drain-inline path (`list_pending_cancel_controls`),
    // never the test-only standalone sweep (E01).
    use std::time::{Duration, SystemTime};
    let root = temp_root("cancel-reap");
    let _temp_guard = TempGuard(root.clone());
    let run_dir = root.join("run");
    let dir = control_dir(&run_dir);
    std::fs::create_dir_all(dir.as_std_path()).expect("control dir should be created");
    let stale = dir.join(".cancel-stale.tmp");
    let fresh = dir.join(".cancel-fresh.tmp");
    std::fs::write(stale.as_std_path(), b"{}").expect("stale temp should be written");
    std::fs::write(fresh.as_std_path(), b"{}").expect("fresh temp should be written");
    let aged = SystemTime::now()
        .checked_sub(Duration::from_secs(3600))
        .expect("aged time should exist");
    std::fs::File::options()
        .write(true)
        .open(stale.as_std_path())
        .expect("stale temp should open")
        .set_modified(aged)
        .expect("stale temp should age");
    let pending = list_pending_cancel_controls(&run_dir).expect("drain scan should succeed");
    assert!(pending.is_empty(), "temps must never list as requests");
    assert!(!stale.exists(), "an abandoned temp must be reaped");
    assert!(fresh.exists(), "a fresh temp must survive the reap");
}

#[test]
fn stale_locked_temp_survives_reap() {
    // E01: a stale-by-age temp still held under an exclusive lock is a
    // live publisher under clock skew and must survive the reap. Drives
    // the PRODUCTION drain-inline path, never the test-only sweep.
    use std::time::{Duration, SystemTime};
    let root = temp_root("cancel-reap-locked");
    let _temp_guard = TempGuard(root.clone());
    let run_dir = root.join("run");
    let dir = control_dir(&run_dir);
    std::fs::create_dir_all(dir.as_std_path()).expect("control dir should be created");
    let locked = dir.join(".cancel-locked.tmp");
    std::fs::write(locked.as_std_path(), b"{}").expect("locked temp should be written");
    let file = std::fs::OpenOptions::new()
        .write(true)
        .open(locked.as_std_path())
        .expect("locked temp should open");
    file.lock().expect("temp should lock");
    let aged = SystemTime::now()
        .checked_sub(Duration::from_secs(3600))
        .expect("aged time should exist");
    file.set_modified(aged).expect("locked temp should age");
    let pending = list_pending_cancel_controls(&run_dir).expect("drain scan should succeed");
    assert!(pending.is_empty(), "temps must never list as requests");
    assert!(
        locked.exists(),
        "a lock-held temp must survive even when stale"
    );
}

#[test]
fn parallel_cancel_publish_loses_no_acknowledged_request() {
    // E01: concurrent publishers each receive a distinct operation id
    // and every acknowledged request survives in the mailbox.
    let root = temp_root("cancel-parallel");
    let _temp_guard = TempGuard(root.clone());
    let run_dir = root.join("run-1");
    let ids: std::sync::Arc<std::sync::Mutex<Vec<String>>> =
        std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let mut handles = Vec::new();
    for _ in 0..8 {
        let run_dir = run_dir.clone();
        let ids = std::sync::Arc::clone(&ids);
        handles.push(std::thread::spawn(move || {
            let id = request_remote_cancel(
                &run_dir,
                "run-1",
                "tester",
                engine::JournalLimits::default(),
            )
            .expect("publish");
            ids.lock().expect("ids lock").push(id);
        }));
    }
    for handle in handles {
        handle.join().expect("publisher should finish");
    }
    let ids = ids.lock().expect("ids lock");
    assert_eq!(ids.len(), 8, "every publisher must be acknowledged");
    let mut sorted = ids.clone();
    sorted.sort();
    sorted.dedup();
    assert_eq!(sorted.len(), 8, "operation ids must be distinct");
    let pending = list_pending_cancel_controls(&run_dir).expect("scan should succeed");
    let mut listed: Vec<String> = pending.iter().map(|(id, _)| id.clone()).collect();
    listed.sort();
    assert_eq!(listed, sorted, "no acknowledged request may vanish");
}

#[test]
fn publish_never_overwrites_an_existing_control() {
    // E01: a planted file at the destination name fails the publish
    // and keeps its bytes; the staging temp is reclaimed. Same test
    // passes on both platforms with cfg-appropriate publish calls but
    // identical no-overwrite semantics: Linux uses
    // `renameat2(RENAME_NOREPLACE)` on the pinned fd, non-Linux uses the
    // portable `link(2)` + `unlink(temp)` dance (both fail with EEXIST
    // and never overwrite) (E01).
    let root = temp_root("cancel-no-overwrite");
    let _temp_guard = TempGuard(root.clone());
    let run_dir = root.join("run-1");
    let dir = control_dir(&run_dir);
    std::fs::create_dir_all(dir.as_std_path()).expect("control dir should be created");
    let temporary = dir.join(".cancel-plant.tmp");
    std::fs::write(temporary.as_std_path(), b"staged").expect("temp should stage");
    let planted = dir.join("cancel-plant.json");
    std::fs::write(planted.as_std_path(), b"original").expect("plant should write");
    // The stage lock is borrowed across publication; the test holds an
    // ordinary open handle for the same role.
    let stage = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(temporary.as_std_path())
        .expect("staging temp should open");
    #[cfg(target_os = "linux")]
    let error = {
        let dir_fd = open_control_dir_pinned(&dir).expect("control dir should pin");
        publish_cancel_control(&dir_fd, &temporary, &planted, &stage)
            .expect_err("publish over an existing control must fail")
    };
    #[cfg(not(target_os = "linux"))]
    let error = publish_cancel_control(&dir, &temporary, &planted, &stage)
        .expect_err("publish over an existing control must fail");
    assert!(
        matches!(error, ServiceError::Io(ref io) if io.kind() == std::io::ErrorKind::AlreadyExists),
        "publication must report a typed collision for identity validation: {error}"
    );
    assert_eq!(
        std::fs::read(planted.as_std_path()).expect("plant should still read"),
        b"original",
        "the planted destination must be byte-identical"
    );
    assert!(
        !temporary.exists(),
        "the staging temp must be reclaimed on refusal"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn refused_publish_cleanup_failure_warns_without_replacing_collision() {
    // E01: when the staging temp cannot be reclaimed after a refused
    // publish, the typed collision stays the primary error and the
    // cleanup failure warns exactly once with the staging identity.
    // Both the temp and the destination are directories: renameat2 of a
    // directory onto an existing directory fails with EEXIST (so the
    // primary error is the typed collision), while unlinkat of a
    // directory fails with EISDIR even for root (so the injection is
    // privilege-independent and the reclaim genuinely fails).
    let root = temp_root("cancel-cleanup-warn");
    let _temp_guard = TempGuard(root.clone());
    let run_dir = root.join("run-1");
    let dir = control_dir(&run_dir);
    std::fs::create_dir_all(dir.as_std_path()).expect("control dir should be created");
    let temporary = dir.join(".cancel-cleanup.tmp");
    std::fs::create_dir(temporary.as_std_path()).expect("staging dir should stage");
    let planted = dir.join("cancel-cleanup.json");
    std::fs::create_dir(planted.as_std_path()).expect("plant should write");
    // The stage lock is borrowed across publication; the test holds an
    // ordinary open handle for the same role.
    let stage = std::fs::OpenOptions::new()
        .read(true)
        .open(temporary.as_std_path())
        .expect("staging temp should open");
    let dir_fd = open_control_dir_pinned(&dir).expect("control dir should pin");
    let logs = crate::tests::cancel_observation::ObservationDiagnostics::default();
    let _subscriber = tracing::subscriber::set_default(logs.clone());
    let error = publish_cancel_control(&dir_fd, &temporary, &planted, &stage)
        .expect_err("publish over an existing control must fail");
    drop(_subscriber);
    assert!(
        matches!(error, ServiceError::Io(ref io) if io.kind() == std::io::ErrorKind::AlreadyExists),
        "cleanup failure must not replace the typed collision: {error}"
    );
    assert!(
        temporary.as_std_path().is_dir(),
        "the unreclaimable staging dir must survive the failed cleanup"
    );
    let events = logs.0.lock().unwrap();
    let failures: Vec<_> = events
        .iter()
        .filter(|event| event.contains("cancel_control_staging_cleanup_failed"))
        .collect();
    assert_eq!(
        failures.len(),
        1,
        "exactly one typed staging-cleanup diagnostic is expected: {events:?}"
    );
    let expected_object = policy::sanitize_diagnostic_value(temporary.as_str());
    assert!(
        failures[0].contains(&expected_object),
        "the diagnostic must name the sanitized staging path: {failures:?}"
    );
    // The staging temp is a directory, so the reclaim fails with EISDIR:
    // `cause` must carry that safe removal failure while the refused
    // publish outcome stays in its own `trigger` field. Before the fix
    // both fields named the trigger and the removal error was only
    // visible via the typed `failure_kind`/`os_code` pair.
    assert!(
        failures[0].contains("Is a directory (os error 21)"),
        "cause must carry the safe removal failure: {failures:?}"
    );
    assert!(
        failures[0].contains("trigger="),
        "the refused-publish outcome must stay in its own trigger field: {failures:?}"
    );
    assert_eq!(
        failures[0].matches("overwrite_refused").count(),
        1,
        "overwrite_refused must appear only as the trigger, never as the cause: {failures:?}"
    );
}

#[test]
fn operator_warnings_carry_readable_cause() {
    // Operator-facing warnings must name operation, cause, and affected
    // object beside the stable diagnostic code. Covers the test-only
    // injected wipe failure (explicit "injected" cause) and a real
    // mailbox scan I/O failure (readable OS cause), while preserving the
    // typed public responses.
    let root = temp_root("operator-warn-cause");
    let _temp_guard = TempGuard(root.clone());

    // Injected wipe-site removal failure: no io::Error exists, so the
    // warning carries the explicit safe cause derived from the fault.
    let run_dir = root.join("run-1");
    std::fs::create_dir_all(run_dir.as_std_path()).expect("run dir should be created");
    inject_cleanup_remove_failure(&run_dir, false, std::io::ErrorKind::PermissionDenied);
    let logs = crate::tests::cancel_observation::ObservationDiagnostics::default();
    let _subscriber = tracing::subscriber::set_default(logs.clone());
    let cause = try_remove_empty_dir(&run_dir, false, &run_dir);
    drop(_subscriber);
    assert_eq!(
        cause,
        Some(api::RunDiagnosticCause::AdmissionRunCleanupDenied),
        "injected removal must keep its typed public cause"
    );
    let events = logs.0.lock().unwrap();
    let injected: Vec<_> = events
        .iter()
        .filter(|event| event.contains("admission_run_cleanup_denied"))
        .collect();
    assert_eq!(
        injected.len(),
        1,
        "exactly one injected wipe diagnostic is expected: {events:?}"
    );
    let expected_path = policy::sanitize_diagnostic_value(run_dir.as_str());
    for field in [
        "admission_cleanup_remove_empty_dir",
        "cause=",
        "injected",
        "PermissionDenied",
        expected_path.as_str(),
    ] {
        assert!(
            injected[0].contains(field),
            "injected warning must carry {field}: {injected:?}"
        );
    }

    // Real scan I/O failure: a regular file at the control path makes
    // `read_dir` fail with `NotADirectory`, so the warning must carry the
    // readable OS cause alongside the typed fields.
    let scan_run = root.join("run-scan");
    let dir = control_dir(&scan_run);
    std::fs::create_dir_all(dir.parent().unwrap().as_std_path())
        .expect("meta parent should be created");
    std::fs::write(dir.as_std_path(), b"not-a-dir").expect("control file should be planted");
    let scan_logs = crate::tests::cancel_observation::ObservationDiagnostics::default();
    let _scan_subscriber = tracing::subscriber::set_default(scan_logs.clone());
    let error = list_pending_cancel_controls(&scan_run)
        .expect_err("scan over a non-directory control path must fail");
    drop(_scan_subscriber);
    assert!(
        matches!(
            error,
            ServiceError::Io(ref io) if io.kind() == std::io::ErrorKind::NotADirectory
        ),
        "scan must keep its typed I/O response: {error}"
    );
    let scan_events = scan_logs.0.lock().unwrap();
    let failures: Vec<_> = scan_events
        .iter()
        .filter(|event| event.contains("cancel_control_scan_failed"))
        .collect();
    assert_eq!(
        failures.len(),
        1,
        "exactly one scan diagnostic is expected: {scan_events:?}"
    );
    let expected_object = policy::sanitize_diagnostic_value(dir.as_str());
    for field in [
        "cancel_scan_directory",
        "cause=",
        "NotADirectory",
        expected_object.as_str(),
    ] {
        assert!(
            failures[0].contains(field),
            "scan warning must carry {field}: {failures:?}"
        );
    }
}

#[test]
fn published_cancel_controls_are_complete_and_distinct() {
    // E01: every acknowledged publish is fully readable, listed once
    // per operation id, and removable independently.
    let root = temp_root("cancel-publish");
    let _temp_guard = TempGuard(root.clone());
    let run_dir = root.join("run-1");
    let ids: Vec<String> = (0..4)
        .map(|_| {
            request_remote_cancel(
                &run_dir,
                "run-1",
                "tester",
                engine::JournalLimits::default(),
            )
            .expect("publish")
        })
        .collect();
    let pending = list_pending_cancel_controls(&run_dir).expect("scan should succeed");
    let listed: Vec<String> = pending.iter().map(|(id, _)| id.clone()).collect();
    let mut expected = ids.clone();
    expected.sort();
    assert_eq!(listed, expected, "all acknowledged requests must survive");
    for (id, value) in &pending {
        assert_eq!(value.get("op").and_then(Value::as_str), Some("cancel"));
        assert_eq!(value.get("run_id").and_then(Value::as_str), Some("run-1"));
        assert_eq!(
            value.get("operation_id").and_then(Value::as_str),
            Some(id.as_str())
        );
    }
    consume_cancel_control(&run_dir, &ids[0]);
    let pending = list_pending_cancel_controls(&run_dir).expect("scan should succeed");
    assert!(
        !pending.iter().any(|(id, _)| id == &ids[0]),
        "consumption removes exactly the consumed request"
    );
    assert_eq!(pending.len(), 3, "the other requests stay pending");
}

#[test]
fn wipe_never_deletes_a_concurrently_published_cancel() {
    // E01: enumerated deletion only removes entries observed at scan
    // time, so a mailbox published concurrently with the wipe survives.
    let root = temp_root("wipe-race");
    let _temp_guard = TempGuard(root.clone());
    let run_dir = root.join("run-1");
    std::fs::create_dir_all(run_dir.as_std_path()).expect("run dir should be created");
    std::fs::write(run_dir.join("partial.txt"), b"junk").expect("partial should be written");
    let dir = control_dir(&run_dir);
    std::fs::create_dir_all(dir.as_std_path()).expect("control dir should be created");
    // Simulate the race: wipe enumerates while a publish lands. The
    // implementation never uses whole-directory removal, so invoking
    // the wipe with a live mailbox must preserve it.
    let id = request_remote_cancel(
        &run_dir,
        "run-1",
        "tester",
        engine::JournalLimits::default(),
    )
    .expect("publish");
    let cleanup_failures = wipe_incomplete_run_dir(&run_dir).expect("wipe should succeed");
    assert!(
        cleanup_failures.is_empty(),
        "live mailbox preserves directories: no removal attempted: {cleanup_failures:?}"
    );
    assert!(
        dir.join(format!("cancel-{id}.json")).exists(),
        "a concurrently published cancel must survive the wipe"
    );
    assert!(
        !run_dir.join("partial.txt").exists(),
        "partial artifacts must still be wiped"
    );
}

#[test]
fn non_utf8_temp_respects_shared_reap_core() {
    // E01: a non-UTF8 temp name must route through the shared reap core
    // (symlink/age/lock checks), not be deleted as foreign damage. A
    // fresh non-UTF8 temp survives the production drain; an aged idle
    // one is reaped. Same test passes on both Unix flavors: macOS
    // (APFS) rejects non-UTF8 file names at creation, so a creation
    // failure documents the platform bound and still proves the drain
    // never honors temps (E01).
    let root = temp_root("cancel-nonutf8-temp");
    let _temp_guard = TempGuard(root.clone());
    let run_dir = root.join("run");
    let dir = control_dir(&run_dir);
    std::fs::create_dir_all(dir.as_std_path()).expect("control dir should be created");
    // Build a non-UTF8 temp name that still matches the byte-exact
    // `.cancel-*.tmp` predicate on Unix.
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt as _;
        use std::time::{Duration, SystemTime};
        let raw = b".cancel-\xff-nonutf8.tmp";
        let path = std::path::Path::new(dir.as_std_path()).join(std::ffi::OsStr::from_bytes(raw));
        if let Err(error) = std::fs::write(&path, b"{}") {
            // APFS (macOS) rejects non-UTF8 names with `InvalidInput`
            // (`Illegal byte sequence`): the byte-exact predicate is
            // still exercised (a temp that cannot be created cannot
            // be honored), so assert the drain stays empty and return
            // instead of failing the platform (E01).
            let is_platform_name_error = error.kind() == std::io::ErrorKind::InvalidInput
                || error.to_string().contains("Illegal byte sequence");
            assert!(
                is_platform_name_error,
                "non-UTF8 creation must fail only with a platform name error: {error}"
            );
            let pending = list_pending_cancel_controls(&run_dir).expect("drain should succeed");
            assert!(pending.is_empty(), "temps must never list");
            return;
        }
        // Fresh: production drain must preserve it (age gate).
        let pending = list_pending_cancel_controls(&run_dir).expect("drain should succeed");
        assert!(pending.is_empty(), "temps must never list");
        assert!(
            path.exists(),
            "a fresh non-UTF8 temp must survive the drain"
        );
        // Age it: now the shared core may reap it once proven idle.
        let aged = SystemTime::now()
            .checked_sub(Duration::from_secs(3600))
            .expect("aged time should exist");
        std::fs::File::options()
            .write(true)
            .open(&path)
            .expect("temp should open")
            .set_modified(aged)
            .expect("temp should age");
        let pending = list_pending_cancel_controls(&run_dir).expect("drain should succeed");
        assert!(pending.is_empty(), "aged temps must never list");
        assert!(
            !path.exists(),
            "an aged idle non-UTF8 temp must be reaped via the shared core"
        );
    }
    #[cfg(not(unix))]
    {
        // Non-Unix cannot express non-UTF8 temp bytes through the
        // byte-exact predicate; the drain must still succeed without
        // honoring anything.
        let pending = list_pending_cancel_controls(&run_dir).expect("drain should succeed");
        assert!(pending.is_empty());
    }
}

#[test]
fn control_dir_symlink_fails_scan_closed() {
    // E01: `read_dir` would follow a symlinked control dir while publish
    // pins O_NOFOLLOW, so the scan must lstat and fail closed.
    let root = temp_root("cancel-control-symlink");
    let _temp_guard = TempGuard(root.clone());
    let run_dir = root.join("run-1");
    let dir = control_dir(&run_dir);
    std::fs::create_dir_all(root.as_std_path()).expect("root should be created");
    let outside = root.join("outside");
    std::fs::create_dir_all(outside.as_std_path()).expect("outside should be created");
    std::fs::create_dir_all(dir.parent().unwrap().as_std_path())
        .expect("meta parent should be created");
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(outside.as_std_path(), dir.as_std_path())
            .expect("symlink should plant");
        let error = list_pending_cancel_controls(&run_dir)
            .expect_err("symlinked control dir must fail closed");
        assert!(
            error.to_string().contains("symlink"),
            "refusal must name the symlink: {error}"
        );
    }
}

#[test]
fn wipe_refuses_symlinked_mailbox() {
    // E01: wipe must lstat (no-follow) the keep path and refuse a
    // symlinked mailbox instead of deleting through it.
    let root = temp_root("wipe-symlink-keep");
    let _temp_guard = TempGuard(root.clone());
    let run_dir = root.join("run-1");
    std::fs::create_dir_all(run_dir.as_std_path()).expect("run dir should be created");
    std::fs::write(run_dir.join("partial.txt"), b"junk").expect("partial should be written");
    let dir = control_dir(&run_dir);
    std::fs::create_dir_all(dir.parent().unwrap().as_std_path()).expect("meta should be created");
    let outside = root.join("outside");
    std::fs::create_dir_all(outside.as_std_path()).expect("outside should be created");
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(outside.as_std_path(), dir.as_std_path())
            .expect("symlink should plant");
        let error = wipe_incomplete_run_dir(&run_dir).expect_err("symlinked keep must fail closed");
        assert!(
            error.to_string().contains("symlink"),
            "refusal must name the symlink: {error}"
        );
        assert!(
            run_dir.join("partial.txt").exists(),
            "refused wipe must leave partials untouched"
        );
    }
}

#[test]
fn resurrect_duplicate_never_double_lists() {
    // E01 dir-sync warn-only rationale + duplicate-tolerance proof at
    // the mailbox layer: publication is `sync_all` + atomic rename/link
    // with warn-only dir sync, so a power loss may resurrect a consumed
    // control (removed link reappears). The drain stays
    // duplicate-tolerant by construction: controls carry a stable
    // `operation_id` and the journal re-check (`cancel_operations`
    // contains) converges resurrected duplicates without double
    // journaling. At this layer, re-listing the same operation id
    // twice yields the same id (dedup by file name), never two distinct
    // requests for one publication.
    let root = temp_root("cancel-resurrect");
    let _temp_guard = TempGuard(root.clone());
    let run_dir = root.join("run-1");
    let id = request_remote_cancel(
        &run_dir,
        "run-1",
        "tester",
        engine::JournalLimits::default(),
    )
    .expect("publish");
    let dir = control_dir(&run_dir);
    let published = dir.join(format!("cancel-{id}.json"));
    assert!(published.exists(), "publish must exist");
    // Simulate a power-loss resurrect: the consumed link reappears with
    // identical bytes (same operation id, same name).
    let bytes = std::fs::read(published.as_std_path()).expect("published should read");
    // Consume (removes the link), then resurrect by rewriting the same
    // bytes at the same name.
    assert!(
        consume_cancel_control(&run_dir, &id),
        "consume should remove"
    );
    assert!(!published.exists(), "consume must remove");
    std::fs::write(published.as_std_path(), &bytes).expect("resurrect should write");
    let pending = list_pending_cancel_controls(&run_dir).expect("resurrected scan should succeed");
    assert_eq!(pending.len(), 1, "resurrected control lists exactly once");
    assert_eq!(
        pending[0].0, id,
        "resurrect preserves the operation id for journal dedup"
    );
}

fn effect_run_journal(root: &Utf8Path, terminal: bool) -> Utf8PathBuf {
    let run_dir = root.join("run-1");
    let meta = run_meta_dir(&run_dir);
    std::fs::create_dir_all(&meta).unwrap();
    let journal = JournalWriter::create(&meta.join("journal.jsonl"), "run-1", false, None).unwrap();
    journal.event("run_queued", json!({
        "generator": "demo@1.0.0", "generator_path": crate::DIRECT_FIXTURE.root, "contract_sha256": crate::DIRECT_FIXTURE.sha256,
        "inputs": {}, "resource_hashes": [], "schema_version": api::JOURNAL_SCHEMA_VERSION,
        "elapsed_budget_mode": policy::ElapsedBudgetMode::WallClock,
    })).unwrap();
    journal
        .event(
            "effect_intent",
            json!({
                "effect": "fixture-effect", "backend": {"unknown": true},
            }),
        )
        .unwrap();
    if terminal {
        journal
            .event(
                "run_canceled",
                json!({
                    "reason": {"code": "canceled", "message": "original outcome"},
                }),
            )
            .unwrap();
    }
    run_dir
}

#[test]
fn unresolved_effect_settles_a_nonterminal_run_once() {
    let root = temp_root("unresolved-effect-nonterminal");
    let _guard = TempGuard(root.clone());
    let run_dir = effect_run_journal(&root, false);
    let journal = run_meta_dir(&run_dir).join("journal.jsonl");
    settle_unresolved_effect(&run_dir).unwrap();
    let events = read_events_from_meta(&run_meta_dir(&run_dir)).unwrap();
    // The first settlement carries the state-free diagnostic first, then
    // the terminal outcome, in one locked batch, so every durable prefix
    // already exposes the derived `unresolved_effect` flag without a
    // rescan.
    assert_eq!(events.len(), 4);
    let diagnostic = &events[2];
    assert_eq!(diagnostic["t"], "effect_unresolved");
    assert_eq!(diagnostic["detail"], UNRESOLVED_EFFECT_DETAIL);
    let terminal = &events[3];
    assert_eq!(terminal["t"], "run_finished");
    assert_eq!(terminal["status"], "failed");
    assert_eq!(terminal["metrics"]["budget_charged"], 0);
    assert_eq!(terminal["reason"]["code"], "execution_failed");
    assert_eq!(terminal["reason"]["message"], UNRESOLVED_EFFECT_DETAIL);
    let folded = RunState::fold_journal(&journal).unwrap();
    assert!(
        folded.has_unresolved_effect_diagnostic(),
        "first settlement must fold the diagnostic"
    );
    assert!(
        folded.has_unresolved_effect_diagnostic() && !folded.effects.is_empty(),
        "derived unresolved_effect flag must be true after first settle"
    );
    // A retry observes the already-diagnosed terminal state and must be
    // a true no-op: journal bytes and length stay unchanged.
    let before_bytes = std::fs::read(&journal).unwrap();
    settle_unresolved_effect(&run_dir).unwrap();
    let after = read_events_from_meta(&run_meta_dir(&run_dir)).unwrap();
    assert_eq!(after, events, "no terminal rewrite or second diagnostic");
    assert_eq!(
        std::fs::read(&journal).unwrap(),
        before_bytes,
        "journal length unchanged on repeat settle"
    );
    assert_eq!(
        after
            .iter()
            .filter(|event| event["t"] == "run_finished")
            .count(),
        1,
        "no second terminal event"
    );
    assert_eq!(
        after
            .iter()
            .filter(|event| event["t"] == "effect_unresolved")
            .count(),
        1,
        "no second diagnostic"
    );
}

#[test]
fn unresolved_effect_interrupted_prefix_appends_only_terminal() {
    // Simulate a torn batch that persisted only the leading diagnostic:
    // write the diagnostic alone after the open intent, as if the batch
    // stopped between complete lines (or at the event limit).
    let root = temp_root("unresolved-effect-interrupted-prefix");
    let _guard = TempGuard(root.clone());
    let run_dir = effect_run_journal(&root, false);
    let journal = run_meta_dir(&run_dir).join("journal.jsonl");
    engine::JournalWriter::append_single_event(
        &journal,
        "run-1",
        "effect_unresolved",
        json!({ "detail": UNRESOLVED_EFFECT_DETAIL }),
        engine::JournalLimits::default(),
        None,
    )
    .unwrap();
    let prefix = read_events_from_meta(&run_meta_dir(&run_dir)).unwrap();
    assert_eq!(prefix.len(), 3);
    assert_eq!(prefix[2]["t"], "effect_unresolved");
    assert_eq!(prefix[2]["detail"], UNRESOLVED_EFFECT_DETAIL);
    // (a) the prefix already derives the unresolved flag while staying
    // nonterminal: the diagnostic is durable but no terminal outcome
    // exists yet.
    let folded = RunState::fold_journal(&journal).unwrap();
    assert!(folded.terminal.is_none(), "prefix must stay nonterminal");
    assert!(
        folded.has_unresolved_effect_diagnostic(),
        "prefix must fold the diagnostic"
    );
    assert!(
        folded.has_unresolved_effect_diagnostic() && !folded.effects.is_empty(),
        "prefix must already derive unresolved_effect"
    );
    // (b) resuming the settlement appends exactly the terminal event with
    // no second diagnostic.
    settle_unresolved_effect(&run_dir).unwrap();
    let events = read_events_from_meta(&run_meta_dir(&run_dir)).unwrap();
    assert_eq!(events.len(), 4);
    assert_eq!(&events[..3], prefix);
    assert_eq!(events[2]["t"], "effect_unresolved");
    let terminal = &events[3];
    assert_eq!(terminal["t"], "run_finished");
    assert_eq!(terminal["status"], "failed");
    assert_eq!(terminal["metrics"]["budget_charged"], 0);
    assert_eq!(terminal["reason"]["code"], "execution_failed");
    assert_eq!(terminal["reason"]["message"], UNRESOLVED_EFFECT_DETAIL);
    assert_eq!(
        events
            .iter()
            .filter(|event| event["t"] == "run_finished")
            .count(),
        1,
        "exactly one terminal event"
    );
    assert_eq!(
        events
            .iter()
            .filter(|event| event["t"] == "effect_unresolved")
            .count(),
        1,
        "no second diagnostic on prefix recovery"
    );
    // (c) a repeat settlement is a true no-op.
    let before_bytes = std::fs::read(&journal).unwrap();
    settle_unresolved_effect(&run_dir).unwrap();
    let after = read_events_from_meta(&run_meta_dir(&run_dir)).unwrap();
    assert_eq!(after, events, "no terminal rewrite or second diagnostic");
    assert_eq!(
        std::fs::read(&journal).unwrap(),
        before_bytes,
        "journal length unchanged on repeat settle"
    );
}

#[test]
fn unresolved_effect_on_a_terminal_run_is_a_state_free_diagnostic() {
    let root = temp_root("unresolved-effect-terminal");
    let _guard = TempGuard(root.clone());
    let run_dir = effect_run_journal(&root, true);
    let journal = run_meta_dir(&run_dir).join("journal.jsonl");
    let original_bytes = std::fs::read(&journal).unwrap();
    let original = read_events_from_meta(&run_meta_dir(&run_dir)).unwrap();
    settle_unresolved_effect(&run_dir).unwrap();
    let events = read_events_from_meta(&run_meta_dir(&run_dir)).unwrap();
    assert!(
        std::fs::read(&journal)
            .unwrap()
            .starts_with(&original_bytes)
    );
    assert_eq!(&events[..original.len()], original);
    assert_eq!(events.len(), original.len() + 1);
    let diagnostic = events.last().unwrap();
    assert_eq!(diagnostic["t"], "effect_unresolved");
    assert_eq!(diagnostic["detail"], UNRESOLVED_EFFECT_DETAIL);
    assert_eq!(diagnostic["reason"], Value::Null);
    // Repeated rescorings of the still-open intent are no-ops: one durable
    // diagnostic is enough, and the terminal event, its reason, and the
    // open intent stay untouched. Without the fold-only marker a 5s rescan
    // would append another event forever.
    settle_unresolved_effect(&run_dir).unwrap();
    settle_unresolved_effect(&run_dir).unwrap();
    let after_retry = read_events_from_meta(&run_meta_dir(&run_dir)).unwrap();
    assert_eq!(after_retry, events, "no second diagnostic on any rescan");
    assert_eq!(
        after_retry
            .iter()
            .filter(|event| event["t"] == "run_canceled")
            .count(),
        1
    );
    assert_eq!(
        after_retry
            .iter()
            .filter(|event| event["t"] == "run_finished")
            .count(),
        0
    );
    assert_eq!(
        RunState::fold_journal(&journal)
            .unwrap()
            .terminal
            .map(|terminal| serde_json::to_value(terminal).unwrap()),
        Some(json!("canceled"))
    );
    assert!(
        RunState::fold_journal(&journal)
            .unwrap()
            .effects
            .contains_key("fixture-effect")
    );
}

/// Cancel-scan I/O must survive as typed `JournalError::Io` without
/// message-text matching: OS kind/code and (when present) `JournalIo`
/// operation/path are asserted through typed accessors only.
#[test]
fn cancel_scan_io_stays_typed_without_message_text() {
    let path = Utf8PathBuf::from("/fixture/run/meta/control");
    let source = std::io::Error::from_raw_os_error(2);
    let kind = source.kind();
    let os_code = source.raw_os_error();
    let io = std::io::Error::new(
        kind,
        engine::JournalIo {
            operation: "cancel_scan_directory",
            path: path.clone(),
            source,
        },
    );
    let error = cancel_scan_as_journal(ServiceError::Io(io));
    let JournalError::Io(io) = &error else {
        panic!("cancel scan I/O must stay typed, got {error:?}");
    };
    let context = engine::JournalIo::context(io).expect("I/O must carry operation and path");
    assert_eq!(context.operation, "cancel_scan_directory");
    assert_eq!(context.path, path);
    let (cause, failure_kind, code) = crate::lifecycle::journal_fields(&error);
    assert_eq!(cause, "io");
    assert_eq!(failure_kind, Some(kind));
    assert_eq!(code, os_code);
    assert_eq!(engine::JournalIo::os_code(io), os_code);
}

#[test]
fn cancel_scan_invalid_detail_stays_invalid_event() {
    let error = cancel_scan_as_journal(ServiceError::Invalid("fixture-detail".into()));
    assert!(matches!(&error, JournalError::InvalidEvent(detail) if detail == "fixture-detail"));
    let (cause, failure_kind, os_code) = crate::lifecycle::journal_fields(&error);
    assert_eq!(cause, "invalid_event");
    assert_eq!(failure_kind, None);
    assert_eq!(os_code, None);
}

/// Denial-settlement failures must survive without stringification:
/// the ambiguous-settlement race stays `PreconditionFailed`, and journal
/// I/O keeps its `JournalIo` operation/path, cause, and OS kind/code.
#[test]
fn settle_denial_errors_stay_typed_without_message_text() {
    let race =
        map_settle_denial_error(JournalError::PreconditionFailed("fixture-ambiguous".into()));
    assert!(matches!(race, ServiceError::PreconditionFailed(_)));
    let (cause, failure_kind, os_code) = race.diagnostic_fields();
    assert_eq!(cause, "precondition_failed");
    assert_eq!(failure_kind, None);
    assert_eq!(os_code, None);

    let path = Utf8PathBuf::from("/fixture/run/meta/journal.jsonl");
    let source = std::io::Error::from_raw_os_error(2);
    let kind = source.kind();
    let os_code = source.raw_os_error();
    let io = std::io::Error::new(
        kind,
        engine::JournalIo {
            operation: "read_journal",
            path: path.clone(),
            source,
        },
    );
    let error = map_settle_denial_error(JournalError::Io(io));
    let ServiceError::Io(io) = &error else {
        panic!("settle I/O must stay typed, got {error:?}");
    };
    let context = engine::JournalIo::context(io).expect("I/O must carry operation and path");
    assert_eq!(context.operation, "read_journal");
    assert_eq!(context.path, path);
    let (cause, failure_kind, code) = error.diagnostic_fields();
    assert_eq!(cause, "io");
    assert_eq!(failure_kind, Some(kind));
    assert_eq!(code, os_code);
}
