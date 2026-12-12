use super::support::*;
use api::{RunDiagnosticCause, RunStatus, StartRun};
use camino::Utf8PathBuf;
use std::collections::BTreeMap;

/// Writes a generator with a `fail` step carrying `content` and an optional static reason.
/// Ordinary step failures settle as the joined generic `EngineError::Failed`
/// completion, which the service records as `engine_failed` in memory only.
fn write_fail_generator(root: &Utf8PathBuf, id: &str, content: &str, reason: Option<&str>) {
    let dir = root.join(id);
    std::fs::create_dir_all(&dir).expect("package directory should be created");
    let reason = reason
        .map(|reason| {
            format!(
                "reason = {}\n",
                serde_json::to_string(reason).expect("reason must serialize")
            )
        })
        .unwrap_or_default();
    std::fs::write(
        dir.join(contract::MANIFEST_FILE),
        format!(
            r#"
[generator]
id = "{id}"
name = "{id}"
version = "0.1.0"

[permissions]
fs_read = ["workspace"]
fs_write = ["workspace"]
network = []
commands = []
side_effects = "none"
side_effects_scope = "invocation"

[permissions.containers]
enabled = false

[[flow]]
id = "boom"
type = "fail"

[flow.params]
content = {content}
{reason}
"#,
            content = serde_json::to_string(content).expect("content must serialize"),
            reason = reason,
        ),
    )
    .expect("manifest should be written");
}

/// Writes a generator whose only node is an `http` POST denied by
/// `network = []`. The denied request settles as the joined generic
/// `EngineError::Failed` completion (`engine_failed`), same as a `fail`
/// step, but it exercises the external-operation completion path
/// (`finish_external_operation_with_warn`) that carries the run-scoped
/// completion-record signal. URL query values are redacted and the body is
/// hashed in the journal, so `url`/`body` carrying the sentinel never reach
/// durable or public surfaces.
fn write_http_denied_generator(root: &Utf8PathBuf, id: &str, url: &str, body: &str) {
    let dir = root.join(id);
    std::fs::create_dir_all(&dir).expect("package directory should be created");
    std::fs::write(
        dir.join(contract::MANIFEST_FILE),
        format!(
            r#"
[generator]
id = "{id}"
name = "{id}"
version = "0.1.0"

[permissions]
fs_read = ["workspace"]
fs_write = ["workspace"]
network = []
commands = []
side_effects = "allowed"
side_effects_scope = "invocation"

[permissions.containers]
enabled = false

[[flow]]
id = "boom"
type = "http"

[flow.params]
url = "{url}"
method = "POST"
body_text = "{body}"
"#,
        ),
    )
    .expect("manifest should be written");
}

/// Writes a generator whose `llm.generate` node exhausts a one-token
/// budget against the fake provider. Budget exhaustion keeps its
/// `EngineError::Step` classification at completion (unlike ordinary step
/// failures, which settle joined as `engine_failed`), so this run records
/// the distinct `engine_step` cause.
fn write_budget_generator(root: &Utf8PathBuf, id: &str) {
    let dir = root.join(id);
    std::fs::create_dir_all(&dir).expect("package directory should be created");
    std::fs::write(
        dir.join(contract::MANIFEST_FILE),
        format!(
            r#"
[generator]
id = "{id}"
name = "{id}"
version = "0.1.0"
[budget]
max_tokens = 1
[[flow]]
id = "generate"
type = "llm.generate"
[flow.params]
prompt = "prompt.j2"
[llm]
max_tokens = 16
temperature = 0.0
[llm.model]
provider = "fake"
model = "fake"
input_cost_per_million_usd = 1.0
output_cost_per_million_usd = 1.0
[permissions]
fs_read = ["workspace"]
fs_write = ["workspace"]
network = []
commands = []
side_effects = "none"
side_effects_scope = "invocation"
[permissions.containers]
enabled = false
"#,
        ),
    )
    .expect("manifest should be written");
    std::fs::write(dir.join("prompt.j2"), "Produce a short greeting.")
        .expect("prompt should be written");
}

fn fail_start(id: &str) -> StartRun {
    StartRun {
        generator_id: id.into(),
        inputs: BTreeMap::new(),
        ..Default::default()
    }
}

async fn wait_for_causes(
    service: &crate::LocalService,
    id: &str,
    expected: &[RunDiagnosticCause],
) -> api::RunDiagnostics {
    let mut last_causes = Vec::new();
    for _ in 0..500 {
        let diagnostics = service
            .run_diagnostics(id)
            .await
            .expect("diagnostics should load");
        if diagnostics.causes.as_slice() == expected {
            return diagnostics;
        }
        last_causes = diagnostics.causes;
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("diagnostics for `{id}` did not settle to {expected:?}; last causes: {last_causes:?}");
}

#[tokio::test]
async fn two_runs_carry_distinct_per_run_causes() {
    let root = temp_run_dir("diagnostics-two-causes");
    let _guard = TempGuard(root.clone());
    let generators = root.join("generators");
    let sentinel = format!("diag-sentinel-{}", uuid::Uuid::now_v7().simple());
    write_fail_generator(&generators, "diag-fail", &sentinel, None);
    write_budget_generator(&generators, "diag-budget");
    let service = test_service(vec![generators], root.join("runs"));

    // Run one fails fresh: the only retained cause is the engine completion.
    let first = service
        .start_run(fail_start("diag-fail"))
        .await
        .expect("first run should start");
    let snapshot = wait_for_terminal_snapshot(&service, &first).await;
    assert_eq!(snapshot.state, RunStatus::Failed);

    // Run two reserves an id over a stale incomplete directory: admission
    // wipes it (mailbox preserved) and the snapshot carries that cleanup
    // evidence into the retained record alongside the engine cause.
    let reserved = format!("diag-stale-{}", uuid::Uuid::now_v7().simple());
    let stale = root.join("runs").join(&reserved);
    std::fs::create_dir_all(stale.join("meta").join("control"))
        .expect("stale incomplete directory should be planted");
    let second = service
        .start_run_with_id(fail_start("diag-budget"), Some(reserved.clone()))
        .await
        .expect("second run should start");
    assert_eq!(second, reserved);
    let snapshot = wait_for_terminal_snapshot(&service, &second).await;
    assert_eq!(snapshot.state, RunStatus::Failed);

    let first_diag = wait_for_causes(&service, &first, &[RunDiagnosticCause::EngineFailed]).await;
    let second_diag = wait_for_causes(
        &service,
        &second,
        &[
            RunDiagnosticCause::AdmissionStaleIncompleteWiped,
            RunDiagnosticCause::EngineStep,
        ],
    )
    .await;
    assert_eq!(first_diag.run_id, first);
    assert_eq!(second_diag.run_id, second);
    assert_eq!(first_diag.causes, vec![RunDiagnosticCause::EngineFailed]);
    assert_eq!(
        second_diag.causes,
        vec![
            RunDiagnosticCause::AdmissionStaleIncompleteWiped,
            RunDiagnosticCause::EngineStep,
        ]
    );
    assert!(
        !second_diag
            .causes
            .contains(&RunDiagnosticCause::EngineFailed),
        "budget exhaustion must keep its step classification: {second_diag:?}"
    );
    assert_ne!(
        first_diag.causes, second_diag.causes,
        "per-run diagnostics must correlate with the authenticated run"
    );
}

#[tokio::test]
async fn diagnostics_stay_out_of_public_error_and_event_surfaces() {
    let root = temp_run_dir("diagnostics-redaction");
    let _guard = TempGuard(root.clone());
    let generators = root.join("generators");
    // Failure content is generator-controlled and must not be echoed into
    // durable events or the operator diagnostics response.
    let sentinel = format!("diag-secret-{}-token", uuid::Uuid::now_v7().simple());
    write_fail_generator(&generators, "diag-fail", &sentinel, None);
    let service = test_service(vec![generators], root.join("runs"));
    let id = service
        .start_run(fail_start("diag-fail"))
        .await
        .expect("run should start");
    let snapshot = wait_for_terminal_snapshot(&service, &id).await;
    assert_eq!(snapshot.state, RunStatus::Failed);

    let diagnostics = wait_for_causes(&service, &id, &[RunDiagnosticCause::EngineFailed]).await;
    let rendered = serde_json::to_string(&diagnostics).expect("diagnostics must serialize");
    assert!(
        rendered.contains("engine_failed"),
        "diagnostics must carry the static cause: {rendered}"
    );
    assert!(
        !rendered.contains(&sentinel),
        "diagnostics must not repeat error details: {rendered}"
    );

    // Public surfaces never gain the retained causes: the journal (the
    // durable event source), the snapshot, and the subscribed event stream
    // carry no diagnostic categories.
    let journal = read_journal_string(&service, id.clone()).await;
    assert!(
        !journal.contains(&sentinel),
        "journal must not echo generator-controlled failure content: {journal}"
    );
    assert!(
        journal.contains("fail step reached"),
        "the failure event keeps its static diagnostic: {journal}"
    );
    for cause in [
        "engine_failed",
        "engine_step",
        "admission_stale_incomplete_wiped",
        "admission_meta_cleanup_not_empty",
        "admission_meta_cleanup_denied",
        "admission_meta_cleanup_failed",
        "admission_run_cleanup_not_empty",
        "admission_run_cleanup_denied",
        "admission_run_cleanup_failed",
    ] {
        assert!(
            !journal.contains(cause),
            "journal must not carry {cause}: {journal}"
        );
    }
    assert!(
        !journal.contains("admission_stale_incomplete_wiped"),
        "journal: {journal}"
    );
    let snapshot_json = serde_json::to_string(&snapshot).expect("snapshot must serialize");
    assert!(!snapshot_json.contains(&sentinel));
    for cause in [
        "engine_failed",
        "engine_step",
        "admission_stale_incomplete_wiped",
        "admission_meta_cleanup_not_empty",
        "admission_meta_cleanup_denied",
        "admission_meta_cleanup_failed",
        "admission_run_cleanup_not_empty",
        "admission_run_cleanup_denied",
        "admission_run_cleanup_failed",
    ] {
        assert!(
            !snapshot_json.contains(cause),
            "snapshot must not carry {cause}"
        );
    }
    assert!(!snapshot_json.contains("diagnostics"));
    let mut stream = service
        .subscribe(id.clone())
        .await
        .expect("events should subscribe");
    let mut frames = Vec::new();
    while let Some(event) = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        futures_util::StreamExt::next(&mut stream),
    )
    .await
    .expect("event stream must terminate")
    {
        frames.push(serde_json::to_string(&event).expect("event must serialize"));
    }
    assert!(!frames.is_empty(), "a failed run must have events");
    let events = frames.join("\n");
    assert!(
        !events.contains(&sentinel),
        "event stream must not echo generator-controlled failure content: {events}"
    );
    for cause in [
        "engine_failed",
        "engine_step",
        "admission_stale_incomplete_wiped",
        "admission_meta_cleanup_not_empty",
        "admission_meta_cleanup_denied",
        "admission_meta_cleanup_failed",
        "admission_run_cleanup_not_empty",
        "admission_run_cleanup_denied",
        "admission_run_cleanup_failed",
    ] {
        assert!(
            !events.contains(cause),
            "events must not carry {cause}: {events}"
        );
    }

    // Errors stay redacted too: an unknown run fails as not-found without
    // echoing journal content or the sentinel.
    let error = service
        .run_diagnostics("diag-no-such-run")
        .await
        .expect_err("unknown run must fail");
    assert!(
        matches!(error, api::ApiError::NotFound { .. }),
        "unknown run must be not-found, got: {error}"
    );
    let rendered = error.to_string();
    assert!(!rendered.contains(&sentinel));
    assert!(!rendered.contains("engine_failed"));
}

#[tokio::test]
async fn fail_reason_categories_are_static_in_service_failure_evidence() {
    let root = temp_run_dir("fail-reason-evidence");
    let _guard = TempGuard(root.clone());
    let generators = root.join("generators");
    let cases = [
        (
            "fail-assertion",
            "assertion",
            "fail step reached: assertion failed",
        ),
        (
            "fail-rejected",
            "rejected",
            "fail step reached: input rejected",
        ),
    ];
    let secrets =
        cases.map(|(id, _, _)| format!("failure-content-{}-{id}", uuid::Uuid::now_v7().simple()));
    for ((id, reason, _), content) in cases.into_iter().zip(&secrets) {
        write_fail_generator(&generators, id, content, Some(reason));
    }
    let service = test_service(vec![generators], root.join("runs"));

    for ((id, _, expected), secret) in cases.into_iter().zip(&secrets) {
        let run_id = service
            .start_run(fail_start(id))
            .await
            .expect("run should start");
        let snapshot = wait_for_terminal_snapshot(&service, &run_id).await;
        assert_eq!(snapshot.state, RunStatus::Failed);

        let journal = read_journal_string(&service, run_id.clone()).await;
        assert!(
            journal.contains(expected),
            "journal must retain the safe category: {journal}"
        );
        assert!(
            !journal.contains(secret),
            "journal leaked fail content: {journal}"
        );

        let snapshot_json = serde_json::to_string(&snapshot).expect("snapshot must serialize");
        assert!(
            !snapshot_json.contains(secret),
            "snapshot leaked fail content: {snapshot_json}"
        );

        let mut stream = service
            .subscribe(run_id.clone())
            .await
            .expect("events should subscribe");
        let mut events = Vec::new();
        while let Some(event) = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            futures_util::StreamExt::next(&mut stream),
        )
        .await
        .expect("event stream must terminate")
        {
            events.push(serde_json::to_string(&event).expect("event must serialize"));
        }
        let events = events.join("\n");
        assert!(
            events.contains(expected),
            "event stream must retain safe category: {events}"
        );
        assert!(
            !events.contains(secret),
            "event stream leaked fail content: {events}"
        );
    }
}

#[tokio::test]
async fn fail_unknown_reason_is_rejected_without_echo_during_execution() {
    let root = temp_run_dir("fail-reason-invalid");
    let _guard = TempGuard(root.clone());
    let generators = root.join("generators");
    let secret = format!("invalid-fail-reason-{}", uuid::Uuid::now_v7().simple());
    write_fail_generator(&generators, "fail-invalid", &secret, Some(&secret));
    let service = test_service(vec![generators], root.join("runs"));

    let run_id = service
        .start_run(fail_start("fail-invalid"))
        .await
        .expect("the executor rejects unknown reason labels safely");
    let snapshot = wait_for_terminal_snapshot(&service, &run_id).await;
    assert_eq!(snapshot.state, RunStatus::Failed);
    let journal = read_journal_string(&service, run_id.clone()).await;
    assert!(
        journal.contains("invalid fail params"),
        "the failure stays diagnosable: {journal}"
    );
    assert!(
        !journal.contains(&secret),
        "journal leaked an arbitrary reason: {journal}"
    );
    let snapshot_json = serde_json::to_string(&snapshot).expect("snapshot must serialize");
    assert!(!snapshot_json.contains(&secret));
    let mut stream = service
        .subscribe(run_id)
        .await
        .expect("events should subscribe");
    let mut events = Vec::new();
    while let Some(event) = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        futures_util::StreamExt::next(&mut stream),
    )
    .await
    .expect("event stream must terminate")
    {
        events.push(serde_json::to_string(&event).expect("event must serialize"));
    }
    let events = events.join("\n");
    assert!(
        events.contains("invalid fail params"),
        "failure must stay diagnosable: {events}"
    );
    assert!(
        !events.contains(&secret),
        "event stream leaked an arbitrary reason: {events}"
    );
}

// --- Typed wipe-site cleanup failure diagnostics (auditor seq 721) ---

/// The wipe-site classifier maps typed `io::ErrorKind` to fixed per-site
/// categories without carrying displays: `NotFound` is already clean, two
/// different kinds at the same site map to different causes, and the same
/// kind at different sites maps to different causes.
#[test]
fn cleanup_remove_cause_classifies_typed_kinds_per_site() {
    use crate::run_dirs::cleanup_remove_cause;
    use api::RunDiagnosticCause::*;
    // `NotFound` is already gone: not a failure, no diagnostic.
    assert_eq!(
        cleanup_remove_cause(true, std::io::ErrorKind::NotFound),
        None
    );
    assert_eq!(
        cleanup_remove_cause(false, std::io::ErrorKind::NotFound),
        None
    );
    // Same site, different kinds: distinct causes.
    let meta_denied = cleanup_remove_cause(true, std::io::ErrorKind::PermissionDenied)
        .expect("permission failure must classify");
    let meta_not_empty = cleanup_remove_cause(true, std::io::ErrorKind::DirectoryNotEmpty)
        .expect("non-empty failure must classify");
    assert_eq!(meta_denied, AdmissionMetaCleanupDenied);
    assert_eq!(meta_not_empty, AdmissionMetaCleanupNotEmpty);
    assert_ne!(
        meta_denied, meta_not_empty,
        "different kinds at the same site must be distinguishable"
    );
    // Same kind, different sites: distinct causes.
    let run_denied = cleanup_remove_cause(false, std::io::ErrorKind::PermissionDenied)
        .expect("run permission failure must classify");
    assert_eq!(run_denied, AdmissionRunCleanupDenied);
    assert_ne!(
        meta_denied, run_denied,
        "same kind at different sites must be distinguishable"
    );
    // Unmapped kinds collapse to the fixed per-site `Failed` category,
    // never to a display string.
    assert_eq!(
        cleanup_remove_cause(true, std::io::ErrorKind::Other),
        Some(AdmissionMetaCleanupFailed)
    );
    assert_eq!(
        cleanup_remove_cause(false, std::io::ErrorKind::Other),
        Some(AdmissionRunCleanupFailed)
    );
    // Serialized causes carry only the static snake_case category.
    let rendered = serde_json::to_string(&meta_denied).expect("cause must serialize");
    assert_eq!(rendered, "\"admission_meta_cleanup_denied\"");
    assert!(!rendered.contains("permission"));
}

/// The same wipe-site removal, exercised directly with two injected kinds,
/// warns locally with the stable code plus actionable context (operation,
/// site, host paths, safe OS cause) and returns distinct causes. Raw error
/// displays and secret content never reach the log; public outputs carry
/// only the typed causes.
#[test]
fn same_wipe_site_warns_redacted_for_each_injected_kind() {
    use crate::run_dirs::{inject_cleanup_remove_failure, try_remove_empty_dir};
    use camino::Utf8PathBuf;

    let root = temp_run_dir("diagnostics-wipe-site-redacted");
    let _guard = TempGuard(root.clone());
    // Two affected objects: the same injected kind at different run dirs
    // must be distinguishable by host path alongside the kind.
    let run_dir = root.join(format!("run-wipe-a-{}", uuid::Uuid::now_v7().simple()));
    let run_dir_b = root.join(format!("run-wipe-b-{}", uuid::Uuid::now_v7().simple()));
    std::fs::create_dir_all(run_dir.as_std_path()).expect("run dir should exist");
    std::fs::create_dir_all(run_dir_b.as_std_path()).expect("run dir B should exist");
    // Planted secret content: file bytes that must never reach the log even
    // though the surrounding host paths do. The wipe removal never reads
    // file content, so any sentinel leak would be a logging defect.
    let secret = format!("wipe-secret-{}-token", uuid::Uuid::now_v7().simple());
    std::fs::write(run_dir.join("secret.txt"), secret.as_bytes())
        .expect("secret content should be planted");
    std::fs::write(run_dir_b.join("secret.txt"), secret.as_bytes())
        .expect("secret content should be planted");
    let _ = Utf8PathBuf::from(secret.clone());

    let collected = crate::tests::cancel_observation::ObservationDiagnostics::default();
    let _subscriber = tracing::subscriber::set_default(collected.clone());

    // First kind at the meta site.
    inject_cleanup_remove_failure(&run_dir, true, std::io::ErrorKind::PermissionDenied);
    let first = try_remove_empty_dir(&run_dir.join("meta"), true, &run_dir);
    assert_eq!(first, Some(RunDiagnosticCause::AdmissionMetaCleanupDenied));

    // Second kind at the SAME site: same object, different cause.
    inject_cleanup_remove_failure(&run_dir, true, std::io::ErrorKind::DirectoryNotEmpty);
    let second = try_remove_empty_dir(&run_dir.join("meta"), true, &run_dir);
    assert_eq!(
        second,
        Some(RunDiagnosticCause::AdmissionMetaCleanupNotEmpty)
    );
    assert_ne!(first, second, "same site must distinguish kinds");

    // Same kind at a DIFFERENT object: same cause, different host path.
    inject_cleanup_remove_failure(&run_dir_b, true, std::io::ErrorKind::PermissionDenied);
    let third = try_remove_empty_dir(&run_dir_b.join("meta"), true, &run_dir_b);
    assert_eq!(third, Some(RunDiagnosticCause::AdmissionMetaCleanupDenied));
    assert_eq!(first, third, "same kind must map to the same cause");

    // `NotFound` injection is already clean: no warn, no diagnostic.
    inject_cleanup_remove_failure(&run_dir, true, std::io::ErrorKind::NotFound);
    assert_eq!(
        try_remove_empty_dir(&run_dir.join("meta"), true, &run_dir),
        None
    );

    let events = collected.0.lock().unwrap().join("\n");
    assert!(
        events.contains("admission_meta_cleanup_denied"),
        "denied warn must carry its static code: {events:?}"
    );
    assert!(
        events.contains("admission_meta_cleanup_not_empty"),
        "not-empty warn must carry its static code: {events:?}"
    );
    // Actionable local context: fixed operation/site labels, affected host
    // paths for both objects, and safe distinguishable causes. Public
    // outputs still carry only the typed causes (asserted via return
    // values above); these fields are local-log only.
    for needle in [
        "admission_cleanup_remove_empty_dir",
        "site",
        "meta",
        "failure_kind",
        "os_code",
        "operation",
        "PermissionDenied",
        "DirectoryNotEmpty",
    ] {
        assert!(
            events.contains(needle),
            "log must carry {needle}: {events:?}"
        );
    }
    assert!(
        events.contains(run_dir.as_str()),
        "log must identify the affected run dir: {events:?}"
    );
    assert!(
        events.contains(run_dir_b.as_str()),
        "log must distinguish the second affected run dir: {events:?}"
    );
    // Secrets and raw displays never reach the log.
    assert!(
        !events.contains(&secret),
        "log must not carry secret file content: {events:?}"
    );
}

#[test]
fn wipe_warn_sanitizes_credential_like_path_segment() {
    // Regression for the secret-path leak: a credential-like cleanup path
    // component carrying a sentinel must be sanitized, while the safe run
    // parent, operation, cause, and stable code remain visible.
    use crate::run_dirs::{inject_cleanup_remove_failure, try_remove_empty_dir};

    let root = temp_run_dir("diagnostics-wipe-sanitize");
    let _guard = TempGuard(root.clone());
    let safe_tag = uuid::Uuid::now_v7().simple().to_string();
    let secret_tag = uuid::Uuid::now_v7().simple().to_string();
    let secret_component = format!("credential-SENTINEL_SECRET_{secret_tag}");
    let secret_value = format!("SENTINEL_SECRET_{secret_tag}");
    let run_dir = root.join(format!("run-{safe_tag}"));
    std::fs::create_dir_all(run_dir.as_std_path()).expect("run dir should exist");
    let sensitive_path = run_dir.join(&secret_component);
    std::fs::create_dir_all(sensitive_path.as_std_path()).expect("sensitive dir should exist");

    let collected = crate::tests::cancel_observation::ObservationDiagnostics::default();
    let _subscriber = tracing::subscriber::set_default(collected.clone());

    inject_cleanup_remove_failure(&run_dir, true, std::io::ErrorKind::PermissionDenied);
    let cause = try_remove_empty_dir(&sensitive_path, true, &run_dir);
    assert_eq!(
        cause,
        Some(RunDiagnosticCause::AdmissionMetaCleanupDenied),
        "sanitized warn must keep the typed cause"
    );

    let events = collected.0.lock().unwrap().join("\n");
    assert!(
        events.contains("admission_meta_cleanup_denied"),
        "sanitized warn must keep its static code: {events:?}"
    );
    for needle in [
        "admission_cleanup_remove_empty_dir",
        "site",
        "meta",
        "failure_kind",
        "os_code",
        "operation",
        &safe_tag,
        "[REDACTED]",
    ] {
        assert!(
            events.contains(needle),
            "log must carry {needle}: {events:?}"
        );
    }
    assert!(
        !events.contains(&secret_value),
        "credential-like path value must never reach the log: {events:?}"
    );
    assert!(
        !events.contains("SENTINEL_SECRET"),
        "credential text must never reach the log: {events:?}"
    );
    assert!(
        !events.contains(&secret_component),
        "raw credential segment must be sanitized: {events:?}"
    );
    // Assignment values may contain spaces and path separators. Hide the
    // complete suffix rather than logging the free-text redactor's first
    // token and leaking the remainder.
    let token_secret = format!("SENTINEL_TOKEN_{secret_tag}");
    let token_path = run_dir
        .join(format!("token=abc {token_secret} SENTINEL_SUFFIX"))
        .join("file");
    inject_cleanup_remove_failure(&run_dir, true, std::io::ErrorKind::PermissionDenied);
    let _ = try_remove_empty_dir(&token_path, true, &run_dir);
    let events = collected.0.lock().unwrap().join("\n");
    assert!(
        !events.contains(&token_secret),
        "assignment value must never reach the log: {events:?}"
    );
    assert!(
        !events.contains("SENTINEL_SUFFIX"),
        "assignment suffix must never reach the log: {events:?}"
    );
    assert!(
        events.contains("[REDACTED]"),
        "sensitive path must remain visibly redacted: {events:?}"
    );
}

/// Two separate runs inject two different error kinds at the SAME cleanup
/// removal site (the stale-incomplete meta empty-dir removal). The
/// bearer-protected diagnostics for each run carry the shared wiped-contents
/// cause plus their own typed failure cause, so the runs are distinguishable
/// by cause while journals, snapshots, events, and the response stay
/// redacted. No permission or chmod tricks are used: injection is a
/// per-run-path one-shot fault.
#[tokio::test]
async fn same_cleanup_site_failures_distinguish_kinds_per_run() {
    use crate::run_dirs::inject_cleanup_remove_failure;

    let root = temp_run_dir("diagnostics-cleanup-per-run");
    let _guard = TempGuard(root.clone());
    let generators = root.join("generators");
    let sentinel = format!(
        "diag-cleanup-secret-{}-token",
        uuid::Uuid::now_v7().simple()
    );
    write_fail_generator(&generators, "diag-fail", &sentinel, None);
    let service = test_service(vec![generators], root.join("runs"));

    // Both stale directories are incomplete without a cancel mailbox, so the
    // wipe reaches the empty-directory removal site (`keep_missing`). Each
    // run plants a different injected kind at the SAME meta site.
    let reserved_a = format!("diag-cleanup-a-{}", uuid::Uuid::now_v7().simple());
    let stale_a = root.join("runs").join(&reserved_a);
    std::fs::create_dir_all(stale_a.as_std_path()).expect("stale A should be planted");
    std::fs::write(stale_a.join("partial.txt"), b"stale-a").expect("stale A content");
    inject_cleanup_remove_failure(&stale_a, true, std::io::ErrorKind::PermissionDenied);

    let reserved_b = format!("diag-cleanup-b-{}", uuid::Uuid::now_v7().simple());
    let stale_b = root.join("runs").join(&reserved_b);
    std::fs::create_dir_all(stale_b.as_std_path()).expect("stale B should be planted");
    std::fs::write(stale_b.join("partial.txt"), b"stale-b").expect("stale B content");
    inject_cleanup_remove_failure(&stale_b, true, std::io::ErrorKind::DirectoryNotEmpty);

    let id_a = service
        .start_run_with_id(fail_start("diag-fail"), Some(reserved_a.clone()))
        .await
        .expect("run A should start");
    assert_eq!(id_a, reserved_a);
    let id_b = service
        .start_run_with_id(fail_start("diag-fail"), Some(reserved_b.clone()))
        .await
        .expect("run B should start");
    assert_eq!(id_b, reserved_b);

    let snapshot_a = wait_for_terminal_snapshot(&service, &id_a).await;
    assert_eq!(snapshot_a.state, RunStatus::Failed);
    let snapshot_b = wait_for_terminal_snapshot(&service, &id_b).await;
    assert_eq!(snapshot_b.state, RunStatus::Failed);

    // Settlement records the engine completion cause in the same step as
    // the terminal state, but the snapshot can observe the durable journal
    // before the in-memory record update lands under load: poll for the
    // expected per-run causes instead of asserting a single read.
    let diag_a = wait_for_causes(
        &service,
        &id_a,
        &[
            RunDiagnosticCause::AdmissionStaleIncompleteWiped,
            RunDiagnosticCause::AdmissionMetaCleanupDenied,
            RunDiagnosticCause::EngineFailed,
        ],
    )
    .await;
    let diag_b = wait_for_causes(
        &service,
        &id_b,
        &[
            RunDiagnosticCause::AdmissionStaleIncompleteWiped,
            RunDiagnosticCause::AdmissionMetaCleanupNotEmpty,
            RunDiagnosticCause::EngineFailed,
        ],
    )
    .await;
    assert_eq!(diag_a.run_id, id_a);
    assert_eq!(diag_b.run_id, id_b);

    // Each run carries the shared wiped-contents cause plus its own typed
    // failure cause at the same site, in admission order before the engine
    // completion cause.
    assert_eq!(
        diag_a.causes,
        vec![
            RunDiagnosticCause::AdmissionStaleIncompleteWiped,
            RunDiagnosticCause::AdmissionMetaCleanupDenied,
            RunDiagnosticCause::EngineFailed,
        ],
        "run A must carry its injected kind: {diag_a:?}"
    );
    assert_eq!(
        diag_b.causes,
        vec![
            RunDiagnosticCause::AdmissionStaleIncompleteWiped,
            RunDiagnosticCause::AdmissionMetaCleanupNotEmpty,
            RunDiagnosticCause::EngineFailed,
        ],
        "run B must carry its injected kind: {diag_b:?}"
    );
    assert_ne!(
        diag_a.causes, diag_b.causes,
        "same site with different kinds must be distinguishable per run"
    );

    // Redaction: the response carries only static categories, never the
    // stale path, the sentinel, or raw error text.
    for diag in [&diag_a, &diag_b] {
        let rendered = serde_json::to_string(diag).expect("diagnostics must serialize");
        assert!(
            !rendered.contains(&sentinel),
            "response must not leak secrets: {rendered}"
        );
        assert!(
            !rendered.contains("partial.txt"),
            "response must not leak paths: {rendered}"
        );
        assert!(
            !rendered.contains("permission") && !rendered.contains("PermissionDenied"),
            "response must not leak kind displays: {rendered}"
        );
    }
    let rendered_a = serde_json::to_string(&diag_a).expect("diag A must serialize");
    assert!(rendered_a.contains("admission_meta_cleanup_denied"));
    assert!(!rendered_a.contains("admission_meta_cleanup_not_empty"));
    let rendered_b = serde_json::to_string(&diag_b).expect("diag B must serialize");
    assert!(rendered_b.contains("admission_meta_cleanup_not_empty"));
    assert!(!rendered_b.contains("admission_meta_cleanup_denied"));

    // Public surfaces stay clean for both runs: journals carry their own
    // failure detail (including the sentinel) but never the static
    // diagnostic categories.
    for (id, snapshot) in [(&id_a, &snapshot_a), (&id_b, &snapshot_b)] {
        let journal = read_journal_string(&service, (*id).clone()).await;
        for cause in [
            "admission_stale_incomplete_wiped",
            "admission_meta_cleanup_denied",
            "admission_meta_cleanup_not_empty",
        ] {
            assert!(
                !journal.contains(cause),
                "journal must not carry {cause} for {id}"
            );
        }
        let snapshot_json = serde_json::to_string(snapshot).expect("snapshot must serialize");
        assert!(!snapshot_json.contains("admission_meta_cleanup"));
        assert!(!snapshot_json.contains("admission_stale_incomplete_wiped"));
        assert!(!snapshot_json.contains("diagnostics"));
    }
}

/// External-operation completion-record append failures are a static,
/// run-scoped cause: the same underlying step outcome with a failing append
/// gains `engine_operation_completion_record_failed` on the authenticated
/// diagnostics route, while a normal append does not. Step error,
/// settlement, journal, snapshot, and event surfaces are unchanged and stay
/// redacted (no paths, ids, displays, outcome content, or user text).
#[tokio::test]
async fn operation_completion_record_failure_is_static_run_scoped_cause() {
    let root = temp_run_dir("diagnostics-completion-record");
    let _guard = TempGuard(root.clone());
    let generators = root.join("generators");
    let sentinel = format!("diag-completion-{}-token", uuid::Uuid::now_v7().simple());
    let tag = uuid::Uuid::now_v7().simple().to_string();
    let secret_url =
        format!("https://example.test/search?token=SENTINEL-SECRET-{tag}&trace={sentinel}");
    let body = format!("generator-body-{tag} {sentinel} {secret_url}");
    write_http_denied_generator(&generators, "diag-http", &secret_url, &body);
    let service = test_service(vec![generators], root.join("runs"));
    let control_id = format!("diag-completion-control-{}", uuid::Uuid::now_v7().simple());
    let injected_id = format!("diag-completion-injected-{}", uuid::Uuid::now_v7().simple());
    let _injection =
        engine::RunContext::inject_operation_completion_record_failure_for_test(&injected_id);
    let http_start = || StartRun {
        generator_id: "diag-http".into(),
        inputs: BTreeMap::new(),
        ..Default::default()
    };
    let control = service
        .start_run_with_id(http_start(), Some(control_id.clone()))
        .await
        .expect("control run should start");
    assert_eq!(control, control_id);
    let injected = service
        .start_run_with_id(http_start(), Some(injected_id.clone()))
        .await
        .expect("injected run should start");
    assert_eq!(injected, injected_id);
    let control_snapshot = wait_for_terminal_snapshot(&service, &control).await;
    assert_eq!(control_snapshot.state, RunStatus::Failed);
    let injected_snapshot = wait_for_terminal_snapshot(&service, &injected).await;
    assert_eq!(injected_snapshot.state, RunStatus::Failed);
    assert_eq!(
        control_snapshot.state, injected_snapshot.state,
        "fault injection must not change settlement"
    );
    assert_eq!(
        control_snapshot.step_summaries, injected_snapshot.step_summaries,
        "completion-record failure must not change the step-level error"
    );
    let control_diag =
        wait_for_causes(&service, &control, &[RunDiagnosticCause::EngineFailed]).await;
    assert_eq!(control_diag.causes, vec![RunDiagnosticCause::EngineFailed]);
    let injected_after = wait_for_causes(
        &service,
        &injected,
        &[
            RunDiagnosticCause::EngineOperationCompletionRecordFailed,
            RunDiagnosticCause::EngineFailed,
        ],
    )
    .await;
    assert_eq!(
        injected_after.run_id, injected,
        "diagnostics must correlate with the authenticated run"
    );
    assert!(
        injected_after
            .causes
            .contains(&RunDiagnosticCause::EngineOperationCompletionRecordFailed),
        "append failure must be visible as a distinct static cause: {injected_after:?}"
    );
    let control_after = service
        .run_diagnostics(&control)
        .await
        .expect("control diagnostics should load");
    assert_eq!(
        control_after.causes,
        vec![RunDiagnosticCause::EngineFailed],
        "normal append must stay without the completion-record cause: {control_after:?}"
    );
    assert_ne!(
        control_after.causes, injected_after.causes,
        "same step outcome must differ only by the injected cause"
    );
    let rendered = serde_json::to_string(&injected_after).expect("diagnostics must serialize");
    assert!(
        rendered.contains("engine_operation_completion_record_failed"),
        "diagnostics must carry the static cause: {rendered}"
    );
    for leaked in [
        sentinel.as_str(),
        tag.as_str(),
        "boom",
        secret_url.as_str(),
        "SENTINEL-SECRET",
        body.as_str(),
    ] {
        assert!(
            !rendered.contains(leaked),
            "diagnostics must not repeat untrusted text {leaked:?}: {rendered}"
        );
    }
    assert_eq!(control_snapshot.state, RunStatus::Failed);
    assert_eq!(injected_snapshot.state, RunStatus::Failed);
    for (id, snapshot) in [
        (&control, &control_snapshot),
        (&injected, &injected_snapshot),
    ] {
        let journal = read_journal_string(&service, (*id).clone()).await;
        assert!(
            !journal.contains("engine_operation_completion_record_failed"),
            "journal must not carry the diagnostic cause for {id}: {journal}"
        );
        assert!(
            !journal.contains(&sentinel),
            "journal must not echo generator-controlled failure content for {id}"
        );
        assert!(
            !journal.contains("SENTINEL-SECRET"),
            "journal must not echo credential content for {id}: {journal}"
        );
        let snapshot_json = serde_json::to_string(snapshot).expect("snapshot must serialize");
        assert!(
            !snapshot_json.contains("engine_operation_completion_record_failed"),
            "snapshot must not carry the diagnostic cause for {id}"
        );
        assert!(!snapshot_json.contains(&sentinel));
        assert!(!snapshot_json.contains("SENTINEL-SECRET"));
        assert!(!snapshot_json.contains("diagnostics"));
        let mut stream = service
            .subscribe((*id).clone())
            .await
            .expect("events should subscribe");
        let mut frames = Vec::new();
        while let Some(event) = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            futures_util::StreamExt::next(&mut stream),
        )
        .await
        .expect("event stream must terminate")
        {
            frames.push(serde_json::to_string(&event).expect("event must serialize"));
        }
        assert!(!frames.is_empty(), "a failed run must have events");
        let events = frames.join("\n");
        assert!(
            !events.contains("engine_operation_completion_record_failed"),
            "events must not carry the diagnostic cause for {id}: {events}"
        );
        assert!(
            !events.contains(&sentinel),
            "event stream must not echo generator-controlled failure content for {id}"
        );
        assert!(
            !events.contains("SENTINEL-SECRET"),
            "event stream must not echo credential content for {id}"
        );
    }
}

/// Cancel scan I/O failure warns with a classified cause and a sanitized
/// mailbox object while failing closed. A regular file squatting at the
/// control-dir path forces `read_dir` to fail deterministically (no chmod),
/// so the scan returns an I/O error and `has_pending` assumes pending.
#[test]
fn cancel_scan_io_warn_carries_kind_and_object() {
    use crate::run_dirs::{control_dir, has_pending_cancel_control, list_pending_cancel_controls};

    let root = temp_run_dir("diagnostics-cancel-scan-io");
    let _guard = TempGuard(root.clone());
    let run_dir = root.join(format!("run-{}", uuid::Uuid::now_v7().simple()));
    let control = control_dir(&run_dir);
    std::fs::create_dir_all(control.parent().expect("control must have a parent"))
        .expect("meta dir should exist");
    // A file at the mailbox path makes the scan fail with a classified I/O
    // error instead of returning an empty mailbox.
    std::fs::write(control.as_std_path(), b"not-a-directory")
        .expect("control file should be planted");

    let collected = crate::tests::cancel_observation::ObservationDiagnostics::default();
    let _subscriber = tracing::subscriber::set_default(collected.clone());

    let error = list_pending_cancel_controls(&run_dir).expect_err("scan must fail");
    assert!(
        matches!(error, crate::types::ServiceError::Io(_)),
        "scan I/O failure must stay an I/O error: {error:?}"
    );
    // Fail-closed: an unscannable mailbox reads as pending.
    assert!(
        has_pending_cancel_control(&run_dir),
        "failed scan must assume pending"
    );

    let events = collected.0.lock().unwrap().join("\n");
    for needle in [
        "cancel_control_scan_failed",
        "cancel_scan_directory",
        "operation",
        "object",
        "failure_kind",
        "os_code",
    ] {
        assert!(
            events.contains(needle),
            "scan warn must carry {needle}: {events:?}"
        );
    }
    let sanitized = policy::sanitize_diagnostic_value(control.as_str());
    assert!(
        events.contains(&sanitized),
        "scan warn must identify the sanitized mailbox: {events:?}"
    );
}

/// Malformed controls and non-file temps are reaped with static causes and
/// sanitized objects; legitimate behavior (empty pending, removal) is
/// unchanged.
#[test]
fn cancel_malformed_and_nonfile_reaps_carry_cause() {
    use crate::run_dirs::{control_dir, list_pending_cancel_controls};

    let root = temp_run_dir("diagnostics-cancel-malformed");
    let _guard = TempGuard(root.clone());
    let run_dir = root.join(format!("run-{}", uuid::Uuid::now_v7().simple()));
    let control = control_dir(&run_dir);
    std::fs::create_dir_all(control.as_std_path()).expect("control dir should exist");
    // Unparseable control: never journals, reaped as foreign damage.
    let operation_id = uuid::Uuid::now_v7().to_string();
    let unparseable = control.join(format!("cancel-{operation_id}.json"));
    std::fs::write(unparseable.as_std_path(), b"{not json").expect("damage should plant");
    // Non-file temp squatting on a temp name: removed as a directory.
    let nonfile_temp = control.join(".cancel-stale.tmp");
    std::fs::create_dir(nonfile_temp.as_std_path()).expect("non-file temp should plant");

    let collected = crate::tests::cancel_observation::ObservationDiagnostics::default();
    let _subscriber = tracing::subscriber::set_default(collected.clone());

    let pending = list_pending_cancel_controls(&run_dir).expect("damage must not fail the scan");
    assert!(pending.is_empty(), "damage must never list as pending");
    assert!(!unparseable.exists(), "unparseable control must be reaped");
    assert!(!nonfile_temp.exists(), "non-file temp must be reaped");

    let events = collected.0.lock().unwrap().join("\n");
    for needle in [
        "cancel_control_unparseable_reap",
        "cancel_parse_control",
        "unparseable",
        "cancel_temp_non_file_entry",
        "directory",
        "foreign_cancel_control_reap",
        "operation",
        "object",
        "cause",
    ] {
        assert!(
            events.contains(needle),
            "reap warn must carry {needle}: {events:?}"
        );
    }
}

/// Cancel warnings sanitize credential-like host path segments while keeping
/// the stable code, operation, and safe cause visible.
#[test]
fn cancel_warns_redact_credential_path_segment() {
    use crate::run_dirs::{control_dir, list_pending_cancel_controls};

    let root = temp_run_dir("diagnostics-cancel-redact");
    let _guard = TempGuard(root.clone());
    let secret_tag = uuid::Uuid::now_v7().simple().to_string();
    let secret_value = format!("SENTINEL_SECRET_{secret_tag}");
    let secret_component = format!("credential-{secret_value}");
    let run_dir = root.join(format!("run-{}", uuid::Uuid::now_v7().simple()));
    let sensitive = run_dir.join(&secret_component).join("child");
    std::fs::create_dir_all(sensitive.as_std_path()).expect("sensitive dir should exist");
    // File at the mailbox path forces a classified I/O warn whose object is
    // the sensitive path.
    let control = control_dir(&sensitive);
    std::fs::create_dir_all(control.parent().expect("control must have a parent"))
        .expect("meta dir should exist");
    std::fs::write(control.as_std_path(), b"not-a-directory")
        .expect("control file should be planted");

    let collected = crate::tests::cancel_observation::ObservationDiagnostics::default();
    let _subscriber = tracing::subscriber::set_default(collected.clone());

    let _ = list_pending_cancel_controls(&sensitive).expect_err("scan must fail");

    let events = collected.0.lock().unwrap().join("\n");
    assert!(
        events.contains("cancel_control_scan_failed"),
        "redacted warn must keep its code: {events:?}"
    );
    for needle in ["operation", "failure_kind", "os_code", "[REDACTED]"] {
        assert!(
            events.contains(needle),
            "redacted warn must carry {needle}: {events:?}"
        );
    }
    assert!(
        !events.contains(&secret_value),
        "credential path value must never reach the log: {events:?}"
    );
    assert!(
        !events.contains("SENTINEL_SECRET"),
        "credential marker must never reach the log: {events:?}"
    );
}

#[test]
fn unreadable_retention_directories_have_distinct_paths_and_os_causes() {
    let root = TempGuard(temp_run_dir("gc-read"));
    let diagnostics = crate::tests::cancel_observation::ObservationDiagnostics::default();
    let _subscriber = tracing::subscriber::set_default(diagnostics.clone());
    #[cfg(windows)]
    let mut locks = Vec::new();
    let journals = ["first", "second"].map(|id| {
        let run = root.0.join(id);
        std::fs::create_dir_all(&run).unwrap();
        let meta = crate::run_meta_dir(&run);
        let journal = meta.join("journal.jsonl");
        #[cfg(not(windows))]
        std::fs::write(meta, "not a directory").unwrap();
        // Windows can report a non-directory parent as NotFound (silently
        // skipped). Allow metadata inspection but deny the summary reader.
        #[cfg(windows)]
        {
            use std::os::windows::fs::OpenOptionsExt;
            std::fs::create_dir(meta).unwrap();
            std::fs::write(&journal, "{}\n").unwrap();
            locks.push(
                std::fs::File::options()
                    .read(true)
                    .share_mode(0)
                    .open(&journal)
                    .unwrap(),
            );
        }
        journal
    });
    assert!(
        crate::gc_run_directories(&root.0, 0, 0, false, 2)
            .unwrap()
            .is_empty()
    );
    let events = diagnostics.0.lock().unwrap();
    for journal in journals {
        // Some filesystems enforce sharing on the metadata probe itself.
        let (code, operation, error) = match std::fs::metadata(&journal) {
            Err(error) => (
                "retention_gc_journal_unreadable",
                "inspect_run_journal",
                error,
            ),
            Ok(_) => (
                "retention_gc_journal_invalid",
                "read_run_summary",
                std::fs::File::open(&journal).unwrap_err(),
            ),
        };
        assert!(
            events.iter().any(|e| e.contains(code)
                && e.contains(operation)
                && e.contains(journal.as_str())
                && e.contains(&format!("failure_kind=Some({:?})", error.kind()))
                && e.contains(&format!("os_code={:?}", error.raw_os_error()))),
            "{events:?}"
        );
    }
}
