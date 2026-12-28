use super::support::*;
use api::{RunDiagnosticCause, RunStatus, StartRun};
use camino::Utf8PathBuf;
use std::collections::BTreeMap;

/// Static diagnostic categories: the bearer-protected diagnostics response
/// carries them, durable and public surfaces never do.
const DIAGNOSTIC_CAUSES: [&str; 9] = [
    "engine_failed",
    "engine_step",
    "admission_stale_incomplete_wiped",
    "admission_meta_cleanup_not_empty",
    "admission_meta_cleanup_denied",
    "admission_meta_cleanup_failed",
    "admission_run_cleanup_not_empty",
    "admission_run_cleanup_denied",
    "admission_run_cleanup_failed",
];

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

/// Drains the subscribed event stream for `id` into its joined JSON frames.
async fn collect_events(service: &crate::LocalService, id: &str) -> String {
    let mut stream = service
        .subscribe(id.to_string())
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
    frames.join("\n")
}

/// Starts `generator_id`, waits for the terminal snapshot, and asserts the
/// run failed.
async fn start_failed_run(
    service: &crate::LocalService,
    generator_id: &str,
) -> (String, api::RunSnapshot) {
    let id = service
        .start_run(fail_start(generator_id))
        .await
        .expect("run should start");
    let snapshot = wait_for_terminal_snapshot(service, &id).await;
    assert_eq!(snapshot.state, RunStatus::Failed);
    (id, snapshot)
}

/// Starts `start` under the reserved id, waits for the terminal snapshot,
/// and asserts the run failed.
async fn start_reserved_failed_run(
    service: &crate::LocalService,
    start: StartRun,
    reserved: &str,
) -> (String, api::RunSnapshot) {
    let id = service
        .start_run_with_id(start, Some(reserved.to_string()))
        .await
        .expect("run should start");
    assert_eq!(id, reserved);
    let snapshot = wait_for_terminal_snapshot(service, &id).await;
    assert_eq!(snapshot.state, RunStatus::Failed);
    (id, snapshot)
}

/// Asserts a surface carries none of the caller's secret sentinels.
fn assert_no_secrets(surface: &str, label: &str, secrets: &[&str]) {
    for secret in secrets {
        assert!(
            !surface.contains(secret),
            "{label} must not echo {secret:?}: {surface}"
        );
    }
}

/// Asserts a durable or public surface carries neither the static
/// diagnostic categories nor any of the caller's secret sentinels.
fn assert_surface_redacted(surface: &str, label: &str, secrets: &[&str]) {
    assert_no_secrets(surface, label, secrets);
    for cause in DIAGNOSTIC_CAUSES {
        assert!(
            !surface.contains(cause),
            "{label} must not carry {cause}: {surface}"
        );
    }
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
    let (first, _) = start_failed_run(&service, "diag-fail").await;

    // Run two reserves an id over a stale incomplete directory: admission
    // wipes it (mailbox preserved) and the snapshot carries that cleanup
    // evidence into the retained record alongside the engine cause.
    let reserved = format!("diag-stale-{}", uuid::Uuid::now_v7().simple());
    let stale = root.join("runs").join(&reserved);
    std::fs::create_dir_all(stale.join("meta").join("control"))
        .expect("stale incomplete directory should be planted");
    let (second, _) =
        start_reserved_failed_run(&service, fail_start("diag-budget"), &reserved).await;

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
    let (id, snapshot) = start_failed_run(&service, "diag-fail").await;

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
        journal.contains("fail step reached"),
        "the failure event keeps its static diagnostic: {journal}"
    );
    assert_surface_redacted(&journal, "journal", &[&sentinel]);
    let snapshot_json = serde_json::to_string(&snapshot).expect("snapshot must serialize");
    assert!(!snapshot_json.contains("diagnostics"));
    assert_surface_redacted(&snapshot_json, "snapshot", &[&sentinel]);
    let events = collect_events(&service, &id).await;
    assert!(!events.is_empty(), "a failed run must have events");
    assert_surface_redacted(&events, "event stream", &[&sentinel]);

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
        let (run_id, snapshot) = start_failed_run(&service, id).await;

        let journal = read_journal_string(&service, run_id.clone()).await;
        assert!(
            journal.contains(expected),
            "journal must retain the safe category: {journal}"
        );
        assert_surface_redacted(&journal, "journal", &[secret.as_str()]);

        let snapshot_json = serde_json::to_string(&snapshot).expect("snapshot must serialize");
        assert_surface_redacted(&snapshot_json, "snapshot", &[secret.as_str()]);

        let events = collect_events(&service, &run_id).await;
        assert!(
            events.contains(expected),
            "event stream must retain safe category: {events}"
        );
        assert_surface_redacted(&events, "event stream", &[secret.as_str()]);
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

    let (run_id, snapshot) = start_failed_run(&service, "fail-invalid").await;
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
    let events = collect_events(&service, &run_id).await;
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
/// categories: `NotFound` is already clean, every kind maps to its site's
/// category, and unmapped kinds collapse to that site's `Failed` category.
#[test]
fn cleanup_remove_cause_classifies_typed_kinds_per_site() {
    use crate::run_dirs::cleanup_remove_cause;
    use api::RunDiagnosticCause::*;
    use std::io::ErrorKind;

    // `NotFound` is already gone at either site: not a failure, no diagnostic.
    for is_meta in [true, false] {
        assert_eq!(cleanup_remove_cause(is_meta, ErrorKind::NotFound), None);
    }
    // Each site maps each kind to its own fixed category; unmapped kinds
    // collapse to the site's `Failed` category, never to a display string.
    let cases = [
        (
            true,
            ErrorKind::PermissionDenied,
            AdmissionMetaCleanupDenied,
        ),
        (
            true,
            ErrorKind::DirectoryNotEmpty,
            AdmissionMetaCleanupNotEmpty,
        ),
        (true, ErrorKind::Other, AdmissionMetaCleanupFailed),
        (
            false,
            ErrorKind::PermissionDenied,
            AdmissionRunCleanupDenied,
        ),
        (
            false,
            ErrorKind::DirectoryNotEmpty,
            AdmissionRunCleanupNotEmpty,
        ),
        (false, ErrorKind::Other, AdmissionRunCleanupFailed),
    ];
    for (is_meta, kind, expected) in cases {
        assert_eq!(
            cleanup_remove_cause(is_meta, kind),
            Some(expected),
            "site meta={is_meta} kind={kind:?}"
        );
    }
    // Serialized causes carry only the static snake_case category.
    let rendered =
        serde_json::to_string(&AdmissionMetaCleanupDenied).expect("cause must serialize");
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

    let (id_a, snapshot_a) =
        start_reserved_failed_run(&service, fail_start("diag-fail"), &reserved_a).await;
    let (id_b, snapshot_b) =
        start_reserved_failed_run(&service, fail_start("diag-fail"), &reserved_b).await;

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
        assert_no_secrets(
            &rendered,
            "response",
            &[&sentinel, "partial.txt", "permission", "PermissionDenied"],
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
        assert_surface_redacted(&journal, &format!("journal for {id}"), &[]);
        let snapshot_json = serde_json::to_string(snapshot).expect("snapshot must serialize");
        assert!(!snapshot_json.contains("diagnostics"));
        assert_surface_redacted(&snapshot_json, &format!("snapshot for {id}"), &[&sentinel]);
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
    let (control, control_snapshot) =
        start_reserved_failed_run(&service, http_start(), &control_id).await;
    let (injected, injected_snapshot) =
        start_reserved_failed_run(&service, http_start(), &injected_id).await;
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
    for (id, snapshot) in [
        (&control, &control_snapshot),
        (&injected, &injected_snapshot),
    ] {
        let journal = read_journal_string(&service, (*id).clone()).await;
        assert!(
            !journal.contains("engine_operation_completion_record_failed"),
            "journal must not carry the diagnostic cause for {id}: {journal}"
        );
        assert_surface_redacted(
            &journal,
            &format!("journal for {id}"),
            &[&sentinel, "SENTINEL-SECRET"],
        );
        let snapshot_json = serde_json::to_string(snapshot).expect("snapshot must serialize");
        assert!(
            !snapshot_json.contains("engine_operation_completion_record_failed"),
            "snapshot must not carry the diagnostic cause for {id}"
        );
        assert!(!snapshot_json.contains("diagnostics"));
        assert_surface_redacted(
            &snapshot_json,
            &format!("snapshot for {id}"),
            &[&sentinel, "SENTINEL-SECRET"],
        );
        let events = collect_events(&service, id).await;
        assert!(!events.is_empty(), "a failed run must have events");
        assert!(
            !events.contains("engine_operation_completion_record_failed"),
            "events must not carry the diagnostic cause for {id}: {events}"
        );
        assert_surface_redacted(
            &events,
            &format!("event stream for {id}"),
            &[&sentinel, "SENTINEL-SECRET"],
        );
    }
}

/// Cancel scan I/O failure warns with a classified cause and a sanitized
/// mailbox object while failing closed. A regular file squatting at the
/// control-dir path forces `read_dir` to fail deterministically (no chmod),
/// so the scan returns an I/O error and `has_pending` assumes pending.
/// Credential-like path segments are redacted while the stable code,
/// operation, and safe cause stay visible.
#[test]
fn cancel_scan_io_warn_classifies_sanitizes_and_redacts() {
    use crate::run_dirs::{control_dir, has_pending_cancel_control, list_pending_cancel_controls};

    let root = temp_run_dir("diagnostics-cancel-scan-io");
    let _guard = TempGuard(root.clone());
    let collected = crate::tests::cancel_observation::ObservationDiagnostics::default();
    let _subscriber = tracing::subscriber::set_default(collected.clone());

    // A file at the mailbox path makes the scan fail with a classified I/O
    // error instead of returning an empty mailbox.
    let run_dir = root.join(format!("run-{}", uuid::Uuid::now_v7().simple()));
    let control = control_dir(&run_dir);
    std::fs::create_dir_all(control.parent().expect("control must have a parent"))
        .expect("meta dir should exist");
    std::fs::write(control.as_std_path(), b"not-a-directory")
        .expect("control file should be planted");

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

    // The same classified warn sanitizes credential-like host path segments
    // while keeping the stable code, operation, and safe cause visible.
    let secret_tag = uuid::Uuid::now_v7().simple().to_string();
    let secret_value = format!("SENTINEL_SECRET_{secret_tag}");
    let secret_component = format!("credential-{secret_value}");
    let sensitive = root
        .join(format!("run-{}", uuid::Uuid::now_v7().simple()))
        .join(&secret_component)
        .join("child");
    std::fs::create_dir_all(sensitive.as_std_path()).expect("sensitive dir should exist");
    let control = control_dir(&sensitive);
    std::fs::create_dir_all(control.parent().expect("control must have a parent"))
        .expect("meta dir should exist");
    std::fs::write(control.as_std_path(), b"not-a-directory")
        .expect("control file should be planted");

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
    // A complete number outside the supported JSON range is unparseable too,
    // even though the ordinary control identity fields all match.
    let unsupported_id = uuid::Uuid::now_v7().to_string();
    let unsupported = control.join(format!("cancel-{unsupported_id}.json"));
    let unsupported_json = format!(
        r#"{{"op":"cancel","operation_id":"{unsupported_id}","run_id":"{}","requester":"test","ts":"2026-01-01T00:00:00Z","extra":18446744073709551616}}"#,
        run_dir.file_name().unwrap()
    );
    std::fs::write(unsupported.as_std_path(), unsupported_json)
        .expect("unsupported-number control should plant");
    // Non-file temp squatting on a temp name: removed as a directory.
    let nonfile_temp = control.join(".cancel-stale.tmp");
    std::fs::create_dir(nonfile_temp.as_std_path()).expect("non-file temp should plant");

    let collected = crate::tests::cancel_observation::ObservationDiagnostics::default();
    let _subscriber = tracing::subscriber::set_default(collected.clone());

    let pending = list_pending_cancel_controls(&run_dir).expect("damage must not fail the scan");
    assert!(pending.is_empty(), "damage must never list as pending");
    assert!(!unparseable.exists(), "unparseable control must be reaped");
    assert!(
        !unsupported.exists(),
        "unsupported-number control must be reaped"
    );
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
