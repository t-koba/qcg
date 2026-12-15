//! Managed-instance lifecycle shared by every caller: provision an
//! isolated instance, enter it for one-shot or long-lived workloads, and
//! always clean it up. Docker-compatible backends stay one-shot (`run`);
//! Incus-like backends follow init/configure/start/exec/
//! stop/delete with a guard that cleans up even when the awaiting future is
//! dropped by an outer timeout or abort.

use std::io;
use std::path::PathBuf;
use std::process::ExitStatus;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use policy::sanitize_diagnostic_value as safe;
use tokio_util::sync::CancellationToken;

use super::backend::Backend;
use super::effect::{EffectLedger, begin};
use super::error::ContainerError;
use super::plans::{self, Mount};

pub const PROBE_INTERVAL: Duration = Duration::from_millis(500);

/// A live container handle owned until [`teardown`] runs. The instance is
/// addressed by its unique journaled `name`; a successful teardown closes
/// the ledger intent.
#[derive(Debug, Clone)]
pub struct Session {
    /// Deployment bundle captured before any daemon side effect.
    pub timeouts: policy::ContainerTimeouts,
    pub backend: Backend,
    pub name: String,
    pub ledger: Option<Arc<dyn EffectLedger>>,
}

impl Session {
    /// Owner labels to attach when creating the instance.
    pub fn labels(&self) -> Vec<(String, String)> {
        self.ledger
            .as_ref()
            .map(|ledger| ledger.labels(&self.name))
            .unwrap_or_default()
    }

    fn warn_teardown(
        &self,
        diagnostic_code: &'static str,
        operation: &'static str,
        error: &TeardownFailure,
        message: &'static str,
    ) {
        let (Backend::Docker { binary, .. } | Backend::Incus { binary }) = &self.backend;
        tracing::warn!(
            diagnostic_code,
            operation,
            instance = %safe(&self.name),
            client = %safe(binary),
            stage = error.stage,
            error = %error.cause,
            "{message}"
        );
    }

    // Public errors retain daemon stderr for callers, never for tracing.
    fn teardown_error(&self, operation: &'static str, error: TeardownFailure) -> ContainerError {
        self.warn_teardown(
            "container_teardown_failed",
            operation,
            &error,
            "container teardown failed",
        );
        error.into_error(&self.name)
    }

    fn close(&self, outcome: &str) {
        if let Some(ledger) = &self.ledger
            && let Err(error) = ledger.close(&self.name, outcome)
        {
            // The intent stays open; the next reconciliation closes it.
            tracing::warn!(
                diagnostic_code = "container_effect_close_failed",
                operation = "close_effect",
                instance = %safe(&self.name),
                outcome,
                cause = %error,
                error_kind = ?error.kind(),
                os_error = error.raw_os_error(),
                "effect closure was not journaled"
            );
        }
    }
}

// Display is for local diagnostics only. Keep the client output and any
// custom I/O error text out of logs, but preserve both for the caller.
#[derive(Debug, thiserror::Error)]
enum TeardownCause {
    #[error("admin command is empty")]
    Empty,
    #[error("teardown worker panicked")]
    WorkerPanicked,
    #[error("teardown command failed to spawn: {}", local_io(.0))]
    Spawn(io::Error),
    #[error("teardown wait failed: {}", local_io(.0))]
    Wait(io::Error),
    #[error("{0}")]
    Exit(ExitStatus, String),
    #[error("timed out after {0}s")]
    TimedOut(u64),
    #[error("instance already absent")]
    Absent,
}

fn local_io(error: &io::Error) -> io::Error {
    error
        .raw_os_error()
        .map_or_else(|| error.kind().into(), io::Error::from_raw_os_error)
}

struct TeardownFailure {
    stage: &'static str,
    cause: TeardownCause,
}

impl TeardownFailure {
    fn into_error(self, instance: &str) -> ContainerError {
        let stage = self.stage;
        let instance = instance.to_owned();
        let detail = match self.cause {
            TeardownCause::TimedOut(timeout_secs) => {
                return ContainerError::StageTimedOut {
                    stage,
                    instance,
                    timeout_secs,
                };
            }
            TeardownCause::Absent => return ContainerError::InstanceAbsent { stage, instance },
            TeardownCause::Exit(status, stderr) => format!("exit {status}: {stderr}"),
            TeardownCause::Spawn(error) => format!("teardown command failed to spawn: {error}"),
            TeardownCause::Wait(error) => format!("teardown wait failed: {error}"),
            cause => cause.to_string(),
        };
        ContainerError::StageFailed {
            stage,
            instance,
            detail,
        }
    }
}

/// Guard that cleans up unless disarmed after an awaited teardown
/// succeeded. Drop is the last-resort backstop only: every normal path
/// awaits [`teardown`] and disarms solely on success, so a failed awaited
/// teardown stays armed and the Drop backstop retries it through
/// [`teardown_sync`]. Detached Drop threads never block an async executor;
/// shutdown joins them via [`await_outstanding_cleanups`].
pub struct SessionGuard {
    session: Option<Session>,
}

impl SessionGuard {
    pub fn new(session: Session) -> Self {
        Self {
            session: Some(session),
        }
    }

    pub fn disarm(mut self) {
        self.session = None;
    }
}

/// Detached Drop-thread cleanups still in flight. Shutdown paths await
/// this counter so "stopped" means external work actually stopped instead
/// of racing detached teardown threads.
static OUTSTANDING_CLEANUPS: AtomicUsize = AtomicUsize::new(0);

/// Cumulative detached-cleanup failures observed since process start.
/// A failed backstop retry does not clear when a later attempt succeeds;
/// shutdown reports the count so unrecovered instances stay visible.
/// Awaited-path failures are recorded here too by the gateway, so the
/// shutdown report aggregates every cleanup failure, not just detached
/// ones.
static CLEANUP_FAILURES: AtomicUsize = AtomicUsize::new(0);

/// Outcome of awaiting detached cleanups and retained client reaps at
/// shutdown. `outstanding` means instances may still exist or local clients
/// remain unreaped; `failed` cleanups need operator attention.
/// Both are cumulative observations, never a proof of a clean stop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CleanupWaitOutcome {
    pub outstanding: usize,
    pub failed: usize,
}

/// Records one observed cleanup failure for shutdown aggregation.
/// Gateways call this when an awaited teardown fails (the guard backstop
/// stays armed for the retry); detached backstops record internally.
pub fn record_cleanup_failure() {
    CLEANUP_FAILURES.fetch_add(1, Ordering::AcqRel);
}

/// Waits until Drop-spawned cleanups and retained local client reaps finish,
/// up to `timeout`. Returns what is still outstanding plus the observed
/// failure count so shutdown reports unrecovered instances instead of claiming
/// a clean stop. Logs
/// the remainder instead of wedging shutdown forever.
pub async fn await_outstanding_cleanups(timeout: Duration) -> CleanupWaitOutcome {
    let deadline = std::time::Instant::now() + timeout;
    loop {
        let remaining = OUTSTANDING_CLEANUPS.load(Ordering::Acquire) + reap_pending_children();
        if remaining == 0 {
            return CleanupWaitOutcome {
                outstanding: 0,
                failed: CLEANUP_FAILURES.load(Ordering::Acquire),
            };
        }
        if std::time::Instant::now() >= deadline {
            let failed = CLEANUP_FAILURES.load(Ordering::Acquire);
            tracing::warn!(
                diagnostic_code = "container_cleanup_deadline_exceeded",
                operation = "await_outstanding_cleanups",
                cause = "shutdown_deadline_exceeded",
                object = "container_cleanups",
                timeout_ms = timeout.as_millis(),
                remaining,
                failed,
                "container cleanups still outstanding past shutdown deadline"
            );
            return CleanupWaitOutcome {
                outstanding: remaining,
                failed,
            };
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Removes a provisioned container's config file; absence is the goal state.
/// A missing file is success and stays silent. Any other removal failure
/// strands the file, so it is logged with the instance identity like the
/// other teardown diagnostics.
fn remove_container_config(session: &Session, path: &std::path::Path) {
    if let Err(error) = std::fs::remove_file(path)
        && error.kind() != io::ErrorKind::NotFound
    {
        let (Backend::Docker { binary, .. } | Backend::Incus { binary }) = &session.backend;
        tracing::warn!(
            diagnostic_code = "container_config_remove_failed",
            operation = "remove_container_config",
            instance = %safe(&session.name),
            client = %safe(binary),
            path = %safe(&path.display().to_string()),
            cause = %error,
            error_kind = ?error.kind(),
            os_error = error.raw_os_error(),
            "container config file removal failed"
        );
    }
}

/// Runs a blocking bounded teardown off the dropping thread and tracks it
/// for shutdown joining. Failures are logged with the instance identity;
/// an unspawnable thread falls back to inline teardown because blocking is
/// preferable to orphaning the instance.
fn spawn_detached_cleanup(session: Session, config_path: Option<PathBuf>) {
    spawn_cleanup_with(session, config_path, |cleanup| {
        std::thread::Builder::new()
            .name("container-teardown".into())
            .spawn(cleanup)
            .is_ok()
    });
}

fn spawn_cleanup_with(
    session: Session,
    config_path: Option<PathBuf>,
    spawn: impl FnOnce(Box<dyn FnOnce() + Send>) -> bool,
) {
    OUTSTANDING_CLEANUPS.fetch_add(1, Ordering::AcqRel);
    let thread_session = session.clone();
    let thread_config = config_path.clone();
    let spawned = spawn(Box::new(move || {
        if let Err(error) = teardown_sync_inner(&thread_session) {
            record_cleanup_failure();
            thread_session.warn_teardown(
                "container_teardown_failed",
                "detached_teardown",
                &error,
                "detached container teardown failed",
            );
        }
        if let Some(path) = &thread_config {
            remove_container_config(&thread_session, path);
        }
        OUTSTANDING_CLEANUPS.fetch_sub(1, Ordering::AcqRel);
    }));
    if !spawned {
        #[cfg(test)]
        INLINE_CLEANUP_HOOK.with_borrow_mut(|hook| {
            if let Some(hook) = hook.take() {
                hook();
            }
        });
        if let Err(error) = teardown_sync_inner(&session) {
            record_cleanup_failure();
            session.warn_teardown(
                "container_teardown_failed",
                "inline_teardown",
                &error,
                "inline container teardown failed",
            );
        }
        if let Some(path) = config_path {
            remove_container_config(&session, &path);
        }
        OUTSTANDING_CLEANUPS.fetch_sub(1, Ordering::AcqRel);
    }
}

impl Drop for SessionGuard {
    fn drop(&mut self) {
        let Some(session) = self.session.take() else {
            return;
        };
        // Never block the dropping thread: this guard routinely dies on
        // async executor threads, where a bounded teardown would stall
        // unrelated work.
        spawn_detached_cleanup(session, None);
    }
}

/// Ownership of an in-progress provision, held from before the first daemon
/// side effect. If the provisioning future is dropped (outer timeout or
/// abort) or errors, the guard cleans the partially created instance by
/// name; `commit` transfers ownership to the live [`Session`] on success.
/// Teardown commands are idempotent, so cleaning a never-created instance
/// is a harmless no-op.
struct ProvisionGuard {
    session: Session,
    committed: bool,
}

impl ProvisionGuard {
    fn new(session: Session) -> Self {
        Self {
            session,
            committed: false,
        }
    }

    /// Transfers ownership to the live session, or releases it after an
    /// awaited cleanup succeeded; either way Drop does nothing.
    fn disarm(mut self) {
        self.committed = true;
    }
}

impl Drop for ProvisionGuard {
    fn drop(&mut self) {
        if !self.committed {
            spawn_detached_cleanup(self.session.clone(), None);
        }
    }
}

pub struct Provision<'a> {
    /// Deployment bundle captured before any daemon side effect.
    pub timeouts: policy::ContainerTimeouts,
    pub image: &'a str,
    pub mounts: &'a [Mount<'a>],
    /// Journals the intent before creation; `None` creates unjournaled.
    pub ledger: Option<Arc<dyn EffectLedger>>,
    pub cancel: &'a CancellationToken,
}

/// Provisions an isolated instance under a freshly journaled name.
/// Docker-family backends only allocate the name (`run --name` creates the
/// container); managed backends create, configure, and start the instance
/// and wait for readiness. Failures clean up partial state before returning
/// so no orphan survives a failed provision.
pub async fn provision(backend: &Backend, spec: &Provision<'_>) -> Result<Session, ContainerError> {
    plans::validate_image_for_backend(backend, spec.image)?;
    let session = begin(backend, spec.timeouts, spec.ledger.clone())?;
    match backend {
        Backend::Docker { .. } => Ok(session),
        Backend::Incus { binary } => provision_incus(binary, spec, session).await,
    }
}

async fn provision_incus(
    binary: &str,
    spec: &Provision<'_>,
    session: Session,
) -> Result<Session, ContainerError> {
    let name = session.name.clone();
    // Own the instance name before the first daemon side effect so an
    // aborted or dropped provision still cleans up (B06).
    let guard = ProvisionGuard::new(session.clone());
    let result: Result<(), ContainerError> = async {
        // Storage pool from the daemon's own default profile.
        let pool_output = run_admin(
            &plans::incus_pool_argv(binary),
            spec.timeouts.admin(),
            spec.cancel,
            &name,
            "discover-pool",
        )
        .await?;
        let pool = pool_output.stdout.trim().to_string();
        if pool.is_empty() {
            return Err(ContainerError::StageFailed {
                stage: "discover-pool",
                instance: name.clone(),
                detail:
                    "default profile has no root disk pool; configure one with `incus admin init`"
                        .into(),
            });
        }
        let (_, fingerprint) =
            plans::split_pinned_image(spec.image).ok_or_else(|| ContainerError::InvalidImage {
                image: spec.image.to_string(),
                backend: "incus".into(),
                reason: "image must have form `<remote>:<path>@sha256:<fingerprint>`".into(),
            })?;
        // Launch by fingerprint so exactly the pinned bits run; a missing
        // local image fails closed and tells the operator to pre-pull it.
        run_admin(
            &plans::incus_init_argv(binary, &pool, fingerprint, &name, &session.labels()),
            spec.timeouts.create(),
            spec.cancel,
            &name,
            "init",
        )
        .await?;
        for (index, mount) in spec.mounts.iter().enumerate() {
            plans::validate_guest_path(mount.guest).map_err(|error| {
                ContainerError::StageFailed {
                    stage: "configure-mount",
                    instance: name.clone(),
                    detail: error.to_string(),
                }
            })?;
            run_admin(
                &plans::incus_device_add_argv(
                    binary,
                    &name,
                    &format!("work{index}"),
                    mount.host,
                    mount.guest,
                    mount.readonly,
                ),
                spec.timeouts.admin(),
                spec.cancel,
                &name,
                "configure-mount",
            )
            .await?;
        }
        run_admin(
            &plans::incus_secure_argv(binary, &name),
            spec.timeouts.admin(),
            spec.cancel,
            &name,
            "configure-security",
        )
        .await?;
        run_admin(
            &plans::incus_start_argv(binary, &name),
            spec.timeouts.start(),
            spec.cancel,
            &name,
            "start",
        )
        .await?;
        wait_ready(
            &plans::incus_probe_argv(binary, &name),
            spec.timeouts.start(),
            spec.cancel,
            &name,
        )
        .await?;
        Ok(())
    }
    .await;
    match result {
        Ok(()) => {
            guard.disarm();
            Ok(session)
        }
        Err(error) => {
            // An already-existing name belongs to another owner: our
            // create was refused before it made anything, so tearing the
            // name down would stop or delete a foreign instance (D01).
            if matches!(error, ContainerError::InstanceExists { .. }) {
                guard.disarm();
                session.close("refused");
                return Err(error);
            }
            // Awaited cleanup first for observability; the guard backstop
            // stays armed only if this fails, so a settled provision is
            // never torn down twice.
            if let Err(cleanup_error) = teardown_inner(&session).await {
                record_cleanup_failure();
                session.warn_teardown(
                    "container_provision_cleanup_failed",
                    "provision_cleanup",
                    &cleanup_error,
                    "provision cleanup failed; guard backstop remains armed",
                );
            } else {
                guard.disarm();
            }
            Err(error)
        }
    }
}

/// Whether daemon stderr proves the instance itself already exists (D01).
/// Requires the daemon's existing-name report for OUR instance: a generic
/// "already exists" about a device, pool, or foreign name proves nothing.
fn is_instance_exists_report(stderr: &str, instance: &str) -> bool {
    let lower = stderr.to_lowercase();
    if !lower.contains(&instance.to_lowercase()) {
        return false;
    }
    ["already exists", "already in use", "exists already"]
        .iter()
        .any(|marker| lower.contains(marker))
}

/// Awaited teardown on every exit path. Returns infrastructure failures
/// (spawn failure, daemon timeout, unexpected non-zero exit) so callers log
/// them with the instance identity; the Drop guard re-attempts via
/// [`teardown_sync`]. Stop/kill failures never abort the subsequent
/// delete/remove: teardown is idempotent, so "already stopped" must not
/// strand the instance. A daemon-confirmed absent instance
/// is success; any other failure keeps the tracking identity for retry.
pub async fn teardown(session: &Session) -> Result<(), ContainerError> {
    teardown_inner(session)
        .await
        .map_err(|error| session.teardown_error("teardown", error))
}

async fn teardown_inner(session: &Session) -> Result<(), TeardownFailure> {
    for (index, ((argv, stage), timeout)) in plans::teardown_argvs(&session.backend, &session.name)
        .into_iter()
        .zip(session.timeouts.teardown())
        .enumerate()
    {
        let result = run_admin_timed_vec(&argv, timeout, &session.name, stage).await;
        check_teardown_step(session, index, stage, result)?;
    }
    session.close("released");
    Ok(())
}

fn check_teardown_step(
    session: &Session,
    index: usize,
    stage: &'static str,
    result: Result<(), TeardownCause>,
) -> Result<(), TeardownFailure> {
    match result {
        Ok(()) | Err(TeardownCause::Absent) => Ok(()),
        Err(cause) if index == 0 => {
            session.warn_teardown(
                "container_stop_failed",
                "stop_instance",
                &TeardownFailure { stage, cause },
                "instance stop failed; continuing to delete",
            );
            Ok(())
        }
        Err(cause) => Err(TeardownFailure { stage, cause }),
    }
}

/// Whether daemon stderr proves the instance itself is absent (C05).
/// Only the daemon's absence report for OUR instance counts: the report
/// must name the instance and use absence language, and must not be a
/// client-side failure (missing executable, unreachable socket) which
/// merely proves the teardown never ran. Spawn failures, timeouts, and
/// connection errors never reach this function — they are distinct error
/// variants at the call site — so a match here is a proof of absence,
/// not a guess.
fn is_daemon_absent_report(stderr: &str, instance: &str) -> bool {
    let lower = stderr.to_lowercase();
    // Client-side failures prove nothing about the instance.
    if lower.contains("file or directory") || lower.contains("socket") {
        return false;
    }
    let instance = instance.to_lowercase();
    // Keep the recognized daemon forms deliberately narrow: an absence
    // phrase must identify this exact instance in the same line. In
    // particular, a target name elsewhere in a multi-line diagnostic and
    // an unrelated resource's "not found" are not proof of absence.
    const FORMS: &[(&str, &str)] = &[
        ("no such container", ""),
        ("no such instance", ""),
        ("instance", "not found"),
        ("the instance", "not found"),
        ("instance", "does not exist"),
        ("the instance", "does not exist"),
        ("could not find container", ""),
    ];
    lower.lines().any(|line| {
        FORMS
            .iter()
            .any(|(prefix, suffix)| daemon_absence_line(line, prefix, suffix, &instance))
    })
}

fn daemon_absence_line(line: &str, prefix: &str, suffix: &str, instance: &str) -> bool {
    for (start, _) in line.match_indices(prefix) {
        if start > 0
            && line[..start]
                .chars()
                .next_back()
                .is_some_and(is_instance_name_char)
        {
            continue;
        }
        let after_prefix = line[start + prefix.len()..].trim_start();
        let after_prefix = after_prefix
            .strip_prefix(':')
            .unwrap_or(after_prefix)
            .trim_start();
        let Some(after_instance) = exact_instance_suffix(after_prefix, instance) else {
            continue;
        };
        let rest = after_instance.trim_start();
        if suffix.is_empty() {
            if only_report_punctuation(rest) {
                return true;
            }
        } else if let Some(rest) = rest.strip_prefix(suffix)
            && rest
                .chars()
                .next()
                .is_none_or(|ch| !ch.is_ascii_alphanumeric())
            && only_report_punctuation(rest.trim_start())
        {
            return true;
        }
    }
    false
}

fn exact_instance_suffix<'a>(text: &'a str, instance: &str) -> Option<&'a str> {
    if let Some(quote @ ('"' | '\'')) = text.chars().next() {
        let quoted = &text[quote.len_utf8()..];
        let end = quoted.find(quote)?;
        if quoted[..end] == *instance {
            return Some(&quoted[end + quote.len_utf8()..]);
        }
        return None;
    }
    let suffix = text.strip_prefix(instance)?;
    if suffix.chars().next().is_some_and(is_instance_name_char) {
        return None;
    }
    Some(suffix)
}

fn is_instance_name_char(ch: char) -> bool {
    ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_' | '.')
}

fn only_report_punctuation(text: &str) -> bool {
    text.chars()
        .all(|ch| ch.is_ascii_whitespace() || matches!(ch, '.' | ':' | ';' | ',' | '!'))
}

/// Blocking teardown for Drop paths. Bounded per command so a wedged daemon
/// cannot hang process teardown. Same stop-then-delete contract as
/// [`teardown`]: stop failures never abort the delete, and an
/// already-absent instance is success.
pub fn teardown_sync(session: &Session) -> Result<(), ContainerError> {
    teardown_sync_inner(session).map_err(|error| session.teardown_error("teardown_sync", error))
}

fn teardown_sync_inner(session: &Session) -> Result<(), TeardownFailure> {
    for (index, ((argv, stage), timeout)) in plans::teardown_argvs(&session.backend, &session.name)
        .into_iter()
        .zip(session.timeouts.teardown())
        .enumerate()
    {
        let Some((bin, args)) = argv.split_first() else {
            continue;
        };
        let args: Vec<&str> = args.iter().map(String::as_str).collect();
        let result = run_sync_bounded(bin, &args, timeout, &session.name, stage);
        check_teardown_step(session, index, stage, result)?;
    }
    session.close("released");
    Ok(())
}

#[derive(Debug)]
pub(crate) struct AdminOutput {
    pub(crate) stdout: String,
}

pub(crate) async fn run_admin(
    argv: &[String],
    timeout: std::time::Duration,
    cancel: &CancellationToken,
    instance: &str,
    stage: &'static str,
) -> Result<AdminOutput, ContainerError> {
    use tokio::io::AsyncReadExt as _;

    reap_pending_children();
    let (bin, args) = argv
        .split_first()
        .ok_or_else(|| ContainerError::StageFailed {
            stage,
            instance: instance.to_string(),
            detail: "admin command is empty".into(),
        })?;
    let mut command = tokio::process::Command::new(bin);
    command
        .args(args)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .env_clear();
    if let Ok(path) = std::env::var("PATH") {
        command.env("PATH", path);
    }
    // Daemon clients resolve sockets and config without a home directory,
    // but preserve HOME when set so existing client setups keep working.
    if let Ok(home) = std::env::var("HOME") {
        command.env("HOME", home);
    }
    command.kill_on_drop(true);
    let mut child = AsyncChild::new(command.spawn()?);
    let mut stdout = child.child.as_mut().unwrap().stdout.take().unwrap();
    let mut stderr = child.child.as_mut().unwrap().stderr.take().unwrap();
    // Keep ownership outside the cancelable completion future. Both pipes
    // must drain concurrently with wait, just as with wait_with_output.
    let completion = async {
        let mut stdout_bytes = Vec::new();
        let mut stderr_bytes = Vec::new();
        let (status, _, _) = tokio::try_join!(
            child.wait(),
            stdout.read_to_end(&mut stdout_bytes),
            stderr.read_to_end(&mut stderr_bytes),
        )?;
        Ok::<_, std::io::Error>(std::process::Output {
            status,
            stdout: stdout_bytes,
            stderr: stderr_bytes,
        })
    };
    let output = tokio::select! {
        _ = cancel.cancelled() => {
            return Err(ContainerError::Canceled);
        }
        output = tokio::time::timeout(timeout, completion) => {
            match output {
                Ok(Ok(output)) => output,
                Ok(Err(error)) => return Err(ContainerError::Io(error)),
                Err(_) => {
                    return Err(ContainerError::StageTimedOut { stage, instance: instance.to_string(), timeout_secs: timeout.as_secs() });
                }
            }
        }
    };
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let tail: String = stderr
            .trim()
            .chars()
            .rev()
            .take(500)
            .collect::<String>()
            .chars()
            .rev()
            .collect();
        // Creation stages only: an existing-name report means the name
        // belongs to another provisioning attempt and must never be
        // adopted for teardown (D01).
        if matches!(stage, "init" | "create") && is_instance_exists_report(&stderr, instance) {
            return Err(ContainerError::InstanceExists {
                stage,
                instance: instance.to_string(),
            });
        }
        return Err(ContainerError::StageFailed {
            stage,
            instance: instance.to_string(),
            detail: format!("exit {}: {tail}", output.status),
        });
    }
    Ok(AdminOutput {
        stdout: String::from_utf8_lossy(&output.stdout).trim().to_string(),
    })
}

/// Fire-and-forget timed admin command where only completion matters.
/// A non-zero exit is an infrastructure failure with the daemon stderr
/// tail attached: teardown commands are idempotent, so callers decide
/// whether "already absent" is success. Spawn failure or timeout means
/// the daemon may still hold the instance and must be reported.
async fn run_admin_timed(
    cmd: &[&str],
    timeout: std::time::Duration,
    instance: &str,
    stage: &'static str,
) -> Result<(), TeardownCause> {
    reap_pending_children();
    let Some((bin, args)) = cmd.split_first() else {
        return Err(TeardownCause::Empty);
    };
    let mut command = tokio::process::Command::new(*bin);
    command
        .args(args)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped())
        .env_clear();
    if let Ok(path) = std::env::var("PATH") {
        command.env("PATH", path);
    }
    if let Ok(home) = std::env::var("HOME") {
        command.env("HOME", home);
    }
    command.kill_on_drop(true);
    let child = command.spawn().map_err(TeardownCause::Spawn)?;
    let mut child = AsyncChild::new(child);
    // Drain while waiting: even a healthy client can fill its stderr pipe.
    // EOF is part of completion, since descendants can inherit that pipe.
    let stderr = child.child.as_mut().unwrap().stderr.take();
    let completion = async { tokio::join!(child.wait(), collect_teardown_stderr(stderr)) };
    let (status, stderr) = match tokio::time::timeout(timeout, completion).await {
        Ok((Ok(status), stderr)) => (status, stderr),
        Ok((Err(error), _)) => return Err(TeardownCause::Wait(error)),
        Err(_) => {
            // The daemon deadline has expired; the collector (and its pipe)
            // is already dropped. Only local kill/reap work remains. Do not
            // leave reaping to a runtime that sync cleanup is about to destroy.
            if let Some(process) = child.child.as_mut() {
                if let Err(error) = process.start_kill() {
                    tracing::warn!(
                        diagnostic_code = "container_teardown_kill_failed",
                        operation = "kill_cli_child",
                        instance = %safe(instance),
                        stage,
                        pid = process.id(),
                        error = %local_io(&error),
                        "timed-out teardown child kill failed"
                    );
                }
                let _ = tokio::time::timeout(POST_KILL_REAP_TIMEOUT, child.wait()).await;
            }
            // Any unreaped child is transferred by Drop, including if this
            // post-kill wait is itself canceled. A reaped child waiting only
            // for inherited stderr needs no further local cleanup.
            return Err(TeardownCause::TimedOut(timeout.as_secs()));
        }
    };
    if !status.success() {
        if stderr.proves_absent(instance) {
            return Err(TeardownCause::Absent);
        }
        return Err(TeardownCause::Exit(status, stderr.detail()));
    }
    Ok(())
}

// Diagnostic storage, not an output limit: continue draining beyond this
// bound so a verbose daemon cannot deadlock on a full pipe. Truncated,
// missing, invalid UTF-8 or partially read output is never absence proof;
// in particular a discarded prefix might contain a client-side error.
const TEARDOWN_STDERR_CAPACITY: usize = 16 * 1024;

#[derive(Default)]
struct TeardownStderr {
    tail: Vec<u8>,
    complete: bool,
    truncated: bool,
}

impl TeardownStderr {
    fn push(&mut self, bytes: &[u8]) {
        let excess = (self.tail.len() + bytes.len()).saturating_sub(TEARDOWN_STDERR_CAPACITY);
        if excess > 0 {
            self.truncated = true;
            self.tail.drain(..excess.min(self.tail.len()));
        }
        self.tail
            .extend_from_slice(&bytes[bytes.len().saturating_sub(TEARDOWN_STDERR_CAPACITY)..]);
    }

    fn proves_absent(&self, instance: &str) -> bool {
        self.complete
            && !self.truncated
            && std::str::from_utf8(&self.tail)
                .is_ok_and(|text| is_daemon_absent_report(text, instance))
    }

    fn detail(&self) -> String {
        let note = if !self.complete {
            "[stderr missing or unreadable] "
        } else if self.truncated {
            "[stderr truncated] "
        } else {
            ""
        };
        format!("{note}{}", stderr_tail(&self.tail))
    }
}

async fn collect_teardown_stderr(
    pipe: Option<impl tokio::io::AsyncRead + Unpin>,
) -> TeardownStderr {
    use tokio::io::AsyncReadExt as _;
    let mut captured = TeardownStderr::default();
    let Some(mut pipe) = pipe else {
        return captured;
    };
    let mut buffer = [0; 4096];
    loop {
        match pipe.read(&mut buffer).await {
            Ok(0) => {
                captured.complete = true;
                return captured;
            }
            Ok(count) => captured.push(&buffer[..count]),
            Err(_) => return captured,
        }
    }
}

/// Last 500 chars of daemon stderr for failure details. Operates on chars,
/// never byte offsets, so non-ASCII output cannot panic the cleanup path.
fn stderr_tail(stderr: &[u8]) -> String {
    String::from_utf8_lossy(stderr)
        .trim()
        .chars()
        .rev()
        .take(500)
        .collect::<String>()
        .chars()
        .rev()
        .collect()
}

async fn run_admin_timed_vec(
    argv: &[String],
    timeout: std::time::Duration,
    instance: &str,
    stage: &'static str,
) -> Result<(), TeardownCause> {
    let parts: Vec<&str> = argv.iter().map(String::as_str).collect();
    run_admin_timed(&parts, timeout, instance, stage).await
}

/// Waits for instance readiness by probing execution itself instead of
/// parsing daemon-specific status output.
async fn wait_ready(
    probe_argv: &[String],
    timeout: std::time::Duration,
    cancel: &CancellationToken,
    instance: &str,
) -> Result<(), ContainerError> {
    reap_pending_children();
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if cancel.is_cancelled() {
            return Err(ContainerError::Canceled);
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(ContainerError::StageTimedOut {
                stage: "wait-ready",
                instance: instance.to_string(),
                timeout_secs: timeout.as_secs(),
            });
        }
        let Some((bin, args)) = probe_argv.split_first() else {
            return Err(ContainerError::StageFailed {
                stage: "probe",
                instance: instance.to_string(),
                detail: "probe command is empty".into(),
            });
        };
        let mut command = tokio::process::Command::new(bin);
        command
            .args(args)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .env_clear();
        if let Ok(path) = std::env::var("PATH") {
            command.env("PATH", path);
        }
        if let Ok(home) = std::env::var("HOME") {
            command.env("HOME", home);
        }
        command.kill_on_drop(true);
        if let Ok(child) = command.spawn() {
            let mut child = AsyncChild::new(child);
            let status = tokio::select! {
                _ = cancel.cancelled() => return Err(ContainerError::Canceled),
                status = tokio::time::timeout_at(deadline, child.wait()) => status,
            };
            if matches!(status, Ok(Ok(status)) if status.success()) {
                return Ok(());
            }
            // Drop kills and retains an unreaped probe without awaiting OS
            // cleanup past the global start deadline (or on wait failure).
        }
        tokio::select! {
            _ = cancel.cancelled() => return Err(ContainerError::Canceled),
            _ = tokio::time::sleep_until(
                (tokio::time::Instant::now() + PROBE_INTERVAL).min(deadline)
            ) => {}
        }
    }
}

// A killed client normally reaps immediately. Allow at most 100 ms of
// local post-kill work per command, separate from the daemon operation
// deadline. This never extends the configured shutdown wait budget. If the
// OS cannot reap yet (e.g. uninterruptible I/O), retain explicit ownership
// outside any temporary runtime; subsequent commands and the shutdown join
// poll these handles with try_wait. This covers direct CLI children used for
// provisioning, readiness and teardown, not their descendants. Cancellation
// hands off immediately rather than extending a daemon deadline with a wait.
// Pending reaps count as outstanding at shutdown, never as a clean stop. No
// extra thread is needed, even under thread exhaustion.
const POST_KILL_REAP_TIMEOUT: Duration = Duration::from_millis(100);
const CHILD_POLL_INTERVAL: Duration = Duration::from_millis(5);
static PENDING_REAPS: Mutex<Vec<PendingReap>> = Mutex::new(Vec::new());

/// Owns a direct CLI child across every await, including any bounded
/// post-kill wait. Tokio's kill-on-drop alone can leave reaping dependent on
/// a runtime that the caller is about to destroy. Transfer that ownership
/// explicitly on cancellation or wait failure; only a successful wait disarms.
struct AsyncChild {
    child: Option<tokio::process::Child>,
}

impl AsyncChild {
    fn new(child: tokio::process::Child) -> Self {
        Self { child: Some(child) }
    }

    async fn wait(&mut self) -> io::Result<ExitStatus> {
        let status = self.child.as_mut().unwrap().wait().await?;
        self.child = None;
        Ok(status)
    }
}

impl Drop for AsyncChild {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            if let Err(error) = child.start_kill() {
                tracing::warn!(
                    diagnostic_code = "container_child_kill_failed",
                    operation = "kill_cli_child",
                    pid = child.id(),
                    error = %local_io(&error),
                    "unreaped CLI child kill failed"
                );
            }
            retain_for_reaping(ReapChild::Async(Box::new(child)));
        }
    }
}

enum ReapChild {
    Async(Box<tokio::process::Child>),
    Sync(std::process::Child),
    #[cfg(test)]
    TestFailing {
        pid: Option<u32>,
        kind: io::ErrorKind,
        os_error: Option<i32>,
    },
    #[cfg(test)]
    TestPending {
        pid: Option<u32>,
    },
    #[cfg(test)]
    TestReaped {
        pid: Option<u32>,
    },
}

impl ReapChild {
    fn try_wait(&mut self) -> io::Result<Option<ExitStatus>> {
        match self {
            Self::Async(child) => child.try_wait(),
            Self::Sync(child) => child.try_wait(),
            #[cfg(test)]
            Self::TestFailing { kind, os_error, .. } => Err(match os_error {
                Some(code) => io::Error::from_raw_os_error(*code),
                None => io::Error::new(*kind, "injected child wait failure"),
            }),
            #[cfg(test)]
            Self::TestPending { .. } => Ok(None),
            #[cfg(test)]
            Self::TestReaped { .. } => Ok(Some(test_reaped_status())),
        }
    }

    fn pid(&self) -> Option<u32> {
        match self {
            Self::Async(child) => child.id(),
            Self::Sync(child) => Some(child.id()),
            #[cfg(test)]
            Self::TestFailing { pid, .. } => *pid,
            #[cfg(test)]
            Self::TestPending { pid } => *pid,
            #[cfg(test)]
            Self::TestReaped { pid } => *pid,
        }
    }
}

/// Deterministic exited status for the reaped test mock. Production paths
/// never construct this; only `ReapChild::TestReaped` uses it.
#[cfg(test)]
fn test_reaped_status() -> ExitStatus {
    #[cfg(unix)]
    {
        std::os::unix::process::ExitStatusExt::from_raw(0)
    }
    #[cfg(windows)]
    {
        std::os::windows::process::ExitStatusExt::from_raw(0)
    }
    #[cfg(not(any(unix, windows)))]
    {
        std::process::Command::new("true")
            .status()
            .expect("trivial child must exit for the reaped test mock")
    }
}

/// Distinct wait-failure identity for dedupe: kind plus OS code when present.
type WaitErrorSignature = (io::ErrorKind, Option<i32>);

fn wait_error_signature(error: &io::Error) -> WaitErrorSignature {
    (error.kind(), error.raw_os_error())
}

/// Observed state of one `try_wait` poll, without the OS handle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WaitSnapshot {
    Reaped,
    Pending,
    Failed {
        kind: io::ErrorKind,
        os_error: Option<i32>,
    },
}

/// Dedupe decision for one poll: reaped entries drop, pending stays silent,
/// a first (or changed) wait failure logs once, repeats stay silent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReapDecision {
    Reaped,
    Pending,
    WaitFailedNew,
    WaitFailedRepeat,
}

fn decide_reap_poll(
    snapshot: WaitSnapshot,
    last_logged: Option<WaitErrorSignature>,
) -> (ReapDecision, Option<WaitErrorSignature>) {
    match snapshot {
        WaitSnapshot::Reaped => (ReapDecision::Reaped, last_logged),
        WaitSnapshot::Pending => (ReapDecision::Pending, last_logged),
        WaitSnapshot::Failed { kind, os_error } => {
            let signature = (kind, os_error);
            if last_logged == Some(signature) {
                (ReapDecision::WaitFailedRepeat, last_logged)
            } else {
                (ReapDecision::WaitFailedNew, Some(signature))
            }
        }
    }
}

struct PendingReap {
    child: ReapChild,
    last_wait_error: Option<WaitErrorSignature>,
}

fn retain_for_reaping(child: ReapChild) {
    let pid = child.pid();
    tracing::warn!(
        diagnostic_code = "container_child_reap_pending",
        operation = "reap_cli_child",
        cause = "child_not_yet_reaped",
        object = "cli_child",
        pid,
        "CLI child not reaped before cleanup ended; retaining for shutdown join"
    );
    PENDING_REAPS.lock().unwrap().push(PendingReap {
        child,
        last_wait_error: None,
    });
}

/// Polls one pending-reap vector: reaped entries drop, pending stays
/// silent, a first (or changed) wait failure logs once. The shutdown join
/// passes the global registry; tests pass a local vector so concurrent
/// joins can neither observe nor consume the entries under test.
fn reap_poll(pending: &mut Vec<PendingReap>) -> usize {
    pending.retain_mut(|entry| {
        let pid = entry.child.pid();
        match entry.child.try_wait() {
            Ok(Some(_)) => {
                let _ = decide_reap_poll(WaitSnapshot::Reaped, entry.last_wait_error);
                false
            }
            Ok(None) => {
                let _ = decide_reap_poll(WaitSnapshot::Pending, entry.last_wait_error);
                true
            }
            Err(error) => {
                let (kind, os_error) = wait_error_signature(&error);
                let snapshot = WaitSnapshot::Failed { kind, os_error };
                let (decision, next) = decide_reap_poll(snapshot, entry.last_wait_error);
                if decision == ReapDecision::WaitFailedNew {
                    entry.last_wait_error = next;
                    tracing::warn!(
                        diagnostic_code = "container_child_wait_failed",
                        operation = "reap_pending_children",
                        cause = "child_wait_failed",
                        object = "cli_child",
                        pid,
                        failure_kind = ?error.kind(),
                        error_kind = ?error.kind(),
                        os_error = ?error.raw_os_error(),
                        error = %local_io(&error),
                        "CLI child wait failed; retaining for shutdown join"
                    );
                }
                true
            }
        }
    });
    pending.len()
}

fn reap_pending_children() -> usize {
    reap_poll(&mut PENDING_REAPS.lock().unwrap())
}

#[cfg(test)]
std::thread_local! {
    static FAIL_TEARDOWN_WORKER_SPAWN: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static INLINE_CLEANUP_HOOK: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
}

/// Blocking bounded subprocess for Drop paths. A non-zero exit is a
/// failure with the exit code attached; callers map "already absent" to
/// success only when a complete stderr report proves it.
fn run_sync_bounded(
    binary: &str,
    args: &[&str],
    timeout: std::time::Duration,
    instance: &str,
    stage: &'static str,
) -> Result<(), TeardownCause> {
    reap_pending_children();
    // A blocking pipe reader cannot be canceled portably when a descendant
    // inherits stderr. Reuse the async collector on a short-lived thread,
    // permitting sync cleanup from inside an existing Tokio runtime too.
    std::thread::scope(|scope| {
        let work = || {
            let runtime = match tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            {
                Ok(runtime) => runtime,
                Err(error) => {
                    tracing::warn!(
                        diagnostic_code = "container_teardown_runtime_unavailable",
                        operation = "start_teardown_runtime",
                        instance = %safe(instance),
                        stage,
                        error = %local_io(&error),
                        "teardown runtime unavailable; attempting command without stderr"
                    );
                    return run_sync_without_stderr(binary, args, timeout, instance, stage);
                }
            };
            let cmd: Vec<&str> = std::iter::once(binary)
                .chain(args.iter().copied())
                .collect();
            runtime.block_on(run_admin_timed(&cmd, timeout, instance, stage))
        };
        #[cfg(test)]
        let fail_spawn = FAIL_TEARDOWN_WORKER_SPAWN.get();
        #[cfg(not(test))]
        let fail_spawn = false;
        let worker = if fail_spawn {
            Err(std::io::Error::other(
                "injected teardown worker spawn failure",
            ))
        } else {
            std::thread::Builder::new()
                .name("container-teardown-command".into())
                .spawn_scoped(scope, work)
        };
        match worker {
            Ok(worker) => worker.join().map_err(|_| TeardownCause::WorkerPanicked)?,
            Err(error) => {
                tracing::warn!(
                    diagnostic_code = "container_teardown_worker_unavailable",
                    operation = "start_teardown_worker",
                    instance = %safe(instance),
                    stage,
                    error = %local_io(&error),
                    "teardown worker unavailable; attempting command without stderr"
                );
                run_sync_without_stderr(binary, args, timeout, instance, stage)
            }
        }
    })
}

/// Last resort when even the command worker cannot spawn. Null stderr
/// cannot fill a pipe, needs no reader thread, and cannot prove absence.
/// Exit zero still proves command success; all nonzero exits fail closed.
fn run_sync_without_stderr(
    binary: &str,
    args: &[&str],
    timeout: Duration,
    instance: &str,
    stage: &'static str,
) -> Result<(), TeardownCause> {
    let mut command = std::process::Command::new(binary);
    command
        .args(args)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .env_clear();
    if let Ok(path) = std::env::var("PATH") {
        command.env("PATH", path);
    }
    if let Ok(home) = std::env::var("HOME") {
        command.env("HOME", home);
    }
    let mut child = command.spawn().map_err(TeardownCause::Spawn)?;
    let deadline = std::time::Instant::now() + timeout;
    loop {
        match child.try_wait() {
            Ok(Some(status)) if status.success() => return Ok(()),
            Ok(Some(status)) => {
                return Err(TeardownCause::Exit(status, "[stderr unavailable]".into()));
            }
            Ok(None) if std::time::Instant::now() < deadline => {
                std::thread::sleep(
                    CHILD_POLL_INTERVAL
                        .min(deadline.saturating_duration_since(std::time::Instant::now())),
                );
            }
            outcome => {
                let result = match outcome {
                    Err(error) => TeardownCause::Wait(error),
                    _ => TeardownCause::TimedOut(timeout.as_secs()),
                };
                if let Err(error) = child.kill() {
                    tracing::warn!(
                        diagnostic_code = "container_teardown_kill_failed",
                        operation = "kill_cli_child",
                        instance = %safe(instance),
                        stage,
                        pid = child.id(),
                        error = %local_io(&error),
                        "teardown child kill failed"
                    );
                }
                let reap_deadline = std::time::Instant::now() + POST_KILL_REAP_TIMEOUT;
                let mut last_wait_error: Option<WaitErrorSignature> = None;
                loop {
                    match child.try_wait() {
                        Ok(Some(_)) => {
                            let _ = decide_reap_poll(WaitSnapshot::Reaped, last_wait_error);
                            break;
                        }
                        Ok(None) => {
                            let _ = decide_reap_poll(WaitSnapshot::Pending, last_wait_error);
                        }
                        Err(error) => {
                            let (kind, os_error) = wait_error_signature(&error);
                            let snapshot = WaitSnapshot::Failed { kind, os_error };
                            let (decision, next) = decide_reap_poll(snapshot, last_wait_error);
                            if decision == ReapDecision::WaitFailedNew {
                                last_wait_error = next;
                                tracing::warn!(
                                    diagnostic_code = "container_child_wait_failed",
                                    operation = "run_sync_without_stderr",
                                    cause = "child_wait_failed",
                                    object = "cli_child",
                                    pid = Some(child.id()),
                                    failure_kind = ?error.kind(),
                                    error_kind = ?error.kind(),
                                    os_error = ?error.raw_os_error(),
                                    error = %local_io(&error),
                                    "sync teardown child wait failed; retaining for shutdown join"
                                );
                            }
                        }
                    }
                    if std::time::Instant::now() >= reap_deadline {
                        retain_for_reaping(ReapChild::Sync(child));
                        break;
                    }
                    std::thread::sleep(CHILD_POLL_INTERVAL);
                }
                return Err(result);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[tokio::test]
    async fn teardown_log_keeps_local_cause_not_daemon_output() {
        let cause = run_admin_timed(
            &["/bin/sh", "-c", "echo private-message >&2; exit 7"],
            Duration::from_secs(5),
            "test-instance",
            "delete",
        )
        .await
        .unwrap_err();
        let TeardownCause::Exit(status, _) = &cause else {
            panic!("expected nonzero exit")
        };
        assert_eq!(status.code(), Some(7));
        assert_eq!(cause.to_string(), status.to_string());
        let failure = TeardownFailure {
            stage: "delete",
            cause,
        };
        let error = failure.into_error("test-instance");
        assert!(
            matches!(error, ContainerError::StageFailed { stage: "delete", detail, .. } if detail.ends_with(": private-message"))
        );

        use std::os::unix::process::ExitStatusExt as _;
        let signal = ExitStatus::from_raw(9);
        let cause = TeardownCause::Exit(signal, "private-message".into());
        assert_eq!(cause.to_string(), signal.to_string());
    }

    #[test]
    fn teardown_log_keeps_os_errors_not_custom_text() {
        let os = io::Error::from_raw_os_error(13);
        let expected = format!("teardown command failed to spawn: {os}");
        assert_eq!(TeardownCause::Spawn(os).to_string(), expected);
        let wait = TeardownCause::Wait(io::Error::other("private-message"));
        assert!(!wait.to_string().contains("private-message"));
    }

    #[tokio::test]
    async fn stderr_proof_requires_complete_readable_untruncated_output() {
        use tokio::io::AsyncReadExt as _;

        struct Unreadable;
        impl tokio::io::AsyncRead for Unreadable {
            fn poll_read(
                self: std::pin::Pin<&mut Self>,
                _: &mut std::task::Context<'_>,
                _: &mut tokio::io::ReadBuf<'_>,
            ) -> std::task::Poll<std::io::Result<()>> {
                std::task::Poll::Ready(Err(std::io::Error::other("unreadable stderr")))
            }
        }

        let report = b"no such instance owned-id";
        let complete = collect_teardown_stderr(Some(&report[..])).await;
        assert!(complete.proves_absent("owned-id"));
        let partial = collect_teardown_stderr(Some((&report[..]).chain(Unreadable))).await;
        assert!(!partial.complete);
        assert!(!partial.proves_absent("owned-id"));
        assert!(partial.detail().contains("unreadable"));
        let missing = collect_teardown_stderr(None::<&[u8]>).await;
        assert!(!missing.proves_absent("owned-id"));

        let mut large = TeardownStderr::default();
        large.push(&vec![b'x'; 2 * TEARDOWN_STDERR_CAPACITY]);
        large.push(report);
        large.complete = true;
        assert_eq!(large.tail.len(), TEARDOWN_STDERR_CAPACITY);
        assert!(large.truncated);
        assert!(large.tail.ends_with(report));
        assert!(!large.proves_absent("owned-id"));
        assert!(large.detail().len() < 1024);
    }

    fn bogus_docker_session() -> Session {
        Session {
            timeouts: policy::ContainerTimeouts::default(),
            backend: Backend::Docker {
                binary: "definitely-not-a-binary".into(),
                runtime_flag: None,
            },
            name: "qcg-deadbeef".into(),
            ledger: None,
        }
    }

    #[test]
    fn failed_teardown_reports_the_instance() {
        // B06: a failed teardown identifies the instance for operator retry.
        let error =
            teardown_sync(&bogus_docker_session()).expect_err("bogus binary must fail teardown");
        assert!(
            error.to_string().contains("qcg-deadbeef"),
            "failure must identify the instance, got: {error}"
        );
    }

    #[test]
    fn instance_exists_reports_are_recognized() {
        // D01: only an existing-name report naming OUR instance classifies;
        // device, pool, or foreign-name chatter must not adopt another
        // owner's name for teardown.
        for report in [
            "Error: Failed instance creation: The instance \"1\" already exists",
            "error: instance ctr-1 already exists",
            "container ctr-1 exists already",
        ] {
            assert!(
                is_instance_exists_report(report, "1"),
                "{report} must read as our instance existing"
            );
        }
        for report in [
            "Error: Device \"work0\" already exists",
            "Error: The instance \"2\" already exists",
            "Error: no such instance ctr-1",
            "Error: pool default already exists",
        ] {
            assert!(
                !is_instance_exists_report(report, "1"),
                "{report} must not read as our instance existing"
            );
        }
    }

    async fn run_admin_stage(
        stage: &'static str,
        message: &str,
    ) -> Result<AdminOutput, ContainerError> {
        let cancel = CancellationToken::new();
        // Portable failing helper: stderr carries the report, exit is
        // non-zero. Messages avoid shell metacharacters on both sides.
        #[cfg(unix)]
        let argv = vec![
            "/bin/sh".to_string(),
            "-c".to_string(),
            format!("echo '{message}' >&2; exit 1"),
        ];
        #[cfg(windows)]
        let argv = vec![
            "cmd".to_string(),
            "/C".to_string(),
            format!("echo {message} 1>&2 & exit 1"),
        ];
        run_admin(
            &argv,
            std::time::Duration::from_secs(10),
            &cancel,
            "1",
            stage,
        )
        .await
    }

    #[tokio::test]
    async fn create_stages_classify_existing_names_without_touching_other_stages() {
        // D01: only the create/init stages read an existing-name report as
        // ownership evidence; later stages keep the generic failure so a
        // device or config failure is never mistaken for another owner.
        for stage in ["init", "create"] {
            let error = run_admin_stage(stage, "Error: The instance ctr-1 already exists")
                .await
                .expect_err("existing name must fail");
            assert!(
                matches!(error, ContainerError::InstanceExists { stage: s, .. } if s == stage),
                "{stage} must classify as InstanceExists, got: {error}"
            );
        }
        let error = run_admin_stage("start", "Error: The instance ctr-1 already exists")
            .await
            .expect_err("start must still fail");
        assert!(
            matches!(error, ContainerError::StageFailed { stage: "start", .. }),
            "non-create stages must keep the generic failure, got: {error}"
        );
    }

    #[test]
    fn absent_instance_reports_are_recognized() {
        // C05: only the daemon naming OUR instance absent proves there is
        // nothing to tear down. Client-side failures (missing executable,
        // unreachable socket) and nameless reports stay failures so a
        // live instance is never declared gone.
        for (report, instance) in [
            ("Error: No such container: ctr-1", "ctr-1"),
            (
                "Error response from daemon: No such container: ctr-1",
                "ctr-1",
            ),
            ("Error: Instance \"1\" not found", "1"),
            ("error: The instance ctr-1 does not exist", "ctr-1"),
            ("could not find container ctr-1", "ctr-1"),
        ] {
            assert!(
                is_daemon_absent_report(report, instance),
                "{report} must read as absent for {instance}"
            );
        }
        for report in [
            // Audit counterexamples: these prove the teardown never ran.
            "No such file or directory (os error 2)",
            "cannot connect to daemon socket: no such file or directory",
            "teardown command failed to spawn",
            "permission denied",
            "exit status: 1: ",
            "daemon timed out",
            // Nameless or foreign-instance reports prove nothing about ours.
            "Error response from daemon: No such object",
            "Instance not found",
            "Error: No such container: ctr-2",
            "No such container: ctr-10",
            "No such instance: owned-identifier",
            "Failed deleting instance owned-id: storage pool default not found",
            "Failed deleting owned-id\nError: project default does not exist",
        ] {
            assert!(
                !is_daemon_absent_report(report, "1"),
                "{report} must stay a failure"
            );
        }
    }

    #[tokio::test]
    async fn dropped_provision_guard_cleanup_is_joinable() {
        // B06: ownership held across a dropped provision still cleans up,
        // and shutdown can await the detached work.
        let guard = ProvisionGuard::new(Session {
            timeouts: policy::ContainerTimeouts::default(),
            backend: Backend::Incus {
                binary: "definitely-not-a-binary".into(),
            },
            name: format!("test{}", uuid::Uuid::now_v7().as_simple()),
            ledger: None,
        });
        drop(guard);
        tokio::time::timeout(
            std::time::Duration::from_secs(30),
            await_outstanding_cleanups(std::time::Duration::from_secs(25)),
        )
        .await
        .expect("detached provision cleanup must complete");
    }

    #[tokio::test]
    async fn idle_cleanup_await_returns_immediately() {
        await_outstanding_cleanups(std::time::Duration::from_secs(5)).await;
    }

    fn capture_warns(operation: impl FnOnce()) -> String {
        use std::sync::{Arc, Mutex};

        struct Capture(Arc<Mutex<String>>);

        impl tracing::Subscriber for Capture {
            fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
                *metadata.level() <= tracing::Level::WARN
            }

            fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
                tracing::span::Id::from_u64(1)
            }

            fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
            fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}

            fn event(&self, event: &tracing::Event<'_>) {
                struct Recorder<'a>(&'a mut String);

                impl tracing::field::Visit for Recorder<'_> {
                    fn record_debug(
                        &mut self,
                        field: &tracing::field::Field,
                        value: &dyn std::fmt::Debug,
                    ) {
                        use std::fmt::Write as _;
                        let _ = write!(self.0, " {field}={value:?}");
                    }
                }

                let mut text = String::new();
                event.record(&mut Recorder(&mut text));
                text.push('\n');
                self.0.lock().expect("log buffer").push_str(&text);
            }

            fn enter(&self, _: &tracing::span::Id) {}
            fn exit(&self, _: &tracing::span::Id) {}
        }

        let buffer = Arc::new(Mutex::new(String::new()));
        tracing::subscriber::with_default(Capture(Arc::clone(&buffer)), || {
            tracing::callsite::rebuild_interest_cache();
            operation();
        });
        buffer.lock().expect("log buffer").clone()
    }

    fn config_test_root(name: &str) -> PathBuf {
        static COUNTER: AtomicUsize = AtomicUsize::new(0);
        let nonce = COUNTER.fetch_add(1, Ordering::SeqCst);
        let root = std::env::temp_dir().join(format!(
            "qcg-config-remove-{name}-{}-{nonce}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).expect("config removal test root should be creatable");
        root
    }

    fn readable_os_cause(logs: &str) -> bool {
        logs.contains("cause=")
            && (logs.contains("Is a directory")
                || logs.contains("Operation not permitted")
                || logs.contains("Access is denied")
                || logs.contains("(os error"))
    }

    #[test]
    fn config_removal_failure_warns_and_absence_stays_silent() {
        let root = config_test_root("unit");
        let session = bogus_docker_session();

        // Success removes silently: goal state reached, no diagnostic.
        let file = root.join("config.json");
        std::fs::write(&file, b"{}").expect("config file should be writable");
        let logs = capture_warns(|| remove_container_config(&session, &file));
        assert!(!file.exists(), "successful removal must delete the file");
        assert!(
            !logs.contains("container_config_remove_failed"),
            "successful removal must stay silent, got: {logs}"
        );

        // Root-proof obstruction: a directory at the config path makes
        // `remove_file` fail even for privileged users. The stranded file
        // must be reported with the teardown diagnostic style.
        let obstructed = root.join("obstructed.json");
        std::fs::create_dir(&obstructed).expect("obstruction directory should be creatable");
        let logs = capture_warns(|| remove_container_config(&session, &obstructed));
        assert!(
            logs.contains("container_config_remove_failed"),
            "stranded config must warn, got: {logs}"
        );
        assert!(
            logs.contains("remove_container_config"),
            "warn must name the removal operation, got: {logs}"
        );
        assert!(
            readable_os_cause(&logs),
            "warn must carry the readable OS cause, got: {logs}"
        );
        assert!(
            logs.contains("error_kind"),
            "warn must keep the typed error kind, got: {logs}"
        );
        assert!(
            logs.contains("os_error"),
            "warn must keep the OS error code, got: {logs}"
        );
        assert!(
            logs.contains("obstructed.json"),
            "warn must carry the sanitized config path, got: {logs}"
        );
        assert!(
            obstructed.is_dir(),
            "a failed removal must leave the obstructed path untouched"
        );

        // Absence is the goal state: no diagnostic.
        let missing = root.join("missing.json");
        let logs = capture_warns(|| remove_container_config(&session, &missing));
        assert!(
            !logs.contains("container_config_remove_failed"),
            "missing config must stay silent, got: {logs}"
        );

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn inline_fallback_config_removal_failure_preserves_teardown() {
        // The detached thread cannot inherit a thread-local test subscriber,
        // so the synchronous inline fallback (`spawn` returning false) is the
        // deterministic seam. Both branches share `remove_container_config`,
        // so covering the fallback covers the removal logic for both.
        let root = config_test_root("fallback");
        let obstructed = root.join("config.json");
        std::fs::create_dir(&obstructed).expect("obstruction directory should be creatable");
        let session = bogus_docker_session();
        let before = CLEANUP_FAILURES.load(Ordering::Acquire);
        let logs = capture_warns(|| {
            spawn_cleanup_with(session, Some(obstructed.clone()), |_| false);
        });
        // Primary teardown outcome/log is unchanged: the bogus binary still
        // fails teardown and the failure is still recorded and logged.
        assert!(
            logs.contains("container_teardown_failed"),
            "primary teardown diagnostic must be unchanged, got: {logs}"
        );
        assert!(
            CLEANUP_FAILURES.load(Ordering::Acquire) > before,
            "teardown failure must still be recorded"
        );
        // The stranded config is now reported instead of silently dropped.
        assert!(
            logs.contains("container_config_remove_failed"),
            "stranded config must warn, got: {logs}"
        );
        assert!(
            readable_os_cause(&logs),
            "stranded config warn must carry the readable OS cause, got: {logs}"
        );
        assert!(
            obstructed.is_dir(),
            "a failed removal must leave the obstructed path untouched"
        );
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn effect_close_failure_warns_with_readable_cause() {
        #[derive(Debug)]
        struct FailingLedger;
        impl EffectLedger for FailingLedger {
            fn labels(&self, _: &str) -> Vec<(String, String)> {
                Vec::new()
            }
            fn open(&self, _: &Backend, _: &str) -> std::io::Result<()> {
                Ok(())
            }
            fn close(&self, _: &str, _: &str) -> std::io::Result<()> {
                Err(std::io::Error::from_raw_os_error(5))
            }
        }
        let session = Session {
            timeouts: policy::ContainerTimeouts::default(),
            backend: Backend::Docker {
                binary: "definitely-not-a-binary".into(),
                runtime_flag: None,
            },
            name: "qcg-deadbeef".into(),
            ledger: Some(Arc::new(FailingLedger)),
        };
        let logs = capture_warns(|| session.close("test-outcome"));
        assert!(
            logs.contains("container_effect_close_failed"),
            "failed close must warn, got: {logs}"
        );
        assert!(
            logs.contains("close_effect"),
            "warn must name the close operation, got: {logs}"
        );
        assert!(
            readable_os_cause(&logs),
            "warn must carry the readable OS cause, got: {logs}"
        );
        assert!(
            logs.contains("error_kind"),
            "warn must keep the typed error kind, got: {logs}"
        );
        assert!(
            logs.contains("os_error"),
            "warn must keep the OS error code, got: {logs}"
        );
        assert!(
            logs.contains("qcg-deadbeef"),
            "warn must identify the instance, got: {logs}"
        );
    }

    #[test]
    fn config_removal_failure_warn_sanitizes_credential_path() {
        let root = config_test_root("secret-path");
        let session = bogus_docker_session();
        let tag = uuid::Uuid::now_v7().as_simple().to_string();
        let secret = format!("SENTINEL_SECRET_{tag}");
        let parent = root.join(format!("credential-{secret}"));
        std::fs::create_dir(&parent).expect("credential parent should be creatable");
        let obstructed = parent.join("obstructed.json");
        std::fs::create_dir(&obstructed).expect("obstruction directory should be creatable");
        let logs = capture_warns(|| remove_container_config(&session, &obstructed));
        assert!(
            logs.contains("container_config_remove_failed"),
            "stranded config must warn, got: {logs}"
        );
        assert!(
            readable_os_cause(&logs),
            "warn must carry the readable OS cause, got: {logs}"
        );
        assert!(
            logs.contains("[REDACTED]"),
            "warn must sanitize the credential path component, got: {logs}"
        );
        assert!(
            logs.contains("obstructed.json"),
            "warn must keep the safe trailing path context, got: {logs}"
        );
        assert!(
            !logs.contains(&secret) && !logs.contains("SENTINEL_SECRET"),
            "credential path value must never reach the log, got: {logs}"
        );
        assert!(
            obstructed.is_dir(),
            "a failed removal must leave the obstructed path untouched"
        );
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn failed_detached_cleanup_is_counted_for_shutdown() {
        // C05: a finished cleanup thread is not proof the instance is
        // gone. Failures aggregate separately so shutdown reports them.
        let before = await_outstanding_cleanups(std::time::Duration::from_secs(5)).await;
        let session = bogus_docker_session();
        {
            // Drop the guard: the detached backstop fails on the bogus
            // binary and must record the failure.
            let _guard = SessionGuard::new(session);
        }
        let after = await_outstanding_cleanups(std::time::Duration::from_secs(30)).await;
        assert_eq!(
            after.outstanding, 0,
            "detached cleanup must complete before shutdown proceeds"
        );
        assert!(
            after.failed > before.failed,
            "failed backstop cleanup must aggregate for shutdown reporting"
        );
    }

    #[test]
    fn reap_poll_decision_distinguishes_pending_reaped_and_dedupes_failures() {
        // Pure classification: pending stays silent, reaped drops, the first
        // (or changed) wait failure logs once, repeats stay silent.
        assert_eq!(
            decide_reap_poll(WaitSnapshot::Pending, None),
            (ReapDecision::Pending, None)
        );
        assert_eq!(
            decide_reap_poll(WaitSnapshot::Reaped, None),
            (ReapDecision::Reaped, None)
        );
        let first = WaitSnapshot::Failed {
            kind: io::ErrorKind::Other,
            os_error: None,
        };
        assert_eq!(
            decide_reap_poll(first, None),
            (
                ReapDecision::WaitFailedNew,
                Some((io::ErrorKind::Other, None))
            )
        );
        // Same signature repeats silently; the stored signature is kept.
        assert_eq!(
            decide_reap_poll(first, Some((io::ErrorKind::Other, None))),
            (
                ReapDecision::WaitFailedRepeat,
                Some((io::ErrorKind::Other, None))
            )
        );
        // A changed kind is a distinct error and logs again.
        let changed_kind = WaitSnapshot::Failed {
            kind: io::ErrorKind::Interrupted,
            os_error: None,
        };
        assert_eq!(
            decide_reap_poll(changed_kind, Some((io::ErrorKind::Other, None))),
            (
                ReapDecision::WaitFailedNew,
                Some((io::ErrorKind::Interrupted, None))
            )
        );
        // A changed OS code is distinct even with the same kind.
        let with_code = WaitSnapshot::Failed {
            kind: io::ErrorKind::Other,
            os_error: Some(5),
        };
        assert_eq!(
            decide_reap_poll(with_code, Some((io::ErrorKind::Other, None))),
            (
                ReapDecision::WaitFailedNew,
                Some((io::ErrorKind::Other, Some(5)))
            )
        );
        assert_eq!(
            decide_reap_poll(with_code, Some((io::ErrorKind::Other, Some(5)))),
            (
                ReapDecision::WaitFailedRepeat,
                Some((io::ErrorKind::Other, Some(5)))
            )
        );
        // Pending and reaped never disturb the remembered failure.
        let remembered = Some((io::ErrorKind::Other, Some(5)));
        assert_eq!(
            decide_reap_poll(WaitSnapshot::Pending, remembered),
            (ReapDecision::Pending, remembered)
        );
        assert_eq!(
            decide_reap_poll(WaitSnapshot::Reaped, remembered),
            (ReapDecision::Reaped, remembered)
        );
        // The signature helper preserves kind and OS code for dedupe.
        let coded = io::Error::from_raw_os_error(5);
        assert_eq!(wait_error_signature(&coded), (coded.kind(), Some(5)));
        let plain = io::Error::other("injected");
        assert_eq!(wait_error_signature(&plain), (io::ErrorKind::Other, None));
    }

    #[test]
    fn reap_poll_logs_wait_failure_once_per_error() {
        // Failing polls stay retained but surface one
        // `container_child_wait_failed` diagnostic per distinct error;
        // still-running polls stay silent and reaped polls drop. A local
        // vector keeps this hermetic: concurrent shutdown joins can
        // neither consume these entries nor trip the dedupe, and this
        // poll never touches the global registry.
        const FAIL_PID: u32 = 0xC4A1_F41E;
        const PENDING_PID: u32 = 0xC4A1_9E55;
        const REAPED_PID: u32 = 0xC4A1_BEAD;
        let mut pending = vec![
            PendingReap {
                child: ReapChild::TestFailing {
                    pid: Some(FAIL_PID),
                    kind: io::ErrorKind::Other,
                    os_error: None,
                },
                last_wait_error: None,
            },
            PendingReap {
                child: ReapChild::TestPending {
                    pid: Some(PENDING_PID),
                },
                last_wait_error: None,
            },
            PendingReap {
                child: ReapChild::TestReaped {
                    pid: Some(REAPED_PID),
                },
                last_wait_error: None,
            },
        ];
        let mut remaining = 0;
        let logs = capture_warns(|| {
            remaining = reap_poll(&mut pending);
        });
        assert_eq!(
            remaining, 2,
            "failing and pending entries stay retained while the reaped entry drops"
        );
        assert_eq!(
            logs.matches("container_child_wait_failed").count(),
            1,
            "wait failure must surface exactly once, got: {logs}"
        );
        assert!(
            logs.contains("reap_pending_children"),
            "wait failure must name the reaping site, got: {logs}"
        );
        assert!(
            logs.contains("child_wait_failed"),
            "wait failure must carry the typed cause, got: {logs}"
        );
        assert!(
            logs.contains(&FAIL_PID.to_string()),
            "wait failure must identify the pid, got: {logs}"
        );
        assert!(
            logs.contains("failure_kind") || logs.contains("error_kind"),
            "wait failure must carry the typed kind, got: {logs}"
        );
        assert!(
            logs.contains("os_error"),
            "wait failure must carry the OS code field, got: {logs}"
        );
        assert!(
            !logs.contains(&PENDING_PID.to_string()),
            "still-running polls must stay silent, got: {logs}"
        );
        assert!(
            !logs.contains(&REAPED_PID.to_string()),
            "reaped polls must drop silently, got: {logs}"
        );
        // Failures are bounded-conservative and pending is still running,
        // so both stay retained while the reaped entry drops.
        assert!(
            pending.iter().any(|e| e.child.pid() == Some(FAIL_PID)),
            "failed wait must stay retained"
        );
        assert!(
            pending.iter().any(|e| e.child.pid() == Some(PENDING_PID)),
            "pending wait must stay retained"
        );
        assert!(
            !pending.iter().any(|e| e.child.pid() == Some(REAPED_PID)),
            "reaped wait must drop"
        );
        // A repeat poll with the same error stays silent (dedupe).
        let mut repeat_remaining = 0;
        let repeat = capture_warns(|| {
            repeat_remaining = reap_poll(&mut pending);
        });
        assert!(
            repeat.is_empty(),
            "repeated identical failure must not log again, got: {repeat}"
        );
        assert_eq!(
            repeat_remaining, 2,
            "repeat poll retains the failing and pending entries"
        );
    }
}

#[cfg(all(test, unix))]
#[path = "../test_support/mod.rs"]
pub(crate) mod daemon_policy_test_support;

#[cfg(all(test, unix))]
mod daemon_policy_tests {
    use super::daemon_policy_test_support::Daemon;
    use super::*;

    #[tokio::test]
    async fn captured_policy_reaches_every_cleanup_path_incus() {
        let Some(daemon) = Daemon::isolated(
            "session::daemon_policy_tests::captured_policy_reaches_every_cleanup_path_incus",
        ) else {
            return;
        };
        let timeouts = policy::ContainerTimeouts::from_seconds([1; 5]).unwrap();
        check_cleanup_paths(&daemon, timeouts, false).await;

        // Provision keeps the complete bundle on successful transfer too.
        daemon.mode("ok");
        let cancel = CancellationToken::new();
        let backend = Backend::Incus {
            binary: "incus".into(),
        };
        let image = format!("images:alpine@sha256:{}", "a".repeat(64));
        let spec = Provision {
            timeouts,
            image: &image,
            mounts: &[],
            ledger: None,
            cancel: &cancel,
        };
        let session = provision(&backend, &spec).await.unwrap();
        assert_eq!(session.timeouts, timeouts);
        teardown(&session).await.unwrap();

        // Abort during init: ProvisionGuard must already own the stop policy.
        daemon.mode("hang-init");
        let mut pending = Box::pin(provision(&backend, &spec));
        tokio::select! {
            _ = &mut pending => panic!("init should still be running"),
            _ = daemon.wait_for("init ") => {}
        }
        daemon.mode("hang-stop");
        // Dropping the provision future must not block: the guard hands the
        // cleanup to a worker.
        let dropped = std::time::Instant::now();
        drop(pending);
        assert!(dropped.elapsed() < Duration::from_secs(4));
        // The cleanup runs on a worker a loaded runner can starve, so its
        // completion is bounded by the join alone.
        assert_eq!(
            await_outstanding_cleanups(daemon_policy_test_support::CLEANUP_JOIN_BOUND)
                .await
                .outstanding,
            0
        );
        // The captured stop timeout must reach the aborted provision's
        // cleanup: the daemon hangs for eight seconds on stop, so a prompt
        // removal proves the frozen timeout was used.
        let gap = daemon
            .gap_between("stop", "delete -f")
            .expect("the aborted provision never reached the removal");
        assert!(
            gap < daemon_policy_test_support::STOP_TIMEOUT_GAP_BOUND,
            "the aborted provision ignored the frozen stop timeout: {gap:?}"
        );
        assert!(daemon.log().contains("delete -f"));
    }

    #[tokio::test]
    async fn captured_policy_reaches_every_cleanup_path_docker() {
        let Some(daemon) = Daemon::isolated(
            "session::daemon_policy_tests::captured_policy_reaches_every_cleanup_path_docker",
        ) else {
            return;
        };
        let timeouts = policy::ContainerTimeouts::from_seconds([1; 5]).unwrap();
        check_cleanup_paths(&daemon, timeouts, true).await;
    }

    // Each backend runs in its own isolated subprocess, so their real-time
    // timeout checks can overlap without sharing daemon modes or cleanup workers.
    async fn check_cleanup_paths(
        daemon: &Daemon,
        timeouts: policy::ContainerTimeouts,
        docker: bool,
    ) {
        for path in ["async", "sync", "drop", "spawn-failure"] {
            daemon.mode("hang-stop");
            let session = Session {
                timeouts,
                backend: if docker {
                    Backend::Docker {
                        binary: "docker".into(),
                        runtime_flag: None,
                    }
                } else {
                    Backend::Incus {
                        binary: "incus".into(),
                    }
                },
                name: "owned-name".into(),
                ledger: None,
            };
            match path {
                "async" => {
                    let started = std::time::Instant::now();
                    teardown(&session).await.unwrap();
                    assert!(
                        started.elapsed() < Duration::from_secs(4),
                        "{path} ignored frozen stop timeout"
                    );
                }
                "sync" => {
                    let started = std::time::Instant::now();
                    teardown_sync(&session).unwrap();
                    assert!(
                        started.elapsed() < Duration::from_secs(4),
                        "{path} ignored frozen stop timeout"
                    );
                }
                "drop" => {
                    // The guard never blocks the dropping thread, so this
                    // measures the spawn, not the cleanup it started.
                    let dropped = std::time::Instant::now();
                    drop(SessionGuard::new(session));
                    assert!(
                        dropped.elapsed() < Duration::from_secs(4),
                        "drop blocked the dropping thread"
                    );
                    // The cleanup runs on a worker a loaded runner can
                    // starve, so its completion is bounded by the join
                    // alone, never by the wall clock around the join.
                    assert_eq!(
                        await_outstanding_cleanups(daemon_policy_test_support::CLEANUP_JOIN_BOUND)
                            .await
                            .outstanding,
                        0
                    );
                }
                "spawn-failure" => {
                    let started = std::time::Instant::now();
                    spawn_cleanup_with(session, None, |_| false);
                    assert!(
                        started.elapsed() < Duration::from_secs(4),
                        "{path} ignored frozen stop timeout"
                    );
                }
                _ => unreachable!(),
            }
            // The captured stop timeout must reach every cleanup path: the
            // daemon hangs for eight seconds on stop, so a removal that
            // follows the stop attempt promptly proves the path used the
            // frozen timeout instead of waiting out the hang.
            let (stop, removal) = if docker {
                ("kill ", "rm -f")
            } else {
                ("stop -f", "delete -f")
            };
            let gap = daemon
                .gap_between(stop, removal)
                .unwrap_or_else(|| panic!("{path} never reached {removal}"));
            assert!(
                gap < daemon_policy_test_support::STOP_TIMEOUT_GAP_BOUND,
                "{path} ignored frozen stop timeout: {gap:?}"
            );
            assert!(daemon.log().contains(if docker {
                "rm -f owned-name"
            } else {
                "delete -f owned-name"
            }));
        }
        daemon.mode("hang-delete");
        let session = Session {
            timeouts,
            backend: if docker {
                Backend::Docker {
                    binary: "docker".into(),
                    runtime_flag: None,
                }
            } else {
                Backend::Incus {
                    binary: "incus".into(),
                }
            },
            name: "owned-name".into(),
            ledger: None,
        };
        for sync in [false, true] {
            let start = std::time::Instant::now();
            let error = if sync {
                teardown_sync(&session)
            } else {
                teardown(&session).await
            }
            .unwrap_err();
            assert!(matches!(
                error,
                ContainerError::StageTimedOut {
                    timeout_secs: 1,
                    ..
                }
            ));
            assert!(start.elapsed() < Duration::from_secs(4));
        }
    }
}

#[cfg(all(test, unix))]
#[path = "../test_support/cleanup_stderr.rs"]
mod cleanup_stderr_tests;
