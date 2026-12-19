use crate::*;
use api::{AnswerPayload, RunSnapshot, RunStatus, StartRun};
use camino::{Utf8Path, Utf8PathBuf};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::broadcast;
use tokio_util::sync::CancellationToken;

/// Handcrafted histories bypass the writer, so emit its identity record too.
pub(crate) fn write_fixture_journal(meta: &Utf8Path, lines: &str) {
    let first: Value = serde_json::from_str(lines.lines().next().unwrap()).unwrap();
    let identity = json!({"generator_path": first["generator_path"], "contract_sha256": first["contract_sha256"], "package_sha256": first["package_sha256"], "read_bounds": engine::RunReadBounds::from(engine::JournalLimits::default())});
    std::fs::write(
        meta.join(engine::JOURNAL_IDENTITY_FILE),
        serde_json::to_vec(&identity).unwrap(),
    )
    .unwrap();
    std::fs::write(meta.join("journal.jsonl"), lines).unwrap();
}

/// The elapsed budget the timing tests declare.
///
/// It must exceed the run's own queue and startup: a loaded runner spent
/// 1.04 s there, so a one-second budget expired before the run reached the
/// state under test.
#[cfg(unix)]
pub(super) const ELAPSED_BUDGET_SECS: u64 = 3;

/// The dwell that lets the wall-clock budget expire before the resume.
///
/// It must exceed the budget, or the wall-clock case would not prove that
/// the expired budget is what stops the run.
#[cfg(unix)]
pub(super) const ELAPSED_BUDGET_DWELL: Duration = Duration::from_millis(3500);

/// Shared wall-clock bound for the removal tests' terminal-to-state-file poll.
/// Both tests wait on the same state writer and use the same persistence edge.
/// Five repeats per case under same-core CPU contention observed at most 363 µs
/// from terminal snapshot to the satisfying state read (five ordinary repeats
/// per case stayed below 1 ms). The fixed 1 s bound is over 2,700x that maximum;
/// this is an engineering margin, not a statistical guarantee. Keep the bound
/// fixed until a naturally occurring CI observation supports ratcheting it down.
pub(super) const REMOVAL_STATE_SYNC_BUDGET: Duration = Duration::from_secs(1);

pub(crate) fn temp_run_dir(name: &str) -> Utf8PathBuf {
    let dir = std::env::temp_dir().join(format!("service-test-{name}-{}", uuid::Uuid::now_v7()));
    Utf8PathBuf::from_path_buf(dir).expect("temporary directory path must be UTF-8")
}

/// Removes the temp root on drop so a failed assertion cannot leak test
/// directories (E04). A removal failure warns instead of being silently
/// ignored (E01).
pub(crate) struct TempGuard(pub(crate) Utf8PathBuf);

impl Drop for TempGuard {
    fn drop(&mut self) {
        if let Err(error) = std::fs::remove_dir_all(self.0.as_std_path()) {
            tracing::warn!(path = %self.0, %error, "test temp cleanup failed");
        }
    }
}

/// Service over `roots`/`runs_dir` with the deployment policy that every
/// test uses: no providers file, the default limits, and exclusive store
/// ownership. A test that needs another mode calls the constructor.
pub(crate) fn try_service(
    roots: Vec<Utf8PathBuf>,
    runs_dir: Utf8PathBuf,
) -> Result<LocalService, ServiceError> {
    LocalService::with_generator_roots_policy_and_store_mode(
        roots,
        runs_dir,
        None,
        policy::DEFAULT_MAX_ACTIVE_RUNS,
        policy::DEFAULT_MAX_TRACKED_RUNS,
        RunStoreMode::Exclusive,
        ServiceDeploymentPolicy::default(),
    )
}

/// [`try_service`] for the tests that only need a usable service.
pub(crate) fn test_service(roots: Vec<Utf8PathBuf>, runs_dir: Utf8PathBuf) -> LocalService {
    try_service(roots, runs_dir).expect("service should initialize")
}

/// Reopens a service on the store its predecessor owned.
///
/// A dropped `LocalService` releases the exclusive store lock only after its
/// in-flight run tasks settle, so admission is retried instead of raced.
pub(crate) async fn restart_service(
    roots: Vec<Utf8PathBuf>,
    runs_dir: Utf8PathBuf,
) -> LocalService {
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            match try_service(roots.clone(), runs_dir.clone()) {
                Ok(service) => return service,
                Err(_) => tokio::time::sleep(Duration::from_millis(50)).await,
            }
        }
    })
    .await
    .expect("service should reopen after its predecessor releases the store")
}

/// Waits for the exclusive service lock to become available after dropping
/// the last expected service owner. The terminal snapshot can be visible
/// before its engine task has returned and released the service's lock.
pub(crate) async fn wait_for_store_lock_release(runs_dir: Utf8PathBuf) {
    tokio::task::spawn_blocking(move || {
        let lock_path = runs_dir.join(".service.lock");
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(lock_path.as_std_path())
            .expect("service lock file should exist");
        file.lock()
            .expect("service store lock should become available");
        file.unlock().expect("test store lock should release");
    })
    .await
    .expect("store lock waiter should complete");
}

pub(crate) async fn read_journal_string(service: &LocalService, id: String) -> String {
    use tokio::io::AsyncReadExt as _;
    let mut opened = service
        .open_journal_stream(id)
        .await
        .expect("journal should open");
    let mut bytes = Vec::new();
    opened
        .file
        .read_to_end(&mut bytes)
        .await
        .expect("journal should read");
    if let Some(mut audit) = opened.audit {
        audit
            .read_to_end(&mut bytes)
            .await
            .expect("audit should read");
    }
    // Reassemble the merged record view in seq order: durable and
    // observation records share one seq space across sibling files.
    let text = String::from_utf8(bytes).expect("journal should be UTF-8");
    let mut lines: Vec<(u64, &str)> = text
        .lines()
        .filter(|line| !line.is_empty())
        .map(|line| {
            let seq = serde_json::from_str::<Value>(line)
                .ok()
                .and_then(|value| value.get("seq").and_then(Value::as_u64))
                .unwrap_or(0);
            (seq, line)
        })
        .collect();
    lines.sort_by_key(|(seq, _)| *seq);
    let mut merged = lines
        .into_iter()
        .map(|(_, line)| line)
        .collect::<Vec<_>>()
        .join("\n");
    if !merged.is_empty() {
        merged.push('\n');
    }
    merged
}

/// The merged durable/observation journal of `id`, decoded event by event.
pub(crate) async fn read_merged_journal_events(service: &LocalService, id: String) -> Vec<Value> {
    read_journal_string(service, id)
        .await
        .lines()
        .map(|line| serde_json::from_str(line).expect("journal line should be JSON"))
        .collect()
}

pub(crate) fn write_generator_package(root: &Utf8Path, id: &str) {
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

[[inputs.stages]]
id = "basic"

[[inputs.stages.fields]]
id = "name"
required = true
type = "string"

[permissions]
fs_read = []
fs_write = []
network = []
commands = []
side_effects = "none"
side_effects_scope = "invocation"

[permissions.containers]
enabled = false"#
        ),
    )
    .expect("manifest should be written");
}

pub(crate) async fn run_interrupted_agent_command(
    name: &str,
    on_indeterminate: &str,
) -> (RunStatus, String, Utf8PathBuf) {
    let root = temp_run_dir(name);
    let _ = std::fs::remove_dir_all(&root);
    let _temp = TempGuard(root.clone());
    let generator = root.join("generator");
    let runs = root.join("runs");
    std::fs::create_dir_all(generator.join("prompts")).expect("generator dirs");
    // The marker is written by the parent only AFTER spawning and probing the
    // long-lived child. `ran` alone is pre-spawn and cannot synchronize a timeout.
    // Keep the real shell, 60s sleep, and the second-attempt branch unchanged.
    let script = r#"if [ ! -f ran ]; then : > ran; sleep 60 & child=$!; if kill -0 "$child"; then printf '%s %s\n' "$$" "$child" > ready; fi; wait "$child"; else echo done; fi"#;
    let script_toml = serde_json::to_string(script).expect("quote shell script");
    std::fs::write(
            generator.join(contract::MANIFEST_FILE),
            format!(
                r#"
[generator]
id = "generator"
name = "Generator"
version = "0.1.0"

[[flow]]
id = "agent"
output = "agent_result"
type = "llm.agent"
# Keep the real 15s deadline and 60s side effect. The test holds Tokio's
# clock until the real child is ready, including on slow Windows runners.
retry = {{ max_attempts = 2, backoff_ms = 0, timeout_secs = 15, on_indeterminate = "{on_indeterminate}" }}

[flow.params]
max_iterations = 4
max_tokens_total = 4096
prompt = "prompts/agent.j2"

[[flow.params.tools]]
kind = "command"
name = "long_task"
command = ["sh", "-c", {script_toml}]

[llm]
max_tokens = 256
temperature = 0.0

[llm.model]
model = "fake"
provider = "fake"

[permissions]
fs_read = []
fs_write = []
network = []
side_effects_scope = "invocation"
side_effects = "allowed"
commands = [{{ bin = "sh", args = ["-c", {script_toml}], purpose = "interrupted side effect", isolation = "trusted_host" }}]

[permissions.containers]
enabled = false"#
            ),
        )
        .expect("generator manifest");
    std::fs::write(
        generator.join("prompts/agent.j2"),
        r#"Run the long task once, then finish.

FAKE_TOOL_SEQUENCE: [{"name":"long_task","args":{}}]
FAKE_AGENT_FINAL:
done
"#,
    )
    .expect("prompt");
    let service = test_service(vec![root.clone()], runs.clone());
    let clock = tokio::time::Instant::now();
    let (id, run_dir, pids) = with_fixed_clock("agent child readiness", async {
        let id = service
            .start_run(StartRun {
                generator_id: "generator".into(),
                inputs: BTreeMap::new(),
                ..Default::default()
            })
            .await
            .expect("agent run should start");
        let run_dir = service.run_dir_for(&id).await.expect("run dir");
        let ready = run_workspace_dir(&run_dir).join("ready");
        // A new UUID root/run workspace makes this acknowledgement fresh.
        // No Tokio sleeps: neither readiness nor its watchdog may move time.
        let pids = loop {
            if let Ok(text) = std::fs::read_to_string(&ready) {
                let pids: Vec<u32> = text
                    .split_whitespace()
                    .filter_map(|pid| pid.parse().ok())
                    .collect();
                if pids.len() == 2 && pids.iter().all(|pid| *pid > 0) {
                    break pids;
                }
            }
            tokio::task::yield_now().await;
        };
        assert!(
            pids.iter().all(|pid| agent_process_exists(*pid)),
            "ready child must still be alive"
        );
        (id, run_dir, pids)
    })
    .await;
    assert_eq!(tokio::time::Instant::now(), clock);
    tokio::time::advance(std::time::Duration::from_secs(15)).await;
    assert_eq!(
        tokio::time::Instant::now() - clock,
        std::time::Duration::from_secs(15)
    );
    // The retry has its own 15s timer. Keep time held while real process I/O,
    // cancellation, journal writes and the repeat/fail attempt settle; ordinary
    // polling helpers use Tokio sleeps and would auto-advance that timer.
    let snapshot = with_fixed_clock("agent terminal/cleanup", async {
        let snapshot = loop {
            let snapshot = service.snapshot(id.clone()).await.expect("snapshot");
            if snapshot.state.is_terminal() {
                break snapshot;
            }
            tokio::task::yield_now().await;
        };
        while pids.iter().any(|pid| agent_process_exists(*pid)) {
            tokio::task::yield_now().await;
        }
        snapshot
    })
    .await;
    let journal =
        std::fs::read_to_string(run_meta_dir(&run_dir).join("journal.jsonl")).unwrap_or_default();
    drop(service);
    (snapshot.state, journal, run_dir)
}

/// Poll a test phase without letting Tokio become idle and auto-advance paused
/// time. The always-runnable yield branch also bounds missing readiness and
/// stuck real I/O by WALL time, not by the very clock this helper must hold.
async fn with_fixed_clock<T>(phase: &str, future: impl std::future::Future<Output = T>) -> T {
    let clock = tokio::time::Instant::now();
    let watchdog = std::time::Instant::now();
    tokio::pin!(future);
    loop {
        assert_eq!(
            tokio::time::Instant::now(),
            clock,
            "clock moved during {phase}"
        );
        assert!(
            watchdog.elapsed() < std::time::Duration::from_secs(60),
            "wall-clock watchdog expired during {phase}"
        );
        tokio::select! {
            biased;
            result = &mut future => {
                assert_eq!(tokio::time::Instant::now(), clock, "clock moved during {phase}");
                return result;
            }
            _ = tokio::task::yield_now() => {}
        }
    }
}

// Use the same shell PID namespace as the command on Unix and Windows (Git sh).
// Signal zero observes only; the production ProcessTreeGuard must kill/reap the
// real process tree. Probe both the parent and child, including zombies.
fn agent_process_exists(pid: u32) -> bool {
    std::process::Command::new("sh")
        .args(["-c", "kill -0 \"$1\" 2>/dev/null", "probe"])
        .arg(pid.to_string())
        .status()
        .expect("probe agent process tree")
        .success()
}

/// Continues a terminally failed source after its journal-terminal state has
/// been observed. A terminal journal entry can be visible before the in-memory
/// task slot and execution lease settle; in that bounded window the source fork
/// lease is correctly fail-closed with the typed `InFlight` refusal (reason
/// "source run is executing or has in-flight work"). Retry only that exact
/// category and return every other refusal to the caller, so a real regression
/// stays visible while tests that expect a different refusal can assert it.
#[cfg(unix)]
pub(crate) async fn continue_after_source_settlement_result(
    service: &LocalService,
    source_id: &str,
) -> Result<String, ContinuationRefusal> {
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            match service.continue_run(source_id).await {
                Ok(child_id) => return Ok(child_id),
                Err(ContinuationRefusal::InFlight) => {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                Err(other) => return Err(other),
            }
        }
    })
    .await
    .expect("failed source should settle within the liveness guard")
}

#[cfg(unix)]
pub(crate) async fn continue_after_source_settlement(
    service: &LocalService,
    source_id: &str,
) -> String {
    match continue_after_source_settlement_result(service, source_id).await {
        Ok(child_id) => child_id,
        Err(other) => panic!(
            "source continuation refused with `{reason}` ({other:?}) while settling; \
             only InFlight is the transient settlement refusal",
            reason = other.reason()
        ),
    }
}

pub(crate) async fn wait_for_snapshot(
    service: &LocalService,
    id: &str,
    state: RunStatus,
) -> RunSnapshot {
    // A loaded runner can spend a second in the run's own startup, so the
    // window has to outlast it: the state under test is reached after the
    // run starts, not before.
    for _ in 0..500 {
        let snapshot = service
            .snapshot(id.to_string())
            .await
            .expect("run snapshot should exist");
        if snapshot.state == state {
            return snapshot;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!(
        "run {id} did not reach state `{state}`; snapshot={:?}; journal={}",
        service.snapshot(id.to_string()).await,
        read_journal_string(service, id.to_string()).await
    );
}

/// Waits until the run's execution lease is free again.
///
/// A suspended run's engine task releases the lease just after it publishes
/// its prompt, so a test that acts on the run has to wait for that release
/// rather than for a fixed span of time.
pub(crate) async fn wait_for_run_execution_lease(run_dir: &Utf8Path) {
    for _ in 0..600 {
        match crate::run_dirs::try_lock_existing_run_execution(run_dir) {
            Ok(Some(_lease)) => return,
            Ok(None) => {}
            Err(error) => panic!("the run execution lease could not be read: {error}"),
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("the run execution lease was still held");
}

/// Waits until the exclusive runs-directory lock is free again.
///
/// A dropped `LocalService` releases the store only when the last
/// clone of its inner state is gone, and in-flight run tasks hold those
/// clones while they settle. A restart on the same runs directory must
/// therefore wait for the store instead of racing the previous service's
/// teardown.
pub(crate) async fn wait_for_runs_store_release(runs: &Utf8Path) {
    for _ in 0..2000 {
        match crate::run_dirs::lock_runs_directory(runs) {
            // The probe lock is released immediately; it only proves the
            // previous owner is gone.
            Ok(file) => {
                drop(file);
                return;
            }
            Err(_) => tokio::time::sleep(std::time::Duration::from_millis(10)).await,
        }
    }
    panic!("runs directory `{runs}` was never released by the previous service");
}

pub(crate) async fn wait_for_terminal_snapshot(service: &LocalService, id: &str) -> RunSnapshot {
    // 60s polling budget: long-timeout interrupt tests (15s attempt
    // timeout plus retry and Windows scheduling overhead) must fit
    // inside the wait.
    for _ in 0..6000 {
        let snapshot = service
            .snapshot(id.to_string())
            .await
            .expect("run snapshot should exist");
        if snapshot.state.is_terminal() {
            return snapshot;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("run did not reach a terminal state");
}

/// Starts the `ask-user` fixture and answers its prompt through the API.
/// Admission-time answers keyed by bare node id are never honored:
/// question ids bind the full resolved content
/// (`<node>:ask_user:<hex>`, E08f), so tests drive answers
/// interactively and assert on the returned prompt id instead of
/// assuming a node id. Returns the run id once the answer is accepted.
pub(crate) async fn start_ask_user_and_answer(service: &LocalService, mode: &str) -> String {
    let id = service
        .start_run(StartRun {
            generator_id: "ask-user".into(),
            inputs: BTreeMap::new(),
            ..Default::default()
        })
        .await
        .expect("ask-user run should start");
    let waiting = wait_for_snapshot(service, &id, RunStatus::Waiting).await;
    let question = waiting.question.expect("run should ask its question");
    assert!(
        question.id.starts_with("choose_mode:ask_user:"),
        "question id must bind the resolved content, got `{}`",
        question.id
    );
    service
        .answer(
            id.clone(),
            question.id,
            AnswerPayload {
                values: BTreeMap::from([("answer".into(), json!(mode))]),
            },
        )
        .await
        .expect("answer should be accepted");
    id
}

pub(crate) fn synthetic_hitl_record(root: &Utf8Path, run_id: &str) -> RunRecord {
    synthetic_record(root, run_id, "ask-user")
}

pub(crate) fn synthetic_record(root: &Utf8Path, run_id: &str, generator: &str) -> RunRecord {
    let generators =
        Utf8PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/generators");
    let service = test_service(vec![generators], root.join("runs"));
    let contract = service
        .load_generator(generator)
        .expect("generator fixture should load");
    let run_dir = root.join("runs").join(run_id);
    prepare_api_run_directory(&run_dir).expect("run directory should prepare");
    let package_sha256 = pin_test_package(&contract.root, &run_dir);
    let (events, _) = broadcast::channel(512);
    let record = RunRecord {
        contract: contract.clone(),
        contract_sha256: contract.sha256.clone(),
        package_sha256: Some(package_sha256.clone()),
        inputs: BTreeMap::new(),
        answers: BTreeMap::new(),
        confirmations: BTreeMap::new(),
        priority: 0,
        parent_run_id: None,
        preempted: false,
        state: RunStatus::Queued,
        run_dir: run_dir.clone(),
        artifacts: None,
        question: None,
        confirm: None,
        events,
        cancellation: CancellationToken::new(),
        scheduler_yield: CancellationToken::new(),
        task: Arc::new(Mutex::new(None)),
        queued_at: Some(chrono::Utc::now()),
        owner_id: String::new(),
        ephemeral: false,
        diagnostics: Vec::new(),
    };
    write_run_event(
        &record,
        "run_queued",
        json!({
            "run_id": run_id,
            "generator": format!("{}@{}", contract.manifest.generator.id, contract.manifest.generator.version),
            "generator_path": contract.root,
            "contract_sha256": contract.sha256,
            "package_sha256": package_sha256,
            "inputs": {},
            "answers": {},
            "confirmations": {},
            "schema_version": api::JOURNAL_SCHEMA_VERSION,
            "elapsed_budget_mode": policy::ElapsedBudgetMode::WallClock,
        }),
    )
    .expect("queued event should append");
    record
}

pub(crate) fn synthetic_question() -> api::FormSpec {
    api::FormSpec {
        id: "q1".into(),
        title: "Question".into(),
        mcp_urls: None,
        title_i18n: Default::default(),
        fields: vec![],
    }
}

pub(crate) fn temp_root(name: &str) -> Utf8PathBuf {
    let dir = std::env::temp_dir().join(format!("accept-{name}-{}", uuid::Uuid::now_v7()));
    Utf8PathBuf::from_path_buf(dir).expect("temp path must be UTF-8")
}

/// Counts actual pre-execution snapshot uses and disk fallbacks in one store.
/// Registration is scoped; production builds contain no probe or registry.
pub(crate) struct SpawnJournalProbe {
    root: Utf8PathBuf,
    counts: Arc<Mutex<BTreeMap<Utf8PathBuf, (usize, usize)>>>,
}

type SpawnProbeRegistry =
    BTreeMap<Utf8PathBuf, std::sync::Weak<Mutex<BTreeMap<Utf8PathBuf, (usize, usize)>>>>;
fn spawn_probe_registry() -> &'static Mutex<SpawnProbeRegistry> {
    static REGISTRY: std::sync::OnceLock<Mutex<SpawnProbeRegistry>> = std::sync::OnceLock::new();
    REGISTRY.get_or_init(Mutex::default)
}
impl SpawnJournalProbe {
    pub(crate) fn new(root: Utf8PathBuf) -> Self {
        let counts = Arc::new(Mutex::new(BTreeMap::new()));
        spawn_probe_registry()
            .lock()
            .unwrap()
            .insert(root.clone(), Arc::downgrade(&counts));
        Self { root, counts }
    }
    pub(crate) fn counts(&self, path: &Utf8Path) -> (usize, usize) {
        self.counts
            .lock()
            .unwrap()
            .get(path)
            .copied()
            .unwrap_or_default()
    }
}
impl Drop for SpawnJournalProbe {
    fn drop(&mut self) {
        spawn_probe_registry().lock().unwrap().remove(&self.root);
    }
}
pub(crate) fn record_spawn_journal_use(path: &Utf8Path, snapshot: bool) {
    for (root, probe) in spawn_probe_registry().lock().unwrap().iter() {
        if path.starts_with(root)
            && let Some(counts) = probe.upgrade()
        {
            let mut counts = counts.lock().unwrap();
            let entry = counts.entry(path.to_path_buf()).or_default();
            if snapshot {
                entry.0 += 1;
            } else {
                entry.1 += 1;
            }
        }
    }
}

/// Complete a synthetic admission with the same pinned package as production.
pub(crate) fn pin_test_package(source: &Utf8Path, run_dir: &Utf8Path) -> String {
    let sha =
        crate::package::package_identity_sha256(source, &crate::package::PackageLimits::default())
            .expect("package identity");
    crate::run_package::copy(source, run_dir, &sha, &policy::OperationalLimits::default())
        .expect("pin test package");
    sha
}

// One-shot, path-scoped rendezvous at the suspension publication boundary.
type SuspensionGate = (
    tokio::sync::oneshot::Sender<()>,
    tokio::sync::oneshot::Receiver<()>,
);
static SUSPENSION_GATES: std::sync::LazyLock<Mutex<BTreeMap<Utf8PathBuf, SuspensionGate>>> =
    std::sync::LazyLock::new(|| Mutex::new(BTreeMap::new()));

pub(crate) fn gate_suspension_commit(
    runs: Utf8PathBuf,
) -> (
    tokio::sync::oneshot::Receiver<()>,
    tokio::sync::oneshot::Sender<()>,
) {
    let (reached, observed) = tokio::sync::oneshot::channel();
    let (release, resume) = tokio::sync::oneshot::channel();
    assert!(
        SUSPENSION_GATES
            .lock()
            .unwrap()
            .insert(runs, (reached, resume))
            .is_none()
    );
    (observed, release)
}

pub(crate) async fn pause_suspension_commit(run_dir: &Utf8Path) {
    let gate = SUSPENSION_GATES
        .lock()
        .unwrap()
        .remove(run_dir.parent().unwrap());
    if let Some((reached, resume)) = gate {
        let _ = reached.send(());
        let _ = resume.await;
    }
}

// Path-scoped, one-shot checkpoints; dropping the probe removes unused gates.
type QueueGate = (
    tokio::sync::oneshot::Sender<Utf8PathBuf>,
    tokio::sync::oneshot::Receiver<()>,
);
static QUEUE_GATES: std::sync::LazyLock<Mutex<BTreeMap<(Utf8PathBuf, &'static str), QueueGate>>> =
    std::sync::LazyLock::new(|| Mutex::new(BTreeMap::new()));

pub(crate) struct QueueProbe(pub(crate) Utf8PathBuf);
impl QueueProbe {
    pub(crate) fn gate(
        &self,
        phase: &'static str,
    ) -> (
        tokio::sync::oneshot::Receiver<Utf8PathBuf>,
        tokio::sync::oneshot::Sender<()>,
    ) {
        let (reached, observed) = tokio::sync::oneshot::channel();
        let (release, resume) = tokio::sync::oneshot::channel();
        assert!(
            QUEUE_GATES
                .lock()
                .unwrap()
                .insert((self.0.clone(), phase), (reached, resume))
                .is_none()
        );
        (observed, release)
    }
}
impl Drop for QueueProbe {
    fn drop(&mut self) {
        QUEUE_GATES
            .lock()
            .unwrap()
            .retain(|(root, _), _| root != &self.0);
    }
}

pub(crate) async fn queue_checkpoint(run_dir: &Utf8Path, phase: &'static str) {
    let gate = {
        let mut gates = QUEUE_GATES.lock().unwrap();
        let key = gates
            .keys()
            .find(|(root, point)| run_dir.starts_with(root) && *point == phase)
            .cloned();
        key.and_then(|key| gates.remove(&key))
    };
    if let Some((reached, resume)) = gate {
        let _ = reached.send(run_dir.to_owned());
        let _ = resume.await;
    }
}
