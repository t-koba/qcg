use camino::Utf8PathBuf;
use contract::{CommandIsolation, CommandPermission, Permissions};
use serde_json::{Value, json};
use std::process::Stdio;
use tokio::io::AsyncWriteExt as _;
use tokio::process::Command;
use tokio::time::Duration;
use tokio_util::sync::CancellationToken;

use super::error::GatewayError;
use super::process::{
    ProcessTreeGuard, StreamReadError, args_allowed_in, command_permission_summaries,
    command_permission_summary, configure_process_group, read_stream_bounded,
    resolve_command_program,
};

/// Resolved command execution bounds. The contract supplies the values;
/// the gateway enforces them without knowing `RuntimeLimits`.
#[derive(Debug, Clone, Copy)]
pub struct CommandBounds {
    pub timeout_seconds: u64,
    pub input_limit_bytes: Option<usize>,
    pub output_limit_bytes: Option<usize>,
}

#[derive(Debug, Clone)]
pub struct CmdGateway {
    container_timeouts: policy::ContainerTimeouts,
    permissions: Permissions,
    bounds: CommandBounds,
    workspace: Utf8PathBuf,
    /// Additional run-private absolute roots (for example the run metadata
    /// directory holding E13 snapshots) that a static `*` may match. The
    /// workspace itself is always an allowed root; extras only widen to
    /// other per-run directories, never to the host.
    extra_allowed_roots: Vec<Utf8PathBuf>,
    cancellation: CancellationToken,
    /// Run-scoped cgroup-v2 cleanup scope when crash recovery is enabled.
    /// `None` preserves existing live cancellation with no crash claim.
    host_cgroup: Option<policy::HostCgroupScope>,
    /// Journals container effect intents and closures; `None` creates
    /// containers unjournaled (gateways built outside a run).
    effects: Option<std::sync::Arc<dyn container::EffectLedger>>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct CommandOutput {
    pub status: i32,
    pub stdout: String,
    pub stderr: String,
    /// Raw stdout bytes retained for strict machine-readable command modes.
    pub stdout_bytes: Vec<u8>,
    /// Raw stderr bytes retained for diagnostics without lossy decoding.
    pub stderr_bytes: Vec<u8>,
    /// Exact argv handed to the host process. For container workloads this is
    /// the full runner invocation, including the destination `--network`.
    pub invoked_argv: Vec<String>,
}

impl CmdGateway {
    pub fn new(permissions: Permissions, workspace: Utf8PathBuf) -> Self {
        Self {
            container_timeouts: policy::ContainerTimeouts::default(),
            permissions,
            bounds: CommandBounds {
                timeout_seconds: 30,
                input_limit_bytes: None,
                output_limit_bytes: None,
            },
            workspace,
            extra_allowed_roots: Vec::new(),
            cancellation: CancellationToken::new(),
            host_cgroup: None,
            effects: None,
        }
    }

    pub fn with_container_timeouts(mut self, timeouts: policy::ContainerTimeouts) -> Self {
        self.container_timeouts = timeouts;
        self
    }

    pub fn with_bounds(mut self, bounds: CommandBounds) -> Self {
        self.bounds = bounds;
        self
    }

    /// Adds a run-private absolute root (E13 snapshot/metadata) that a
    /// static wildcard may match. Only per-run directories belong here.
    pub fn with_extra_allowed_root(mut self, root: Utf8PathBuf) -> Self {
        self.extra_allowed_roots.push(root);
        self
    }

    pub fn with_cancellation(mut self, cancellation: CancellationToken) -> Self {
        self.cancellation = cancellation;
        self
    }

    /// Attaches the run-scoped cgroup cleanup scope. `None` keeps the
    /// existing live process-group behavior with no crash-cleanup claim.
    pub fn with_host_cgroup(mut self, scope: Option<policy::HostCgroupScope>) -> Self {
        self.host_cgroup = scope;
        self
    }

    /// Attaches the run's container effect ledger.
    pub fn with_effects(mut self, ledger: std::sync::Arc<dyn container::EffectLedger>) -> Self {
        self.effects = Some(ledger);
        self
    }

    /// The run's container effect ledger, shared with MCP launches.
    pub fn effect_ledger(&self) -> Option<std::sync::Arc<dyn container::EffectLedger>> {
        self.effects.clone()
    }

    /// Current run-scoped cgroup scope, if any.
    pub fn host_cgroup(&self) -> Option<&policy::HostCgroupScope> {
        self.host_cgroup.as_ref()
    }

    /// Resolves the contract's declared destination to a runner network plan
    /// before any daemon call. The allowlist is re-checked here so a gateway
    /// built outside contract loading cannot grant broader reach.
    fn container_network(
        &self,
        backend: &container::Backend,
    ) -> Result<container::ContainerNetwork, GatewayError> {
        match &self.permissions.containers.network {
            contract::ContainerNetwork::None => Ok(container::ContainerNetwork::default()),
            contract::ContainerNetwork::Destination { host } => {
                if !self.permissions.network.iter().any(|entry| entry == host) {
                    return Err(GatewayError::NetworkDenied { host: host.clone() });
                }
                let plan = container::ContainerNetwork::destination(host)?;
                if matches!(backend, container::Backend::Incus { .. }) {
                    return Err(container::ContainerError::InvalidDestination {
                        host: host.clone(),
                        reason: "destination-scoped networking requires a Docker-family runtime"
                            .into(),
                    }
                    .into());
                }
                Ok(plan)
            }
        }
    }

    /// Resolves the contract's declared resource bounds into a validated
    /// runner plan. Re-validated here so a gateway built outside contract
    /// loading can never render a broken runner invocation.
    fn container_limits(
        &self,
        backend: &container::Backend,
    ) -> Result<container::ContainerLimits, GatewayError> {
        let declared = &self.permissions.containers.resources;
        let limits = container::ContainerLimits::try_from(declared)?;
        if !declared.is_default() && matches!(backend, container::Backend::Incus { .. }) {
            return Err(container::ContainerError::InvalidResources {
                reason: "container resource bounds require a Docker-family runtime".into(),
            }
            .into());
        }
        Ok(limits)
    }

    pub async fn run(&self, argv: &[String]) -> Result<CommandOutput, GatewayError> {
        self.run_with_limits(
            argv,
            self.bounds.timeout_seconds,
            self.bounds.output_limit_bytes,
        )
        .await
    }

    pub async fn run_with_limits(
        &self,
        argv: &[String],
        timeout_seconds: u64,
        output_limit_bytes: Option<usize>,
    ) -> Result<CommandOutput, GatewayError> {
        self.run_with_limits_and_stdin(argv, timeout_seconds, output_limit_bytes, None)
            .await
    }

    pub async fn run_with_limits_and_stdin(
        &self,
        argv: &[String],
        timeout_seconds: u64,
        output_limit_bytes: Option<usize>,
        stdin: Option<&[u8]>,
    ) -> Result<CommandOutput, GatewayError> {
        let permission = self.command_permission(argv)?;
        match permission.isolation.as_ref().ok_or_else(|| {
            GatewayError::CommandIsolationMissing {
                bin: permission.bin.clone(),
            }
        })? {
            CommandIsolation::TrustedHost => {
                self.run_host_process(
                    argv,
                    timeout_seconds,
                    output_limit_bytes,
                    stdin,
                    self.host_cgroup.as_ref(),
                )
                .await
            }
            CommandIsolation::Container => {
                self.run_container_process(
                    argv,
                    permission.image.as_deref().ok_or_else(|| {
                        GatewayError::ContainerImageMissing {
                            bin: permission.bin.clone(),
                        }
                    })?,
                    timeout_seconds,
                    output_limit_bytes,
                    stdin,
                )
                .await
            }
        }
    }

    async fn run_container_process(
        &self,
        argv: &[String],
        image: &str,
        timeout_seconds: u64,
        output_limit_bytes: Option<usize>,
        stdin: Option<&[u8]>,
    ) -> Result<CommandOutput, GatewayError> {
        let mounts = vec![(self.workspace.clone(), "/work".to_string(), false)];
        self.run_container_workload(
            ContainerWorkload {
                image,
                mounts: &mounts,
                workdir: Some("/work"),
                workload_argv: argv,
                stdin,
            },
            timeout_seconds,
            output_limit_bytes,
        )
        .await
    }

    /// Runs one workload inside the declared container backend. Docker-family
    /// backends execute one-shot `run`; Incus-like backends
    /// provision a managed instance first. Every path owns a session guard,
    /// so cancel/timeout never orphans the daemon-side container.
    pub async fn run_container_workload(
        &self,
        spec: ContainerWorkload<'_>,
        timeout_seconds: u64,
        output_limit_bytes: Option<usize>,
    ) -> Result<CommandOutput, GatewayError> {
        use container::{Backend, Mount, Provision, SessionGuard, provision, teardown};
        let bin = spec
            .workload_argv
            .first()
            .cloned()
            .ok_or(GatewayError::EmptyCommand)?;
        let declared = self
            .permissions
            .containers
            .runtime
            .as_ref()
            .ok_or_else(|| GatewayError::ContainerRuntimeMissing { bin: bin.clone() })?;
        let backend = container::resolve_backend(declared)
            .ok_or_else(|| GatewayError::ContainerRuntimeMissing { bin: bin.clone() })?;
        let mounts: Vec<Mount<'_>> = spec
            .mounts
            .iter()
            .map(|(host, guest, readonly)| Mount {
                host: host.as_std_path(),
                guest,
                readonly: *readonly,
            })
            .collect();
        let network = self.container_network(&backend)?;
        let resources = self.container_limits(&backend)?;
        // The intent is journaled and the unique name allocated before any
        // daemon call; both families create the instance under that name.
        let session = provision(
            &backend,
            &Provision {
                timeouts: self.container_timeouts,
                image: spec.image,
                mounts: &mounts,
                ledger: self.effects.clone(),
                cancel: &self.cancellation,
            },
        )
        .await?;
        let guard = SessionGuard::new(session.clone());
        let container_argv = match &backend {
            Backend::Docker {
                binary,
                runtime_flag,
            } => container::docker_run_argv(&container::DockerRunSpec {
                binary,
                runtime_flag: runtime_flag.as_deref(),
                name: &session.name,
                labels: &session.labels(),
                mounts: &mounts,
                workdir: spec.workdir,
                env_names: &[],
                image: spec.image,
                workload: spec.workload_argv,
                stdin_pipe: spec.stdin.is_some(),
                network: &network,
                resources: &resources,
            }),
            Backend::Incus { binary } => container::incus_exec_argv(
                binary,
                &session.name,
                spec.workdir.or_else(|| {
                    mounts
                        .first()
                        .map(|mount| mount.guest)
                        .filter(|guest| !guest.is_empty())
                }),
                &[],
                spec.workload_argv,
            ),
        };
        let result = self
            // Runtime clients are not host payloads; daemon lifecycle
            // stays under the existing container owner, never this scope.
            .run_host_process(
                &container_argv,
                timeout_seconds,
                output_limit_bytes,
                spec.stdin,
                None,
            )
            .await;
        // Awaited cleanup on every exit path (`--rm` alone leaves a
        // client-side timeout's daemon container running). Disarm only on
        // success: a failed teardown stays armed so the guard backstop
        // retries it, and the workload result below stays the workload's own
        // outcome (failing it would lose successful work and invite
        // duplicate side effects on retry) while the failure remains
        // visible for shutdown reporting (B06, C05).
        match teardown(&session).await {
            Ok(()) => guard.disarm(),
            Err(_) => container::record_cleanup_failure(),
        }
        result
    }

    #[doc(hidden)]
    pub async fn run_trusted_process(
        &self,
        argv: &[String],
        timeout_seconds: u64,
        output_limit_bytes: Option<usize>,
    ) -> Result<CommandOutput, GatewayError> {
        self.run_trusted_process_with_stdin(argv, timeout_seconds, output_limit_bytes, None)
            .await
    }

    #[doc(hidden)]
    pub async fn run_trusted_process_with_stdin(
        &self,
        argv: &[String],
        timeout_seconds: u64,
        output_limit_bytes: Option<usize>,
        stdin_bytes: Option<&[u8]>,
    ) -> Result<CommandOutput, GatewayError> {
        self.run_host_process(
            argv,
            timeout_seconds,
            output_limit_bytes,
            stdin_bytes,
            self.host_cgroup.as_ref(),
        )
        .await
    }

    async fn run_host_process(
        &self,
        argv: &[String],
        timeout_seconds: u64,
        output_limit_bytes: Option<usize>,
        stdin_bytes: Option<&[u8]>,
        scope: Option<&policy::HostCgroupScope>,
    ) -> Result<CommandOutput, GatewayError> {
        let (bin, args) = argv.split_first().ok_or(GatewayError::EmptyCommand)?;
        if self
            .bounds
            .input_limit_bytes
            .is_some_and(|limit| stdin_bytes.is_some_and(|bytes| bytes.len() > limit))
        {
            return Err(GatewayError::CommandInputTooLarge { bin: bin.clone() });
        }
        let program = resolve_command_program(&self.workspace, bin)?;
        let mut command = Command::new(program);
        command
            .args(args)
            .current_dir(&self.workspace)
            .env_clear()
            .env("PATH", std::env::var("PATH").unwrap_or_default())
            .env("TMPDIR", self.workspace.as_str())
            .stdin(if stdin_bytes.is_some() {
                Stdio::piped()
            } else {
                Stdio::null()
            })
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        configure_process_group(&mut command);
        // Race-free cgroup self-placement before payload execution. Fails
        // before launch when the delegation is invalid; `None` keeps the
        // existing live process-group behavior with no crash claim.
        if let Some(scope) = scope {
            crate::host_cgroup::apply_scope_to_tokio_command(&mut command, Some(scope))
                .map_err(|error| GatewayError::Io(std::io::Error::other(error.to_string())))?;
        }
        let mut child = command.spawn()?;
        let mut process_tree = ProcessTreeGuard::attach(&child)?;
        let pid = child.id();
        let stdin_task = if let Some(stdin_bytes) = stdin_bytes {
            let mut stdin = child
                .stdin
                .take()
                .ok_or_else(|| std::io::Error::other("command stdin pipe was not available"))?;
            let stdin_bytes = stdin_bytes.to_vec();
            Some(tokio::spawn(async move {
                let result = stdin.write_all(&stdin_bytes).await;
                drop(stdin);
                result
            }))
        } else {
            None
        };
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| std::io::Error::other("command stdout pipe was not available"))?;
        let stderr = child
            .stderr
            .take()
            .ok_or_else(|| std::io::Error::other("command stderr pipe was not available"))?;
        let output_bytes = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let stdout_task = tokio::spawn(read_stream_bounded(
            stdout,
            output_bytes.clone(),
            output_limit_bytes,
        ));
        let stderr_task = tokio::spawn(read_stream_bounded(
            stderr,
            output_bytes,
            output_limit_bytes,
        ));
        let mut stdout_task = stdout_task;
        let mut stderr_task = stderr_task;
        let mut stdout_result: Option<Result<Vec<u8>, StreamReadError>> = None;
        let mut stderr_result: Option<Result<Vec<u8>, StreamReadError>> = None;
        let mut child_status: Option<std::process::ExitStatus> = None;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(timeout_seconds);

        enum CommandEvent {
            Canceled,
            TimedOut,
            Child(Result<std::process::ExitStatus, std::io::Error>),
            Stdout(Result<Result<Vec<u8>, StreamReadError>, tokio::task::JoinError>),
            Stderr(Result<Result<Vec<u8>, StreamReadError>, tokio::task::JoinError>),
        }

        macro_rules! stop_tasks {
            () => {{
                stdout_task.abort();
                stderr_task.abort();
                if let Some(stdin_task) = stdin_task.as_ref() {
                    stdin_task.abort();
                }
            }};
        }

        loop {
            if child_status.is_some() && stdout_result.is_some() && stderr_result.is_some() {
                break;
            }
            let event = if child_status.is_none() {
                tokio::select! {
                    _ = self.cancellation.cancelled() => CommandEvent::Canceled,
                    _ = tokio::time::sleep_until(deadline) => CommandEvent::TimedOut,
                    result = child.wait() => CommandEvent::Child(result),
                    result = &mut stdout_task, if stdout_result.is_none() => CommandEvent::Stdout(result),
                    result = &mut stderr_task, if stderr_result.is_none() => CommandEvent::Stderr(result),
                }
            } else {
                tokio::select! {
                    _ = self.cancellation.cancelled() => CommandEvent::Canceled,
                    _ = tokio::time::sleep_until(deadline) => CommandEvent::TimedOut,
                    result = &mut stdout_task, if stdout_result.is_none() => CommandEvent::Stdout(result),
                    result = &mut stderr_task, if stderr_result.is_none() => CommandEvent::Stderr(result),
                }
            };

            match event {
                CommandEvent::Canceled => {
                    process_tree.terminate(&mut child, pid).await;
                    stop_tasks!();
                    return Err(GatewayError::Canceled);
                }
                CommandEvent::TimedOut => {
                    process_tree.terminate(&mut child, pid).await;
                    stop_tasks!();
                    return Err(GatewayError::CommandTimedOut { bin: bin.clone() });
                }
                CommandEvent::Child(result) => match result {
                    Ok(status) => child_status = Some(status),
                    Err(error) => {
                        process_tree.terminate(&mut child, pid).await;
                        stop_tasks!();
                        return Err(GatewayError::Io(error));
                    }
                },
                CommandEvent::Stdout(result) => {
                    let result = result.map_err(|error| {
                        GatewayError::Io(std::io::Error::other(error.to_string()))
                    });
                    match result {
                        Ok(Ok(bytes)) => stdout_result = Some(Ok(bytes)),
                        Ok(Err(StreamReadError::LimitExceeded)) => {
                            process_tree.terminate(&mut child, pid).await;
                            stop_tasks!();
                            return Err(GatewayError::CommandOutputTooLarge { bin: bin.clone() });
                        }
                        Ok(Err(StreamReadError::Io(error))) => {
                            process_tree.terminate(&mut child, pid).await;
                            stop_tasks!();
                            return Err(GatewayError::Io(error));
                        }
                        Err(error) => {
                            process_tree.terminate(&mut child, pid).await;
                            stop_tasks!();
                            return Err(error);
                        }
                    }
                }
                CommandEvent::Stderr(result) => {
                    let result = result.map_err(|error| {
                        GatewayError::Io(std::io::Error::other(error.to_string()))
                    });
                    match result {
                        Ok(Ok(bytes)) => stderr_result = Some(Ok(bytes)),
                        Ok(Err(StreamReadError::LimitExceeded)) => {
                            process_tree.terminate(&mut child, pid).await;
                            stop_tasks!();
                            return Err(GatewayError::CommandOutputTooLarge { bin: bin.clone() });
                        }
                        Ok(Err(StreamReadError::Io(error))) => {
                            process_tree.terminate(&mut child, pid).await;
                            stop_tasks!();
                            return Err(GatewayError::Io(error));
                        }
                        Err(error) => {
                            process_tree.terminate(&mut child, pid).await;
                            stop_tasks!();
                            return Err(error);
                        }
                    }
                }
            }
        }
        let status = child_status.ok_or_else(|| {
            GatewayError::Io(std::io::Error::other(
                "command completion missing child status",
            ))
        })?;
        let stdout = stdout_result
            .ok_or_else(|| {
                GatewayError::Io(std::io::Error::other("command completion missing stdout"))
            })?
            .map_err(|error| match error {
                StreamReadError::LimitExceeded => {
                    GatewayError::CommandOutputTooLarge { bin: bin.clone() }
                }
                StreamReadError::Io(error) => GatewayError::Io(error),
            })?;
        let stderr = stderr_result
            .ok_or_else(|| {
                GatewayError::Io(std::io::Error::other("command completion missing stderr"))
            })?
            .map_err(|error| match error {
                StreamReadError::LimitExceeded => {
                    GatewayError::CommandOutputTooLarge { bin: bin.clone() }
                }
                StreamReadError::Io(error) => GatewayError::Io(error),
            })?;
        if let Some(stdin_task) = stdin_task {
            stdin_task
                .await
                .map_err(|error| GatewayError::Io(std::io::Error::other(error.to_string())))?
                .map_err(GatewayError::Io)?;
        }
        // Clean wait: disarm the group-kill Drop so a recycled process group
        // id is never signaled after success.
        process_tree.disarm();
        Ok(CommandOutput {
            status: status.code().unwrap_or(-1),
            stdout: String::from_utf8_lossy(&stdout).into_owned(),
            stderr: String::from_utf8_lossy(&stderr).into_owned(),
            stdout_bytes: stdout,
            stderr_bytes: stderr,
            invoked_argv: argv.to_vec(),
        })
    }
}

/// One-shot container workload dispatched across every backend family.
pub struct ContainerWorkload<'a> {
    pub image: &'a str,
    /// `(host path, guest destination, readonly)` bind mounts.
    pub mounts: &'a [(Utf8PathBuf, String, bool)],
    /// Guest working directory. Docker passes `--workdir`; Incus passes
    /// `--cwd`.
    pub workdir: Option<&'a str>,
    pub workload_argv: &'a [String],
    pub stdin: Option<&'a [u8]>,
}

impl CmdGateway {
    pub fn command_plan(&self, argv: &[String]) -> Result<Value, GatewayError> {
        let permission = self.command_permission(argv)?;
        let runtime: Option<String> = self
            .permissions
            .containers
            .runtime
            .as_ref()
            .map(|runtime| runtime.display_name().to_string());
        // E09c SENSITIVE: the planned/guarded/journaled view never carries
        // plaintext secrets. Each argv element is redacted via the shared
        // credential + URL helpers (keys stay visible, values become
        // `[REDACTED]`), preserving array structure. Execution uses the raw
        // `argv` separately; only this planned copy is redacted. The full
        // plaintext argv stays bound through the salted `target_sha256` /
        // `argv_sha256` digests the callers add (run-id salt), so distinct
        // secrets never alias to one approval.
        let redacted_argv: Vec<String> = argv
            .iter()
            .map(|element| {
                policy::redact_credential_assignments_in_text(&policy::redact_urls_in_text(element))
            })
            .collect();
        Ok(json!({
            "argv": redacted_argv,
            "cwd": self.workspace.as_str(),
            "isolation": permission.isolation,
            "image": permission.image,
            "runtime": runtime,
            "env_clear": true,
            "env": {
                "PATH": std::env::var("PATH").unwrap_or_default(),
                "TMPDIR": self.workspace.as_str(),
            },
            "stdin": "null",
            "timeout_seconds": self.bounds.timeout_seconds,
            "input_limit_bytes": self.bounds.input_limit_bytes,
            "output_limit_bytes": self.bounds.output_limit_bytes,
            "permission": {
                "bin": &permission.bin,
                "args": &permission.args,
                "purpose": &permission.purpose,
                "isolation": &permission.isolation,
                "image": &permission.image,
            }
        }))
    }

    fn command_permission(&self, argv: &[String]) -> Result<&CommandPermission, GatewayError> {
        let (bin, args) = argv.split_first().ok_or(GatewayError::EmptyCommand)?;
        let permissions = self
            .permissions
            .commands
            .iter()
            .filter(|permission| permission.bin == *bin)
            .collect::<Vec<_>>();
        if permissions.is_empty() {
            return Err(GatewayError::CommandDenied {
                bin: bin.clone(),
                allowed: command_permission_summaries(&self.permissions.commands),
            });
        }
        // The workspace is always a run-private allowed root; extras cover
        // E13 snapshot/metadata directories supplied by the engine. Bare
        // absolutes outside these roots still fail closed (E13).
        let mut roots: Vec<Utf8PathBuf> = Vec::with_capacity(self.extra_allowed_roots.len() + 1);
        roots.push(self.workspace.clone());
        roots.extend(self.extra_allowed_roots.iter().cloned());
        permissions
            .iter()
            .copied()
            .find(|permission| args_allowed_in(permission, args, &roots))
            .ok_or_else(|| GatewayError::CommandArgsDenied {
                bin: bin.clone(),
                actual: args.to_vec(),
                allowed: permissions
                    .iter()
                    .map(|permission| command_permission_summary(permission))
                    .collect(),
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_gateway() -> CmdGateway {
        use contract::{CommandPermission, Permissions};
        let mut permissions = Permissions::default();
        permissions.commands.push(CommandPermission {
            bin: "deploy".into(),
            args: vec!["*".into(), "*".into()],
            purpose: "test".into(),
            isolation: Some(contract::CommandIsolation::TrustedHost),
            image: None,
        });
        permissions.commands.push(CommandPermission {
            bin: "echo".into(),
            args: vec!["*".into()],
            purpose: "test".into(),
            isolation: Some(contract::CommandIsolation::TrustedHost),
            image: None,
        });
        CmdGateway::new(
            permissions,
            camino::Utf8PathBuf::from("/tmp/engine-test-workspace"),
        )
    }

    #[test]
    fn container_destination_maps_to_its_own_runner_network() {
        use contract::{ContainerNetwork as DeclaredNetwork, ContainerRuntime};
        let permissions = Permissions {
            network: vec!["api.example.com".into()],
            containers: contract::ContainerPermission {
                network: DeclaredNetwork::Destination {
                    host: "api.example.com".into(),
                },
                ..Default::default()
            },
            ..Default::default()
        };
        let gateway = CmdGateway::new(permissions, Utf8PathBuf::from("/tmp/engine-test-workspace"));
        let backend = container::Backend::Docker {
            binary: "docker".into(),
            runtime_flag: None,
        };
        let declared = gateway
            .container_network(&backend)
            .expect("declared host should map to its runner network");
        assert_eq!(
            declared,
            container::ContainerNetwork::destination("api.example.com").unwrap()
        );
        let undeclared = container::ContainerNetwork::destination("attacker.example").unwrap();
        assert_ne!(declared.network_name(), undeclared.network_name());

        let mut wildcard = gateway.clone();
        wildcard.permissions.network = vec!["*".into()];
        assert!(matches!(
            wildcard.container_network(&backend),
            Err(GatewayError::NetworkDenied { .. })
        ));
        let mut managed = gateway.clone();
        assert!(
            managed
                .container_network(&container::Backend::Incus {
                    binary: "incus".into()
                })
                .is_err()
        );
        managed.permissions.containers.runtime = Some(ContainerRuntime::Incus);
        assert!(
            managed
                .container_network(&container::Backend::Incus {
                    binary: "incus".into()
                })
                .is_err()
        );
    }

    #[test]
    fn container_resources_from_contract_reach_runner_argv() {
        use contract::ContainerResources;
        let declared = ContainerResources {
            pids_limit: 512,
            tmpfs_size: "128m".into(),
            memory_limit: Some("1g".into()),
            cpu_limit: Some("2.5".into()),
        };
        let gateway_for = |resources: ContainerResources| {
            CmdGateway::new(
                Permissions {
                    containers: contract::ContainerPermission {
                        resources,
                        ..Default::default()
                    },
                    ..Default::default()
                },
                Utf8PathBuf::from("/tmp/engine-test-workspace"),
            )
        };
        let backend = container::Backend::Docker {
            binary: "docker".into(),
            runtime_flag: None,
        };
        let resources = gateway_for(declared.clone())
            .container_limits(&backend)
            .expect("valid declared bounds should reach the runner plan");
        let argv = container::docker_run_argv(&container::DockerRunSpec {
            binary: "docker",
            runtime_flag: None,
            name: "qcg-x",
            labels: &[],
            mounts: &[],
            workdir: None,
            env_names: &[],
            image: "img@sha256:abc",
            workload: &["echo".to_string(), "confirmed".to_string()],
            stdin_pipe: false,
            network: &container::ContainerNetwork::default(),
            resources: &resources,
        });
        let flag_values = |flag: &str| {
            argv.windows(2)
                .filter(|pair| pair[0] == flag)
                .map(|pair| pair[1].clone())
                .collect::<Vec<_>>()
        };
        assert_eq!(flag_values("--pids-limit"), vec!["512"]);
        assert_eq!(
            flag_values("--tmpfs"),
            vec!["/tmp:rw,noexec,nosuid,size=128m"]
        );
        assert_eq!(flag_values("--memory"), vec!["1g"]);
        assert_eq!(flag_values("--cpus"), vec!["2.5"]);

        // A gateway built outside contract loading still refuses bad values
        // before any daemon call, and managed backends cannot apply them.
        for bad in [
            ContainerResources {
                pids_limit: 0,
                ..declared.clone()
            },
            ContainerResources {
                tmpfs_size: "64mb".into(),
                ..declared.clone()
            },
            ContainerResources {
                memory_limit: Some("-1g".into()),
                ..declared.clone()
            },
            ContainerResources {
                cpu_limit: Some("0".into()),
                ..declared.clone()
            },
        ] {
            assert!(
                gateway_for(bad).container_limits(&backend).is_err(),
                "gateway must refuse invalid bounds"
            );
        }
        assert!(
            gateway_for(declared)
                .container_limits(&container::Backend::Incus {
                    binary: "incus".into()
                })
                .is_err()
        );
    }

    #[tokio::test]
    async fn run_host_process_records_exact_invoked_argv() {
        let workspace = Utf8PathBuf::from_path_buf(std::env::temp_dir())
            .expect("temporary directory should be UTF-8");
        let gateway = CmdGateway::new(Permissions::default(), workspace);
        let argv = vec![
            "echo".to_string(),
            "invoked-argv".to_string(),
            "--flag=value with spaces".to_string(),
        ];
        let output = gateway
            .run_host_process(&argv, 5, None, None, None)
            .await
            .expect("harmless host command should run");
        assert_eq!(output.status, 0);
        assert_eq!(output.invoked_argv, argv);
    }

    #[test]
    fn command_plan_redacts_secrets_but_binds_full_argv() {
        // E09c SENSITIVE: journaled/planned/guarded argv views never carry
        // plaintext secrets; structure is preserved and the full argv stays
        // bound via salted digests the callers add. Plain commands pass
        // through unchanged so existing digests stay stable.
        let plan = test_gateway()
            .command_plan(&[
                "deploy".to_string(),
                "--api-key=SENTINEL_ARGV_SECRET".to_string(),
                "https://example.test/?token=SENTINEL_URL_SECRET".to_string(),
            ])
            .expect("plan should build");
        let plan_str = plan.to_string();
        assert!(
            !plan_str.contains("SENTINEL_ARGV_SECRET"),
            "planned argv must not leak the secret: {plan_str}"
        );
        assert!(
            !plan_str.contains("SENTINEL_URL_SECRET"),
            "planned URL secret must not leak: {plan_str}"
        );
        let argv = plan["argv"].as_array().expect("argv should be an array");
        assert_eq!(argv.len(), 3, "structure must be preserved: {plan_str}");
        assert!(
            plan_str.contains("api-key="),
            "keys stay visible: {plan_str}"
        );
        // Plain commands pass through unchanged.
        let plain = test_gateway()
            .command_plan(&["echo".to_string(), "hi".to_string()])
            .expect("plain plan should build");
        assert_eq!(plain["argv"], serde_json::json!(["echo", "hi"]));
        // Full argv binding distinguishes secrets even though displays alias:
        // callers salt with the run id; identical redacted displays bind
        // different digests.
        let first = crate::salted_binding_digest(
            "command-argv-v1",
            "run-1",
            &serde_json::to_vec(&vec!["deploy".to_string(), "--api-key=alpha".to_string()])
                .expect("argv serializes"),
        );
        let second = crate::salted_binding_digest(
            "command-argv-v1",
            "run-1",
            &serde_json::to_vec(&vec!["deploy".to_string(), "--api-key=beta".to_string()])
                .expect("argv serializes"),
        );
        assert_ne!(first, second, "distinct secrets must bind distinctly");
        let other_run = crate::salted_binding_digest(
            "command-argv-v1",
            "run-2",
            &serde_json::to_vec(&vec!["deploy".to_string(), "--api-key=alpha".to_string()])
                .expect("argv serializes"),
        );
        assert_ne!(first, other_run, "cross-run digests must diverge");
    }
}

#[cfg(all(test, unix))]
#[allow(dead_code)]
#[path = "../../../container/test_support/mod.rs"]
mod daemon_policy_test_support;

#[cfg(all(test, unix))]
mod daemon_policy_tests {
    use super::daemon_policy_test_support::Daemon;
    use super::*;
    use std::time::Duration;

    fn incus_gateway(daemon: &Daemon) -> CmdGateway {
        let mut permissions = Permissions::default();
        permissions.containers.runtime = Some(contract::ContainerRuntime::Incus);
        CmdGateway::new(
            permissions,
            Utf8PathBuf::from_path_buf(daemon.root.clone()).unwrap(),
        )
        .with_container_timeouts(
            policy::ContainerTimeouts::from_seconds([30, 30, 30, 1, 1]).unwrap(),
        )
        .with_host_cgroup(Some(policy::HostCgroupScope {
            delegated_parent: "/sys/fs/cgroup/missing".into(),
            run_root: "/sys/fs/cgroup/missing/invalid".into(),
            run_id: "container-client".into(),
            nonce: "invalid".into(),
            boot_id: "boot".into(),
        }))
    }

    // Each stage gets its own isolated daemon so deadlines can overlap.
    async fn check_stage(test: &str, mode: &str, stage: &str, seconds: [u64; 5], budget: u64) {
        let Some(daemon) = Daemon::isolated(test) else {
            return;
        };
        let gateway = incus_gateway(&daemon);
        let image = format!("images:alpine@sha256:{}", "a".repeat(64));
        let argv = vec!["echo".to_string()];
        daemon.mode(mode);
        let target = gateway
            .with_container_timeouts(policy::ContainerTimeouts::from_seconds(seconds).unwrap());
        let error = target
            .run_container_workload(
                ContainerWorkload {
                    image: &image,
                    mounts: &[],
                    workdir: None,
                    workload_argv: &argv,
                    stdin: None,
                },
                10,
                None,
            )
            .await
            .unwrap_err();
        // An exact timeout diagnostic distinguishes deadline enforcement
        // from natural fake-client exit, without timing unrelated stages.
        let timeout = format!("{stage} timed out after {budget}s");
        assert!(error.to_string().contains(&timeout), "{mode}: {error}");
        assert!(daemon.log().contains("delete -f"));
    }

    // Only the target budget is short: a slow preceding command must not
    // masquerade as the target timeout. Start and probe share a budget;
    // allow three seconds for their client startup (the fixture has
    // measured 444ms under load), still below the eight-second fake hang.
    macro_rules! stage_test {
        ($name:ident, $mode:literal, $stage:literal, $seconds:expr, $budget:literal) => {
            #[tokio::test]
            async fn $name() {
                let test = concat!("gateway::command::daemon_policy_tests::", stringify!($name));
                check_stage(test, $mode, $stage, $seconds, $budget).await;
            }
        };
    }
    stage_test!(
        gateway_times_out_admin,
        "hang-admin",
        "discover-pool",
        [30, 30, 1, 30, 1],
        1
    );
    stage_test!(
        gateway_times_out_init,
        "hang-init",
        "init",
        [1, 30, 30, 30, 1],
        1
    );
    stage_test!(
        gateway_times_out_start,
        "hang-start",
        "start",
        [30, 3, 30, 30, 1],
        3
    );
    stage_test!(
        gateway_times_out_probe,
        "hang-probe",
        "wait-ready",
        [30, 3, 30, 30, 1],
        3
    );

    #[tokio::test]
    async fn gateway_daemon_policy_is_frozen_and_not_a_workload_limit() {
        let Some(daemon) = Daemon::isolated(
            "gateway::command::daemon_policy_tests::gateway_daemon_policy_is_frozen_and_not_a_workload_limit",
        ) else {
            return;
        };
        let gateway = incus_gateway(&daemon);
        let image = format!("images:alpine@sha256:{}", "a".repeat(64));
        let argv = vec!["echo".to_string()];
        daemon.mode("hang-stop");
        gateway
            .run_container_workload(
                ContainerWorkload {
                    image: &image,
                    mounts: &[],
                    workdir: None,
                    workload_argv: &argv,
                    stdin: None,
                },
                10,
                None,
            )
            .await
            .unwrap();
        // Measure only stop -> removal, not provisioning/workload scheduling.
        // The existing bound separates the frozen 1s stop budget from the 8s hang.
        let gap = daemon.gap_between("stop ", "delete -f").unwrap();
        assert!(
            gap < super::daemon_policy_test_support::STOP_TIMEOUT_GAP_BOUND,
            "{gap:?}"
        );

        let mut permissions = Permissions::default();
        permissions.containers.runtime = Some(contract::ContainerRuntime::Docker);
        let docker = CmdGateway::new(permissions, gateway.workspace.clone())
            .with_host_cgroup(gateway.host_cgroup.clone())
            .with_container_timeouts(policy::ContainerTimeouts::from_seconds([1; 5]).unwrap());
        daemon.mode("docker-workload");
        let start = std::time::Instant::now();
        docker
            .run_container_workload(
                ContainerWorkload {
                    image: &format!("alpine@sha256:{}", "a".repeat(64)),
                    mounts: &[],
                    workdir: None,
                    workload_argv: &argv,
                    stdin: None,
                },
                5,
                None,
            )
            .await
            .unwrap();
        assert!(start.elapsed() >= Duration::from_secs(2));
        let log = daemon.log();
        assert!(log.contains("run --rm"), "{log}");
        assert!(
            log.contains("kill qcg-") && log.contains("rm -f qcg-"),
            "{log}"
        );
    }

    #[tokio::test]
    async fn container_effect_is_journaled_under_its_creation_name_and_closed_on_teardown() {
        let Some(daemon) = Daemon::isolated(
            "gateway::command::daemon_policy_tests::container_effect_is_journaled_under_its_creation_name_and_closed_on_teardown",
        ) else {
            return;
        };
        let meta = Utf8PathBuf::from_path_buf(daemon.root.join("runs/run-x/meta")).unwrap();
        std::fs::create_dir_all(&meta).unwrap();
        let journal =
            crate::JournalWriter::create(&meta.join("journal.jsonl"), "run-x", false, None)
                .unwrap();
        journal
            .event(
                "run_started",
                json!({
                    "generator": "demo@1.0.0", "generator_path": "demo", "contract_sha256": "test",
                    "inputs": {}, "resource_hashes": [], "step_budget_baseline": api::StepBudgetBaseline::INITIAL, "schema_version": api::JOURNAL_SCHEMA_VERSION,
                    "elapsed_budget_mode": policy::ElapsedBudgetMode::WallClock,
                }),
            )
            .unwrap();
        let mut permissions = Permissions::default();
        permissions.containers.runtime = Some(contract::ContainerRuntime::Docker);
        let gateway = CmdGateway::new(permissions, meta.clone())
            .with_container_timeouts(policy::ContainerTimeouts::from_seconds([1; 5]).unwrap())
            .with_effects(std::sync::Arc::new(crate::JournalEffects::new(
                &meta,
                "run-x",
                crate::JournalLimits::default(),
            )));
        let argv = vec!["echo".to_string()];
        gateway
            .run_container_workload(
                ContainerWorkload {
                    image: &format!("alpine@sha256:{}", "a".repeat(64)),
                    mounts: &[],
                    workdir: None,
                    workload_argv: &argv,
                    stdin: None,
                },
                5,
                None,
            )
            .await
            .unwrap();
        let events = std::fs::read_to_string(meta.join("journal.jsonl")).unwrap();
        let lines: Vec<serde_json::Value> = events
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        let intent = lines
            .iter()
            .find(|e| e["t"] == "effect_intent")
            .expect("intent journaled");
        let closed = lines
            .iter()
            .find(|e| e["t"] == "effect_closed")
            .expect("closure journaled");
        let name = intent["effect"].as_str().unwrap();
        assert_eq!(closed["effect"], name);
        assert_eq!(closed["outcome"], "released");
        assert_eq!(intent["backend"]["Docker"]["binary"], "docker");
        let log = daemon.log();
        assert!(log.contains(&format!("--name {name} ")), "{log}");
        assert!(log.contains("--label qcg.run=run-x"), "{log}");
        assert!(log.contains(&format!("--label qcg.effect={name}")), "{log}");
        let state = crate::RunState::fold_journal(&meta.join("journal.jsonl")).unwrap();
        assert!(state.effects.is_empty());
    }
}
