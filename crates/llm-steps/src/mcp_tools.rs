use api::{ConfirmSpec, FormSpec};
use contract::{CommandIsolation, NodeDef, ToolDecl};
use engine::{McpResumeInput, StepContext, StepError};
use llm::{LlmRuntime, ToolSpec};
use mcp::{
    McpAccess, McpCallInput, McpCallOutcome, McpCommandAccess, McpCommandIsolation,
    McpContainerRuntime, McpError, McpSession, McpTaskHandle, McpTool,
};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

use crate::agent::agent_command_permission;

pub(crate) enum AgentToolOutcome {
    Result(Value),
    /// A successful external-operation result whose durable record has not
    /// been finished yet. The caller must finish it only after its output
    /// guardrails and secret scan pass, so a rejected result is never
    /// cached for resend (D03).
    OperationResult {
        value: Value,
        operation_id: String,
    },
    Error(Value),
    McpToolUnavailable,
    Handoff(Value),
    NeedsUser(FormSpec),
    NeedsConfirm(ConfirmSpec),
}

pub(crate) struct McpResolvedTool {
    server: String,
    remote_name: String,
    description: String,
    model_input_schema: Value,
    input_validator: jsonschema::Validator,
    output_validator: Option<jsonschema::Validator>,
    /// Raw output schema for durable task continuations. Compiled validators
    /// cannot cross a restart, so the exact schema started under is stored in
    /// the task sidecar and reused to validate that same task even after the
    /// catalog removed or changed the tool.
    output_schema: Option<Value>,
}

#[derive(Default)]
pub(crate) struct McpAgentTools {
    sessions: BTreeMap<String, AgentSession>,
    catalog_salt: String,
    tools: BTreeMap<String, McpResolvedTool>,
    /// Operator `allowed_destinations` ceiling per resolved server id.
    /// Missing entries fail closed (deny everything extracted).
    destinations: BTreeMap<String, Vec<String>>,
    /// Operator-verified non-fetching remote tool names per resolved server.
    /// Only these skip extraction; all others keep the fail-closed rules.
    non_network_tools: BTreeMap<String, BTreeSet<String>>,
    /// Contract-delegated per-tool narrowing. `None` inherits the ceiling;
    /// `Some(list)` allows only those hosts with an empty list meaning
    /// query-only. Missing entries inherit the ceiling.
    declared: BTreeMap<String, Option<Vec<String>>>,
    /// Operator destination decider per resolved server id: `(argv, timeout)`.
    /// Missing entries keep the static ceiling exactly; present entries only
    /// widen a static miss at execution time, never a narrowing denial.
    deciders: BTreeMap<String, (Vec<String>, u64)>,
    pub(crate) authorization_required: Vec<String>,
}

/// One live discovery session with the launch record that authorizes it.
/// HTTP sessions carry no launch id; stdio sessions carry the operation that
/// must be settled only after a confirmed close.
struct AgentSession {
    session: McpSession,
    launch: Option<String>,
    bindings: Vec<ToolBinding>,
    revision: Option<u64>,
    catalog_digest: Option<String>,
    /// Failed refreshes stay dirty so a later provider boundary retries even
    /// when the server emits no second list-change notification.
    refresh_dirty: bool,
    /// Distinguishes this live connection from a prior one. A fresh
    /// `McpSession` resets its list revision to zero, so the revision alone
    /// cannot tell a same-session change from a reconnect.
    session_epoch: u64,
}

/// The session counter catches invalidations between offer and dispatch. The
/// digest also binds approvals across reconnects, when that counter resets.
/// `session_epoch` distinguishes the live session that issued the offer:
/// same-epoch offers require exact revision equality so a list-change
/// notification with identical content still invalidates; prior-epoch offers
/// (for example deserialized after a reconnect) are accepted on an exact
/// salted catalog fingerprint match alone, with dispatch pinning the current
/// session revision for the final enqueue guard. Epoch zero is reserved for
/// legacy offers without an epoch and never matches.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct McpToolOffer {
    revision: u64,
    catalog_digest: String,
    #[serde(default)]
    session_epoch: u64,
}

/// Fresh per-connection epoch. `RandomState` is seeded per process from OS
/// randomness, so epochs differ across reconnects even after a process
/// restart (a bare counter would collide). The per-session sequence keeps
/// epochs distinct within a process. Zero is reserved for legacy offers and
/// is never issued.
fn next_session_epoch() -> u64 {
    use std::hash::{BuildHasher, Hasher};
    static EPOCH_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    let seq = EPOCH_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let mut hasher = std::collections::hash_map::RandomState::new().build_hasher();
    hasher.write_u64(seq);
    hasher.write_u64(std::process::id() as u64);
    let epoch = hasher.finish();
    if epoch == 0 { 1 } else { epoch }
}

/// Pure offer check shared by `matches_offer` and dispatch pinning.
/// Returns the revision the caller must pin for the session enqueue guard:
/// the saved revision for same-epoch offers, the current session revision
/// for prior-epoch offers. `None` means the offer is stale or foreign.
fn pinned_offer_revision(
    current_epoch: u64,
    current_revision: Option<u64>,
    current_digest: Option<&str>,
    offer: &McpToolOffer,
) -> Option<u64> {
    if offer.session_epoch == 0 {
        return None;
    }
    if current_digest != Some(offer.catalog_digest.as_str()) {
        return None;
    }
    if current_epoch == offer.session_epoch {
        let current = current_revision?;
        if current == offer.revision {
            Some(current)
        } else {
            None
        }
    } else {
        // Prior connection: the revision counter reset, so only the exact
        // salted fingerprint binds. Require the new session to be clean
        // (no unseen notification) so a same-session change with identical
        // content still invalidates via the strict branch above.
        current_revision
    }
}

#[derive(Clone, Copy)]
pub(crate) enum McpDispatch<'a> {
    Offered(&'a McpToolOffer),
    Continuation,
}

impl AgentSession {
    fn current_revision(&self) -> Option<u64> {
        self.revision
            .filter(|revision| self.session.tool_list_revision() == Some(*revision))
    }

    fn current_offer(&self) -> Option<McpToolOffer> {
        Some(McpToolOffer {
            revision: self.current_revision()?,
            catalog_digest: self.catalog_digest.clone()?,
            session_epoch: self.session_epoch,
        })
    }

    /// Pinned revision for the session enqueue guard, or `None` when the
    /// offer is stale, foreign, or legacy. Same-epoch offers pin the saved
    /// revision; prior-epoch offers pin the current session revision.
    fn dispatch_revision(&self, offer: &McpToolOffer) -> Option<u64> {
        pinned_offer_revision(
            self.session_epoch,
            self.current_revision(),
            self.catalog_digest.as_deref(),
            offer,
        )
    }

    fn record_catalog(&mut self, server: &str, salt: &str, listed: &[McpTool]) {
        // Bind content and declared aliases, not the order of the list pages.
        let mut tools: Vec<_> = listed.iter().collect();
        tools.sort_unstable_by(|a, b| a.name.cmp(&b.name));
        self.catalog_digest = serde_json::to_vec(&(server, &self.bindings, tools))
            .ok()
            .map(|bytes| engine::salted_binding_digest("mcp-agent-catalog-v1", salt, &bytes));
    }
}

type ToolBinding = (String, String, Option<String>);

struct DiscoveryFailure {
    server: String,
    error: McpError,
    launch: Option<String>,
    /// A list_tools failure happens after connect, so the owner must close
    /// this session and settle its launch. Pre-connect failures have none.
    session: Option<McpSession>,
}

/// Only errors that prove no child could have been spawned may settle a
/// launch clean. Transport, timeout, and interruption failures stay Started.
fn discovery_failure_is_clean(error: &McpError) -> bool {
    matches!(
        error,
        McpError::Configuration(_) | McpError::Authorization(_)
    )
}

/// Safe summary for an [`McpError`] crossing into a public `StepError`.
///
/// MCP errors may carry untrusted server output (commands, paths, URLs,
/// tokens, JSON-RPC data, or names), so `Display` must never reach diagnostics.
/// Categories are static; only code-defined method/stage and numeric code or
/// timeout details are retained. `AuthorizationRequired` keeps static
/// reconnect guidance without the operator server id or any
/// provider-supplied detail.
fn mcp_error_summary(error: &McpError) -> String {
    match error {
        McpError::Configuration(_) => "MCP server configuration is invalid".to_owned(),
        McpError::AuthorizationRequired { .. } => {
            "MCP server requires OAuth authorization; reconnect it from the web UI".to_owned()
        }
        McpError::Authorization(_) => "MCP authorization failed".to_owned(),
        McpError::Transport(_) | McpError::TransportDiagnostic { .. } => {
            "MCP transport failed".to_owned()
        }
        McpError::RemoteError { method, code } => {
            format!("MCP peer rejected `{method}` (JSON-RPC error {code})")
        }
        McpError::ProtocolIncompatible { stage } => {
            format!("MCP peer is incompatible at `{stage}`")
        }
        McpError::ToolFailed { .. } => "MCP tool returned an error".to_owned(),
        McpError::ToolListChanged => "MCP tool list changed before dispatch".to_owned(),
        McpError::TaskFailed => "MCP task failed".to_owned(),
        McpError::TaskUnrecoverable => "MCP task started but its handle could not be safely retained; refusing to repeat the tool call"
            .to_owned(),
        McpError::TimedOut { seconds } => {
            format!("MCP operation timed out after {seconds} seconds")
        }
        McpError::Canceled => "MCP operation was canceled".to_owned(),
    }
}

fn mcp_discovery_step_error(node: &NodeDef, context: &str, error: &McpError) -> StepError {
    StepError::failed(&node.id, format!("{context}: {}", mcp_error_summary(error)))
}

fn settle_discovery_launch(
    ctx: &StepContext<'_>,
    node: &NodeDef,
    operation_id: Option<&str>,
) -> Result<(), StepError> {
    if let Some(operation_id) = operation_id {
        ctx.run.finish_external_operation_with(
            ctx.journal,
            node,
            operation_id,
            engine::OperationOutcome::CleanError,
        )?;
    }
    Ok(())
}

/// A launch is settled only when that exact session's close was confirmed.
fn settle_after_close(
    ctx: &StepContext<'_>,
    node: &NodeDef,
    operation_id: Option<&str>,
    close: Result<(), McpError>,
) -> Result<(), StepError> {
    match close {
        Ok(()) => settle_discovery_launch(ctx, node, operation_id),
        Err(error) => Err(mcp_discovery_step_error(
            node,
            "MCP server discovery session close failed",
            &error,
        )),
    }
}

/// Drain every owned session. A confirmed close settles that server's
/// launch; an unconfirmed close leaves its launch Started. Cleanup failures
/// are journaled for audit and reported by the caller when no primary error
/// exists, so a sibling's success never proves anything about another server.
async fn close_and_settle_sessions(
    ctx: &StepContext<'_>,
    node: &NodeDef,
    sessions: &mut BTreeMap<String, AgentSession>,
) -> Result<(), StepError> {
    let mut first_error = None;
    for (server, entry) in std::mem::take(sessions) {
        let result = settle_after_close(
            ctx,
            node,
            entry.launch.as_deref(),
            entry.session.close().await,
        );
        if let Err(error) = result {
            let _ = ctx.journal.event(
                "mcp_discovery_cleanup_failed",
                serde_json::json!({ "node": node.id, "server": server }),
            );
            if first_error.is_none() {
                first_error = Some(error);
            }
        }
    }
    match first_error {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

fn agent_mcp_error_message(error: &McpError, task_continuation: bool) -> String {
    if task_continuation {
        engine::MCP_TASK_CONTINUATION_FAILED.into()
    } else {
        mcp_error_summary(error)
    }
}

/// Safe decider-failure mapping for [`McpAgentTools::authorize_destinations`].
/// Cancellation stays `Cancelled`; every other gateway failure stays
/// `Refused` with alias/server context but without untrusted
/// `GatewayError` text. The embedded diagnostic is the sanitized message
/// from `StepError::from_gateway` (category only, never paths, commands,
/// URLs, or backend internals), re-wrapped as `Refused` to preserve the
/// gate's denial classification.
fn decider_failure_refused(
    node: &NodeDef,
    alias: &str,
    server: &str,
    error: engine::GatewayError,
) -> StepError {
    match StepError::from_gateway(node.id.clone(), error) {
        StepError::Cancelled => StepError::Cancelled,
        StepError::Failed { message, .. } => StepError::Refused {
            node: node.id.clone(),
            message: format!(
                "MCP tool `{alias}` destination decider for server `{server}` failed ({message}); refusing the fetch"
            ),
        },
        other => other,
    }
}

impl McpAgentTools {
    /// Declared binding for an alias, independent of the current catalog.
    /// Survives `refresh` removals so a durable task started under the old
    /// schema can still bind its receiver-issued handle to the same server
    /// and remote tool without replaying `tools/call`.
    pub(crate) fn binding_for(&self, alias: &str) -> Option<(&str, &str)> {
        for (server, entry) in &self.sessions {
            for (name, remote, _) in &entry.bindings {
                if name == alias {
                    return Some((server.as_str(), remote.as_str()));
                }
            }
        }
        None
    }

    fn session_for_alias(&self, alias: &str) -> Option<&AgentSession> {
        let server = self
            .tools
            .get(alias)
            .map(|tool| tool.server.as_str())
            .or_else(|| self.binding_for(alias).map(|(server, _)| server))?;
        self.sessions.get(server)
    }

    pub(crate) fn server_for(&self, alias: &str) -> Option<&str> {
        if let Some(tool) = self.tools.get(alias) {
            return Some(tool.server.as_str());
        }
        self.binding_for(alias).map(|(server, _)| server)
    }

    pub(crate) fn remote_name_for(&self, alias: &str) -> Option<&str> {
        if let Some(tool) = self.tools.get(alias) {
            return Some(tool.remote_name.as_str());
        }
        self.binding_for(alias).map(|(_, remote)| remote)
    }

    pub(crate) fn output_schema_for(&self, alias: &str) -> Option<Value> {
        self.tools
            .get(alias)
            .and_then(|tool| tool.output_schema.clone())
    }

    pub(crate) fn cancel_task(&self, alias: &str, handle: &McpTaskHandle) {
        let server = self
            .tools
            .get(alias)
            .map(|tool| tool.server.as_str())
            .or_else(|| self.binding_for(alias).map(|(server, _)| server));
        if let Some(server) = server
            && let Some(entry) = self.sessions.get(server)
        {
            entry.session.cancel_task(handle);
        }
    }

    pub(crate) fn supports_tasks_for(&self, alias: &str) -> Option<bool> {
        self.session_for_alias(alias)
            .and_then(|entry| entry.session.supports_tasks())
    }

    pub(crate) fn supports_task_resume_after_session_close(&self, alias: &str) -> bool {
        self.session_for_alias(alias)
            .is_some_and(|entry| entry.session.supports_task_resume_after_session_close())
    }

    /// Fail-closed destination-policy gate for server->destination reach:
    /// every host extracted from the tool arguments must sit within the
    /// operator's per-server `allowed_destinations` (exact match or `"*"`)
    /// and, when the contract declares per-tool `destinations`, within that
    /// narrowing too (exact match, empty means query-only). Calls with no
    /// extracted host pass, so pure-query search keeps working while fetch
    /// requires an explicit allow. Denials are `Refused`, never silent.
    /// Classification errors also refuse: URL/host/target slots must not
    /// become query-only merely because their contents are malformed.
    /// The shared classifier handles arrays and schemeless references;
    /// its errors contain no argument values, including credentials.
    ///
    /// When a static miss meets a configured `destination_decider` that the
    /// narrowing would still admit, sync validation defers: it passes so the
    /// non-suspending execution gate ([`Self::authorize_destinations`]) can
    /// consult operator policy. A denied execution surfaces there as
    /// `Refused`; narrowing denials never defer. A tool the operator declares
    /// in `non_network_tools` is the sole exception: it returns no hosts
    /// before extraction, since its arguments cannot name a fetch target.
    pub(crate) fn check_destinations(
        &self,
        node: &NodeDef,
        alias: &str,
        args: &Value,
    ) -> Result<Vec<String>, StepError> {
        let (server, remote) = self
            .tools
            .get(alias)
            .map(|tool| (tool.server.as_str(), tool.remote_name.as_str()))
            .or_else(|| self.binding_for(alias))
            .ok_or_else(|| {
                StepError::failed(
                    &node.id,
                    format!("MCP tool alias `{alias}` was not resolved"),
                )
            })?;
        if self
            .non_network_tools
            .get(server)
            .is_some_and(|names| names.contains(remote))
        {
            return Ok(Vec::new());
        }
        let allowed = self
            .destinations
            .get(server)
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        let extracted: Vec<String> = policy::extract_mcp_destinations(args)
            .map_err(|message| StepError::Refused {
                node: node.id.clone(),
                message: message.into(),
            })?
            .into_iter()
            .collect();
        let denied: Vec<&String> = extracted
            .iter()
            .filter(|host| !policy::mcp_destination_is_allowed(allowed, host))
            .collect();
        if !denied.is_empty() {
            let narrow_blocks = match self.declared.get(alias) {
                Some(Some(narrow)) => extracted
                    .iter()
                    .any(|host| !narrow.iter().any(|allowed| allowed == host)),
                _ => false,
            };
            if !narrow_blocks && self.deciders.contains_key(server) {
                // Deferred: the execution gate re-checks narrowing and the
                // ceiling, then delegates this miss to the decider.
                return Ok(extracted);
            }
            let denied = denied
                .into_iter()
                .map(String::as_str)
                .collect::<Vec<_>>()
                .join(", ");
            return Err(StepError::Refused {
                node: node.id.clone(),
                message: format!(
                    "MCP tool `{alias}` destination `{denied}` is not in server `{server}` allowed_destinations; ask the operator to allow it in providers.toml"
                ),
            });
        }
        if let Some(Some(narrow)) = self.declared.get(alias) {
            let denied: Vec<&String> = extracted
                .iter()
                .filter(|host| !narrow.iter().any(|allowed| allowed == *host))
                .collect();
            if !denied.is_empty() {
                let denied = denied
                    .into_iter()
                    .map(String::as_str)
                    .collect::<Vec<_>>()
                    .join(", ");
                return Err(StepError::Refused {
                    node: node.id.clone(),
                    message: format!(
                        "MCP tool `{alias}` destination `{denied}` is not in tool `{alias}` destinations"
                    ),
                });
            }
        }
        Ok(extracted)
    }

    /// Closes every owned session and settles only the launches whose close
    /// was confirmed. All closes are attempted even if one fails; the first
    /// cleanup error is returned after the drain, so one server's failure is
    /// never treated as proof about another server.
    pub(crate) async fn close_and_settle(
        &mut self,
        ctx: &StepContext<'_>,
        node: &NodeDef,
    ) -> Result<(), StepError> {
        close_and_settle_sessions(ctx, node, &mut self.sessions).await
    }

    pub(crate) async fn prepare(
        ctx: &StepContext<'_>,
        node: &NodeDef,
        runtime: &LlmRuntime,
        declarations: &[ToolDecl],
    ) -> Result<Self, StepError> {
        let mut requested = BTreeMap::<String, Vec<ToolBinding>>::new();
        let mut declared: BTreeMap<String, Option<Vec<String>>> = BTreeMap::new();
        for declaration in declarations {
            if let ToolDecl::Mcp {
                name,
                description,
                server,
                tool,
                destinations,
                ..
            } = declaration
            {
                requested.entry(server.clone()).or_default().push((
                    name.clone(),
                    tool.clone(),
                    description.clone(),
                ));
                declared.insert(name.clone(), destinations.clone());
            }
        }
        if requested.is_empty() {
            return Ok(Self::default());
        }

        let mut permitted_commands = Vec::new();
        let mut destinations = BTreeMap::new();
        let mut non_network_tools = BTreeMap::new();
        let mut deciders = BTreeMap::new();
        let mut stdio_launches = BTreeMap::new();
        let setup = (|| -> Result<(), StepError> {
            for server in requested.keys() {
                let profile = runtime.mcp.resolve(server).map_err(|error| {
                    mcp_discovery_step_error(node, "MCP server discovery failed", &error)
                })?;
                destinations.insert(server.clone(), profile.allowed_destinations().to_vec());
                non_network_tools.insert(
                    server.clone(),
                    profile.non_network_tools().iter().cloned().collect(),
                );
                if let Some(argv) = profile.destination_decider() {
                    deciders.insert(
                        server.clone(),
                        (argv.to_vec(), profile.destination_decider_timeout_seconds()),
                    );
                }
                if profile.transport() == mcp::McpTransport::Stdio {
                    let invocation = format!(
                        "{}::agent_discovery::{}",
                        engine::RunContext::execution_invocation(ctx.journal, node),
                        profile.id()
                    );
                    match ctx.run.guard_external_operation(
                        ctx.journal,
                        node,
                        "mcp.stdio_launch",
                        profile.id(),
                        &None,
                        &invocation,
                    )? {
                        // The task owns the id so a session is never stored
                        // without the launch record that authorizes it.
                        engine::GuardDecision::Proceed { operation_id } => {
                            stdio_launches.insert(server.clone(), operation_id);
                        }
                        engine::GuardDecision::Resend { .. } => {
                            return Err(StepError::failed(
                                &node.id,
                                format!(
                                    "MCP server `{}` discovery launch has a cached result; refusing to reuse it",
                                    profile.id()
                                ),
                            ));
                        }
                    }
                }
                if profile.transport() == mcp::McpTransport::Stdio
                    && let Some(permission) = agent_command_permission(
                        &ctx.run.contract.manifest.permissions.commands,
                        profile.command(),
                    )
                    && let Some(isolation) = permission.isolation.as_ref()
                {
                    permitted_commands.push(McpCommandAccess {
                        argv: profile.command().to_vec(),
                        isolation: match isolation {
                            CommandIsolation::Container => McpCommandIsolation::Container,
                            CommandIsolation::TrustedHost => McpCommandIsolation::TrustedHost,
                        },
                        image: permission.image.clone(),
                        runtime: match isolation {
                            CommandIsolation::TrustedHost => None,
                            CommandIsolation::Container => ctx
                                .run
                                .contract
                                .manifest
                                .permissions
                                .containers
                                .runtime
                                .map(|runtime| match runtime {
                                    contract::ContainerRuntime::Docker => {
                                        McpContainerRuntime::Docker
                                    }
                                    contract::ContainerRuntime::Podman => {
                                        McpContainerRuntime::Podman
                                    }
                                    contract::ContainerRuntime::DockerRunsc => {
                                        McpContainerRuntime::DockerRunsc
                                    }
                                    contract::ContainerRuntime::Incus => McpContainerRuntime::Incus,
                                    contract::ContainerRuntime::Lxd => McpContainerRuntime::Lxd,
                                }),
                        },
                    });
                }
            }
            Ok(())
        })();
        if let Err(error) = setup {
            // Nothing has been spawned yet: admitted launches were never
            // used, so close their accounting without waiting for a child.
            for operation_id in stdio_launches.values() {
                if settle_discovery_launch(ctx, node, Some(operation_id)).is_err() {
                    let _ = ctx.journal.event(
                        "mcp_discovery_cleanup_failed",
                        serde_json::json!({ "node": node.id, "operation_id": operation_id }),
                    );
                }
            }
            return Err(error);
        }
        let access = McpAccess {
            network_hosts: ctx
                .run
                .contract
                .manifest
                .permissions
                .network
                .iter()
                .cloned()
                .collect(),
            commands: permitted_commands,
            workspace: ctx.run.fs.workspace().as_std_path().to_path_buf(),
            host_cgroup: ctx.run.host_cgroup.clone(),
            effects: ctx.run.cmd.effect_ledger(),
        };

        let mut joins = tokio::task::JoinSet::new();
        for (server, bindings) in requested {
            let mcp = runtime.mcp.clone();
            let access = access.clone();
            let cancellation = ctx.run.cancellation.clone();
            let launch = stdio_launches.get(&server).cloned();
            joins.spawn(async move {
                let mut session =
                    mcp.connect(&server, &access, cancellation)
                        .await
                        .map_err(|error| DiscoveryFailure {
                            server: server.clone(),
                            error,
                            launch: launch.clone(),
                            session: None,
                        })?;
                let discovery = async {
                    let watched = session.watch_tool_list().await?;
                    let revision = session.tool_list_revision();
                    let tools = session.list_tools().await?;
                    Ok::<_, McpError>((watched, revision, tools))
                }
                .await;
                match discovery {
                    Ok((watched, revision, tools)) => Ok((
                        server,
                        AgentSession {
                            session,
                            launch,
                            bindings,
                            revision,
                            catalog_digest: None,
                            refresh_dirty: false,
                            session_epoch: next_session_epoch(),
                        },
                        watched,
                        tools,
                    )),
                    // The owner closes the live session and settles its launch.
                    Err(error) => Err(DiscoveryFailure {
                        server,
                        error,
                        launch,
                        session: Some(session),
                    }),
                }
            });
        }

        let mut sessions = BTreeMap::new();
        let mut tools = BTreeMap::new();
        let mut authorization_required = Vec::new();
        let mut discovery_error = None;
        // Drain every task before cleanup: a sibling that has already
        // established a session must be closed explicitly, not dropped with
        // the JoinSet. Its own launch cannot be settled otherwise.
        while let Some(result) = joins.join_next().await {
            let result = match result {
                Ok(result) => result,
                Err(error) => {
                    if discovery_error.is_none() {
                        discovery_error = Some(StepError::failed(&node.id, error.to_string()));
                    }
                    continue;
                }
            };
            match result {
                Ok((server, mut entry, watched, listed)) => {
                    // A notification that raced with initial discovery will
                    // be handled at the same boundary as later changes.
                    if entry.revision.is_some()
                        && entry.session.tool_list_revision() == entry.revision
                    {
                        match resolve_tools(node, &server, &entry.bindings, &listed, !watched) {
                            Ok(resolved) => {
                                entry.record_catalog(&server, &ctx.run.run_id, &listed);
                                tools.extend(resolved);
                            }
                            Err(error) => {
                                discovery_error.get_or_insert(error);
                            }
                        }
                    }
                    sessions.insert(server, entry);
                }
                Err(failure) => {
                    if matches!(failure.error, McpError::AuthorizationRequired { .. }) {
                        authorization_required.push(failure.server);
                        continue;
                    }
                    // Every proven clean pre-launch failure must settle its own
                    // launch, independent of which failure is selected as the
                    // primary error. Deferring settlement behind
                    // `discovery_error.is_none()` would leave a sibling's launch
                    // Started and block the next owner's recovery. Only the
                    // choice of which error to report is first-wins.
                    if discovery_failure_is_clean(&failure.error)
                        && let Err(error) =
                            settle_discovery_launch(ctx, node, failure.launch.as_deref())
                        && discovery_error.is_none()
                    {
                        discovery_error = Some(error);
                    }
                    if discovery_error.is_none() {
                        discovery_error = Some(mcp_discovery_step_error(
                            node,
                            "MCP server discovery failed",
                            &failure.error,
                        ));
                    }
                    // A post-connect failure owns a live session that would
                    // otherwise be dropped with the JoinSet. Close it so its
                    // launch can settle; an unconfirmed close leaves the launch
                    // Started. Cleanup is journaled but never displaces the
                    // discovery error already chosen as primary.
                    if let Some(session) = failure.session
                        && settle_after_close(
                            ctx,
                            node,
                            failure.launch.as_deref(),
                            session.close().await,
                        )
                        .is_err()
                    {
                        let _ = ctx.journal.event(
                            "mcp_discovery_cleanup_failed",
                            serde_json::json!({ "node": node.id, "server": failure.server }),
                        );
                    }
                }
            }
        }
        if let Some(error) = discovery_error {
            let _ = close_and_settle_sessions(ctx, node, &mut sessions).await;
            return Err(error);
        }
        authorization_required.sort();

        Ok(Self {
            sessions,
            catalog_salt: ctx.run.run_id.clone(),
            tools,
            destinations,
            non_network_tools,
            declared,
            deciders,
            authorization_required,
        })
    }

    /// Refresh each dirty server at most once at this provider boundary. Failed
    /// or superseded results never expose old validators or partially built specs.
    /// Removed entries disappear from the offered catalog; a durable task
    /// continuation still binds via `AgentSession::bindings` and validates
    /// against its sidecar schema, so no stale validators are kept.
    pub(crate) async fn refresh(&mut self, node: &NodeDef) -> Result<(), StepError> {
        for (server, entry) in &mut self.sessions {
            let revision = entry.session.tool_list_revision();
            if !entry.refresh_dirty && revision == entry.revision {
                continue;
            }
            entry.refresh_dirty = true;
            entry.catalog_digest = None;
            let replacement = if revision.is_some() {
                match entry.session.list_tools().await {
                    Ok(listed) if entry.session.tool_list_revision() == revision => {
                        let resolved = resolve_tools(node, server, &entry.bindings, &listed, false);
                        if resolved.is_ok() {
                            entry.record_catalog(server, &self.catalog_salt, &listed);
                        }
                        resolved.ok()
                    }
                    Err(McpError::Canceled) => return Err(StepError::Cancelled),
                    _ => None,
                }
            } else {
                None
            };
            for (alias, _, _) in &entry.bindings {
                self.tools.remove(alias);
            }
            // Remember the observed revision for race detection. Only a
            // completely resolved catalog clears dirty state; failures retry
            // at the next provider boundary even with the same revision.
            entry.revision = revision;
            if let Some(replacement) = replacement {
                for (alias, tool) in replacement {
                    self.tools.insert(alias, tool);
                }
                entry.refresh_dirty = false;
            }
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn tool_offer(&self, alias: &str) -> Option<McpToolOffer> {
        let tool = self.tools.get(alias)?;
        self.sessions.get(&tool.server)?.current_offer()
    }

    fn offer_dispatch_revision(&self, alias: &str, offer: &McpToolOffer) -> Option<u64> {
        let tool = self.tools.get(alias)?;
        let entry = self.sessions.get(&tool.server)?;
        entry.dispatch_revision(offer)
    }

    pub(crate) fn matches_offer(&self, alias: &str, offered: Option<&McpToolOffer>) -> bool {
        let Some(offer) = offered else {
            return false;
        };
        self.offer_dispatch_revision(alias, offer).is_some()
    }

    pub(crate) fn tool_spec<'a>(
        &'a self,
        alias: &str,
        server_revisions: &mut BTreeMap<&'a str, Option<McpToolOffer>>,
    ) -> Option<(ToolSpec, McpToolOffer)> {
        let tool = self.tools.get(alias)?;
        // Capture each server once: all aliases in a provider request come
        // from the same catalog even if a notification arrives while cloning.
        let revision = server_revisions
            .entry(&tool.server)
            .or_insert_with(|| self.sessions.get(&tool.server)?.current_offer())
            .clone()?;
        Some((
            ToolSpec {
                name: alias.to_string(),
                description: tool.description.clone(),
                input_schema: tool.model_input_schema.clone(),
            },
            revision,
        ))
    }

    pub(crate) fn validate_args(
        &self,
        node: &NodeDef,
        alias: &str,
        args: &Value,
    ) -> Result<(), StepError> {
        let tool = self.tools.get(alias).ok_or_else(|| {
            StepError::failed(
                &node.id,
                format!("MCP tool alias `{alias}` was not resolved"),
            )
        })?;
        validate_mcp_value(&node.id, alias, &tool.input_validator, args, "arguments")?;
        self.check_destinations(node, alias, args)?;
        Ok(())
    }

    /// Execution-time destination gate: re-extracts hosts, enforces the
    /// narrowing and the static ceiling, then delegates a remaining miss to
    /// the operator decider when one is configured. Static hits never consult
    /// the decider and narrowing denials never defer to it. Resumes re-invoke
    /// fresh, so tightening the ceiling, the narrowing, or the decider
    /// denies retroactively; a journaled allow never grants future execution.
    /// The verdict is journaled (`mcp_destination_decision`, hosts only) for
    /// audit. Cancellation propagates instead of denying.
    pub(crate) async fn authorize_destinations(
        &self,
        ctx: &StepContext<'_>,
        node: &NodeDef,
        alias: &str,
        args: &Value,
    ) -> Result<(), StepError> {
        let server = self
            .tools
            .get(alias)
            .map(|tool| tool.server.as_str())
            .or_else(|| self.binding_for(alias).map(|(server, _)| server))
            .ok_or_else(|| {
                StepError::failed(
                    &node.id,
                    format!("MCP tool alias `{alias}` was not resolved"),
                )
            })?;
        // Keep one policy owner for validation and execution: a deferred
        // static miss is the only non-static success returned by this gate.
        // In particular, ambiguity and narrowing denials cannot reach a
        // command even when its operator policy would answer allow.
        // An empty classified set passes the all-hosts check below.
        let extracted = self.check_destinations(node, alias, args)?;
        let allowed = self
            .destinations
            .get(server)
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        if extracted
            .iter()
            .all(|host| policy::mcp_destination_is_allowed(allowed, host))
        {
            return Ok(());
        }
        let (argv, timeout) = &self.deciders[server]; // check_destinations admitted this static miss.
        let gateway = engine::CmdGateway::new(
            ctx.run.contract.manifest.permissions.clone(),
            ctx.run.fs.workspace().to_owned(),
        )
        .with_cancellation(ctx.run.cancellation.clone());
        let verdict =
            engine::decide_destination(&gateway, server, alias, &extracted, argv, *timeout).await;
        let record_decision = |allow| {
            engine::record_destination_decision(
                ctx.journal,
                &node.id,
                server,
                alias,
                &extracted,
                *timeout,
                allow,
            )
        };
        match verdict {
            Err(engine::GatewayError::Canceled) => Err(StepError::Cancelled),
            Err(error) => {
                record_decision(false)?;
                Err(decider_failure_refused(node, alias, server, error))
            }
            Ok(allow) => {
                record_decision(allow)?;
                if allow {
                    Ok(())
                } else {
                    let denied = extracted.join(", ");
                    Err(StepError::Refused {
                        node: node.id.clone(),
                        message: format!(
                            "MCP tool `{alias}` destination `{denied}` was denied by the destination decider for server `{server}`"
                        ),
                    })
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn call(
        &self,
        node: &NodeDef,
        alias: &str,
        args: Value,
        resume: &mut McpResumeInput,
        traceparent: String,
        run: &engine::RunContext,
        preserved_output_schema: Option<&Value>,
        dispatch: McpDispatch<'_>,
    ) -> Result<Option<McpCallOutcome>, StepError> {
        let tool = self.tools.get(alias);
        let (server, remote_name, revision) = match dispatch {
            McpDispatch::Offered(offer) => {
                let Some(pinned) = self.offer_dispatch_revision(alias, offer) else {
                    return Ok(None);
                };
                let Some(tool) = tool else {
                    return Ok(None);
                };
                (
                    tool.server.as_str(),
                    tool.remote_name.as_str(),
                    Some(pinned),
                )
            }
            // Only a dispatched call may use the declared binding instead of
            // the offer, even if the current catalog no longer includes it.
            McpDispatch::Continuation => {
                let (server, remote) = self.binding_for(alias).ok_or_else(|| {
                    StepError::failed(
                        &node.id,
                        format!("MCP tool alias `{alias}` was not resolved"),
                    )
                })?;
                (server, remote, None)
            }
        };
        let entry = self.sessions.get(server).ok_or_else(|| {
            StepError::failed(
                &node.id,
                format!("MCP server `{server}` has no active session"),
            )
        })?;
        // A durable task always uses its sidecar schema, including explicit None.
        let preserved_validator = preserved_output_schema
            .filter(|_| resume.task.is_some())
            .map(|schema| {
                policy::compile_bounded_validator(schema).map_err(|message| {
                    StepError::failed(
                        &node.id,
                        format!("MCP tool `{alias}` preserved output schema is invalid or unsafe: {message}"),
                    )
                })
            })
            .transpose()?;
        let output_validator = if resume.task.is_some() {
            preserved_validator.as_ref()
        } else {
            tool.and_then(|tool| tool.output_validator.as_ref())
        };
        let input = McpCallInput {
            input_responses: resume.input_responses.take(),
            request_state: resume.request_state.take(),
            task: resume.task.as_ref(),
            task_input_requests: resume.task_input_requests.as_ref(),
            poll_empty_task_input: !resume.url_consent,
            traceparent: Some(traceparent),
        };
        let call = async {
            let terminal = || run.is_terminal_stop();
            match revision {
                Some(revision) => {
                    entry
                        .session
                        .call_agent_tool_in_attempt(
                            remote_name,
                            args,
                            input,
                            &run.cancellation,
                            terminal,
                            revision,
                        )
                        .await
                }
                None => {
                    entry
                        .session
                        .call_tool_in_attempt(remote_name, args, input, &run.cancellation, terminal)
                        .await
                }
            }
        };
        // Observe the caller's scope while the remote call is in flight:
        // the session carries its connect-time token, but the current
        // node scope (timeout or parent cancel) must stop the wait even
        // when the session outlives it.
        let outcome = tokio::select! {
            biased;
            _ = run.cancellation.cancelled() => {
                return Err(StepError::Cancelled);
            }
            result = call => result,
        };
        entry
            .session
            .check_attempt_handoff(&run.cancellation, outcome.as_ref().ok())
            .map_err(|_| StepError::Cancelled)?;
        if matches!(&outcome, Err(McpError::ToolListChanged)) {
            return Ok(None);
        }
        let private = !resume.private_urls.is_empty();
        let private_failure = || StepError::failed(&node.id, engine::MCP_URL_CONTINUATION_FAILED);
        if matches!(
            &outcome,
            Err(McpError::TaskUnrecoverable | McpError::TaskFailed)
        ) {
            return Err(StepError::Refused {
                node: node.id.clone(),
                message: engine::MCP_TASK_CONTINUATION_FAILED.into(),
            });
        }
        if private && outcome.is_err() {
            return Err(private_failure());
        }
        if resume.task.is_some() && matches!(&outcome, Err(McpError::ToolFailed { .. })) {
            return Err(StepError::Refused {
                node: node.id.clone(),
                message: engine::MCP_TASK_CONTINUATION_FAILED.into(),
            });
        }
        let result = agent_mcp_result(outcome).map_err(|error| {
            StepError::failed(
                &node.id,
                agent_mcp_error_message(&error, resume.task.is_some()),
            )
        })?;
        let value = match result {
            McpCallOutcome::Complete(value) => value,
            McpCallOutcome::InputRequired(input) => {
                resume.check_task_privacy(&node.id, &input)?;
                return Ok(Some(McpCallOutcome::InputRequired(input)));
            }
            McpCallOutcome::TaskStarted(handle) => {
                return Ok(Some(McpCallOutcome::TaskStarted(handle)));
            }
        };
        resume.check_task_result_privacy(&node.id, &value)?;
        if private && value.get("isError").and_then(Value::as_bool) == Some(true) {
            return Err(private_failure());
        }
        // Validate the original result without exposing response-derived diagnostics.
        // Continuations validate against the sidecar schema started under
        // (explicit `None` means no validation); fresh calls use the
        // current catalog entry.
        validate_mcp_complete_result(&node.id, alias, output_validator, &value)
            .map_err(|error| if private { private_failure() } else { error })?;
        let value = engine::redact_mcp_urls(value, &resume.private_urls)
            .map_err(|message| StepError::failed(&node.id, message))?;
        Ok(Some(McpCallOutcome::Complete(value)))
    }
}

fn resolve_tools(
    node: &NodeDef,
    server: &str,
    bindings: &[ToolBinding],
    listed: &[McpTool],
    require_all: bool,
) -> Result<BTreeMap<String, McpResolvedTool>, StepError> {
    let mut resolved = BTreeMap::new();
    for (alias, remote_name, override_description) in bindings {
        let Some(tool) = listed.iter().find(|tool| tool.name == *remote_name) else {
            if require_all {
                return Err(StepError::failed(
                    &node.id,
                    format!("MCP server `{server}` does not expose tool `{remote_name}`"),
                ));
            }
            continue;
        };
        if !tool.input_schema.is_object() {
            return Err(StepError::failed(
                &node.id,
                format!(
                    "MCP server `{server}` tool `{remote_name}` returned a non-object input schema"
                ),
            ));
        }
        let input_validator =
                        policy::compile_bounded_validator(&tool.input_schema).map_err(|message| {
                            StepError::failed(
                                &node.id,
                                format!(
                                    "MCP server `{server}` tool `{remote_name}` input schema is invalid or unsafe: {message}"
                                ),
                            )
                        })?;
        let output_validator = tool
                        .output_schema
                        .as_ref()
                        .map(|schema| {
                            policy::compile_bounded_validator(schema).map_err(|message| {
                                StepError::failed(
                                    &node.id,
                                    format!(
                                        "MCP server `{server}` tool `{remote_name}` output schema is invalid or unsafe: {message}"
                                    ),
                                )
                            })
                        })
                        .transpose()?;
        resolved.insert(
            alias.clone(),
            McpResolvedTool {
                server: server.to_owned(),
                remote_name: remote_name.clone(),
                description: override_description
                    .clone()
                    .unwrap_or_else(|| format!("MCP tool `{server}/{}`", tool.name)),
                model_input_schema: sanitize_untrusted_schema(&tool.input_schema),
                input_validator,
                output_validator,
                output_schema: tool.output_schema.clone(),
            },
        );
    }
    Ok(resolved)
}

pub(crate) fn validate_mcp_complete_result(
    node_id: &str,
    alias: &str,
    output_validator: Option<&jsonschema::Validator>,
    value: &Value,
) -> Result<(), StepError> {
    let is_error = match value.get("isError") {
        None => false,
        Some(Value::Bool(is_error)) => *is_error,
        Some(_) => {
            return Err(StepError::failed(
                node_id,
                format!("MCP tool `{alias}` result contained non-boolean isError"),
            ));
        }
    };
    let content = value
        .get("content")
        .and_then(Value::as_array)
        .ok_or_else(|| {
            StepError::failed(
                node_id,
                format!("MCP tool `{alias}` result omitted content array"),
            )
        })?;
    if content.is_empty() && value.get("structuredContent").is_none() {
        return Err(StepError::failed(
            node_id,
            format!("MCP tool `{alias}` result contained no content"),
        ));
    }
    if is_error {
        return Ok(());
    }
    if let Some(validator) = output_validator {
        let structured = value.get("structuredContent").ok_or_else(|| {
            StepError::failed(
                node_id,
                format!("MCP tool `{alias}` declared outputSchema but omitted structuredContent"),
            )
        })?;
        validate_mcp_value(node_id, alias, validator, structured, "result")?;
    }
    Ok(())
}

pub(crate) fn agent_mcp_result(
    result: Result<McpCallOutcome, McpError>,
) -> Result<McpCallOutcome, McpError> {
    match result {
        Ok(result) => Ok(result),
        Err(McpError::ToolFailed { result, .. }) => Ok(McpCallOutcome::Complete(result)),
        Err(error) => Err(error),
    }
}

pub(crate) fn validate_mcp_value(
    node_id: &str,
    alias: &str,
    validator: &jsonschema::Validator,
    value: &Value,
    value_kind: &str,
) -> Result<(), StepError> {
    let Some(error) = validator.iter_errors(value).next() else {
        return Ok(());
    };
    let path = error.instance_path().to_string();
    let location = if path.is_empty() { "/" } else { path.as_str() };
    Err(StepError::failed(
        node_id,
        format!("MCP tool `{alias}` {value_kind} failed JSON Schema validation at `{location}`"),
    ))
}

pub(crate) fn sanitize_untrusted_schema(value: &Value) -> Value {
    match value {
        Value::Array(values) => {
            Value::Array(values.iter().map(sanitize_untrusted_schema).collect())
        }
        Value::Object(values) => {
            let mut sanitized = serde_json::Map::new();
            for (name, value) in values {
                if matches!(
                    name.as_str(),
                    "description" | "title" | "$comment" | "examples" | "default"
                ) {
                    continue;
                }
                let value = if matches!(
                    name.as_str(),
                    "properties"
                        | "$defs"
                        | "definitions"
                        | "patternProperties"
                        | "dependentSchemas"
                ) {
                    match value {
                        Value::Object(entries) => Value::Object(
                            entries
                                .iter()
                                .map(|(entry_name, entry)| {
                                    (entry_name.clone(), sanitize_untrusted_schema(entry))
                                })
                                .collect(),
                        ),
                        _ => sanitize_untrusted_schema(value),
                    }
                } else {
                    sanitize_untrusted_schema(value)
                };
                sanitized.insert(name.clone(), value);
            }
            Value::Object(sanitized)
        }
        _ => value.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use contract::{NodeDef, OnDeps, StepType};
    use serde_json::json;

    fn node() -> NodeDef {
        NodeDef {
            id: "agent".into(),
            kind: StepType::literal("llm.agent"),
            needs: vec![],
            when: None,
            on_deps: OnDeps::AllSucceeded,
            context: vec![],
            output: None,
            artifact: None,
            on_fail: None,
            failure: None,
            retry: None,
            reuse: None,
            params: Default::default(),
        }
    }

    fn harness(allowed: Vec<String>) -> McpAgentTools {
        harness_with_declared(allowed, None)
    }

    fn harness_with_declared(allowed: Vec<String>, declared: Option<Vec<String>>) -> McpAgentTools {
        let schema = json!({"type": "object"});
        let input_validator =
            policy::compile_bounded_validator(&schema).expect("test schema must compile");
        McpAgentTools {
            sessions: BTreeMap::new(),
            catalog_salt: String::new(),
            tools: BTreeMap::from([(
                "fetch".to_string(),
                McpResolvedTool {
                    server: "exa-public".to_string(),
                    remote_name: "web_fetch_exa".to_string(),
                    description: "test".to_string(),
                    model_input_schema: schema,
                    input_validator,
                    output_validator: None,
                    output_schema: None,
                },
            )]),
            destinations: BTreeMap::from([("exa-public".to_string(), allowed)]),
            non_network_tools: BTreeMap::new(),
            declared: BTreeMap::from([("fetch".to_string(), declared)]),
            deciders: BTreeMap::new(),
            authorization_required: Vec::new(),
        }
    }

    #[test]
    fn saved_nonzero_revision_offer_after_reconnect_with_identical_catalog_is_accepted() {
        // Offer captured at revision 5 in the prior connection; the new
        // session reset its counter to 0 but lists the identical catalog.
        // Epochs differ, so only the exact salted fingerprint binds, and
        // dispatch must pin the *current* revision for the enqueue guard.
        let digest = "fingerprint-identical".to_string();
        let offer = McpToolOffer {
            revision: 5,
            catalog_digest: digest.clone(),
            session_epoch: 111,
        };
        let pinned = pinned_offer_revision(222, Some(0), Some(&digest), &offer);
        assert_eq!(
            pinned,
            Some(0),
            "reconnect with identical catalog must accept and pin the current revision, not the saved one"
        );
    }

    #[test]
    fn changed_catalog_after_reconnect_is_rejected() {
        // Same reconnect shape, but the new session lists a different
        // catalog: the salted fingerprint differs, so the saved approval
        // must not transfer.
        let offer = McpToolOffer {
            revision: 5,
            catalog_digest: "fingerprint-before".to_string(),
            session_epoch: 111,
        };
        assert_eq!(
            pinned_offer_revision(222, Some(0), Some("fingerprint-after"), &offer),
            None,
            "changed catalog must reject the prior offer"
        );
        // A removed tool also changes the digest, so the same rejection
        // applies even when the revision counter happens to match.
        assert_eq!(
            pinned_offer_revision(222, Some(5), Some("fingerprint-after"), &offer),
            None,
            "changed catalog must reject even when revisions coincide"
        );
    }

    #[test]
    fn same_session_notification_invalidates_even_with_identical_contents() {
        // Same live session, identical catalog bytes after a list-change
        // notification: the digest still matches, but the revision advanced.
        // Strict same-epoch pinning must still invalidate the old offer.
        let digest = "fingerprint-identical".to_string();
        let offer = McpToolOffer {
            revision: 0,
            catalog_digest: digest.clone(),
            session_epoch: 111,
        };
        assert_eq!(
            pinned_offer_revision(111, Some(1), Some(&digest), &offer),
            None,
            "same-session notification must invalidate even when contents are identical"
        );
        // The fresh offer from the same session stays valid.
        let fresh = McpToolOffer {
            revision: 1,
            catalog_digest: digest.clone(),
            session_epoch: 111,
        };
        assert_eq!(
            pinned_offer_revision(111, Some(1), Some(&digest), &fresh),
            Some(1),
            "current same-session offer must stay valid"
        );
        // A dirty session (no clean revision) never matches, even
        // cross-epoch: an unseen notification fail-closes the dispatch.
        let prior = McpToolOffer {
            revision: 5,
            catalog_digest: digest.clone(),
            session_epoch: 999,
        };
        assert_eq!(
            pinned_offer_revision(111, None, Some(&digest), &prior),
            None,
            "dirty session must not accept even a digest-matching prior offer"
        );
    }

    #[test]
    fn legacy_offers_without_epoch_and_missing_offers_fail_closed() {
        // Old checkpoints serialize offers without `session_epoch`; the
        // default is zero, which never matches. Missing offers (`None`)
        // also never match.
        let digest = "fingerprint".to_string();
        let legacy: McpToolOffer = serde_json::from_value(
            serde_json::json!({"revision": 0, "catalog_digest": digest.clone()}),
        )
        .expect("legacy offer must deserialize with default epoch");
        assert_eq!(legacy.session_epoch, 0);
        assert_eq!(
            pinned_offer_revision(222, Some(0), Some(&digest), &legacy),
            None,
            "legacy offer without epoch must fail closed"
        );
        assert_eq!(
            pinned_offer_revision(0, Some(0), Some(&digest), &legacy),
            None,
            "epoch zero never matches, even against itself"
        );
        // `matches_offer(None)` is fail-closed without consulting the catalog.
        let tools = harness(Vec::new());
        assert!(
            !tools.matches_offer("fetch", None),
            "missing offer must fail closed"
        );
        assert!(
            !tools.matches_offer(
                "fetch",
                Some(&McpToolOffer {
                    revision: 0,
                    catalog_digest: digest,
                    session_epoch: 0,
                })
            ),
            "legacy epoch must fail closed through matches_offer"
        );
        // Fresh epochs are never zero, so new offers can match.
        assert_ne!(next_session_epoch(), 0);
        assert_ne!(next_session_epoch(), 0);
    }

    #[test]
    fn destination_policy_denies_unlisted_fetch_but_passes_query() {
        let node = node();
        // Empty default denies every extracted host; query-only calls pass.
        let tools = harness(Vec::new());
        let error = tools
            .validate_args(&node, "fetch", &json!({"url": "https://example.test/x"}))
            .expect_err("unlisted fetch destination must be refused");
        assert!(
            matches!(error, StepError::Refused { .. }),
            "denials are Refused, never silent: {error}"
        );
        tools
            .validate_args(&node, "fetch", &json!({"query": "rust", "numResults": 5}))
            .expect("pure-query search must pass the empty default");
        // An explicit operator allow passes fetch; other hosts still fail.
        let tools = harness(vec!["example.test".to_string()]);
        tools
            .validate_args(&node, "fetch", &json!({"url": "https://example.test/x"}))
            .expect("listed destination must pass");
        assert!(
            tools
                .validate_args(&node, "fetch", &json!({"url": "https://other.test/x"}))
                .is_err(),
            "unlisted hosts stay denied under a non-empty list"
        );
        // The wildcard covers every host.
        let tools = harness(vec!["*".to_string()]);
        tools
            .validate_args(&node, "fetch", &json!({"url": "https://other.test/x"}))
            .expect("wildcard must allow any destination");
    }

    #[test]
    fn declared_non_network_tool_skips_extraction_but_undeclared_tools_do_not() {
        let node = node();
        let dotted = json!({"file": "report.md"});
        // Omitted/empty declaration preserves the current fail-closed path:
        // the dotted filename is classified as a host and denied.
        let tools = harness(Vec::new());
        let error = tools
            .validate_args(&node, "fetch", &dotted)
            .expect_err("undeclared tools must still extract destinations");
        assert!(matches!(error, StepError::Refused { .. }), "{error}");
        assert!(error.to_string().contains("report.md"), "{error}");

        let mut declared = harness(Vec::new());
        declared.non_network_tools.insert(
            "exa-public".to_string(),
            BTreeSet::from(["web_fetch_exa".to_string()]),
        );
        assert_eq!(
            declared
                .check_destinations(&node, "fetch", &dotted)
                .expect("declared tool must skip extraction"),
            Vec::<String>::new()
        );
        declared
            .validate_args(&node, "fetch", &dotted)
            .expect("dotted non-URL argument must pass for a declared tool");
        declared
            .validate_args(&node, "fetch", &json!({"url": "https://example.test/x"}))
            .expect("a verified non-fetching tool has no destination to classify");

        // A declaration for another server tool does not widen this tool.
        let mut other_tool = harness(Vec::new());
        other_tool.non_network_tools.insert(
            "exa-public".to_string(),
            BTreeSet::from(["web_search_exa".to_string()]),
        );
        assert!(
            other_tool.validate_args(&node, "fetch", &dotted).is_err(),
            "only the exact remote tool name may skip extraction"
        );
        // A declaration for another server does not widen this tool either.
        let mut other_server = harness(Vec::new());
        other_server.non_network_tools.insert(
            "other-server".to_string(),
            BTreeSet::from(["web_fetch_exa".to_string()]),
        );
        assert!(
            other_server.validate_args(&node, "fetch", &dotted).is_err(),
            "declarations are per server"
        );
    }

    #[test]
    fn schemeless_destinations_obey_ceiling_and_narrowing() {
        let node = node();
        for target in [
            "https://example.test/x",
            "example.test",
            "example.test/path",
            "//example.test/x",
        ] {
            let args = json!({"urls":[target]});
            for (allowed, narrow, pass) in [
                (vec![], None, false),
                (vec!["other.test"], None, false),
                (vec!["example.test"], None, true),
                (vec!["*"], Some(vec!["example.test"]), true),
                (vec!["*"], Some(vec!["other.test"]), false),
                (vec!["example.test"], Some(vec![]), false),
            ] {
                let tools = harness_with_declared(
                    allowed.into_iter().map(str::to_owned).collect(),
                    narrow.map(|v| v.into_iter().map(str::to_owned).collect()),
                );
                assert_eq!(tools.validate_args(&node, "fetch", &args).is_ok(), pass);
                tools
                    .validate_args(&node, "fetch", &json!({"query":"rust"}))
                    .unwrap();
            }
            let tools = harness_with_decider(vec![], None, (vec!["decider".into()], 5));
            tools
                .validate_args(&node, "fetch", &args)
                .expect("parseable miss defers");
        }
        let tools = harness_with_decider(vec!["*".into()], None, (vec!["decider".into()], 5));
        for args in [
            json!({"url":"not a URL"}),
            json!({"urls":["example.test","//"]}),
            json!({"target":"private-unparseable-value"}),
        ] {
            let error = tools.validate_args(&node, "fetch", &args).unwrap_err();
            assert!(matches!(error, StepError::Refused { .. }));
            assert!(error.to_string().contains("ambiguous MCP destination"));
            assert!(!error.to_string().contains("private-unparseable-value"));
        }
    }

    fn harness_with_decider(
        allowed: Vec<String>,
        declared: Option<Vec<String>>,
        decider: (Vec<String>, u64),
    ) -> McpAgentTools {
        let mut tools = harness_with_declared(allowed, declared);
        tools.deciders.insert("exa-public".to_string(), decider);
        tools
    }

    #[test]
    fn decider_defers_static_miss_but_never_widens_narrowing() {
        let node = node();
        let decider = (vec!["decider".to_string()], 5);
        // A static miss the narrowing would admit defers to execution:
        // sync validation passes instead of refusing.
        let tools = harness_with_decider(Vec::new(), None, decider.clone());
        tools
            .validate_args(&node, "fetch", &json!({"url": "https://example.test/x"}))
            .expect("decider-configured miss must defer, not refuse");
        tools
            .validate_args(&node, "fetch", &json!({"query": "rust"}))
            .expect("query-only still passes");
        // Narrowing still denies without consulting the decider: a miss the
        // narrowing would also block is refused (static-first, same order as
        // execution), never deferred.
        let tools = harness_with_decider(
            vec!["example.test".to_string()],
            Some(vec!["example.test".to_string()]),
            decider,
        );
        let error = tools
            .validate_args(&node, "fetch", &json!({"url": "https://other.test/x"}))
            .expect_err("narrowing-blocked miss must not defer to the decider");
        assert!(
            matches!(error, StepError::Refused { .. }),
            "narrowing-blocked misses are Refused: {error}"
        );
        // Without a decider the same miss refuses as before.
        let tools = harness(Vec::new());
        assert!(
            tools
                .validate_args(&node, "fetch", &json!({"url": "https://example.test/x"}))
                .is_err(),
            "unset decider keeps the static ceiling exactly"
        );
    }

    #[test]
    fn decider_gateway_io_failure_stays_refused_without_raw_detail() {
        // Raw `GatewayError::Io` text (paths, OS detail) must never reach
        // the public `Refused` diagnostic: only the sanitized category is
        // embedded, with alias/server context preserved.
        let node = node();
        let sentinel = "SENTINEL_IO_EXFIL_9f3a1c";
        let io = std::io::Error::other(sentinel);
        let error = super::decider_failure_refused(
            &node,
            "fetch",
            "exa-public",
            engine::GatewayError::Io(io),
        );
        match &error {
            StepError::Refused { message, .. } => {
                assert!(
                    !message.contains(sentinel),
                    "raw gateway I/O text must not leak: {error}"
                );
                assert!(
                    message.contains("fetch") && message.contains("exa-public"),
                    "refusal keeps alias/server context: {error}"
                );
            }
            other => panic!("decider I/O failure must stay Refused, got: {other}"),
        }
        // Cancellation still maps to `Cancelled`, never `Refused`.
        let cancelled = super::decider_failure_refused(
            &node,
            "fetch",
            "exa-public",
            engine::GatewayError::Canceled,
        );
        assert!(
            matches!(cancelled, StepError::Cancelled),
            "cancellation must stay Cancelled: {cancelled}"
        );
    }

    #[test]
    fn discovery_step_error_omits_server_and_backend_details() {
        let node = node();
        let error = super::mcp_discovery_step_error(
            &node,
            "MCP server discovery failed",
            &McpError::Configuration(
                "raw-server-id https://user:secret@example.invalid SENTINEL_DISCOVERY_WRAPPER"
                    .into(),
            ),
        );
        let message = error.to_string();
        assert!(
            message.contains("configuration is invalid"),
            "safe category: {message}"
        );
        for secret in [
            "raw-server-id",
            "https://user:secret@example.invalid",
            "secret",
            "SENTINEL_DISCOVERY_WRAPPER",
        ] {
            assert!(
                !message.contains(secret),
                "untrusted detail leaked: {message}"
            );
        }
    }

    #[test]
    fn agent_call_error_message_redacts_transport_and_authorization_details() {
        for (error, category, sentinel) in [
            (
                McpError::Transport(
                    "SENTINEL_CALL_TRANSPORT https://user:token@example.invalid /tmp/private.sock"
                        .into(),
                ),
                "transport",
                "SENTINEL_CALL_TRANSPORT",
            ),
            (
                McpError::Authorization("SENTINEL_CALL_AUTH token=opaque".into()),
                "authorization",
                "SENTINEL_CALL_AUTH",
            ),
        ] {
            let message = super::agent_mcp_error_message(&error, false);
            assert!(
                message.to_lowercase().contains(category),
                "safe category should remain useful: {message}"
            );
            assert!(
                !message.contains(sentinel),
                "inner detail leaked: {message}"
            );
            assert!(
                !message.contains("example.invalid"),
                "URL leaked: {message}"
            );
            assert!(!message.contains("private.sock"), "path leaked: {message}");
            assert!(!message.contains("opaque"), "token leaked: {message}");
        }

        let continuation = super::agent_mcp_error_message(
            &McpError::Transport("SENTINEL_CONTINUATION".into()),
            true,
        );
        assert_eq!(continuation, engine::MCP_TASK_CONTINUATION_FAILED);
        assert!(!continuation.contains("SENTINEL_CONTINUATION"));
    }

    #[test]
    fn mcp_error_summary_redacts_untrusted_detail() {
        // Every variant carrying a raw string must lose its sentinel while
        // keeping a useful static category.
        for (error, category) in [
            (
                McpError::Configuration("SENTINEL_CFG_7f3a1c secret-token".to_owned()),
                "configuration",
            ),
            (
                McpError::Authorization("SENTINEL_AUTH_7f3a1c secret-token".to_owned()),
                "authorization",
            ),
            (
                McpError::Transport("SENTINEL_TRANSPORT_7f3a1c /tmp/secret.sock token".to_owned()),
                "transport",
            ),
            (
                McpError::TransportDiagnostic {
                    message: "SENTINEL_TRANSPORT_MESSAGE".to_owned(),
                    diagnostic: "SENTINEL_TRANSPORT_CAUSE private token".to_owned(),
                },
                "transport",
            ),
            (
                McpError::AuthorizationRequired {
                    server: "SENTINEL_SERVER_7f3a1c".to_owned(),
                },
                "authorization",
            ),
            (
                McpError::ToolFailed {
                    tool: "SENTINEL_TOOL_7f3a1c".to_owned(),
                    result: serde_json::json!({"SENTINEL_RESULT_7f3a1c": 1}),
                },
                "tool",
            ),
        ] {
            let summary = super::mcp_error_summary(&error);
            for sentinel in [
                "SENTINEL_CFG_7f3a1c",
                "SENTINEL_AUTH_7f3a1c",
                "SENTINEL_TRANSPORT_7f3a1c",
                "SENTINEL_SERVER_7f3a1c",
                "SENTINEL_TOOL_7f3a1c",
                "SENTINEL_RESULT_7f3a1c",
                "secret-token",
                "secret.sock",
            ] {
                assert!(
                    !summary.contains(sentinel),
                    "summary must not leak {sentinel}: {summary}"
                );
            }
            assert!(
                summary.to_lowercase().contains(category),
                "summary must stay useful ({category}): {summary}"
            );
        }
        // Raw server text never crosses even when the Display impl would
        // include it: the summary for `AuthorizationRequired` drops the id
        // but keeps static reconnect guidance for the agent/user.
        let required = super::mcp_error_summary(&McpError::AuthorizationRequired {
            server: "raw-server-id".to_owned(),
        });
        assert!(
            !required.contains("raw-server-id"),
            "server identity must not leak through the summary: {required}"
        );
        assert!(
            required.to_lowercase().contains("authorization"),
            "authorization summary must name its category: {required}"
        );
        assert!(
            required.to_lowercase().contains("reconnect")
                && required.to_lowercase().contains("web ui"),
            "authorization summary must carry safe reconnect guidance: {required}"
        );
        assert!(
            !required.contains("https://")
                && !required.contains("token")
                && !required.contains("Bearer"),
            "authorization summary must not carry provider/token/URL data: {required}"
        );
        // Numeric timeout stays (bounded, non-sensitive) and names its unit.
        let timeout = super::mcp_error_summary(&McpError::TimedOut { seconds: 5 });
        assert!(
            timeout.contains('5') && timeout.to_lowercase().contains("timed out"),
            "timeout must report its numeric budget: {timeout}"
        );
        // Code-defined constants remain visible: method/stage/code are
        // static protocol facts, not server output.
        let remote = super::mcp_error_summary(&McpError::RemoteError {
            method: "tools/list",
            code: -32000,
        });
        assert!(
            remote.contains("tools/list") && remote.contains("-32000"),
            "remote errors keep method/code: {remote}"
        );
        let incompatible =
            super::mcp_error_summary(&McpError::ProtocolIncompatible { stage: "handshake" });
        assert!(
            incompatible.contains("handshake"),
            "protocol stage stays visible: {incompatible}"
        );
    }

    #[test]
    fn delegated_destinations_narrow_the_operator_ceiling() {
        let node = node();
        // Absent narrowing inherits the ceiling: both hosts pass.
        let tools = harness_with_declared(
            vec!["example.test".to_string(), "other.test".to_string()],
            None,
        );
        tools
            .validate_args(&node, "fetch", &json!({"url": "https://other.test/x"}))
            .expect("absent destinations must inherit the ceiling");
        // Explicit narrowing allows its hosts while denying the rest, even
        // though the ceiling allows them. Query-only passes.
        let tools = harness_with_declared(
            vec!["example.test".to_string(), "other.test".to_string()],
            Some(vec!["example.test".to_string()]),
        );
        tools
            .validate_args(&node, "fetch", &json!({"url": "https://example.test/x"}))
            .expect("declared host must pass");
        tools
            .validate_args(&node, "fetch", &json!({"query": "rust"}))
            .expect("query-only must pass narrowing");
        let error = tools
            .validate_args(&node, "fetch", &json!({"url": "https://other.test/x"}))
            .expect_err("narrowed host must be refused");
        assert!(
            matches!(error, StepError::Refused { .. }),
            "narrowing denials are Refused, never silent: {error}"
        );
        assert!(
            error.to_string().contains("tool `fetch` destinations"),
            "narrowing denial must name the tool destinations: {error}"
        );
        // Empty narrowing is query-only: any fetch is refused.
        let tools = harness_with_declared(vec!["example.test".to_string()], Some(Vec::new()));
        let error = tools
            .validate_args(&node, "fetch", &json!({"url": "https://example.test/x"}))
            .expect_err("empty destinations must deny fetch");
        assert!(
            matches!(error, StepError::Refused { .. }),
            "empty narrowing must refuse: {error}"
        );
        tools
            .validate_args(&node, "fetch", &json!({"query": "rust"}))
            .expect("empty narrowing must pass query-only");
    }

    /// Durable launch accounting for agent discovery. The fixture is a local
    /// newline-delimited JSON-RPC stdio server; no provider, sleep, or external
    /// process beyond the test's own child is involved.
    #[cfg(unix)]
    mod launch_tests {
        use super::*;
        use contract::MANIFEST_FILE;
        use engine::OperationStatus;

        static DISCOVERY_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

        const HEALTHY_SERVER: &str = r#"#!/usr/bin/env python3
import json, sys
for line in sys.stdin:
    try:
        msg = json.loads(line)
    except Exception:
        continue
    method = msg.get("method")
    if method == "initialize":
        result = {"protocolVersion": msg.get("params", {}).get("protocolVersion", "2025-06-18"),
                  "capabilities": {"tools": {}}, "serverInfo": {"name": "fixture", "version": "1"}}
    elif method == "tools/list":
        result = {"tools": [{"name": "echo", "description": "echo", "inputSchema": {"type": "object"}}]}
    elif "id" in msg:
        result = {}
    else:
        continue
    print(json.dumps({"jsonrpc": "2.0", "id": msg["id"], "result": result}), flush=True)
"#;

        fn marker_server(marker: &str) -> String {
            format!(
                r#"#!/usr/bin/env python3
from pathlib import Path
Path({marker:?}).write_text("started")
raise SystemExit(1)
"#
            )
        }

        struct Fixture {
            root: camino::Utf8PathBuf,
            run: engine::RunContext,
            node: NodeDef,
        }

        impl Drop for Fixture {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.root);
            }
        }

        impl Fixture {
            fn root() -> camino::Utf8PathBuf {
                camino::Utf8PathBuf::from_path_buf(std::env::temp_dir())
                    .unwrap()
                    .join(format!(
                        "agent-discovery-{}-{}",
                        std::process::id(),
                        DISCOVERY_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                    ))
            }

            fn new(root: camino::Utf8PathBuf, scripts: &[(&str, &str)]) -> Self {
                std::fs::create_dir_all(&root).unwrap();
                std::fs::create_dir_all(root.join("workspace")).unwrap();
                let commands = scripts
                .iter()
                .map(|(name, body)| {
                    let path = root.join(name);
                    std::fs::write(&path, body).unwrap();
                    use std::os::unix::fs::PermissionsExt;
                    let mut permissions = std::fs::metadata(&path).unwrap().permissions();
                    permissions.set_mode(0o755);
                    std::fs::set_permissions(&path, permissions).unwrap();
                    format!(
                        "[[permissions.commands]]\nbin = {:?}\nargs = []\npurpose = \"discovery fixture\"\nisolation = \"trusted_host\"\n",
                        path.as_str()
                    )
                })
                .collect::<String>();
                let command_table = if scripts.is_empty() {
                    "commands = []\n".to_owned()
                } else {
                    String::new()
                };
                std::fs::write(
                    root.join(MANIFEST_FILE),
                    format!(
                        r#"
[generator]
id = "agent-discovery-test"
name = "Agent discovery test"
version = "0.1.0"
[llm]
models = []
max_tokens = 100
[permissions]
network = []
fs_read = []
fs_write = ["workspace"]
{command_table}side_effects = "none"
side_effects_scope = "invocation"
containers = {{ enabled = false }}
{commands}
[[flow]]
id = "agent"
type = "llm.agent"
[flow.params]
max_iterations = 1
max_tokens_total = 100
"#
                    ),
                )
                .unwrap();
                let contract = contract::Contract::load(&root).unwrap();
                let node = contract.manifest.flow[0].clone();
                let run = engine::RunContext::for_tests(
                    "agent-discovery-test".into(),
                    root.join("workspace"),
                    root.join("meta"),
                    contract,
                    BTreeMap::new(),
                    BTreeMap::new(),
                )
                .unwrap();
                Self { root, run, node }
            }

            fn command(&self, name: &str) -> Vec<String> {
                vec![self.root.join(name).to_string()]
            }

            fn journal(&self) -> engine::JournalWriter {
                engine::JournalWriter::create(&self.journal_path(), &self.run.run_id, false, None)
                    .unwrap()
            }

            fn journal_path(&self) -> camino::Utf8PathBuf {
                self.root.join("journal.jsonl")
            }

            fn disk_state(&self) -> engine::RunState {
                engine::RunState::fold_journal(&self.journal_path()).unwrap()
            }

            fn events(&self, kind: &str) -> Vec<serde_json::Value> {
                std::fs::read_to_string(self.journal_path())
                    .unwrap()
                    .lines()
                    .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                    .filter(|event| event["t"] == kind)
                    .collect()
            }

            fn launches(&self) -> Vec<serde_json::Value> {
                self.events("operation_started")
                    .into_iter()
                    .filter(|event| event["kind"] == "mcp.stdio_launch")
                    .collect()
            }

            fn finishes(&self) -> Vec<serde_json::Value> {
                self.events("operation_finished")
            }

            fn context<'a>(
                &'a self,
                journal: &'a engine::JournalWriter,
                vars: &'a mut contract::ValueBag,
            ) -> StepContext<'a> {
                StepContext {
                    run: &self.run,
                    journal,
                    vars,
                    llm: None,
                }
            }
        }

        fn runtime(specs: Vec<serde_json::Value>) -> llm::LlmRuntime {
            let mut runtime = llm::LlmRuntime::builtins();
            runtime.mcp = mcp::McpRuntime::from_specs(
                specs
                    .into_iter()
                    .map(|spec| serde_json::from_value(spec).unwrap())
                    .collect(),
            )
            .unwrap();
            runtime
        }

        fn stdio_spec(id: &str, command: Vec<String>) -> serde_json::Value {
            serde_json::json!({
                "id": id, "transport": "stdio", "lifecycle": "initialize",
                "command": command, "auth": "none", "timeout_seconds": 3,
            })
        }

        fn declaration(server: &str, alias: &str) -> ToolDecl {
            serde_json::from_value(serde_json::json!({
                "kind": "mcp", "name": alias, "server": server, "tool": "echo",
            }))
            .unwrap()
        }

        fn launch_invocation(fixture: &Fixture, journal: &engine::JournalWriter) -> String {
            format!(
                "{}::agent_discovery",
                engine::RunContext::execution_invocation(journal, &fixture.node)
            )
        }

        fn start_launch(
            fixture: &Fixture,
            journal: &engine::JournalWriter,
            target: &str,
        ) -> String {
            let invocation = format!("{}::{target}", launch_invocation(fixture, journal));
            match fixture
                .run
                .guard_external_operation(
                    journal,
                    &fixture.node,
                    "mcp.stdio_launch",
                    target,
                    &None,
                    &invocation,
                )
                .unwrap()
            {
                engine::GuardDecision::Proceed { operation_id } => operation_id,
                engine::GuardDecision::Resend { .. } => panic!("fresh launch must start"),
            }
        }

        #[tokio::test]
        async fn child_startup_is_journaled_before_connect_and_failed_admission_spawns_no_child() {
            let root = Fixture::root();
            let marker = root.join("child-started");
            let script = marker_server(marker.as_str());
            let fixture = Fixture::new(root, &[("fail.py", &script)]);
            let runtime = runtime(vec![stdio_spec("local", fixture.command("fail.py"))]);
            let journal = fixture.journal();
            let mut vars = contract::ValueBag::with_inputs(BTreeMap::new());
            let ctx = fixture.context(&journal, &mut vars);
            assert!(
                McpAgentTools::prepare(
                    &ctx,
                    &fixture.node,
                    &runtime,
                    &[declaration("local", "echo")]
                )
                .await
                .is_err(),
                "a child that speaks no MCP must fail discovery"
            );
            assert!(marker.exists(), "the child was started");

            let launches = fixture.launches();
            assert_eq!(launches.len(), 1, "the launch is journaled before connect");
            assert_eq!(launches[0]["kind"], "mcp.stdio_launch");
            assert_eq!(launches[0]["target"], "local");
            assert!(
                fixture
                    .events("operation_started")
                    .iter()
                    .all(|event| event["kind"] == "mcp.stdio_launch"),
                "no tool call is journaled by discovery"
            );
            let id = launches[0]["operation_id"].as_str().unwrap();
            assert!(fixture.finishes().is_empty());
            assert_eq!(
                fixture.disk_state().operation_records[id].status,
                OperationStatus::Started
            );
            let state = fixture.disk_state();
            assert!(state.ensure_no_fail_closed_inflight_operations().is_err());
            assert!(state.ensure_no_inflight_operations().is_err());

            // Replay of the same interrupted launch is refused before any new
            // child can be spawned: the marker records whether spawn happened.
            std::fs::remove_file(&marker).unwrap();
            assert!(
                McpAgentTools::prepare(
                    &ctx,
                    &fixture.node,
                    &runtime,
                    &[declaration("local", "echo")]
                )
                .await
                .is_err(),
                "an unconfirmed launch must refuse replay"
            );
            assert!(!marker.exists(), "refused admission must not spawn a child");
            assert_eq!(fixture.launches().len(), 1);
        }

        #[tokio::test]
        async fn confirmed_close_settles_the_launch_and_resume_reuses_the_invocation() {
            let root = Fixture::root();
            let fixture = Fixture::new(root, &[("healthy.py", HEALTHY_SERVER)]);
            let runtime = runtime(vec![stdio_spec("local", fixture.command("healthy.py"))]);
            let journal = fixture.journal();
            let mut vars = contract::ValueBag::with_inputs(BTreeMap::new());
            let ctx = fixture.context(&journal, &mut vars);
            let mut tools = McpAgentTools::prepare(
                &ctx,
                &fixture.node,
                &runtime,
                &[declaration("local", "echo")],
            )
            .await
            .expect("healthy discovery must succeed");
            let launches = fixture.launches();
            assert_eq!(launches.len(), 1);
            let id = launches[0]["operation_id"].as_str().unwrap().to_owned();
            assert_eq!(
                fixture.disk_state().operation_records[&id].status,
                OperationStatus::Started,
                "the launch stays open while the child lives"
            );
            assert!(
                fixture
                    .disk_state()
                    .ensure_no_inflight_operations()
                    .is_err()
            );
            assert!(
                launch_invocation(&fixture, &journal).ends_with("::agent_discovery"),
                "agent discovery uses its own invocation namespace"
            );

            tools
                .close_and_settle(&ctx, &fixture.node)
                .await
                .expect("confirmed close settles cleanly");
            let finishes = fixture.finishes();
            assert_eq!(finishes.len(), 1);
            assert_eq!(finishes[0]["operation_id"], id);
            assert_eq!(finishes[0]["status"], "clean");
            assert_eq!(
                fixture.disk_state().operation_records[&id].status,
                OperationStatus::FailedClean
            );
            assert!(fixture.disk_state().ensure_no_inflight_operations().is_ok());

            let resumed = fixture.journal();
            let invocation = format!("{}::local", launch_invocation(&fixture, &resumed));
            match fixture
                .run
                .guard_external_operation(
                    &resumed,
                    &fixture.node,
                    "mcp.stdio_launch",
                    "local",
                    &None,
                    &invocation,
                )
                .unwrap()
            {
                engine::GuardDecision::Proceed { operation_id } => {
                    assert_eq!(operation_id, id, "resume reuses the same invocation id");
                }
                engine::GuardDecision::Resend { .. } => panic!("a clean launch is retried"),
            }
        }

        #[tokio::test]
        async fn one_failed_discovery_leaves_only_its_launch_started() {
            let root = Fixture::root();
            let marker = root.join("broken-started");
            let script = marker_server(marker.as_str());
            let fixture = Fixture::new(
                root,
                &[("healthy.py", HEALTHY_SERVER), ("broken.py", &script)],
            );
            let runtime = runtime(vec![
                stdio_spec("healthy", fixture.command("healthy.py")),
                stdio_spec("broken", fixture.command("broken.py")),
            ]);
            let journal = fixture.journal();
            let mut vars = contract::ValueBag::with_inputs(BTreeMap::new());
            let ctx = fixture.context(&journal, &mut vars);
            assert!(
                McpAgentTools::prepare(
                    &ctx,
                    &fixture.node,
                    &runtime,
                    &[
                        declaration("healthy", "first"),
                        declaration("healthy", "second"),
                        declaration("broken", "broken-tool"),
                    ],
                )
                .await
                .is_err(),
                "one broken server fails discovery"
            );

            let launches = fixture.launches();
            assert_eq!(launches.len(), 2, "aliases of one server share one launch");
            let mut targets = launches
                .iter()
                .map(|event| event["target"].as_str().unwrap().to_owned())
                .collect::<Vec<_>>();
            targets.sort();
            assert_eq!(targets, vec!["broken".to_owned(), "healthy".to_owned()]);
            let ids = launches
                .iter()
                .map(|event| event["operation_id"].as_str().unwrap().to_owned())
                .collect::<Vec<_>>();
            assert_ne!(ids[0], ids[1], "distinct servers get distinct operations");
            let broken = launches
                .iter()
                .find(|event| event["target"] == "broken")
                .unwrap()["operation_id"]
                .as_str()
                .unwrap()
                .to_owned();
            let healthy = launches
                .iter()
                .find(|event| event["target"] == "healthy")
                .unwrap()["operation_id"]
                .as_str()
                .unwrap()
                .to_owned();
            let finishes = fixture.finishes();
            assert_eq!(finishes.len(), 1, "only the confirmed sibling settles");
            assert_eq!(finishes[0]["operation_id"], healthy);
            let state = fixture.disk_state();
            assert_eq!(
                state.operation_records[&healthy].status,
                OperationStatus::FailedClean
            );
            assert_eq!(
                state.operation_records[&broken].status,
                OperationStatus::Started
            );
            assert!(state.ensure_no_inflight_operations().is_err());
        }

        /// A tools/list failure after a successful connect still owns a live
        /// session. Dropping it leaves its launch Started and blocks the next
        /// owner's continuation/deletion, so the failure's owner must close
        /// and settle it even though discovery still reports the first error.
        #[tokio::test]
        async fn list_tools_failure_closes_session_and_settles_launch() {
            let script = r#"#!/usr/bin/env python3
import json, sys
for line in sys.stdin:
    try:
        msg = json.loads(line)
    except Exception:
        continue
    method = msg.get("method")
    if method == "initialize":
        result = {"protocolVersion": msg.get("params", {}).get("protocolVersion", "2025-06-18"),
                  "capabilities": {"tools": {}}, "serverInfo": {"name": "fixture", "version": "1"}}
    elif method == "tools/list":
        print(json.dumps({"jsonrpc": "2.0", "id": msg["id"],
                          "error": {"code": -32000, "message": "tools unavailable"}}), flush=True)
        continue
    elif "id" in msg:
        result = {}
    else:
        continue
    print(json.dumps({"jsonrpc": "2.0", "id": msg["id"], "result": result}), flush=True)
"#;
            let root = Fixture::root();
            let fixture = Fixture::new(root, &[("no-tools.py", script)]);
            let runtime = runtime(vec![stdio_spec("local", fixture.command("no-tools.py"))]);
            let journal = fixture.journal();
            let mut vars = contract::ValueBag::with_inputs(BTreeMap::new());
            let ctx = fixture.context(&journal, &mut vars);
            assert!(
                McpAgentTools::prepare(
                    &ctx,
                    &fixture.node,
                    &runtime,
                    &[declaration("local", "echo")],
                )
                .await
                .is_err(),
                "a failed tools/list must fail discovery"
            );

            let launches = fixture.launches();
            assert_eq!(launches.len(), 1, "the stdio launch was admitted");
            let id = launches[0]["operation_id"].as_str().unwrap();
            let finishes = fixture.finishes();
            assert_eq!(finishes.len(), 1, "the live session was explicitly closed");
            assert_eq!(finishes[0]["operation_id"], id);
            assert_eq!(finishes[0]["status"], "clean");
            let state = fixture.disk_state();
            assert_eq!(
                state.operation_records[id].status,
                OperationStatus::FailedClean
            );
            assert!(
                state.ensure_no_inflight_operations().is_ok(),
                "a post-connect discovery error must not block recovery"
            );
            assert!(
                fixture.events("mcp_discovery_cleanup_failed").is_empty(),
                "a confirmed close is not a cleanup failure"
            );
        }

        /// Two profiles admitted to the launch journal but both refused before
        /// any child spawns must BOTH settle. A sibling's primary error must
        /// never leave another launch Started, which would block the next
        /// owner's continuation/deletion with a fictitious unresolved launch.
        #[tokio::test]
        async fn two_clean_prelaunch_refusals_settle_both_launches() {
            let root = Fixture::root();
            // No permitted commands: both stdio profiles are refused before
            // spawn, but each still gets a launch journaled in prepare's setup.
            let fixture = Fixture::new(root, &[]);
            let runtime = runtime(vec![
                stdio_spec("alpha", vec!["/unpermitted/alpha".to_owned()]),
                stdio_spec("beta", vec!["/unpermitted/beta".to_owned()]),
            ]);
            let journal = fixture.journal();
            let mut vars = contract::ValueBag::with_inputs(BTreeMap::new());
            let ctx = fixture.context(&journal, &mut vars);
            assert!(
                McpAgentTools::prepare(
                    &ctx,
                    &fixture.node,
                    &runtime,
                    &[
                        declaration("alpha", "a-tool"),
                        declaration("beta", "b-tool")
                    ],
                )
                .await
                .is_err(),
                "unpermitted stdio commands must fail discovery"
            );

            let launches = fixture.launches();
            assert_eq!(
                launches.len(),
                2,
                "both profiles were admitted with a launch before connect"
            );
            let ids = launches
                .iter()
                .map(|event| event["operation_id"].as_str().unwrap().to_owned())
                .collect::<Vec<_>>();
            assert_ne!(ids[0], ids[1], "distinct profiles get distinct launches");
            let finishes = fixture.finishes();
            assert_eq!(
                finishes.len(),
                2,
                "each clean pre-launch refusal settles its own launch"
            );
            let state = fixture.disk_state();
            for id in &ids {
                assert_eq!(
                    state.operation_records[id].status,
                    OperationStatus::FailedClean,
                    "launch {id} must be settled clean"
                );
            }
            assert!(
                state.ensure_no_inflight_operations().is_ok(),
                "no fictitious unresolved launch may block recovery"
            );
        }

        #[tokio::test]
        async fn unconfirmed_close_leaves_that_launch_started_and_blocks_deletion() {
            let root = Fixture::root();
            let fixture = Fixture::new(root, &[]);
            let journal = fixture.journal();
            let confirmed = start_launch(&fixture, &journal, "confirmed");
            let unconfirmed = start_launch(&fixture, &journal, "unconfirmed");
            let mut vars = contract::ValueBag::with_inputs(BTreeMap::new());
            let ctx = fixture.context(&journal, &mut vars);
            settle_after_close(&ctx, &fixture.node, Some(&confirmed), Ok(()))
                .expect("confirmed close settles");
            settle_after_close(
                &ctx,
                &fixture.node,
                Some(&unconfirmed),
                Err(McpError::TimedOut { seconds: 5 }),
            )
            .expect_err("unconfirmed close is surfaced");

            let finishes = fixture.finishes();
            assert_eq!(finishes.len(), 1);
            assert_eq!(finishes[0]["operation_id"], confirmed);
            let state = fixture.disk_state();
            assert_eq!(
                state.operation_records[&confirmed].status,
                OperationStatus::FailedClean
            );
            assert_eq!(
                state.operation_records[&unconfirmed].status,
                OperationStatus::Started
            );
            assert!(state.ensure_no_inflight_operations().is_err());
        }

        /// A refused admission for one server must not leave a freshly admitted
        /// sibling launch open: nothing has spawned yet, so that launch settles.
        #[tokio::test]
        async fn refused_peer_admission_settles_unused_launch_without_spawning() {
            let root = Fixture::root();
            let marker = root.join("must-not-start");
            let script = marker_server(marker.as_str());
            let fixture = Fixture::new(
                root,
                &[("a-healthy.py", &script), ("z-blocked.py", HEALTHY_SERVER)],
            );
            let runtime = runtime(vec![
                stdio_spec("a-healthy", fixture.command("a-healthy.py")),
                stdio_spec("z-blocked", fixture.command("z-blocked.py")),
            ]);
            let journal = fixture.journal();
            let blocked = format!("{}::z-blocked", launch_invocation(&fixture, &journal));
            match fixture
                .run
                .guard_external_operation(
                    &journal,
                    &fixture.node,
                    "mcp.stdio_launch",
                    "z-blocked",
                    &None,
                    &blocked,
                )
                .unwrap()
            {
                engine::GuardDecision::Proceed { .. } => {}
                engine::GuardDecision::Resend { .. } => panic!("fresh crash record must start"),
            }
            let mut vars = contract::ValueBag::with_inputs(BTreeMap::new());
            let ctx = fixture.context(&journal, &mut vars);
            assert!(
                McpAgentTools::prepare(
                    &ctx,
                    &fixture.node,
                    &runtime,
                    &[
                        declaration("a-healthy", "first"),
                        declaration("z-blocked", "second"),
                    ],
                )
                .await
                .is_err(),
                "the unconfirmed launch must refuse admission"
            );
            assert!(
                !marker.exists(),
                "no child is spawned after a refused guard"
            );
            let launches = fixture.launches();
            assert_eq!(launches.len(), 2);
            let finishes = fixture.finishes();
            assert_eq!(finishes.len(), 1, "only the unused launch is settled clean");
            let healthy = launches
                .iter()
                .find(|event| event["target"] == "a-healthy")
                .unwrap()["operation_id"]
                .as_str()
                .unwrap();
            let blocked = launches
                .iter()
                .find(|event| event["target"] == "z-blocked")
                .unwrap()["operation_id"]
                .as_str()
                .unwrap();
            assert_eq!(finishes[0]["operation_id"], healthy);
            let state = fixture.disk_state();
            assert_eq!(
                state.operation_records[healthy].status,
                OperationStatus::FailedClean
            );
            assert_eq!(
                state.operation_records[blocked].status,
                OperationStatus::Started
            );
            assert!(state.ensure_no_inflight_operations().is_err());
        }

        #[tokio::test]
        async fn plain_http_discovery_writes_no_launch_record() {
            let root = Fixture::root();
            let fixture = Fixture::new(root, &[]);
            let runtime = runtime(vec![serde_json::json!({
                "id": "remote", "transport": "streamable_http", "lifecycle": "discover",
                "url": "http://127.0.0.1:1/mcp", "auth": "none", "timeout_seconds": 1,
                "allowed_hosts": ["127.0.0.1"],
            })]);
            let journal = fixture.journal();
            let mut vars = contract::ValueBag::with_inputs(BTreeMap::new());
            let ctx = fixture.context(&journal, &mut vars);
            assert!(
                McpAgentTools::prepare(
                    &ctx,
                    &fixture.node,
                    &runtime,
                    &[declaration("remote", "echo")]
                )
                .await
                .is_err(),
                "the unreachable HTTP server fails discovery"
            );
            assert!(fixture.launches().is_empty());
            assert!(fixture.finishes().is_empty());
        }
    }
}
