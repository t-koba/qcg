use crate::bounded_http::BoundedHttpClient;
use crate::bounded_stdio::CloseReceipt;
use rmcp::model::{
    CallToolRequest, CallToolRequestParams, CallToolResult, CancelTaskParams, CancelTaskRequest,
    CancelledNotification, CancelledNotificationParam, ClientRequest, ErrorCode, GetExtensions,
    GetMeta, GetTaskParams, GetTaskRequest, InputRequest, InputResponses, PaginatedRequestParams,
    ProtocolVersion, RequestId, ServerResult, SubscriptionFilter, TaskPayload, Tool,
    UpdateTaskParams, UpdateTaskRequest,
};
use rmcp::service::{
    ClientLifecycleMode, ClientServiceExt as _, Peer, PeerRequestOptions, RequestHandle,
    RoleClient, RunningService, ServiceError,
};
use serde::Serialize;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::future::{Future, poll_fn};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::Duration;
use tokio::{sync::watch, task::JoinHandle};
use tokio_util::sync::CancellationToken;

use super::error::{
    McpCallOutcome, McpError, McpInputRequired, McpTaskHandle, TaskSessionOrigin, TaskSessionPin,
    bound_task_poll_interval,
};
use super::profile::{CredentialGuard, McpProfile};
use super::runtime::{ActiveSessionReservation, McpClient, signal_tool_list_changed};
use super::transport::McpLifecycle;
use super::validate::{
    guarded_initialize_error, guarded_service_error, guarded_transport_error_with_chain,
    reject_credential_reflection, reject_credential_reflection_in_encoded,
};
#[cfg(feature = "mcp-oauth")]
use super::validate::{oauth_session_credential_error, oauth_session_open_error};

/// Deterministic failure in the owned session close path, for tests only.
/// Compiled solely with the `test-probe` feature; production builds never
/// consult it and keep the real transport close result.
#[cfg(feature = "test-probe")]
pub(crate) mod close_probe {
    use std::cell::Cell;

    thread_local! {
        static FAIL_CLOSE: Cell<bool> = const { Cell::new(false) };
    }

    #[cfg(unix)]
    thread_local! {
        static FAIL_GROUP_SIGNAL: Cell<bool> = const { Cell::new(false) };
    }

    /// Makes an owned stdio transport's close fail for as long as this guard
    /// is alive, so the session cannot confirm that its child was cleaned up.
    pub struct FailClose;

    pub fn fail_close() -> FailClose {
        FAIL_CLOSE.set(true);
        FailClose
    }

    pub(crate) fn should_fail_close() -> bool {
        FAIL_CLOSE.get()
    }

    thread_local! {
        static FAIL_SESSION_CLOSE: Cell<bool> = const { Cell::new(false) };
    }

    /// Makes an owned session's close fail for as long as this guard is
    /// alive, so the best-effort cancel path observes a genuine close error.
    pub struct FailSessionClose;

    pub fn fail_session_close() -> FailSessionClose {
        FAIL_SESSION_CLOSE.set(true);
        FailSessionClose
    }

    pub(crate) fn should_fail_session_close() -> bool {
        FAIL_SESSION_CLOSE.get()
    }

    impl Drop for FailSessionClose {
        fn drop(&mut self) {
            FAIL_SESSION_CLOSE.set(false);
        }
    }

    impl Drop for FailClose {
        fn drop(&mut self) {
            FAIL_CLOSE.set(false);
        }
    }

    /// Makes a stdio transport's process-group signal fail for as long as this
    /// guard is alive, so the close cannot be confirmed.
    #[cfg(unix)]
    pub struct FailGroupSignal;

    #[cfg(unix)]
    pub fn fail_group_signal() -> FailGroupSignal {
        FAIL_GROUP_SIGNAL.set(true);
        FailGroupSignal
    }

    #[cfg(unix)]
    pub(crate) fn should_fail_group_signal() -> bool {
        FAIL_GROUP_SIGNAL.get()
    }

    #[cfg(unix)]
    impl Drop for FailGroupSignal {
        fn drop(&mut self) {
            FAIL_GROUP_SIGNAL.set(false);
        }
    }
}

#[cfg(feature = "test-probe")]
pub use close_probe::fail_close;
#[cfg(all(unix, feature = "test-probe"))]
pub use close_probe::fail_group_signal;
#[cfg(feature = "test-probe")]
pub use close_probe::fail_session_close;

pub(crate) const TASK_CANCEL_TIMEOUT: Duration = Duration::from_secs(5);

pub struct McpSession {
    pub(crate) profile: McpProfile,
    pub(crate) client: Option<RunningService<RoleClient, McpClient>>,
    pub(crate) cancellation: CancellationToken,
    pub(crate) credential_guard: CredentialGuard,
    pub(super) active_session: Option<ActiveSessionReservation>,
    poll_cancels: Mutex<Vec<JoinHandle<()>>>,
    tool_list_listener: Option<JoinHandle<()>>,
    owned_close_receipt: Option<CloseReceipt>,
    task_origin: TaskSessionOrigin,
    #[cfg(feature = "test-probe")]
    force_session_bound_task_handles_for_test: bool,
}

enum ToolCallMode {
    DriveTask,
    Resumable,
    Attempt(Option<u64>),
}

// A scheduler may drop the poll without ever polling its cancellation arm.
// The guard starts cleanup before the enclosing session can close or drop.
struct TerminalTaskPoll<'a, F: FnOnce() -> bool> {
    session: &'a McpSession,
    handle: Option<&'a McpTaskHandle>,
    is_terminal: Option<F>,
}

impl<F: FnOnce() -> bool> Drop for TerminalTaskPoll<'_, F> {
    fn drop(&mut self) {
        if let Some(handle) = self.handle
            && self.is_terminal.take().is_some_and(|test| test())
            && handle.matches_recipient(
                self.session.task_recipient_scope(),
                &self.session.task_origin,
            )
        {
            self.session.queue_poll_cancel(handle);
        }
    }
}

// A task that has not reached the caller has no handle to resume on retry.
struct UnreturnedTask<'a> {
    session: &'a McpSession,
    handle: Option<&'a McpTaskHandle>,
}

impl Drop for UnreturnedTask<'_> {
    fn drop(&mut self) {
        if let Some(handle) = self.handle {
            self.session.queue_poll_cancel(handle);
        }
    }
}

async fn finish_poll_cancels(cancels: &mut Vec<JoinHandle<()>>) {
    while let Some(cancel) = cancels.last_mut() {
        let _ = cancel.await;
        cancels.pop();
    }
}

impl McpSession {
    pub(crate) async fn serve<T, E, A>(
        profile: McpProfile,
        transport: T,
        cancellation: CancellationToken,
        credential_guard: CredentialGuard,
        task_origin: TaskSessionOrigin,
    ) -> Result<Self, McpError>
    where
        T: rmcp::transport::IntoTransport<RoleClient, E, A>,
        E: std::error::Error + Send + Sync + 'static,
    {
        let seconds = profile.spec.timeout_seconds;
        let deadline = deadline_after(tokio::time::Instant::now(), seconds);
        let sensitive_values = {
            #[cfg(feature = "mcp-oauth")]
            {
                // Preserve the typed `AuthError` for OAuth without reparsing
                // `McpError` text. Cancellation and timeout are mapped here
                // before any `AuthError` exists, so they cannot be
                // misclassified as authorization-required.
                if let CredentialGuard::OAuth(client) = &credential_guard {
                    let token = tokio::select! {
                        biased;
                        _ = cancellation.cancelled() => return Err(McpError::Canceled),
                        _ = wait_for_deadline(deadline) => {
                            return Err(McpError::TimedOut { seconds });
                        }
                        result = client.get_access_token() => result.map_err(|error| {
                            oauth_session_credential_error(
                                profile.id(),
                                profile.spec.auth,
                                error,
                            )
                        })?,
                    };
                    vec![token]
                } else {
                    bounded_credential_values(&credential_guard, &cancellation, seconds, deadline)
                        .await?
                }
            }
            #[cfg(not(feature = "mcp-oauth"))]
            {
                bounded_credential_values(&credential_guard, &cancellation, seconds, deadline)
                    .await?
            }
        };
        let client = tokio::select! {
            _ = cancellation.cancelled() => return Err(McpError::Canceled),
            result = tokio::time::timeout(
                Duration::from_secs(seconds),
                McpClient::new(profile.spec.lifecycle).serve_with_lifecycle(
                    transport,
                    client_lifecycle_mode(profile.spec.lifecycle),
                ),
            ) => {
                result
                    .map_err(|_| McpError::TimedOut { seconds })?
                    .map_err(|error| {
                        #[cfg(feature = "mcp-oauth")]
                        if let Some(required) =
                            oauth_session_open_error(profile.id(), profile.spec.auth, &error)
                        {
                            return required;
                        }
                        guarded_initialize_error(error, &sensitive_values, profile.url.as_ref())
                    })?
            }
        };
        Ok(Self {
            profile,
            client: Some(client),
            cancellation,
            credential_guard,
            active_session: None,
            poll_cancels: Mutex::default(),
            tool_list_listener: None,
            owned_close_receipt: None,
            task_origin,
            #[cfg(feature = "test-probe")]
            force_session_bound_task_handles_for_test: false,
        })
    }

    /// Attaches the owned stdio transport's close outcome. HTTP sessions keep
    /// the default `None` and their existing close semantics.
    pub fn with_owned_close_receipt(mut self, receipt: CloseReceipt) -> Self {
        self.owned_close_receipt = Some(receipt);
        self
    }

    async fn sensitive_values_until(
        &self,
        deadline: Option<tokio::time::Instant>,
    ) -> Result<Vec<String>, McpError> {
        bounded_credential_values(
            &self.credential_guard,
            &self.cancellation,
            self.profile.spec.timeout_seconds,
            deadline,
        )
        .await
    }

    async fn sensitive_values_for_close(&self) -> Result<Vec<String>, McpError> {
        let seconds = self.profile.spec.timeout_seconds;
        tokio::time::timeout(Duration::from_secs(seconds), self.credential_guard.values())
            .await
            .map_err(|_| McpError::TimedOut { seconds })?
    }

    pub fn server_id(&self) -> &str {
        self.profile.id()
    }

    pub fn protocol_version(&self) -> Option<String> {
        self.client
            .as_ref()
            .and_then(|client| client.peer().peer_info())
            .map(|info| info.protocol_version.as_str().to_string())
    }

    /// Whether the connected server declared the Tasks extension. Missing
    /// peer information stays unknown so callers can fail closed before a
    /// potentially non-idempotent re-entry.
    pub fn supports_tasks(&self) -> Option<bool> {
        self.client
            .as_ref()
            .and_then(|client| client.peer().peer_info())
            .map(|info| info.capabilities.supports_tasks())
    }

    /// Whether a task can be resumed after this session is closed and recreated.
    /// Only tasks bound to a stable receiver are safe across that boundary.
    pub fn supports_task_resume_after_session_close(&self) -> bool {
        self.task_recipient_scope().is_some()
    }

    #[cfg(feature = "test-probe")]
    /// Simulates an OAuth/stdio-style session-only task binding in deterministic tests.
    pub fn force_session_bound_task_handles_for_test(&mut self) {
        self.force_session_bound_task_handles_for_test = true;
    }

    fn task_recipient_scope(&self) -> Option<[u8; 32]> {
        #[cfg(feature = "test-probe")]
        if self.force_session_bound_task_handles_for_test {
            return None;
        }
        self.profile.task_recipient_scope(&self.credential_guard)
    }

    /// Opt in to tool-list changes before the first agent discovery. Legacy
    /// notifications use the handler; modern notifications require an acknowledged
    /// listen filter. A server without support keeps a static list.
    pub async fn watch_tool_list(&mut self) -> Result<bool, McpError> {
        let client = self.client.as_ref().expect("active MCP client");
        if client.service().tool_list_changes.get().is_some() {
            return Ok(true);
        }
        let Some(info) = client.peer().peer_info() else {
            return Ok(false);
        };
        let filter = SubscriptionFilter::builder().tools_list_changed().build();
        if filter.supported_by(&info.capabilities).tools_list_changed != Some(true) {
            return Ok(false);
        }
        let changes = watch::Sender::new(Some(0u64));
        if info.protocol_version >= ProtocolVersion::V_2026_07_28 {
            let seconds = self.profile.spec.timeout_seconds;
            let deadline = deadline_after(tokio::time::Instant::now(), seconds);
            let mut subscription = tokio::select! {
                biased;
                _ = self.cancellation.cancelled() => return Err(McpError::Canceled),
                _ = wait_for_deadline(deadline) => return Err(McpError::TimedOut { seconds }),
                result = client.peer().listen(filter) => match result {
                    Ok(subscription) => subscription,
                    Err(ServiceError::McpError(error)) if error.code == ErrorCode::METHOD_NOT_FOUND => return Ok(false),
                    Err(_) => return Err(McpError::ProtocolIncompatible { stage: "subscriptions/listen" }),
                },
            };
            if subscription.acknowledged().tools_list_changed != Some(true) {
                return Ok(false);
            }
            let changes = changes.clone();
            let cancellation = self.cancellation.clone();
            self.tool_list_listener = Some(tokio::spawn(async move {
                loop {
                    tokio::select! {
                        biased;
                        _ = cancellation.cancelled() => break,
                        result = subscription.next() => match result {
                            // The SDK accepts only the requested notification category here.
                            Ok(Some(_)) => signal_tool_list_changed(&changes),
                            _ => break,
                        },
                    }
                }
                // Losing the stream is not evidence that the last list is current.
                changes.send_replace(None);
            }));
        }
        let _ = client.service().tool_list_changes.set(changes);
        Ok(true)
    }

    /// Coalesced revision of the session's list, or `None` if its watch ended.
    /// Sessions without notification support keep revision zero.
    pub fn tool_list_revision(&self) -> Option<u64> {
        self.client
            .as_ref()
            .expect("active MCP client")
            .service()
            .tool_list_changes
            .get()
            .map_or(Some(0), |changes| *changes.borrow())
    }

    pub async fn list_tools(&self) -> Result<Vec<McpTool>, McpError> {
        let seconds = self.profile.spec.timeout_seconds;
        let deadline = deadline_after(tokio::time::Instant::now(), seconds);
        let mut sensitive_values = self.sensitive_values_until(deadline).await?;
        let page_limit = self.profile.spec.tools_list_page_limit;
        let mut cursor = None;
        let mut seen_cursors = BTreeSet::new();
        let mut seen_tool_names = BTreeSet::new();
        let mut seen_cursor_bytes = 0usize;
        let mut tools = Vec::new();
        let mut encoded_size = 2usize; // JSON array brackets, including the empty-list case.
        for _ in 0..page_limit {
            let result = tokio::select! {
                biased;
                _ = self.cancellation.cancelled() => {
                    self.cancel_transport();
                    return Err(McpError::Canceled);
                },
                _ = wait_for_deadline(deadline) => {
                    // rmcp sends best-effort request cancellation when the
                    // list future is dropped. Keep the service alive so a
                    // later catalog refresh can retry on this session.
                    return Err(McpError::TimedOut { seconds });
                },
                result = self.client.as_ref().expect("active MCP client").list_tools(Some(
                    PaginatedRequestParams::default().with_cursor(cursor.clone()),
                )) => result
                    .map_err(|error| guarded_service_error(error, "tools/list", &sensitive_values, self.profile.url.as_ref()))?,
            };
            let previous_sensitive_values = std::mem::replace(
                &mut sensitive_values,
                self.sensitive_values_until(deadline).await?,
            );
            let page_tools: Vec<McpTool> = result.tools.into_iter().map(McpTool::from).collect();
            reject_tool_page_reflection(
                &tools,
                &page_tools,
                &previous_sensitive_values,
                &sensitive_values,
            )?;
            for tool in page_tools {
                if !seen_tool_names.insert(tool.name.clone()) {
                    return Err(McpError::Transport(format!(
                        "MCP server `{}` returned a duplicate tools/list name",
                        self.profile.id()
                    )));
                }
                append_tool_within_response_limit(
                    &mut tools,
                    &mut encoded_size,
                    tool,
                    self.profile.spec.max_response_bytes,
                    self.profile.id(),
                )?;
            }
            ensure_tool_list_within_response_limit(
                encoded_size,
                self.profile.spec.max_response_bytes,
                self.profile.id(),
            )?;
            let Some(next) = result.next_cursor else {
                return Ok(tools);
            };
            if seen_cursors.contains(&next) {
                return Err(McpError::Transport(format!(
                    "MCP server `{}` repeated a tools/list cursor",
                    self.profile.id()
                )));
            }
            let cursor_bytes = seen_cursor_bytes.saturating_add(next.len());
            if cursor_bytes > self.profile.spec.max_response_bytes {
                return Err(McpError::Transport(format!(
                    "MCP server `{}` tools/list cursors exceeded {} bytes",
                    self.profile.id(),
                    self.profile.spec.max_response_bytes
                )));
            }
            seen_cursor_bytes = cursor_bytes;
            seen_cursors.insert(next.clone());
            cursor = Some(next);
        }
        Err(McpError::Transport(format!(
            "MCP server `{}` tools/list exceeded {page_limit} pages",
            self.profile.id()
        )))
    }

    pub async fn call_tool(&self, name: &str, arguments: Value) -> Result<Value, McpError> {
        match self
            .call_tool_inner(
                name,
                arguments,
                McpCallInput::default(),
                ToolCallMode::DriveTask,
            )
            .await?
        {
            McpCallOutcome::Complete(value) => Ok(value),
            McpCallOutcome::InputRequired(_) => Err(McpError::Transport(
                "MCP tool requires input; use the resumable call interface".into(),
            )),
            McpCallOutcome::TaskStarted(_) => unreachable!("call_tool drives the task handle"),
        }
    }

    /// Starts a tool call or resumes a previously started task. For task
    /// resumption the endpoint and credential identity must match the handle's
    /// stable binding. Without one, only the issuing live session can resume
    /// the in-memory handle; a recovered OAuth session is a replacement. Keep
    /// the handle if the task returns `InputRequired`. When resuming with
    /// responses, pass the exact prior `input_requests` snapshot as well; if the
    /// task now asks a changed request, the response is withheld and the new
    /// request is returned for a fresh user decision.
    pub async fn call_tool_with_input(
        &self,
        name: &str,
        arguments: Value,
        input: McpCallInput<'_>,
    ) -> Result<McpCallOutcome, McpError> {
        self.call_tool_inner(name, arguments, input, ToolCallMode::Resumable)
            .await
    }

    /// Resumable call whose enclosing attempt owns cancellation. Dropping the
    /// call on a retryable timeout leaves the persisted task alone; a terminal
    /// stop requests cancellation even if the scheduler aborts the attempt.
    /// An unreturned new task is canceled on drop even on retryable stops.
    /// Poll using the attempt token, and keep the session through close.
    pub fn call_tool_in_attempt<'a>(
        &'a self,
        name: &'a str,
        arguments: Value,
        input: McpCallInput<'a>,
        cancellation: &'a CancellationToken,
        is_terminal: impl FnOnce() -> bool + Send + 'a,
    ) -> impl Future<Output = Result<McpCallOutcome, McpError>> + Send + 'a {
        self.call_in_attempt(name, arguments, input, cancellation, is_terminal, None)
    }

    /// Like `call_tool_in_attempt`, but reject a new tools/call if the agent's
    /// catalog revision changed before dispatch. Polling a started task is not
    /// a new tools/call and retains its existing session binding.
    pub fn call_agent_tool_in_attempt<'a>(
        &'a self,
        name: &'a str,
        arguments: Value,
        input: McpCallInput<'a>,
        cancellation: &'a CancellationToken,
        is_terminal: impl FnOnce() -> bool + Send + 'a,
        tool_list_revision: u64,
    ) -> impl Future<Output = Result<McpCallOutcome, McpError>> + Send + 'a {
        self.call_in_attempt(
            name,
            arguments,
            input,
            cancellation,
            is_terminal,
            Some(tool_list_revision),
        )
    }

    fn call_in_attempt<'a>(
        &'a self,
        name: &'a str,
        arguments: Value,
        input: McpCallInput<'a>,
        cancellation: &'a CancellationToken,
        is_terminal: impl FnOnce() -> bool + Send + 'a,
        tool_list_revision: Option<u64>,
    ) -> impl Future<Output = Result<McpCallOutcome, McpError>> + Send + 'a {
        let mut poll = TerminalTaskPoll {
            session: self,
            handle: input.task,
            is_terminal: Some(is_terminal),
        };
        async move {
            let result = self
                .call_tool_inner(
                    name,
                    arguments,
                    input,
                    ToolCallMode::Attempt(tool_list_revision),
                )
                .await;
            // A connect-time token can be canceled inside the call before
            // the caller's outer select observes the same stop. A profile
            // timeout already queued its own cleanup for a pending task.
            if !cancellation.is_cancelled() || matches!(result, Err(McpError::TimedOut { .. })) {
                poll.is_terminal = None;
            }
            drop(poll);
            result
        }
    }

    /// Check the caller's cancellation after its call branch wins, before
    /// handing off the outcome. Only a newly returned task has no persisted
    /// handle to resume, so only that outcome needs remote cleanup here.
    pub fn check_attempt_handoff(
        &self,
        cancellation: &CancellationToken,
        outcome: Option<&McpCallOutcome>,
    ) -> Result<(), McpError> {
        if !cancellation.is_cancelled() {
            return Ok(());
        }
        if let Some(McpCallOutcome::TaskStarted(handle)) = outcome {
            self.cancel_task(handle);
        }
        Err(McpError::Canceled)
    }

    async fn call_tool_inner(
        &self,
        name: &str,
        arguments: Value,
        mut input: McpCallInput<'_>,
        mode: ToolCallMode,
    ) -> Result<McpCallOutcome, McpError> {
        let deadline = deadline_after(
            tokio::time::Instant::now(),
            self.profile.spec.timeout_seconds,
        );
        if !self.profile.spec.propagate_trace_context {
            input.traceparent = None;
        }
        let task = input.task;
        if let Some(handle) = task {
            if handle.task_id().is_empty()
                || self.supports_tasks() != Some(true)
                || !handle.matches_recipient(self.task_recipient_scope(), &self.task_origin)
            {
                return Err(McpError::TaskUnrecoverable);
            }
        } else {
            // Polling a task does not send arguments. New tools/call requests
            // must fit even before looking up credentials (which may refresh OAuth).
            if self.cancellation.is_cancelled() {
                return Err(McpError::Canceled);
            }
            self.profile
                .write_tool_arguments(&arguments, std::io::sink())?;
        }
        let sensitive_values = self.call_sensitive_values(deadline, task).await?;
        let result = if let Some(handle) = task {
            self.check_tool_response(handle, "task handle", &sensitive_values)?;
            self.poll_task(
                handle,
                input,
                deadline,
                !matches!(mode, ToolCallMode::Attempt(_)),
                || {},
            )
            .await?
        } else {
            let Value::Object(arguments) = arguments else {
                return Err(McpError::Configuration(format!(
                    "MCP tool `{name}` arguments must be a JSON object"
                )));
            };
            let mut params = CallToolRequestParams::new(name.to_string()).with_arguments(arguments);
            params.input_responses = input.input_responses;
            params.request_state = input.request_state;
            let revision = match mode {
                ToolCallMode::Attempt(revision) => revision,
                _ => None,
            };
            match self
                .start_tool_call(
                    params,
                    &sensitive_values,
                    input.traceparent.as_deref(),
                    deadline,
                    revision,
                )
                .await?
            {
                ToolCallResult::TaskStarted { handle, terminal } => {
                    let mut unreturned = UnreturnedTask {
                        session: self,
                        handle: (!terminal).then_some(&handle),
                    };
                    if self
                        .check_tool_response(&handle, "task handle", &sensitive_values)
                        .is_err()
                        || self.supports_tasks() != Some(true)
                    {
                        return Err(McpError::TaskUnrecoverable);
                    }
                    let current = self.sensitive_values_until(deadline).await?;
                    if self
                        .check_tool_response(&handle, "task handle", &current)
                        .is_err()
                    {
                        return Err(McpError::TaskUnrecoverable);
                    }
                    if !matches!(mode, ToolCallMode::DriveTask) {
                        unreturned.handle = None;
                        drop(unreturned);
                        return Ok(McpCallOutcome::TaskStarted(handle));
                    }
                    let poll_input = McpCallInput {
                        traceparent: input.traceparent,
                        ..Default::default()
                    };
                    self.poll_task(&handle, poll_input, deadline, true, || {
                        unreturned.handle = None;
                    })
                    .await?
                }
                result => result,
            }
        };
        let pending_task = match &result {
            ToolCallResult::InputRequired(_) => task,
            _ => None,
        };
        let sensitive_values = self.call_sensitive_values(deadline, pending_task).await?;
        match result {
            ToolCallResult::Complete(result) => {
                self.check_tool_response(&result, "tool result", &sensitive_values)?;
                let value = serde_json::to_value(&result)
                    .map_err(|error| McpError::Transport(error.to_string()))?;
                if result.is_error == Some(true) {
                    return Err(McpError::ToolFailed {
                        tool: name.to_string(),
                        result: value,
                    });
                }
                Ok(McpCallOutcome::Complete(value))
            }
            ToolCallResult::InputRequired(input) => {
                self.check_tool_response(&input, "input request", &sensitive_values)?;
                Ok(McpCallOutcome::InputRequired(input))
            }
            ToolCallResult::TaskStarted { .. } => unreachable!("handled on task creation"),
        }
    }

    async fn call_sensitive_values(
        &self,
        deadline: Option<tokio::time::Instant>,
        pending_task: Option<&McpTaskHandle>,
    ) -> Result<Vec<String>, McpError> {
        self.sensitive_values_until(deadline)
            .await
            .inspect_err(|error| {
                if matches!(error, McpError::TimedOut { .. })
                    && let Some(handle) = pending_task
                {
                    self.queue_poll_cancel(handle);
                }
            })
    }

    fn check_tool_response(
        &self,
        value: &impl Serialize,
        label: &str,
        sensitive_values: &[String],
    ) -> Result<(), McpError> {
        let encoded =
            serde_json::to_string(value).map_err(|error| McpError::Transport(error.to_string()))?;
        if encoded.len() > self.profile.spec.max_response_bytes {
            return Err(McpError::Transport(format!(
                "MCP server `{}` {label} exceeded {} bytes",
                self.profile.id(),
                self.profile.spec.max_response_bytes
            )));
        }
        reject_credential_reflection_in_encoded(&encoded, sensitive_values)
    }

    async fn start_tool_call(
        &self,
        params: CallToolRequestParams,
        sensitive_values: &[String],
        traceparent: Option<&str>,
        deadline: Option<tokio::time::Instant>,
        revision: Option<u64>,
    ) -> Result<ToolCallResult, McpError> {
        let client = self.client.as_ref().expect("active MCP client");
        let (request, generation) = self.track_tool_call(params);
        let initial = tokio::select! {
            biased;
            _ = self.cancellation.cancelled() => {
                self.cancel_transport();
                return Err(McpError::Canceled);
            }
            _ = wait_for_deadline(deadline) => {
                self.cancel_transport();
                return Err(McpError::TimedOut { seconds: self.profile.spec.timeout_seconds });
            }
            result = async {
                let peer = client.peer();
                let map_error = |error| guarded_service_error(error, "tools/call", sensitive_values, self.profile.url.as_ref());
                let mut queue = std::pin::pin!(queue_private_request(peer, request.into(), None, traceparent));
                let handle = poll_fn(|cx| {
                    // Check the offered revision until the SDK accepts
                    // the request. Backpressure can suspend the enqueue;
                    // once queued, the call is already dispatched.
                    if revision.is_some_and(|revision| self.tool_list_revision() != Some(revision)) {
                        return Poll::Ready(Err(McpError::ToolListChanged));
                    }
                    queue.as_mut().poll(cx).map(|result| result.map_err(map_error))
                }).await?;
                await_private_response(peer, handle).await.map_err(map_error)
            } => result?,
        };
        match initial {
            ServerResult::CallToolResult(result) => Ok(ToolCallResult::Complete(result)),
            ServerResult::InputRequiredResult(result) => {
                let input = tool_input_required(
                    result.input_requests.unwrap_or_default(),
                    result.request_state,
                )?;
                // Check both the pre-request and current credentials in case they rotated.
                self.check_tool_response(&input, "input request", sensitive_values)?;
                Ok(ToolCallResult::InputRequired(input))
            }
            ServerResult::CreateTaskResult(result) => {
                let task = result.task;
                if task.task_id.is_empty() {
                    return Err(McpError::TaskUnrecoverable);
                }
                let handle = McpTaskHandle::new(
                    task.task_id,
                    task.poll_interval_ms
                        .unwrap_or(self.profile.spec.task_poll_interval_ms),
                )
                .bind_recipient(
                    self.task_recipient_scope(),
                    &self.task_origin,
                    generation.map_or(0, |g| g.load()),
                );
                Ok(ToolCallResult::TaskStarted {
                    handle,
                    terminal: task.status.is_terminal(),
                })
            }
            _ => Err(McpError::Transport(
                "MCP tool returned an unsupported asynchronous response".into(),
            )),
        }
    }

    fn track_tool_call(
        &self,
        params: CallToolRequestParams,
    ) -> (CallToolRequest, Option<ToolCallGeneration>) {
        let request = CallToolRequest::new(params);
        #[cfg(feature = "mcp-oauth")]
        if matches!(self.credential_guard, CredentialGuard::OAuth(_)) {
            let mut request = request;
            let tracked = ToolCallGeneration::default();
            request.extensions.insert(tracked.clone());
            return (request, Some(tracked));
        }
        (request, None)
    }

    async fn poll_task(
        &self,
        handle: &McpTaskHandle,
        input: McpCallInput<'_>,
        deadline: Option<tokio::time::Instant>,
        cancel_on_session_stop: bool,
        mut on_settled: impl FnMut(),
    ) -> Result<ToolCallResult, McpError> {
        let McpCallInput {
            mut input_responses,
            task_input_requests: expected_input_requests,
            poll_empty_task_input,
            traceparent,
            ..
        } = input;
        let traceparent = traceparent.as_deref();
        let peer = self.client.as_ref().expect("active MCP client").peer();
        let task_id = handle.task_id();
        let polling = async {
            let mut poll_interval = handle.poll_interval_ms();
            let mut answered = BTreeMap::new();
            loop {
                tokio::time::sleep(Duration::from_millis(poll_interval)).await;
                let current_sensitive_values = self.credential_guard.values().await?;
                let result = send_private_request(
                    peer,
                    GetTaskRequest::new(GetTaskParams::new(task_id)).into(),
                    handle.session_pin(),
                    traceparent,
                )
                .await
                .map_err(|error| {
                    sanitize_task_error(
                        guarded_service_error(
                            error,
                            "tasks/get",
                            &current_sensitive_values,
                            self.profile.url.as_ref(),
                        ),
                        task_id,
                    )
                })?;
                let ServerResult::GetTaskResult(result) = result else {
                    return Err(McpError::Transport(
                        "MCP tasks/get returned an unexpected response".into(),
                    ));
                };
                let detailed = result.task;
                if detailed.task.task_id != task_id {
                    return Err(McpError::Transport(
                        "MCP tasks/get returned a different task ID".into(),
                    ));
                }
                if let Some(interval) = detailed.task.poll_interval_ms {
                    poll_interval = bound_task_poll_interval(interval);
                }
                if detailed.task.status.is_terminal() {
                    on_settled();
                }
                match detailed.payload {
                    TaskPayload::Working => {}
                    TaskPayload::Completed { result } => {
                        let value = Value::Object(result);
                        reject_task_handle_reflection(&value, task_id)?;
                        self.check_tool_response(&value, "task result", &current_sensitive_values)?;
                        let result: CallToolResult =
                            serde_json::from_value(value).map_err(|_| {
                                McpError::Transport(
                                    "MCP task completed with an invalid tool result".into(),
                                )
                            })?;
                        if result.is_error == Some(true) {
                            return Err(McpError::TaskFailed);
                        }
                        return Ok(ToolCallResult::Complete(result));
                    }
                    TaskPayload::InputRequired { input_requests } => {
                        let mut input = tool_input_required(input_requests, None)?;
                        reject_task_handle_reflection(&input, task_id)?;
                        self.check_tool_response(
                            &input,
                            "input request",
                            &current_sensitive_values,
                        )?;
                        if poll_empty_task_input && input.input_requests.is_empty() {
                            // Empty input makes prior requests stale. Discard their answers
                            // and dedup markers so an identical request is surfaced anew.
                            input_responses = None;
                            answered.clear();
                            continue;
                        }
                        if input_responses.is_some()
                            && expected_input_requests != Some(&input.input_requests)
                        {
                            // Same-ID requests can change their URL, message, or form schema.
                            // Never apply an answer to a request the user did not see.
                            return Ok(ToolCallResult::InputRequired(input));
                        }
                        if let Some(mut responses) = input_responses.take() {
                            // A request may have been superseded while the caller was away.
                            responses.retain(|id, _| input.input_requests.contains_key(id));
                            if !responses.is_empty() {
                                let current_sensitive_values =
                                    self.credential_guard.values().await?;
                                self.check_tool_response(
                                    &input,
                                    "input request",
                                    &current_sensitive_values,
                                )?;
                                for id in responses.keys() {
                                    if let Some(request) = input.input_requests.get(id) {
                                        let request =
                                            serde_json::to_value(request).map_err(|_| {
                                                McpError::Transport(
                                                    "MCP task input request could not be encoded"
                                                        .into(),
                                                )
                                            })?;
                                        answered.insert(id.clone(), request);
                                    }
                                }
                                let result = send_private_request(
                                    peer,
                                    UpdateTaskRequest::new(UpdateTaskParams::new(
                                        task_id, responses,
                                    ))
                                    .into(),
                                    handle.session_pin(),
                                    traceparent,
                                )
                                .await
                                .map_err(|error| {
                                    sanitize_task_error(
                                        guarded_service_error(
                                            error,
                                            "tasks/update",
                                            &current_sensitive_values,
                                            self.profile.url.as_ref(),
                                        ),
                                        task_id,
                                    )
                                })?;
                                if !matches!(
                                    result,
                                    ServerResult::TaskAckResult(_) | ServerResult::EmptyResult(_)
                                ) {
                                    return Err(McpError::Transport(
                                        "MCP tasks/update returned an unexpected response".into(),
                                    ));
                                }
                                continue;
                            }
                        }
                        // The ack is eventually consistent; don't ask again for
                        // input already sent during this resume attempt.
                        if !input.input_requests.is_empty() {
                            let mut current = BTreeMap::new();
                            for (id, request) in input.input_requests {
                                let encoded = serde_json::to_value(&request).map_err(|_| {
                                    McpError::Transport(
                                        "MCP task input request could not be encoded".into(),
                                    )
                                })?;
                                if answered.get(&id) != Some(&encoded) {
                                    current.insert(id, request);
                                }
                            }
                            input.input_requests = current;
                            if input.input_requests.is_empty() {
                                continue;
                            }
                        }
                        return Ok(ToolCallResult::InputRequired(input));
                    }
                    TaskPayload::Failed { error } => {
                        let error = Value::Object(error);
                        reject_task_handle_reflection(&error, task_id)?;
                        self.check_tool_response(&error, "task error", &current_sensitive_values)?;
                        return Err(McpError::TaskFailed);
                    }
                    TaskPayload::Cancelled => return Err(McpError::Canceled),
                    _ => {
                        return Err(McpError::Transport(
                            "MCP task returned an unsupported status payload".into(),
                        ));
                    }
                }
            }
        };
        tokio::select! {
            biased;
            _ = self.cancellation.cancelled() => {
                if cancel_on_session_stop {
                    self.queue_poll_cancel(handle);
                    on_settled();
                }
                Err(McpError::Canceled)
            }
            _ = wait_for_deadline(deadline) => {
                self.queue_poll_cancel(handle);
                on_settled();
                Err(McpError::TimedOut { seconds: self.profile.spec.timeout_seconds })
            }
            result = polling => result,
        }
    }

    /// Start best-effort remote task cleanup without delaying the call's
    /// result. Keep the transport alive through this bounded attempt even
    /// if the caller immediately closes or drops the session. `tasks/cancel`
    /// is cooperative: acknowledgement does not prove the work stopped.
    pub fn cancel_task(&self, handle: &McpTaskHandle) {
        if handle.matches_recipient(self.task_recipient_scope(), &self.task_origin) {
            self.queue_poll_cancel(handle);
        }
    }

    fn queue_poll_cancel(&self, handle: &McpTaskHandle) {
        if let Some(cleanup) = self.start_task_cancel(handle) {
            let mut cancels = self.poll_cancels.lock().unwrap();
            cancels.retain(|cancel| !cancel.is_finished());
            cancels.push(cleanup);
        }
    }

    fn start_task_cancel(&self, handle: &McpTaskHandle) -> Option<JoinHandle<()>> {
        let peer = self.client.as_ref()?.peer().clone();
        let runtime = tokio::runtime::Handle::try_current().ok()?;
        let handle = handle.clone();
        Some(runtime.spawn(async move {
            let _ =
                tokio::time::timeout(TASK_CANCEL_TIMEOUT, send_task_cancel(&peer, &handle)).await;
        }))
    }

    /// Best-effort remote cleanup of a paused task. A live session without
    /// task support has nothing to cancel and stays silent; a failed cancel
    /// request is returned so the caller can report it without changing this
    /// best-effort contract (no retry, no effect on the primary outcome).
    pub(crate) async fn cancel_paused_task(&self, handle: &McpTaskHandle) -> Result<(), McpError> {
        if self.supports_tasks() == Some(true)
            && let Some(client) = self.client.as_ref()
            && let Err(error) = send_task_cancel(client.peer(), handle).await
        {
            if crate::bounded_http::paused_cancel_reply_discarded(&error) {
                return Ok(());
            }
            let sensitive_values = self.sensitive_values_until(None).await?;
            let error = guarded_service_error(
                error,
                "tasks/cancel",
                &sensitive_values,
                self.profile.url.as_ref(),
            );
            return Err(sanitize_task_error(error, handle.task_id()));
        }
        Ok(())
    }

    fn cancel_transport(&self) {
        if let Some(client) = self.client.as_ref() {
            client.cancellation_token().cancel();
        }
    }

    pub async fn close(mut self) -> Result<(), McpError> {
        #[cfg(feature = "test-probe")]
        if close_probe::should_fail_session_close() {
            return Err(McpError::Transport(
                "injected MCP session close failure".into(),
            ));
        }
        if let Some(listener) = &mut self.tool_list_listener {
            listener.abort();
            // Dropping the SDK subscription unregisters it and requests cancellation.
            let _ = listener.await;
        }
        self.tool_list_listener = None;
        finish_poll_cancels(self.poll_cancels.get_mut().unwrap()).await;
        let sensitive_values = self.sensitive_values_for_close().await?;
        let result = self
            .client
            .take()
            .expect("active MCP client")
            .close_with_timeout(Duration::from_secs(5))
            .await
            .map_err(|error| {
                guarded_transport_error_with_chain(
                    &error,
                    &sensitive_values,
                    self.profile.url.as_ref(),
                )
            })?;
        if result.is_none() {
            return Err(McpError::TimedOut { seconds: 5 });
        }
        // The SDK service loop logs a failed transport close but still
        // reports a completed close. Only a confirmed owned close may settle
        // the launch; without a receipt (HTTP) the SDK result stands alone.
        if let Some(receipt) = &self.owned_close_receipt
            && !receipt.confirmed()
        {
            return Err(McpError::Transport(
                "owned MCP stdio transport close was not confirmed".into(),
            ));
        }
        Ok(())
    }
}

/// Local-only request extension: rmcp can queue or replay tools/call, so the
/// transport records the issuing generation at dispatch, not at API return.
#[derive(Clone, Default)]
pub(super) struct ToolCallGeneration(Arc<AtomicU64>);

impl ToolCallGeneration {
    #[cfg(feature = "mcp-oauth")]
    pub(super) fn record(&self, generation: u64) {
        self.0.store(generation, Ordering::Release);
    }

    fn load(&self) -> u64 {
        self.0.load(Ordering::Acquire)
    }
}

async fn send_private_request(
    peer: &Peer<RoleClient>,
    request: ClientRequest,
    pin: Option<&TaskSessionPin>,
    traceparent: Option<&str>,
) -> Result<ServerResult, ServiceError> {
    let handle = queue_private_request(peer, request, pin, traceparent).await?;
    await_private_response(peer, handle).await
}

fn queue_private_request<'a>(
    peer: &'a Peer<RoleClient>,
    mut request: ClientRequest,
    pin: Option<&TaskSessionPin>,
    traceparent: Option<&str>,
) -> impl Future<Output = Result<RequestHandle<RoleClient>, ServiceError>> + use<'a> {
    if let Some(traceparent) = traceparent {
        request.get_meta_mut().set_traceparent(traceparent);
    }
    if let Some(pin) = pin {
        request.extensions_mut().insert(pin.clone());
    }
    peer.send_cancellable_request(request, PeerRequestOptions::no_options())
}

async fn await_private_response(
    peer: &Peer<RoleClient>,
    handle: RequestHandle<RoleClient>,
) -> Result<ServerResult, ServiceError> {
    let mut guard = CancelAbandonedRequest(peer, Some(handle.id.clone()));
    let result = handle.await_response().await;
    guard.1 = None;
    result
}

// Preserve rmcp's cancel-on-drop behavior when using the lower-level request
// API to carry private extensions instead of the SDK's typed helpers.
struct CancelAbandonedRequest<'a>(&'a Peer<RoleClient>, Option<RequestId>);

impl Drop for CancelAbandonedRequest<'_> {
    fn drop(&mut self) {
        if let Some(id) = self.1.take() {
            let peer = self.0.clone();
            tokio::spawn(async move {
                let notification =
                    CancelledNotification::new(CancelledNotificationParam::new(Some(id), None));
                let _ = tokio::time::timeout(
                    TASK_CANCEL_TIMEOUT,
                    peer.send_notification(notification.into()),
                )
                .await;
            });
        }
    }
}

async fn send_task_cancel(
    peer: &Peer<RoleClient>,
    handle: &McpTaskHandle,
) -> Result<(), ServiceError> {
    // The receipt or error can reflect the private handle. The caller discards
    // the receipt and redacts errors before attaching them to local diagnostics.
    send_private_request(
        peer,
        CancelTaskRequest::new(CancelTaskParams::new(handle.task_id())).into(),
        handle.session_pin(),
        None,
    )
    .await
    .map(|_| ())
}

fn reject_task_handle_reflection(value: &impl Serialize, task_id: &str) -> Result<(), McpError> {
    fn contains(value: &Value, task_id: &str) -> bool {
        match value {
            Value::String(value) => value.contains(task_id),
            Value::Array(values) => values.iter().any(|value| contains(value, task_id)),
            Value::Object(values) => values
                .iter()
                .any(|(key, value)| key.contains(task_id) || contains(value, task_id)),
            _ => false,
        }
    }
    let value = serde_json::to_value(value)
        .map_err(|_| McpError::Transport("MCP task response is invalid".into()))?;
    if contains(&value, task_id) {
        return Err(McpError::Transport(
            "MCP task response exposed its private handle".into(),
        ));
    }
    Ok(())
}

fn sanitize_task_error(error: McpError, task_id: &str) -> McpError {
    if error.to_string().contains(task_id)
        || error
            .diagnostic_detail()
            .is_some_and(|diagnostic| diagnostic.contains(task_id))
    {
        McpError::Transport("MCP task continuation failed".into())
    } else {
        error
    }
}

/// Continuation state for a resumable MCP tool call.
#[derive(Default)]
pub struct McpCallInput<'a> {
    pub input_responses: Option<InputResponses>,
    pub request_state: Option<String>,
    pub task: Option<&'a McpTaskHandle>,
    pub task_input_requests: Option<&'a BTreeMap<String, Value>>,
    /// Continue polling on empty task input within the call timeout. Enable
    /// only when the caller does not need to surface URL-consent retries.
    pub poll_empty_task_input: bool,
    /// Current qcg run/step context; sent only when the server profile opts in.
    pub traceparent: Option<String>,
}

enum ToolCallResult {
    Complete(CallToolResult),
    InputRequired(McpInputRequired),
    TaskStarted {
        handle: McpTaskHandle,
        terminal: bool,
    },
}

fn tool_input_required(
    input_requests: BTreeMap<String, InputRequest>,
    request_state: Option<String>,
) -> Result<McpInputRequired, McpError> {
    let input_requests = input_requests
        .into_iter()
        .map(|(id, request)| {
            serde_json::to_value(request)
                .map(|request| (id, request))
                .map_err(|error| McpError::Transport(error.to_string()))
        })
        .collect::<Result<_, _>>()?;
    Ok(McpInputRequired {
        input_requests,
        request_state,
    })
}

/// Maps the configured profile lifecycle to the pinned rmcp handshake.
///
/// No implicit fallback exists: each profile negotiates exactly the lifecycle
/// it selects.
pub(crate) fn client_lifecycle_mode(lifecycle: McpLifecycle) -> ClientLifecycleMode {
    match lifecycle {
        McpLifecycle::Initialize => ClientLifecycleMode::Initialize,
        McpLifecycle::Discover => ClientLifecycleMode::Discover {
            preferred_versions: vec![ProtocolVersion::V_2026_07_28],
        },
    }
}

// Preserve unusually large configured timeouts without overflowing Instant.
pub(crate) fn deadline_after(
    start: tokio::time::Instant,
    seconds: u64,
) -> Option<tokio::time::Instant> {
    start.checked_add(Duration::from_secs(seconds))
}

pub(crate) async fn wait_for_deadline(deadline: Option<tokio::time::Instant>) {
    match deadline {
        Some(deadline) => tokio::time::sleep_until(deadline).await,
        // The configured timeout exceeds this platform's monotonic range.
        None => std::future::pending().await,
    }
}

async fn bounded_credential_values(
    guard: &CredentialGuard,
    cancellation: &CancellationToken,
    seconds: u64,
    deadline: Option<tokio::time::Instant>,
) -> Result<Vec<String>, McpError> {
    tokio::select! {
        biased;
        _ = cancellation.cancelled() => Err(McpError::Canceled),
        _ = wait_for_deadline(deadline) => Err(McpError::TimedOut { seconds }),
        result = guard.values() => result,
    }
}

impl Drop for McpSession {
    fn drop(&mut self) {
        if let Some(listener) = &self.tool_list_listener {
            listener.abort();
        }
        self.cancellation.cancel();
        let mut cancels = std::mem::take(self.poll_cancels.get_mut().unwrap());
        if !cancels.is_empty()
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            // The peer alone does not keep rmcp's RunningService alive.
            // Hold the client and its reservation through bounded cleanup.
            let client = self.client.take();
            let reservation = self.active_session.take();
            runtime.spawn(async move {
                finish_poll_cancels(&mut cancels).await;
                drop(client);
                drop(reservation);
            });
        } else {
            drop(self.client.take());
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct McpTool {
    pub name: String,
    pub title: Option<String>,
    pub description: Option<String>,
    pub input_schema: Value,
    pub output_schema: Option<Value>,
}

fn reject_tool_page_reflection(
    previous_tools: &[McpTool],
    page_tools: &[McpTool],
    previous_sensitive_values: &[String],
    sensitive_values: &[String],
) -> Result<(), McpError> {
    if previous_sensitive_values != sensitive_values {
        reject_credential_reflection(previous_tools, sensitive_values)?;
    }
    reject_credential_reflection(page_tools, sensitive_values)
}

fn append_tool_within_response_limit(
    tools: &mut Vec<McpTool>,
    encoded_size: &mut usize,
    tool: McpTool,
    max_response_bytes: usize,
    server_id: &str,
) -> Result<(), McpError> {
    let tool_size = serde_json::to_vec(&tool)
        .map_err(|error| McpError::Transport(error.to_string()))?
        .len();
    let next_size = encoded_size
        .checked_add(usize::from(!tools.is_empty()))
        .and_then(|size| size.checked_add(tool_size))
        .ok_or_else(|| tool_list_exceeded_error(server_id, max_response_bytes))?;
    ensure_tool_list_within_response_limit(next_size, max_response_bytes, server_id)?;
    *encoded_size = next_size;
    tools.push(tool);
    Ok(())
}

fn ensure_tool_list_within_response_limit(
    encoded_size: usize,
    max_response_bytes: usize,
    server_id: &str,
) -> Result<(), McpError> {
    if encoded_size > max_response_bytes {
        Err(tool_list_exceeded_error(server_id, max_response_bytes))
    } else {
        Ok(())
    }
}

fn tool_list_exceeded_error(server_id: &str, max_response_bytes: usize) -> McpError {
    McpError::Transport(format!(
        "MCP server `{server_id}` tool list exceeded {max_response_bytes} bytes"
    ))
}

impl From<Tool> for McpTool {
    fn from(tool: Tool) -> Self {
        Self {
            name: tool.name.into_owned(),
            title: tool.title,
            description: tool.description.map(|value| value.into_owned()),
            input_schema: Value::Object((*tool.input_schema).clone()),
            output_schema: tool
                .output_schema
                .map(|value| Value::Object((*value).clone())),
        }
    }
}

pub(crate) fn mcp_http_client(profile: &McpProfile) -> Result<BoundedHttpClient, McpError> {
    BoundedHttpClient::new(
        profile.spec.timeout_seconds,
        profile.spec.max_response_bytes,
        profile.spec.deny_private_ips,
    )
    .map_err(|error| McpError::Configuration(error.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mcp::spec::McpServerSpec;
    use serde_json::json;
    use std::sync::atomic::AtomicUsize;

    #[test]
    fn task_error_scrubs_private_handle_from_transport_diagnostics() {
        let error = McpError::TransportDiagnostic {
            message: "request failed".into(),
            diagnostic: "private-task-handle-canary echoed by transport".into(),
        };
        let safe = sanitize_task_error(error, "private-task-handle-canary");
        assert_eq!(
            safe.to_string(),
            "MCP transport failed: MCP task continuation failed"
        );
        assert!(safe.diagnostic_detail().is_none());
    }

    #[test]
    fn tool_page_reflection_rechecks_prior_pages_when_credentials_change() {
        let tool = |description: &str| McpTool {
            name: "tool".into(),
            title: None,
            description: Some(description.into()),
            input_schema: json!({"type": "object"}),
            output_schema: None,
        };
        let prior = vec![tool("rotated-secret")];
        let old_values = vec!["old-secret".to_string()];
        let new_values = vec!["rotated-secret".to_string()];
        assert!(reject_tool_page_reflection(&prior, &[], &old_values, &new_values).is_err());

        let current_page = vec![tool("current-secret")];
        let current_values = vec!["current-secret".to_string()];
        assert!(
            reject_tool_page_reflection(&[], &current_page, &current_values, &current_values)
                .is_err()
        );
    }

    #[test]
    fn incremental_tool_list_size_matches_json_and_rejects_before_append() {
        let make_tool = |name: &str, description: &str| McpTool {
            name: name.into(),
            title: None,
            description: Some(description.into()),
            input_schema: json!({"type": "object", "properties": {"value": {"type": "string"}}}),
            output_schema: None,
        };
        let first = make_tool("first", "x".repeat(31).as_str());
        let second = make_tool("second", "y".repeat(47).as_str());
        let exact_limit = serde_json::to_vec(&[first.clone(), second.clone()])
            .unwrap()
            .len();
        let mut tools = Vec::new();
        let mut encoded_size = 2;

        append_tool_within_response_limit(
            &mut tools,
            &mut encoded_size,
            first.clone(),
            exact_limit,
            "size-test",
        )
        .unwrap();
        assert_eq!(encoded_size, serde_json::to_vec(&tools).unwrap().len());
        append_tool_within_response_limit(
            &mut tools,
            &mut encoded_size,
            second.clone(),
            exact_limit,
            "size-test",
        )
        .unwrap();
        assert_eq!(encoded_size, exact_limit);
        assert_eq!(encoded_size, serde_json::to_vec(&tools).unwrap().len());

        let mut bounded_tools = vec![first];
        let mut bounded_size = serde_json::to_vec(&bounded_tools).unwrap().len();
        let error = append_tool_within_response_limit(
            &mut bounded_tools,
            &mut bounded_size,
            second,
            exact_limit - 1,
            "size-test",
        )
        .unwrap_err();
        assert!(
            matches!(error, McpError::Transport(message) if message.contains("tool list exceeded"))
        );
        assert_eq!(bounded_tools.len(), 1, "reject before retaining the tool");
        assert_eq!(
            bounded_size,
            serde_json::to_vec(&bounded_tools).unwrap().len()
        );
        assert!(ensure_tool_list_within_response_limit(2, 2, "size-test").is_ok());
        assert!(ensure_tool_list_within_response_limit(2, 1, "size-test").is_err());
    }

    fn list_tool_value(name: &str, description: &str) -> Value {
        json!({
            "name": name,
            "description": description,
            "inputSchema": {"type": "object"}
        })
    }

    async fn connect_http_test_session(
        id: &str,
        timeout_seconds: u64,
        first_list_delay: Option<Duration>,
        list_pages: Vec<Value>,
    ) -> (McpSession, tokio::task::JoinHandle<()>, Arc<AtomicUsize>) {
        use crate::{McpAccess, McpRuntime};
        use axum::{Json, Router, http::StatusCode, response::IntoResponse, routing::post};

        let list_calls = Arc::new(AtomicUsize::new(0));
        let observed_list_calls = list_calls.clone();
        let list_pages = Arc::new(list_pages);
        let app = Router::new().route(
            "/mcp",
            post(move |Json(request): Json<Value>| {
                let list_calls = list_calls.clone();
                let list_pages = list_pages.clone();
                async move {
                    let method = request["method"].as_str().unwrap();
                    if method == "notifications/cancelled" {
                        return StatusCode::ACCEPTED.into_response();
                    }
                    let result = match method {
                        "server/discover" => json!({
                            "resultType": "complete",
                            "supportedVersions": ["2026-07-28"],
                            "capabilities": {"tools": {}},
                            "ttlMs": 0,
                            "cacheScope": "private"
                        }),
                        "tools/list" => {
                            let page = list_calls.fetch_add(1, Ordering::Relaxed);
                            if page == 0
                                && let Some(delay) = first_list_delay
                            {
                                tokio::time::sleep(delay).await;
                            }
                            list_pages
                                .get(page)
                                .cloned()
                                .unwrap_or_else(|| json!({"tools": []}))
                        }
                        "tools/call" => json!({"content": []}),
                        method => panic!("unexpected request method: {method}"),
                    };
                    Json(json!({"jsonrpc": "2.0", "id": request["id"], "result": result}))
                        .into_response()
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/mcp", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let spec = serde_json::from_value(json!({
            "id": id,
            "transport": "streamable_http",
            "lifecycle": "discover",
            "url": url,
            "allowed_hosts": ["127.0.0.1"],
            "timeout_seconds": timeout_seconds,
        }))
        .unwrap();
        let runtime = McpRuntime::from_specs(vec![spec]).unwrap();
        let access = McpAccess {
            network_hosts: BTreeSet::from(["127.0.0.1".into()]),
            commands: vec![],
            workspace: std::env::current_dir().unwrap(),
            host_cgroup: None,
            effects: None,
        };
        let session = runtime
            .connect(id, &access, CancellationToken::new())
            .await
            .unwrap();
        (session, server, observed_list_calls)
    }

    #[tokio::test]
    async fn list_tools_rejects_duplicate_names_on_one_page() {
        let duplicate = list_tool_value("private-tool-canary", "first schema");
        let (session, server, list_calls) = connect_http_test_session(
            "list-duplicate-same-page",
            3,
            None,
            vec![json!({"tools": [duplicate.clone(), duplicate]})],
        )
        .await;

        let error = session.list_tools().await.unwrap_err();
        assert!(matches!(
            error,
            McpError::Transport(message)
                if message.contains("duplicate tools/list name")
                    && !message.contains("private-tool-canary")
        ));
        assert_eq!(list_calls.load(Ordering::Relaxed), 1);
        session.close().await.unwrap();
        server.abort();
    }

    #[tokio::test]
    async fn list_tools_rejects_duplicate_names_across_pages() {
        let first = list_tool_value("private-tool-canary", "first schema");
        let second = list_tool_value("private-tool-canary", "conflicting schema");
        let (session, server, list_calls) = connect_http_test_session(
            "list-duplicate-cross-page",
            3,
            None,
            vec![
                json!({"tools": [first], "nextCursor": "next-page"}),
                json!({"tools": [second]}),
            ],
        )
        .await;

        let error = session.list_tools().await.unwrap_err();
        assert!(matches!(
            error,
            McpError::Transport(message)
                if message.contains("duplicate tools/list name")
                    && !message.contains("private-tool-canary")
        ));
        assert_eq!(list_calls.load(Ordering::Relaxed), 2);
        session.close().await.unwrap();
        server.abort();
    }

    #[tokio::test]
    async fn list_tools_preserves_unique_tools_across_pages() {
        let first = list_tool_value("first", "first schema");
        let second = list_tool_value("second", "second schema");
        let (session, server, list_calls) = connect_http_test_session(
            "list-unique-pages",
            3,
            None,
            vec![
                json!({"tools": [first], "nextCursor": "next-page"}),
                json!({"tools": [second]}),
            ],
        )
        .await;

        let tools = session.list_tools().await.unwrap();
        assert_eq!(
            tools
                .iter()
                .map(|tool| tool.name.as_str())
                .collect::<Vec<_>>(),
            ["first", "second"]
        );
        assert_eq!(list_calls.load(Ordering::Relaxed), 2);
        session.close().await.unwrap();
        server.abort();
    }

    #[tokio::test]
    async fn list_tools_deadline_includes_the_post_page_credential_lookup() {
        let (mut session, server, list_calls) =
            connect_http_test_session("list-deadline", 3, None, vec![json!({"tools": []})]).await;
        let lookups = Arc::new(AtomicUsize::new(0));
        session.credential_guard = CredentialGuard::DelayForTest {
            delay: Duration::from_secs(2),
            lookups: lookups.clone(),
        };
        let result = session.list_tools().await;
        assert_eq!(lookups.load(Ordering::Relaxed), 2, "must receive the page");
        assert!(
            matches!(result, Err(McpError::TimedOut { seconds: 3 })),
            "{result:?}"
        );
        session.credential_guard = CredentialGuard::None;
        assert!(session.list_tools().await.unwrap().is_empty());
        assert_eq!(list_calls.load(Ordering::Relaxed), 2);
        session.close().await.unwrap();
        server.abort();
    }

    #[tokio::test]
    async fn timed_out_tools_list_can_retry_on_the_same_session() {
        let (session, server, list_calls) = connect_http_test_session(
            "list-timeout-retry",
            1,
            Some(Duration::from_secs(2)),
            vec![json!({"tools": []})],
        )
        .await;

        assert!(matches!(
            session.list_tools().await,
            Err(McpError::TimedOut { seconds: 1 })
        ));
        assert!(session.list_tools().await.unwrap().is_empty());
        assert_eq!(
            list_calls.load(Ordering::Relaxed),
            2,
            "the retry should reach the server on the same session"
        );

        session.close().await.unwrap();
        server.abort();
    }

    #[tokio::test]
    async fn call_tool_credential_snapshots_share_the_profile_deadline() {
        let (mut session, server, _) =
            connect_http_test_session("call-deadline", 2, None, vec![json!({"tools": []})]).await;
        let lookups = Arc::new(AtomicUsize::new(0));
        session.credential_guard = CredentialGuard::DelayForTest {
            // Each lookup fits on its own, but together they exceed the deadline.
            delay: Duration::from_millis(1_100),
            lookups: lookups.clone(),
        };

        let result = session.call_tool("test-tool", json!({})).await;
        assert_eq!(
            lookups.load(Ordering::Relaxed),
            2,
            "must reach the post-call lookup"
        );
        assert!(
            matches!(result, Err(McpError::TimedOut { seconds: 2 })),
            "{result:?}"
        );
        session.credential_guard = CredentialGuard::None;
        session.close().await.unwrap();
        server.abort();
    }

    #[tokio::test]
    async fn tool_list_legacy_notification_rejects_stale_call_before_transport() {
        use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader};

        let (client, server) = tokio::io::duplex(4096);
        let (send_change, change) = tokio::sync::oneshot::channel::<()>();
        let server = tokio::spawn(async move {
            let (reader, mut writer) = tokio::io::split(server);
            let mut lines = BufReader::new(reader).lines();
            let initialize: Value =
                serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
            assert_eq!(initialize["method"], "initialize");
            let reply = json!({"jsonrpc":"2.0", "id": initialize["id"], "result": {
                "protocolVersion": ProtocolVersion::V_2025_11_25.as_str(),
                "capabilities": {"tools": {"listChanged": true}},
                "serverInfo": {"name":"changing-catalog", "version":"1"}
            }});
            writer
                .write_all(format!("{reply}\n").as_bytes())
                .await
                .unwrap();
            let initialized: Value =
                serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
            assert_eq!(initialized["method"], "notifications/initialized");
            change.await.unwrap();
            writer
                .write_all(
                    b"{\"jsonrpc\":\"2.0\",\"method\":\"notifications/tools/list_changed\"}\n",
                )
                .await
                .unwrap();
            // No subscriptions/listen or stale tools/call is sent on this transport.
            assert!(lines.next_line().await.unwrap().is_none());
        });
        let mut session = McpSession::serve(
            stdio_task_profile(),
            client,
            CancellationToken::new(),
            CredentialGuard::None,
            TaskSessionOrigin::default(),
        )
        .await
        .unwrap();
        assert!(session.watch_tool_list().await.unwrap());
        let revision = session.tool_list_revision().unwrap();
        let mut changes = session
            .client
            .as_ref()
            .unwrap()
            .service()
            .tool_list_changes
            .get()
            .unwrap()
            .subscribe();
        let lookups = Arc::new(AtomicUsize::new(0));
        session.credential_guard = CredentialGuard::DelayForTest {
            delay: Duration::from_millis(100),
            lookups: lookups.clone(),
        };
        {
            let mut call = std::pin::pin!(session.call_agent_tool_in_attempt(
                "removed",
                json!({}),
                McpCallInput::default(),
                &session.cancellation,
                || false,
                revision,
            ));
            // Suspend after entering dispatch, before its credential lookup
            // finishes. Don't poll the call again until the notification is
            // observed, so this ordering doesn't depend on wall-clock timing.
            assert!(futures_util::poll!(&mut call).is_pending());
            assert_eq!(lookups.load(Ordering::Relaxed), 1);
            send_change.send(()).unwrap();
            tokio::time::timeout(Duration::from_secs(2), changes.changed())
                .await
                .unwrap()
                .unwrap();
            assert_ne!(session.tool_list_revision(), Some(revision));
            assert!(matches!(call.await, Err(McpError::ToolListChanged)));
        }
        session.close().await.unwrap();
        server.await.unwrap();
    }

    fn stdio_task_profile() -> McpProfile {
        stdio_task_profile_with_trace_context(false, McpLifecycle::Initialize)
    }

    fn stdio_task_profile_with_trace_context(
        propagate_trace_context: bool,
        lifecycle: McpLifecycle,
    ) -> McpProfile {
        let lifecycle = match lifecycle {
            McpLifecycle::Initialize => "initialize",
            McpLifecycle::Discover => "discover",
        };
        McpProfile {
            spec: Arc::new(
                serde_json::from_value(json!({
                    "id": "stdio-task",
                    "lifecycle": lifecycle,
                    "transport": "stdio",
                    "command": ["test-stdio"],
                    "timeout_seconds": 2,
                    "propagate_trace_context": propagate_trace_context,
                }))
                .unwrap(),
            ),
            url: None,
        }
    }

    fn completed_task_payload() -> TaskPayload {
        TaskPayload::Completed {
            result: json!({"content": [], "structuredContent": {"done": true}})
                .as_object()
                .unwrap()
                .clone(),
        }
    }

    enum StdioTaskBehavior {
        AskApproval,
        RepeatApproval,
        StaysWorking {
            acknowledge_cancel: bool,
        },
        GatedCancel {
            get_started: Arc<tokio::sync::Notify>,
            started: Arc<tokio::sync::Notify>,
            release: Arc<tokio::sync::Notify>,
            acknowledged: Arc<std::sync::atomic::AtomicBool>,
        },
    }

    async fn connect_task_stdio(
        profile: McpProfile,
        behavior: StdioTaskBehavior,
    ) -> (
        McpSession,
        tokio::task::JoinHandle<(Vec<String>, Vec<Value>)>,
    ) {
        use rmcp::model::{
            CreateTaskResult, DetailedTask, GetTaskResult, InputRequest, Task, TaskStatus,
        };
        use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader};

        let (client, server) = tokio::io::duplex(4096);
        let server = tokio::spawn(async move {
            let (reader, mut writer) = tokio::io::split(server);
            let mut lines = BufReader::new(reader).lines();
            let mut requests = Vec::new();
            let mut metadata = Vec::new();
            let task = Task::new(
                "stdio-private-task",
                TaskStatus::Working,
                "2025-11-25T10:30:00Z",
                "2025-11-25T10:30:00Z",
            )
            .with_poll_interval_ms(50);
            let input_requests: BTreeMap<String, InputRequest> = serde_json::from_value(json!({
                "approval": {
                    "method": "elicitation/create",
                    "params": {
                        "mode": "form",
                        "message": "Approve the task?",
                        "requestedSchema": {"type": "object", "properties": {"approved": {"type": "boolean"}}}
                    }
                }
            }))
            .unwrap();
            let mut updated = false;
            let mut post_update_gets = 0;
            while let Some(line) = lines.next_line().await.unwrap() {
                let request: Value = serde_json::from_str(&line).unwrap();
                let method = request["method"].as_str().unwrap();
                let result = match method {
                    "initialize" => json!({
                        "protocolVersion": request["params"]["protocolVersion"],
                        "capabilities": {"extensions": {(rmcp::model::TASKS_EXTENSION_ID): {}}},
                        "serverInfo": {"name": "test-stdio", "version": "1"}
                    }),
                    "server/discover" => json!({
                        "resultType": "complete",
                        "supportedVersions": ["2026-07-28"],
                        "capabilities": {"extensions": {(rmcp::model::TASKS_EXTENSION_ID): {}}},
                        "ttlMs": 0,
                        "cacheScope": "private"
                    }),
                    "notifications/initialized" | "notifications/cancelled" => continue,
                    "tools/call" => json!(CreateTaskResult::new(task.clone())),
                    "tasks/get" => {
                        assert_eq!(request["params"]["taskId"], task.task_id);
                        if let StdioTaskBehavior::GatedCancel { get_started, .. } = &behavior {
                            get_started.notify_one();
                        }
                        let payload = if matches!(
                            behavior,
                            StdioTaskBehavior::StaysWorking { .. }
                                | StdioTaskBehavior::GatedCancel { .. }
                        ) {
                            TaskPayload::Working
                        } else if !updated {
                            TaskPayload::InputRequired {
                                input_requests: input_requests.clone(),
                            }
                        } else if matches!(behavior, StdioTaskBehavior::RepeatApproval) {
                            let payload = match post_update_gets {
                                0 => TaskPayload::InputRequired {
                                    input_requests: BTreeMap::new(),
                                },
                                1 => TaskPayload::InputRequired {
                                    input_requests: input_requests.clone(),
                                },
                                _ => completed_task_payload(),
                            };
                            post_update_gets += 1;
                            payload
                        } else {
                            completed_task_payload()
                        };
                        let mut task = task.clone();
                        task.status = payload.status();
                        json!(GetTaskResult::new(DetailedTask::new(task, payload)))
                    }
                    "tasks/update" => {
                        assert_eq!(request["params"]["taskId"], task.task_id);
                        assert_eq!(
                            request["params"]["inputResponses"],
                            json!({"approval": {"action": "accept", "content": {"approved": true}}})
                        );
                        updated = true;
                        json!({})
                    }
                    "tasks/cancel" => {
                        assert_eq!(request["params"]["taskId"], task.task_id);
                        match &behavior {
                            StdioTaskBehavior::StaysWorking {
                                acknowledge_cancel: true,
                            } => json!({"resultType": "complete"}),
                            StdioTaskBehavior::StaysWorking {
                                acknowledge_cancel: false,
                            } => {
                                requests.push(method.to_owned());
                                // Close must finish after the cleanup timeout.
                                continue;
                            }
                            StdioTaskBehavior::GatedCancel {
                                started, release, ..
                            } => {
                                started.notify_one();
                                release.notified().await;
                                json!({"resultType": "complete"})
                            }
                            _ => panic!("unexpected request method: {method}"),
                        }
                    }
                    _ => panic!("unexpected request method: {method}"),
                };
                requests.push(method.to_owned());
                metadata.push(
                    request
                        .get("params")
                        .and_then(|params| params.get("_meta"))
                        .cloned()
                        .unwrap_or(Value::Null),
                );
                let reply = json!({"jsonrpc": "2.0", "id": request["id"], "result": result});
                let sent = writer.write_all(format!("{reply}\n").as_bytes()).await;
                if method == "tasks/cancel"
                    && let StdioTaskBehavior::GatedCancel { acknowledged, .. } = &behavior
                {
                    acknowledged.store(sent.is_ok(), Ordering::Release);
                }
                if sent.is_err() {
                    break;
                }
            }
            (requests, metadata)
        });
        let session = McpSession::serve(
            profile,
            client,
            CancellationToken::new(),
            CredentialGuard::None,
            TaskSessionOrigin::default(),
        )
        .await
        .unwrap();
        assert_eq!(session.supports_tasks(), Some(true));
        (session, server)
    }

    #[tokio::test]
    async fn attempt_checks_serialized_arguments_before_credentials_and_transport() {
        let mut profile = stdio_task_profile();
        let limit = 1024;
        Arc::make_mut(&mut profile.spec).max_response_bytes = limit;
        let (mut session, peer) = connect_task_stdio(
            profile,
            StdioTaskBehavior::StaysWorking {
                acknowledge_cancel: true,
            },
        )
        .await;
        let lookups = Arc::new(AtomicUsize::new(0));
        session.credential_guard = CredentialGuard::DelayForTest {
            delay: Duration::ZERO,
            lookups: lookups.clone(),
        };
        // Include UTF-8 and an escaped newline so bytes, not characters or
        // unencoded string lengths, determine whether the argument object fits.
        let prefix = "雪\n";
        let padding = "x".repeat(limit - json!({"value": prefix}).to_string().len());
        let fits = json!({"value": format!("{prefix}{padding}")});
        let oversized = json!({"value": format!("{prefix}{padding}x")});
        assert_eq!(fits.to_string().len(), limit);
        assert_eq!(oversized.to_string().len(), limit + 1);
        let attempt = CancellationToken::new();
        let error = session
            .call_tool_in_attempt("task", oversized, McpCallInput::default(), &attempt, || {
                false
            })
            .await
            .unwrap_err();
        assert!(
            matches!(error, McpError::Configuration(ref message)
            if message == &format!("MCP tool arguments exceed MCP profile limit of {limit} bytes")),
            "{error:?}"
        );
        assert_eq!(lookups.load(Ordering::Relaxed), 0);

        session.credential_guard = CredentialGuard::None;
        let outcome = session
            .call_tool_in_attempt("task", fits, McpCallInput::default(), &attempt, || false)
            .await
            .unwrap();
        assert!(matches!(outcome, McpCallOutcome::TaskStarted(_)));
        session.close().await.unwrap();
        let (methods, _) = peer.await.unwrap();
        assert_eq!(methods, ["initialize", "tools/call"]);
    }

    #[tokio::test]
    async fn attempt_drop_during_post_call_credentials_cancels_unreturned_task() {
        let (mut session, peer) = connect_task_stdio(
            stdio_task_profile(),
            StdioTaskBehavior::StaysWorking {
                acknowledge_cancel: true,
            },
        )
        .await;
        let lookups = Arc::new(AtomicUsize::new(0));
        session.credential_guard = CredentialGuard::DelayForTest {
            delay: Duration::from_millis(20),
            lookups: lookups.clone(),
        };
        let attempt = CancellationToken::new();
        let result = tokio::select! {
            biased;
            _ = attempt.cancelled() => Err(McpError::Canceled),
            result = async {
                let mut call = std::pin::pin!(session.call_tool_in_attempt(
                    "task", json!({}), McpCallInput::default(), &attempt, || false,
                ));
                std::future::poll_fn(|cx| {
                    let result = call.as_mut().poll(cx);
                    // Stop on the poll that first suspends on the second lookup:
                    // CreateTaskResult has arrived, but TaskStarted has not returned.
                    if result.is_pending() && lookups.load(Ordering::Relaxed) == 2 {
                        attempt.cancel();
                    }
                    result
                })
                .await
            } => result,
        };
        assert!(matches!(result, Err(McpError::Canceled)), "{result:?}");
        session.credential_guard = CredentialGuard::None;
        session.close().await.unwrap();
        let (methods, _) = peer.await.unwrap();
        assert_eq!(methods, ["initialize", "tools/call", "tasks/cancel"]);
    }

    #[tokio::test]
    async fn attempt_cancellation_at_handoff_cancels_new_task() {
        let (session, peer) = connect_task_stdio(
            stdio_task_profile(),
            StdioTaskBehavior::StaysWorking {
                acknowledge_cancel: true,
            },
        )
        .await;
        let attempt = CancellationToken::new();
        let outcome = session
            .call_tool_in_attempt("task", json!({}), McpCallInput::default(), &attempt, || {
                false
            })
            .await
            .unwrap();
        assert!(matches!(outcome, McpCallOutcome::TaskStarted(_)));

        // Stop after the call has returned the handle, before persistence.
        attempt.cancel();
        let result = session.check_attempt_handoff(&attempt, Some(&outcome));
        assert!(matches!(result, Err(McpError::Canceled)), "{result:?}");
        session.close().await.unwrap();
        let (methods, _) = peer.await.unwrap();
        assert_eq!(methods, ["initialize", "tools/call", "tasks/cancel"]);
    }

    #[tokio::test]
    async fn attempt_cancellation_while_resuming_cancels_only_terminal_tasks() {
        for terminal in [true, false] {
            let get_started = Arc::new(tokio::sync::Notify::new());
            let started = Arc::new(tokio::sync::Notify::new());
            let release = Arc::new(tokio::sync::Notify::new());
            let acknowledged = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let (session, peer) = connect_task_stdio(
                stdio_task_profile(),
                StdioTaskBehavior::GatedCancel {
                    get_started: get_started.clone(),
                    started: started.clone(),
                    release: release.clone(),
                    acknowledged: acknowledged.clone(),
                },
            )
            .await;
            let McpCallOutcome::TaskStarted(handle) = session
                .call_tool_with_input("task", json!({}), McpCallInput::default())
                .await
                .unwrap()
            else {
                panic!("expected a task handle");
            };
            let attempt = CancellationToken::new();
            let mut call = Box::pin(session.call_tool_in_attempt(
                "task",
                json!({}),
                McpCallInput {
                    task: Some(&handle),
                    ..Default::default()
                },
                &attempt,
                move || terminal,
            ));
            let result = tokio::time::timeout(Duration::from_secs(2), async {
                tokio::select! {
                    biased;
                    _ = async {
                        tokio::time::timeout(Duration::from_secs(1), get_started.notified())
                            .await
                            .expect("task polling must reach the remote peer");
                        attempt.cancel();
                    } => Err(McpError::Canceled),
                    result = &mut call => result,
                }
            })
            .await
            .expect("attempt cancellation must win promptly");
            assert!(matches!(result, Err(McpError::Canceled)), "{result:?}");
            // The scheduler's cancellation branch drops the attempt future.
            drop(call);

            if terminal {
                let close = tokio::spawn(session.close());
                let cancel_reached_peer =
                    tokio::time::timeout(Duration::from_secs(1), started.notified())
                        .await
                        .is_ok();
                tokio::task::yield_now().await;
                let close_waited_for_cancel = !close.is_finished();
                release.notify_one();
                let close_result = tokio::time::timeout(Duration::from_secs(2), close).await;
                assert!(
                    cancel_reached_peer,
                    "terminal attempt cancellation must send tasks/cancel"
                );
                assert!(
                    close_waited_for_cancel,
                    "close must drain terminal attempt cleanup"
                );
                assert!(
                    matches!(close_result, Ok(Ok(Ok(())))),
                    "close must succeed after cancellation settles: {close_result:?}"
                );
                assert!(
                    acknowledged.load(Ordering::Acquire),
                    "the remote cancellation must be acknowledged before close"
                );
            } else {
                let mut retry = Box::pin(session.call_tool_with_input(
                    "task",
                    json!({}),
                    McpCallInput {
                        task: Some(&handle),
                        ..Default::default()
                    },
                ));
                tokio::select! {
                    biased;
                    _ = tokio::time::timeout(Duration::from_secs(1), get_started.notified()) => {}
                    result = &mut retry => {
                        panic!("retrying the task should remain pending: {result:?}");
                    }
                }
                drop(retry);
                session.close().await.unwrap();
            }
            let (methods, _) = tokio::time::timeout(Duration::from_secs(2), peer)
                .await
                .expect("test peer must terminate")
                .expect("test peer must not panic");
            let get_count = methods
                .iter()
                .filter(|method| *method == "tasks/get")
                .count();
            assert!(
                get_count >= if terminal { 1 } else { 2 },
                "the task poll and retry must reach the remote peer: {methods:?}"
            );
            assert_eq!(
                methods
                    .iter()
                    .filter(|method| *method == "tasks/cancel")
                    .count(),
                usize::from(terminal),
                "retryable cancellation must retain the remote task"
            );
        }
    }

    #[tokio::test]
    async fn task_poll_profile_timeout_cancels_on_the_live_session() {
        let (session, peer) = connect_task_stdio(
            stdio_task_profile(),
            StdioTaskBehavior::StaysWorking {
                acknowledge_cancel: false,
            },
        )
        .await;
        let McpCallOutcome::TaskStarted(handle) = session
            .call_tool_with_input("task", json!({}), McpCallInput::default())
            .await
            .unwrap()
        else {
            panic!("expected a task handle");
        };
        let result = tokio::time::timeout(
            Duration::from_secs(4),
            session.call_tool_in_attempt(
                "task",
                json!({}),
                McpCallInput {
                    task: Some(&handle),
                    ..Default::default()
                },
                &CancellationToken::new(),
                || false,
            ),
        )
        .await
        .expect("the call must time out without waiting for cleanup");
        assert!(
            matches!(result, Err(McpError::TimedOut { seconds: 2 })),
            "{result:?}"
        );

        let close_started = tokio::time::Instant::now();
        tokio::time::timeout(
            TASK_CANCEL_TIMEOUT + Duration::from_secs(2),
            session.close(),
        )
        .await
        .expect("an unacknowledged tasks/cancel must not hold the session open indefinitely")
        .unwrap();
        assert!(
            close_started.elapsed() >= TASK_CANCEL_TIMEOUT,
            "close must drain bounded cleanup"
        );
        let (methods, _) = peer.await.unwrap();
        assert!(methods.iter().any(|method| method == "tasks/get"));
        assert_eq!(
            methods
                .iter()
                .filter(|method| *method == "tasks/cancel")
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn session_cancellation_keeps_task_cancel_alive_through_close() {
        let get_started = Arc::new(tokio::sync::Notify::new());
        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let acknowledged = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (session, peer) = connect_task_stdio(
            stdio_task_profile(),
            StdioTaskBehavior::GatedCancel {
                get_started: get_started.clone(),
                started: started.clone(),
                release: release.clone(),
                acknowledged: acknowledged.clone(),
            },
        )
        .await;
        let McpCallOutcome::TaskStarted(handle) = session
            .call_tool_with_input("task", json!({}), McpCallInput::default())
            .await
            .unwrap()
        else {
            panic!("expected a task handle");
        };

        let mut poll = Box::pin(session.call_tool_with_input(
            "task",
            json!({}),
            McpCallInput {
                task: Some(&handle),
                ..Default::default()
            },
        ));
        let result_before_cancel = tokio::select! {
            result = &mut poll => Some(result),
            received = tokio::time::timeout(Duration::from_secs(1), get_started.notified()) => {
                assert!(received.is_ok(), "task polling must reach the remote peer");
                None
            }
        };
        assert!(
            result_before_cancel.is_none(),
            "a working task poll must remain pending"
        );
        session.cancellation.cancel();
        let error = tokio::time::timeout(Duration::from_secs(1), &mut poll)
            .await
            .expect("session cancellation must stop polling promptly")
            .unwrap_err();
        assert!(matches!(error, McpError::Canceled), "{error:?}");
        drop(poll);

        let close = tokio::spawn(session.close());
        let cancel_reached_peer = tokio::time::timeout(Duration::from_secs(1), started.notified())
            .await
            .is_ok();
        let close_waited_for_cancel = !close.is_finished();
        release.notify_one();
        let close_result = tokio::time::timeout(Duration::from_secs(2), close).await;
        let close_succeeded = matches!(close_result, Ok(Ok(Ok(()))));
        let (methods, _) = tokio::time::timeout(Duration::from_secs(2), peer)
            .await
            .expect("test peer must terminate")
            .expect("test peer must not panic");

        assert!(cancel_reached_peer, "session stop must send tasks/cancel");
        assert!(
            close_waited_for_cancel,
            "close must retain the live transport until cleanup settles"
        );
        assert!(
            close_succeeded,
            "close must succeed after cancellation settles"
        );
        assert!(methods.iter().any(|method| method == "tasks/cancel"));
        assert!(
            acknowledged.load(Ordering::Acquire),
            "the remote cancellation must be acknowledged before close"
        );
    }

    #[tokio::test]
    async fn traceparent_is_opt_in_for_tool_calls_and_task_continuations() {
        const TRACEPARENT: &str = "00-0af7651916cd43dd8448eb211c80319c-00f067aa0ba902b7-01";

        for (lifecycle, first_method) in [
            (McpLifecycle::Initialize, "initialize"),
            (McpLifecycle::Discover, "server/discover"),
        ] {
            for enabled in [false, true] {
                let profile = stdio_task_profile_with_trace_context(enabled, lifecycle);
                let (session, peer) =
                    connect_task_stdio(profile, StdioTaskBehavior::AskApproval).await;
                let tool_args = json!({
                    "prompt": "not-trace-metadata",
                    "authorization": "test-credential-value",
                });
                let McpCallOutcome::TaskStarted(handle) = session
                    .call_tool_with_input(
                        "task",
                        tool_args,
                        McpCallInput {
                            traceparent: Some(TRACEPARENT.to_owned()),
                            ..Default::default()
                        },
                    )
                    .await
                    .unwrap()
                else {
                    panic!("expected a task handle");
                };
                let McpCallOutcome::InputRequired(required) = session
                    .call_tool_with_input(
                        "task",
                        json!({}),
                        McpCallInput {
                            task: Some(&handle),
                            traceparent: Some(TRACEPARENT.to_owned()),
                            ..Default::default()
                        },
                    )
                    .await
                    .unwrap()
                else {
                    panic!("expected task input");
                };
                let responses = BTreeMap::from([(
                    "approval".into(),
                    json!({"action": "accept", "content": {"approved": true}}),
                )]);
                assert!(matches!(
                    session
                        .call_tool_with_input(
                            "task",
                            json!({}),
                            McpCallInput {
                                input_responses: Some(responses),
                                task: Some(&handle),
                                task_input_requests: Some(&required.input_requests),
                                traceparent: Some(TRACEPARENT.to_owned()),
                                ..Default::default()
                            },
                        )
                        .await
                        .unwrap(),
                    McpCallOutcome::Complete(_)
                ));
                session.close().await.unwrap();

                let (methods, metadata) = peer.await.unwrap();
                assert_eq!(methods[0], first_method);
                assert_eq!(
                    &methods[1..],
                    [
                        "tools/call",
                        "tasks/get",
                        "tasks/get",
                        "tasks/update",
                        "tasks/get"
                    ]
                );
                assert!(
                    metadata[0].get("traceparent").is_none(),
                    "lifecycle request has no run context"
                );
                for meta in metadata.iter().skip(1) {
                    if enabled {
                        assert_eq!(meta["traceparent"], TRACEPARENT);
                        assert!(meta.get("tracestate").is_none());
                        assert!(meta.get("baggage").is_none());
                        assert!(meta.get("arguments").is_none());
                        assert!(meta.get("inputResponses").is_none());
                        assert!(!meta.to_string().contains("not-trace-metadata"));
                        assert!(!meta.to_string().contains("test-credential-value"));
                    } else {
                        assert!(meta.get("traceparent").is_none());
                        assert!(meta.get("tracestate").is_none());
                        assert!(meta.get("baggage").is_none());
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn unscoped_task_resumes_only_on_the_issuing_live_session() {
        let profile = stdio_task_profile();
        let (issuer, issuer_peer) =
            connect_task_stdio(profile.clone(), StdioTaskBehavior::AskApproval).await;
        let (other, other_peer) = connect_task_stdio(profile, StdioTaskBehavior::AskApproval).await;
        let McpCallOutcome::TaskStarted(handle) = issuer
            .call_tool_with_input("task", json!({}), McpCallInput::default())
            .await
            .unwrap()
        else {
            panic!("expected a task handle");
        };
        let serialized = serde_json::to_value(&handle).unwrap();
        assert_eq!(
            serialized,
            json!({"task_id": "stdio-private-task", "poll_interval_ms": 50})
        );
        let unbound = serde_json::from_value(serialized).unwrap();
        let McpCallOutcome::InputRequired(required) = issuer
            .call_tool_with_input(
                "task",
                json!({}),
                McpCallInput {
                    task: Some(&handle),
                    ..Default::default()
                },
            )
            .await
            .unwrap()
        else {
            panic!("expected task input on the issuing session");
        };
        let responses = BTreeMap::from([(
            "approval".into(),
            json!({"action": "accept", "content": {"approved": true}}),
        )]);
        for (session, handle) in [(&other, &handle), (&other, &unbound), (&issuer, &unbound)] {
            assert!(matches!(
                session
                    .call_tool_with_input(
                        "task",
                        json!({}),
                        McpCallInput {
                            input_responses: Some(responses.clone()),
                            task: Some(handle),
                            task_input_requests: Some(&required.input_requests),
                            ..Default::default()
                        },
                    )
                    .await,
                Err(McpError::TaskUnrecoverable)
            ));
        }
        let McpCallOutcome::Complete(result) = issuer
            .call_tool_with_input(
                "task",
                json!({}),
                McpCallInput {
                    input_responses: Some(responses),
                    task: Some(&handle.clone()),
                    task_input_requests: Some(&required.input_requests),
                    ..Default::default()
                },
            )
            .await
            .unwrap()
        else {
            panic!("task must complete on the issuing session");
        };
        assert_eq!(result["structuredContent"]["done"], true);

        issuer.close().await.unwrap();
        other.close().await.unwrap();
        let (issuer_methods, _) = issuer_peer.await.unwrap();
        assert_eq!(
            issuer_methods,
            [
                "initialize",
                "tools/call",
                "tasks/get",
                "tasks/get",
                "tasks/update",
                "tasks/get",
            ]
        );
        let (other_methods, _) = other_peer.await.unwrap();
        assert_eq!(other_methods, ["initialize"]);
    }

    #[tokio::test]
    async fn empty_status_makes_an_answered_form_actionable_again() {
        let (session, peer) =
            connect_task_stdio(stdio_task_profile(), StdioTaskBehavior::RepeatApproval).await;
        let McpCallOutcome::TaskStarted(handle) = session
            .call_tool_with_input("task", json!({}), McpCallInput::default())
            .await
            .unwrap()
        else {
            panic!("expected a task handle");
        };
        let McpCallOutcome::InputRequired(first) = session
            .call_tool_with_input(
                "task",
                json!({}),
                McpCallInput {
                    task: Some(&handle),
                    ..Default::default()
                },
            )
            .await
            .unwrap()
        else {
            panic!("expected the task's initial input request");
        };
        let responses = BTreeMap::from([(
            "approval".into(),
            json!({"action": "accept", "content": {"approved": true}}),
        )]);
        let McpCallOutcome::InputRequired(repeated) = session
            .call_tool_with_input(
                "task",
                json!({}),
                McpCallInput {
                    input_responses: Some(responses),
                    task: Some(&handle),
                    task_input_requests: Some(&first.input_requests),
                    poll_empty_task_input: true,
                    ..Default::default()
                },
            )
            .await
            .unwrap()
        else {
            panic!("the same form after an empty status must be surfaced as new input");
        };
        assert_eq!(repeated.input_requests, first.input_requests);

        session.close().await.unwrap();
        let (methods, _) = peer.await.unwrap();
        assert_eq!(
            methods,
            [
                "initialize",
                "tools/call",
                "tasks/get",
                "tasks/get",
                "tasks/update",
                "tasks/get",
                "tasks/get",
            ]
        );
    }

    #[test]
    fn profile_response_limit_is_enforced_before_returning_tool_data() {
        let spec: McpServerSpec = serde_json::from_value(json!({
            "id": "bounded",
            "transport": "streamable_http",
            "url": "http://127.0.0.1:1/mcp",
            "allow_plaintext_private_http": true,
            "max_response_bytes": 8,
        }))
        .unwrap();
        let session = McpSession {
            profile: McpProfile {
                spec: Arc::new(spec),
                url: None,
            },
            client: None,
            cancellation: CancellationToken::new(),
            credential_guard: CredentialGuard::None,
            active_session: None,
            poll_cancels: Mutex::default(),
            tool_list_listener: None,
            owned_close_receipt: None,
            task_origin: TaskSessionOrigin::default(),
            #[cfg(feature = "test-probe")]
            force_session_bound_task_handles_for_test: false,
        };
        session
            .check_tool_response(&json!("123456"), "tool result", &[])
            .expect("exactly eight encoded bytes fit the configured limit");
        let unicode = json!("雪雪");
        assert_eq!(serde_json::to_vec(&unicode).unwrap().len(), 8);
        session
            .check_tool_response(&unicode, "tool result", &[])
            .expect("UTF-8 response bytes are counted against the configured limit");
        let reflected = session
            .check_tool_response(&json!("secret"), "tool result", &["secret".into()])
            .expect_err("a response must not reflect credential material");
        assert!(
            reflected
                .to_string()
                .contains("reflected credential material")
        );
        assert!(!reflected.to_string().contains("secret"));
        let oversized = session
            .check_tool_response(&json!("123456789"), "tool result", &["123456789".into()])
            .expect_err("the response size check must precede reflection scanning");
        assert!(oversized.to_string().contains("exceeded 8 bytes"));
        assert!(!oversized.to_string().contains("123456789"));
    }
}
