use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::Arc;

use futures_util::stream::BoxStream;
use http::{HeaderName, HeaderValue};
use rmcp::model::{ClientJsonRpcMessage, ClientRequest, GetExtensions};
use rmcp::transport::auth::AuthClient;
use rmcp::transport::streamable_http_client::{
    SseError, StreamableHttpClient, StreamableHttpError, StreamableHttpPostResponse,
};
use sse_stream::Sse;

use super::error::{TaskSessionOrigin, TaskSessionPin};
use super::session::ToolCallGeneration;
use crate::bounded_http::{BoundedHttpClient, stale_task_session};

/// The auth client is shared by profile; the task proof belongs to one transport.
#[derive(Clone)]
pub(super) struct OAuthTransportClient {
    pub(super) auth: AuthClient<BoundedHttpClient>,
    pub(super) origin: TaskSessionOrigin,
}

impl StreamableHttpClient for OAuthTransportClient {
    type Error = reqwest::Error;

    async fn post_message(
        &self,
        uri: Arc<str>,
        message: ClientJsonRpcMessage,
        session_id: Option<Arc<str>>,
        auth_header: Option<String>,
        custom_headers: HashMap<HeaderName, HeaderValue>,
    ) -> Result<StreamableHttpPostResponse, StreamableHttpError<Self::Error>> {
        self.post_message_with_max_sse_event_size(
            uri,
            message,
            session_id,
            auth_header,
            custom_headers,
            usize::MAX,
        )
        .await
    }

    async fn post_message_with_max_sse_event_size(
        &self,
        uri: Arc<str>,
        message: ClientJsonRpcMessage,
        session_id: Option<Arc<str>>,
        auth_header: Option<String>,
        custom_headers: HashMap<HeaderName, HeaderValue>,
        max_sse_event_size: usize,
    ) -> Result<StreamableHttpPostResponse, StreamableHttpError<Self::Error>> {
        let had_session = session_id.is_some();
        let mut task_method = false;
        if let ClientJsonRpcMessage::Request(request) = &message {
            let request = &request.request;
            task_method = request.method().starts_with("tasks/");
            if task_method
                && !request
                    .extensions()
                    .get::<TaskSessionPin>()
                    .is_some_and(|pin| pin.matches(&self.origin))
            {
                // A request queued during recovery may only now reach the transport.
                return Err(stale_task_session());
            }
            if matches!(request, ClientRequest::InitializeRequest(_)) {
                // Invalidate even a task issued by an old POST finishing while rmcp drained it.
                self.origin.advance();
            }
            if let Some(generation) = request.extensions().get::<ToolCallGeneration>() {
                generation.record(self.origin.generation());
            }
        }
        let result = self
            .auth
            .post_message_with_max_sse_event_size(
                uri,
                message,
                session_id,
                auth_header,
                custom_headers,
                max_sse_event_size,
            )
            .await;
        if had_session && matches!(result, Err(StreamableHttpError::SessionExpired)) {
            self.origin.advance();
            if task_method {
                // Only ordinary requests may trigger rmcp's reinitialization and replay.
                return Err(StreamableHttpError::UnexpectedServerResponse(
                    Cow::Borrowed("MCP task session expired (HTTP 404); request not retried"),
                ));
            }
        }
        result
    }

    async fn get_stream(
        &self,
        uri: Arc<str>,
        session_id: Option<Arc<str>>,
        last_event_id: Option<String>,
        auth_header: Option<String>,
        custom_headers: HashMap<HeaderName, HeaderValue>,
    ) -> Result<BoxStream<'static, Result<Sse, SseError>>, StreamableHttpError<Self::Error>> {
        self.get_stream_with_max_sse_event_size(
            uri,
            session_id,
            last_event_id,
            auth_header,
            custom_headers,
            usize::MAX,
        )
        .await
    }

    async fn get_stream_with_max_sse_event_size(
        &self,
        uri: Arc<str>,
        session_id: Option<Arc<str>>,
        last_event_id: Option<String>,
        auth_header: Option<String>,
        custom_headers: HashMap<HeaderName, HeaderValue>,
        max_sse_event_size: usize,
    ) -> Result<BoxStream<'static, Result<Sse, SseError>>, StreamableHttpError<Self::Error>> {
        // GET stream failures do not trigger rmcp session reinitialization.
        self.auth
            .get_stream_with_max_sse_event_size(
                uri,
                session_id,
                last_event_id,
                auth_header,
                custom_headers,
                max_sse_event_size,
            )
            .await
    }

    async fn delete_session(
        &self,
        uri: Arc<str>,
        session_id: Arc<str>,
        auth_header: Option<String>,
        custom_headers: HashMap<HeaderName, HeaderValue>,
    ) -> Result<(), StreamableHttpError<Self::Error>> {
        self.auth
            .delete_session(uri, session_id, auth_header, custom_headers)
            .await
    }
}
