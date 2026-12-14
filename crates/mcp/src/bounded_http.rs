use bytes::Bytes;
use futures_util::{Stream, StreamExt, stream::BoxStream};
use http::{HeaderName, HeaderValue, header};
use reqwest::StatusCode;
use rmcp::model::{ClientJsonRpcMessage, ClientRequest, GetExtensions, ServerJsonRpcMessage};
use rmcp::transport::streamable_http_client::{
    AuthRequiredError, InsufficientScopeError, SseError, StreamableHttpClient, StreamableHttpError,
    StreamableHttpPostResponse,
};
use sse_stream::{Sse, SseStream};
use std::borrow::Cow;
use std::collections::HashMap;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Poll, ready};
use std::time::Duration;

use crate::http_egress::{check_ip_literal, client_builder, egress_client_builder};
use crate::mcp::{
    error::TaskSessionPin,
    validate::{error_chain, validate_elicitation_wire},
};

const JSON_MIME_TYPE: &str = "application/json";
const EVENT_STREAM_MIME_TYPE: &str = "text/event-stream";
const HEADER_SESSION_ID: &str = "mcp-session-id";

pub(crate) fn stale_task_session() -> StreamableHttpError<reqwest::Error> {
    StreamableHttpError::UnexpectedServerResponse(Cow::Borrowed(
        "MCP task session binding is no longer current",
    ))
}

/// A paused-cancel send completed: the reply is discarded by design, so this
/// marker reads as delivered, never as a failure.
const PAUSED_CANCEL_REPLY_NOT_INSPECTED: &str = "paused task cancellation reply not inspected";
/// A paused-cancel send failed at transport; whether the peer received it is unknown.
const PAUSED_CANCEL_SEND_FAILED: &str = "paused task cancellation transport failed";

/// Whether a `tasks/cancel` outcome on a paused-cancel connection means the
/// request was delivered. Both markers stay `UnexpectedServerResponse` so SDK
/// handling (in particular, no retry and no reply inspection) is identical;
/// only the marker tells a delivered send from a failed one.
pub(crate) fn paused_cancel_reply_discarded(error: &rmcp::service::ServiceError) -> bool {
    let rmcp::service::ServiceError::TransportSend(transport) = error else {
        return false;
    };
    transport
        .error
        .downcast_ref::<StreamableHttpError<reqwest::Error>>()
        .is_some_and(|error| {
            matches!(
                error,
                StreamableHttpError::UnexpectedServerResponse(marker)
                    if marker.as_ref() == PAUSED_CANCEL_REPLY_NOT_INSPECTED
            )
        })
}

#[derive(Clone, Debug)]
pub(crate) struct BoundedHttpClient {
    inner: reqwest::Client,
    max_response_bytes: usize,
    timeout_seconds: u64,
    deny_private_ips: bool,
    paused_cancel: bool,
}

impl BoundedHttpClient {
    pub(crate) fn new(
        timeout_seconds: u64,
        max_response_bytes: usize,
        deny_private_ips: bool,
    ) -> Result<Self, reqwest::Error> {
        Self::build(timeout_seconds, max_response_bytes, deny_private_ips, false)
    }

    pub(crate) fn for_paused_cancel(
        timeout_seconds: u64,
        max_response_bytes: usize,
        deny_private_ips: bool,
    ) -> Result<Self, reqwest::Error> {
        Self::build(timeout_seconds, max_response_bytes, deny_private_ips, true)
    }

    fn build(
        timeout_seconds: u64,
        max_response_bytes: usize,
        deny_private_ips: bool,
        paused_cancel: bool,
    ) -> Result<Self, reqwest::Error> {
        let mut builder = client_builder(timeout_seconds, deny_private_ips)
            .redirect(reqwest::redirect::Policy::none());
        if paused_cancel {
            builder = builder.retry(reqwest::retry::never());
        }
        Ok(Self {
            inner: builder.build()?,
            max_response_bytes,
            timeout_seconds,
            deny_private_ips,
            paused_cancel,
        })
    }

    fn check_uri(&self, uri: &str) -> std::io::Result<()> {
        if self.deny_private_ips {
            let url = url::Url::parse(uri).map_err(std::io::Error::other)?;
            check_ip_literal(&url)?;
        }
        Ok(())
    }
}

impl StreamableHttpClient for BoundedHttpClient {
    type Error = reqwest::Error;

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
            self.max_response_bytes,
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
        if self.paused_cancel {
            // No common stream is needed for the cleanup-only connection.
            return Err(StreamableHttpError::ServerDoesNotSupportSse);
        }
        self.check_uri(&uri)?;
        <reqwest::Client as StreamableHttpClient>::get_stream_with_max_sse_event_size(
            &self.inner,
            uri,
            session_id,
            last_event_id,
            auth_header,
            custom_headers,
            max_sse_event_size.min(self.max_response_bytes),
        )
        .await
        .map(|stream| stream.map(check_sse_elicitation).boxed())
    }

    async fn delete_session(
        &self,
        uri: Arc<str>,
        session_id: Arc<str>,
        auth_header: Option<String>,
        custom_headers: HashMap<HeaderName, HeaderValue>,
    ) -> Result<(), StreamableHttpError<Self::Error>> {
        self.check_uri(&uri)?;
        <reqwest::Client as StreamableHttpClient>::delete_session(
            &self.inner,
            uri,
            session_id,
            auth_header,
            custom_headers,
        )
        .await
    }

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
            self.max_response_bytes,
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
        self.check_uri(&uri)?;
        let listen = matches!(&message, ClientJsonRpcMessage::Request(request)
            if matches!(request.request, ClientRequest::SubscriptionsListenRequest(_)));
        // The profile deadline bounds opening the stream, not its lifetime.
        // Keep the same egress and redirect rules as ordinary MCP requests.
        let listen_client = if listen {
            Some(
                egress_client_builder(self.deny_private_ips)
                    .redirect(reqwest::redirect::Policy::none())
                    .build()
                    .map_err(StreamableHttpError::Client)?,
            )
        } else {
            None
        };
        let mut request = listen_client
            .as_ref()
            .unwrap_or(&self.inner)
            .post(uri.as_ref())
            .header(
                header::ACCEPT,
                [EVENT_STREAM_MIME_TYPE, JSON_MIME_TYPE].join(", "),
            )
            .json(&message);
        if let Some(auth_header) = auth_header {
            request = request.bearer_auth(auth_header);
        }
        request = apply_custom_headers(request, custom_headers)?;
        let had_session = session_id.is_some();
        if let Some(session_id) = session_id {
            request = request.header(HEADER_SESSION_ID, session_id.as_ref());
        }
        if self.paused_cancel
            && matches!(&message, ClientJsonRpcMessage::Request(request)
                if matches!(request.request, rmcp::model::ClientRequest::CancelTaskRequest(_)))
        {
            // Send once and discard the entire reply (also on HTTP error).
            // It may echo the private handle in a body or header that the
            // SDK would otherwise include in diagnostics. An ACK is not
            // evidence of termination, and this result must not be retried:
            // both outcomes stay `UnexpectedServerResponse`, and an error
            // does not prove whether the peer received the request.
            if let Err(error) = request.send().await {
                let cause = error_chain(&error);
                let cause = policy::sanitize_diagnostic_value(&cause);
                return Err(StreamableHttpError::UnexpectedServerResponse(Cow::Owned(
                    format!("{PAUSED_CANCEL_SEND_FAILED}: {cause}"),
                )));
            }
            return Err(StreamableHttpError::UnexpectedServerResponse(
                Cow::Borrowed(PAUSED_CANCEL_REPLY_NOT_INSPECTED),
            ));
        }
        // OAuth token acquisition or refresh can await after the wrapper's check.
        if let ClientJsonRpcMessage::Request(request) = &message
            && request
                .request
                .extensions()
                .get::<TaskSessionPin>()
                .is_some_and(|pin| !pin.is_current())
        {
            return Err(stale_task_session());
        }
        let response = self.post_response(request, message, had_session, max_sse_event_size);
        if listen {
            tokio::time::timeout(Duration::from_secs(self.timeout_seconds), response)
                .await
                .map_err(|_| {
                    std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        "MCP listen stream setup timed out",
                    )
                })?
        } else {
            response.await
        }
    }
}

impl BoundedHttpClient {
    async fn post_response(
        &self,
        request: reqwest::RequestBuilder,
        message: ClientJsonRpcMessage,
        had_session: bool,
        max_sse_event_size: usize,
    ) -> Result<StreamableHttpPostResponse, StreamableHttpError<reqwest::Error>> {
        let response = request.send().await.map_err(StreamableHttpError::Client)?;
        let status = response.status();
        if status == StatusCode::NOT_FOUND && had_session {
            return Err(StreamableHttpError::SessionExpired);
        }
        if let Some(error) = authorization_error(&response)? {
            return Err(error);
        }
        if matches!(status, StatusCode::ACCEPTED | StatusCode::NO_CONTENT) {
            return Ok(StreamableHttpPostResponse::Accepted);
        }
        let content_type = response
            .headers()
            .get(header::CONTENT_TYPE)
            .map(|value| String::from_utf8_lossy(value.as_bytes()).into_owned());
        let content_length = response.content_length();
        let session_id = response
            .headers()
            .get(HEADER_SESSION_ID)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        if content_length.is_some_and(|length| length > self.max_response_bytes as u64) {
            return Err(response_too_large(self.max_response_bytes));
        }
        if status.is_success()
            && content_length == Some(0)
            && matches!(
                message,
                ClientJsonRpcMessage::Notification(_)
                    | ClientJsonRpcMessage::Response(_)
                    | ClientJsonRpcMessage::Error(_)
            )
        {
            return Ok(StreamableHttpPostResponse::Accepted);
        }
        if !status.is_success() {
            if content_type_matches(content_type.as_deref(), JSON_MIME_TYPE) {
                let body = match read_bounded_body(response, self.max_response_bytes).await {
                    Ok(body) => body,
                    Err(BodyReadError::TooLarge) => {
                        return Err(response_too_large(self.max_response_bytes));
                    }
                    Err(BodyReadError::Client(error)) => {
                        return Err(StreamableHttpError::Client(error));
                    }
                };
                if let Ok(message @ ServerJsonRpcMessage::Error(_)) =
                    serde_json::from_slice::<ServerJsonRpcMessage>(&body)
                {
                    return Ok(StreamableHttpPostResponse::Json(message, session_id));
                }
            }
            return Err(StreamableHttpError::UnexpectedServerResponse(Cow::Owned(
                format!("HTTP {status}"),
            )));
        }
        if content_type_matches(content_type.as_deref(), EVENT_STREAM_MIME_TYPE) {
            return Ok(StreamableHttpPostResponse::Sse(
                bounded_sse_stream(
                    response.bytes_stream(),
                    max_sse_event_size.min(self.max_response_bytes),
                ),
                session_id,
            ));
        }
        if content_type_matches(content_type.as_deref(), JSON_MIME_TYPE) {
            let body = match read_bounded_body(response, self.max_response_bytes).await {
                Ok(body) => body,
                Err(BodyReadError::TooLarge) => {
                    return Err(response_too_large(self.max_response_bytes));
                }
                Err(BodyReadError::Client(error)) => {
                    return Err(StreamableHttpError::Client(error));
                }
            };
            return decode_json_response(&body, session_id);
        }
        Err(StreamableHttpError::UnexpectedContentType(content_type))
    }
}

fn decode_json_response(
    body: &[u8],
    session_id: Option<String>,
) -> Result<StreamableHttpPostResponse, StreamableHttpError<reqwest::Error>> {
    validate_elicitation_wire(body).map_err(|message| {
        StreamableHttpError::UnexpectedServerResponse(Cow::Owned(format!(
            "HTTP response contained invalid JSON-RPC: {message}"
        )))
    })?;
    let message = serde_json::from_slice::<ServerJsonRpcMessage>(body).map_err(|error| {
        StreamableHttpError::UnexpectedServerResponse(Cow::Owned(format!(
            "HTTP response contained invalid JSON-RPC: {error}"
        )))
    })?;
    Ok(StreamableHttpPostResponse::Json(message, session_id))
}

fn apply_custom_headers(
    mut request: reqwest::RequestBuilder,
    headers: HashMap<HeaderName, HeaderValue>,
) -> Result<reqwest::RequestBuilder, StreamableHttpError<reqwest::Error>> {
    for (name, value) in headers {
        if crate::mcp::validate::reserved_transport_header(name.as_str()) {
            return Err(StreamableHttpError::ReservedHeaderConflict(
                name.to_string(),
            ));
        }
        request = request.header(name, value);
    }
    Ok(request)
}

fn authorization_error(
    response: &reqwest::Response,
) -> Result<Option<StreamableHttpError<reqwest::Error>>, StreamableHttpError<reqwest::Error>> {
    let Some(challenge) = response.headers().get(header::WWW_AUTHENTICATE) else {
        return Ok(None);
    };
    let challenge = challenge
        .to_str()
        .map_err(|_| {
            StreamableHttpError::UnexpectedServerResponse(
                "invalid www-authenticate header value".into(),
            )
        })?
        .to_owned();
    match response.status() {
        StatusCode::UNAUTHORIZED => Ok(Some(StreamableHttpError::AuthRequired(
            AuthRequiredError::new(challenge),
        ))),
        StatusCode::FORBIDDEN => Ok(Some(StreamableHttpError::InsufficientScope(
            InsufficientScopeError::new(challenge.clone(), extract_scope(&challenge)),
        ))),
        _ => Ok(None),
    }
}

fn extract_scope(challenge: &str) -> Option<String> {
    challenge.split(',').find_map(|part| {
        let value = part.trim().strip_prefix("scope=")?.trim();
        Some(value.trim_matches('"').to_owned())
    })
}

fn content_type_matches(content_type: Option<&str>, expected: &str) -> bool {
    content_type
        .and_then(|value| value.split(';').next())
        .is_some_and(|media_type| media_type.trim().eq_ignore_ascii_case(expected))
}

async fn read_bounded_body(
    response: reqwest::Response,
    limit: usize,
) -> Result<Vec<u8>, BodyReadError> {
    let mut body = Vec::new();
    let mut stream = response.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(BodyReadError::Client)?;
        if chunk.len() > limit.saturating_sub(body.len()) {
            return Err(BodyReadError::TooLarge);
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

enum BodyReadError {
    Client(reqwest::Error),
    TooLarge,
}

fn response_too_large(limit: usize) -> StreamableHttpError<reqwest::Error> {
    StreamableHttpError::UnexpectedServerResponse(Cow::Owned(format!(
        "HTTP response exceeded {limit} bytes"
    )))
}

#[derive(Debug, thiserror::Error)]
enum BoundedSseStreamError {
    #[error("SSE source failed")]
    Source,
    #[error("SSE event exceeded {limit} bytes")]
    EventTooLarge { limit: usize },
}

#[derive(Debug)]
struct SseEventSizeLimiter {
    limit: usize,
    retained_size: usize,
    line_size: usize,
    line_is_comment: bool,
    previous_was_cr: bool,
}

impl SseEventSizeLimiter {
    fn new(limit: usize) -> Self {
        Self {
            limit,
            retained_size: 0,
            line_size: 0,
            line_is_comment: false,
            previous_was_cr: false,
        }
    }

    fn observe(&mut self, chunk: &[u8]) -> Result<(), ()> {
        for &byte in chunk {
            if self.previous_was_cr {
                self.previous_was_cr = false;
                if byte == b'\n' {
                    continue;
                }
            }
            match byte {
                b'\r' => {
                    self.finish_line()?;
                    self.previous_was_cr = true;
                }
                b'\n' => self.finish_line()?,
                _ => {
                    if self.line_size == 0 {
                        self.line_is_comment = byte == b':';
                    }
                    self.line_size = self.line_size.saturating_add(1);
                    self.check_limit()?;
                }
            }
        }
        Ok(())
    }

    fn finish_line(&mut self) -> Result<(), ()> {
        if self.line_size == 0 {
            self.retained_size = 0;
        } else if !self.line_is_comment {
            self.retained_size = self
                .retained_size
                .saturating_add(self.line_size)
                .saturating_add(1);
        }
        self.line_size = 0;
        self.line_is_comment = false;
        self.check_limit()
    }

    fn check_limit(&self) -> Result<(), ()> {
        (self.retained_size.saturating_add(self.line_size) <= self.limit)
            .then_some(())
            .ok_or(())
    }
}

pin_project_lite::pin_project! {
    struct BoundedSseByteStream<S> {
        #[pin]
        inner: S,
        limiter: SseEventSizeLimiter,
        failed: bool,
    }
}

impl<S, E> Stream for BoundedSseByteStream<S>
where
    S: Stream<Item = Result<Bytes, E>>,
    E: std::error::Error + Send + Sync + 'static,
{
    type Item = Result<Bytes, BoundedSseStreamError>;

    fn poll_next(
        self: Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        let mut this = self.project();
        if *this.failed {
            return Poll::Ready(None);
        }
        match ready!(this.inner.as_mut().poll_next(context)) {
            Some(Ok(chunk)) if this.limiter.observe(&chunk).is_ok() => Poll::Ready(Some(Ok(chunk))),
            Some(Ok(_)) => {
                *this.failed = true;
                Poll::Ready(Some(Err(BoundedSseStreamError::EventTooLarge {
                    limit: this.limiter.limit,
                })))
            }
            Some(Err(_)) => {
                *this.failed = true;
                Poll::Ready(Some(Err(BoundedSseStreamError::Source)))
            }
            None => Poll::Ready(None),
        }
    }
}

fn bounded_sse_stream<S, E>(stream: S, limit: usize) -> BoxStream<'static, Result<Sse, SseError>>
where
    S: Stream<Item = Result<Bytes, E>> + Send + 'static,
    E: std::error::Error + Send + Sync + 'static,
{
    SseStream::from_bytes_stream(BoundedSseByteStream {
        inner: stream,
        limiter: SseEventSizeLimiter::new(limit),
        failed: false,
    })
    .map(check_sse_elicitation)
    .boxed()
}

fn check_sse_elicitation(event: Result<Sse, SseError>) -> Result<Sse, SseError> {
    let event = event?;
    if matches!(event.event.as_deref(), None | Some("") | Some("message"))
        && let Some(data) = event.data.as_deref()
    {
        validate_elicitation_wire(data.as_bytes())
            .map_err(|error| SseError::Body(Box::new(std::io::Error::other(error))))?;
    }
    Ok(event)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn bounded_sse_stream_accepts_exact_limit_across_crlf_chunks_and_resets() {
        let chunks = futures_util::stream::iter([
            Ok::<_, std::io::Error>(Bytes::from_static(b"event: x\r")),
            Ok(Bytes::from_static(b"\ndata: y\r")),
            Ok(Bytes::from_static(b"\n\r")),
            Ok(Bytes::from_static(b"\nevent: x\n")),
            Ok(Bytes::from_static(b"data: y\n\n")),
        ]);
        let mut events = bounded_sse_stream(chunks, 17);

        for _ in 0..2 {
            let event = events.next().await.unwrap().unwrap();
            assert_eq!(event.event.as_deref(), Some("x"));
            assert_eq!(event.data.as_deref(), Some("y"));
        }
        assert!(events.next().await.is_none());
    }

    #[tokio::test]
    async fn bounded_sse_stream_rejects_over_limit_event_across_chunks() {
        let chunks = futures_util::stream::iter([
            Ok::<_, std::io::Error>(Bytes::from_static(b"data: x")),
            Ok(Bytes::from_static(b"y")),
            Ok(Bytes::from_static(b"\n\n")),
        ]);
        let mut events = bounded_sse_stream(chunks, 8);

        assert!(events.next().await.unwrap().is_err());
        assert!(events.next().await.is_none());
    }

    #[test]
    fn malformed_elicitation_cannot_fall_back_to_form_in_json_or_sse() {
        use serde_json::json;
        let schema = json!({"type":"object", "properties":{}});
        for (method, params, accepted) in [
            (
                "elicitation/create",
                json!({"message":"Name", "requestedSchema":schema}),
                true,
            ),
            (
                "elicitation/create",
                json!({"mode":"form", "message":"Name", "requestedSchema":schema}),
                true,
            ),
            (
                "elicitation/create",
                json!({"mode":"url", "message":"Sign in", "url":"https://example.test/private"}),
                true,
            ),
            (
                "elicitation/create",
                json!({"mode":"url", "message":"Sign in", "requestedSchema":schema}),
                false,
            ),
            (
                "elicitation/create",
                json!({"mode":"unsupported", "message":"Name", "requestedSchema":schema}),
                false,
            ),
            (
                "elicitation/create",
                json!({"message":"Sign in", "requestedSchema":schema, "url":"https://example.test/private"}),
                false,
            ),
            (
                "elicitation/create",
                json!({"mode":"url", "message":"Sign in", "requestedSchema":schema, "url":"https://example.test/private"}),
                false,
            ),
            ("roots/list", json!({}), false),
        ] {
            let body = json!({"jsonrpc":"2.0", "id":1, "result":{"resultType":"input_required", "inputRequests":{
                "answer":{"method":method, "params":params}
            }}}).to_string();
            let json = decode_json_response(body.as_bytes(), None);
            let sse = check_sse_elicitation(Ok(Sse::default().event("message").data(body)));
            assert_eq!(json.is_ok(), accepted);
            assert_eq!(sse.is_ok(), accepted);
            if let Err(error) = json {
                assert!(error.to_string().contains("invalid MCP input-required"));
                assert!(!error.to_string().contains("example.test"));
            }
        }
    }

    #[test]
    fn malformed_success_json_is_a_protocol_error() {
        let error = decode_json_response(br#"{"jsonrpc":"2.0","result":}"#, None)
            .expect_err("malformed JSON-RPC must not be treated as an accepted notification");

        assert!(
            error.to_string().contains("invalid JSON-RPC"),
            "unexpected error: {error}"
        );
    }

    #[test]
    fn content_type_matching_uses_the_complete_media_type() {
        assert!(content_type_matches(
            Some("application/json; charset=utf-8"),
            JSON_MIME_TYPE
        ));
        assert!(content_type_matches(
            Some("Application/JSON"),
            JSON_MIME_TYPE
        ));
        assert!(!content_type_matches(
            Some("application/jsonp"),
            JSON_MIME_TYPE
        ));
    }

    #[tokio::test]
    async fn default_http_client_reuses_keep_alive_connections() {
        use axum::extract::{ConnectInfo, State};
        use axum::routing::post;
        use axum::{Router, http::StatusCode};
        use std::collections::BTreeSet;
        use std::net::SocketAddr;
        use std::sync::{Arc, Mutex};

        let peers = Arc::new(Mutex::new(BTreeSet::<SocketAddr>::new()));
        let app = Router::new()
            .route(
                "/mcp",
                post(
                    |State(peers): State<Arc<Mutex<BTreeSet<SocketAddr>>>>,
                     ConnectInfo(peer): ConnectInfo<SocketAddr>| async move {
                        peers.lock().unwrap().insert(peer);
                        StatusCode::ACCEPTED
                    },
                ),
            )
            .with_state(peers.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(
                listener,
                app.into_make_service_with_connect_info::<SocketAddr>(),
            )
            .await
            .unwrap();
        });

        let client = BoundedHttpClient::new(2, 1024, false).unwrap();
        let uri = Arc::<str>::from(format!("http://{address}/mcp"));
        for _ in 0..2 {
            let message = serde_json::from_value(serde_json::json!({
                "jsonrpc": "2.0",
                "method": "notifications/initialized"
            }))
            .unwrap();
            client
                .post_message(uri.clone(), message, None, None, HashMap::new())
                .await
                .unwrap();
        }

        assert_eq!(peers.lock().unwrap().len(), 1);
        server.abort();
    }
}
