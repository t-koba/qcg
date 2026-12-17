use super::{
    ApiHttpError, AppState, ReadContext, if_none_match_matches, parse_if_none_match,
    reserved_json_response,
};
use axum::body::Body;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::Response;
use futures_util::StreamExt as FuturesStreamExt;
use std::io::{self, Write};
use std::sync::Arc;
use tokio::sync::mpsc;

pub(crate) async fn read_run_bundle(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<Response, ApiHttpError> {
    ReadContext::new(&id, None)
        .scope(async {
            let limits = state.artifact_limits.effective();
            let parts = state
                .service
                .run_bundle_parts(&id, &limits)
                .await
                .map_err(|e| ApiHttpError::from_api("read_run_bundle", e))?;
            let body = archive_body(
                state.shutdown.clone(),
                "bundle",
                "bundle_stream_failed",
                move |writer| service::write_run_bundle_stream_with_limits(&parts, writer, &limits),
            );
            Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, "application/zip")
                .header(
                    header::CONTENT_DISPOSITION,
                    format!("attachment; filename=\"{id}-bundle.zip\""),
                )
                .header(header::CACHE_CONTROL, "no-store")
                .body(body)
                .map_err(|e| ApiHttpError::internal("read_run_bundle", e))
        })
        .await
}

pub(crate) async fn run_artifacts(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> Result<Response, ApiHttpError> {
    ReadContext::new(&id, None)
        .scope(async {
            let (manifest, _) = state
                .service
                .artifact_manifest_with_limits(&id, Some(&state.artifact_limits))
                .await
                .map_err(|e| ApiHttpError::from_api("run_artifacts", e))?;
            reserved_json_response(&state, &headers, &manifest)
        })
        .await
}

fn range_decimal(value: &str) -> Option<u64> {
    if value.is_empty() {
        return None;
    }
    let mut parsed = 0_u64;
    for digit in value.bytes() {
        if !digit.is_ascii_digit() {
            return None;
        }
        parsed = parsed
            .saturating_mul(10)
            .saturating_add(u64::from(digit - b'0'));
    }
    Some(parsed)
}
/// Single byte ranges only; unsupported units, multipart, and repeated Range
/// field lines fall back to a full response. If-Range is optional; when supplied,
/// it must be one exact strong validator or the response falls back to full.
fn artifact_range(headers: &HeaderMap, etag: &str, size: u64) -> Result<Option<(u64, u64)>, ()> {
    let if_range_values = headers.get_all(header::IF_RANGE);
    let mut if_range_values = if_range_values.iter();
    if if_range_values
        .next()
        .is_some_and(|value| if_range_values.next().is_some() || value.to_str().ok() != Some(etag))
    {
        return Ok(None);
    }
    let range_values = headers.get_all(header::RANGE);
    let mut range_values = range_values.iter();
    let Some(value) = range_values.next().and_then(|v| v.to_str().ok()) else {
        return Ok(None);
    };
    if range_values.next().is_some() {
        return Ok(None);
    }
    let Some((unit, value)) = value.split_once('=') else {
        return Ok(None);
    };
    if !unit.eq_ignore_ascii_case("bytes") {
        return Ok(None);
    }
    if value.contains(',') {
        return Ok(None);
    }
    let Some((start, end)) = value.split_once('-') else {
        return Ok(None);
    };
    if size == 0 {
        return Err(());
    }
    if start.is_empty() {
        let suffix = range_decimal(end).ok_or(())?;
        if suffix == 0 {
            return Err(());
        }
        return Ok(Some((size.saturating_sub(suffix), size - 1)));
    }
    let start = range_decimal(start).ok_or(())?;
    let end = if end.is_empty() {
        size - 1
    } else {
        range_decimal(end).ok_or(())?.min(size - 1)
    };
    if start >= size || end < start {
        return Err(());
    }
    Ok(Some((start, end)))
}
pub(crate) async fn read_artifact(
    State(state): State<Arc<AppState>>,
    Path((id, path)): Path<(String, String)>,
    headers: HeaderMap,
) -> Result<Response, ApiHttpError> {
    ReadContext::new(&id, Some(&path))
        .scope(read_artifact_response(state, id, path, headers))
        .await
}

async fn read_artifact_response(
    state: Arc<AppState>,
    id: String,
    path: String,
    headers: HeaderMap,
) -> Result<Response, ApiHttpError> {
    let content_disposition = content_disposition_attachment(&path);
    let (artifact, file) = state
        .service
        .read_artifact_with_limits(id, path, &state.artifact_limits)
        .await
        .map_err(|e| ApiHttpError::from_api("read_artifact", e))?;
    let strong_etag = format!("\"{}\"", artifact.sha256);
    let precondition = parse_if_none_match(&headers)?;
    let not_modified = if_none_match_matches(&precondition, &artifact.sha256);
    // Read and verify one bounded snapshot from an open file; its strong ETag
    // names the served bytes, not a later path read.
    let mut file = tokio::fs::File::from_std(file);
    let metadata = file
        .metadata()
        .await
        .map_err(|e| ApiHttpError::internal("artifact_metadata", e))?;
    if let Some(limit) = state.artifact_limits.effective().max_bytes
        && metadata.len() > limit
    {
        return Err(ApiHttpError::from_api(
            "read_artifact",
            api::ApiError::TooLarge {
                actual_bytes: metadata.len() as usize,
                limit_bytes: limit as usize,
            },
        ));
    }
    if metadata.len() != artifact.bytes {
        return Err(ApiHttpError::artifact_mismatch(
            "artifact_metadata",
            "bytes mismatch",
        ));
    }
    // Determine the response representation before reserving or allocating
    // the retained buffer. Conditional and unsatisfiable responses still
    // verify the whole snapshot without retaining it.
    let range = if not_modified {
        None
    } else {
        Some(artifact_range(&headers, &strong_etag, artifact.bytes))
    };
    let unsatisfiable = matches!(range, Some(Err(())));
    let (start, length, partial) = match range {
        None => (0, 0, false),
        Some(Ok(Some((start, end)))) => (start, end - start + 1, true),
        Some(Ok(None)) => (0, artifact.bytes, false),
        Some(Err(())) => (0, 0, false),
    };
    let reservation = if not_modified || unsatisfiable {
        None
    } else {
        Some(state.artifact_response_budget.reserve(length)?)
    };
    let expected_capacity = usize::try_from(length)
        .map_err(|_| ApiHttpError::internal("size_artifact_buffer", "size_overflow"))?;
    let mut verified_bytes = Vec::new();
    if !not_modified && !unsatisfiable {
        verified_bytes
            .try_reserve_exact(expected_capacity)
            .map_err(|_| ApiHttpError::internal("reserve_artifact_buffer", "allocation_failed"))?;
    }
    {
        use sha2::Digest as _;
        use tokio::io::AsyncReadExt as _;
        let mut hasher = sha2::Sha256::new();
        let mut seen: u64 = 0;
        // Reading at most manifest size + 1 detects growth without unbounded retention.
        let mut remaining = artifact.bytes.saturating_add(1);
        let mut chunk = vec![0u8; 64 * 1024];
        let retain_end = start.saturating_add(length);
        loop {
            let limit = (chunk.len() as u64).min(remaining) as usize;
            if limit == 0 {
                break;
            }
            let read = file
                .read(&mut chunk[..limit])
                .await
                .map_err(|e| ApiHttpError::internal("read_artifact", e))?;
            if read == 0 {
                break;
            }
            hasher.update(&chunk[..read]);
            if !not_modified && !unsatisfiable {
                let chunk_end = seen.saturating_add(read as u64);
                let from = start.max(seen);
                let to = retain_end.min(chunk_end);
                if to > from {
                    verified_bytes
                        .extend_from_slice(&chunk[(from - seen) as usize..(to - seen) as usize]);
                }
            }
            seen = seen.saturating_add(read as u64);
            remaining = remaining.saturating_sub(read as u64);
        }
        verify_artifact_measurement(&artifact, seen, &hex::encode(hasher.finalize()))
            .map_err(|e| ApiHttpError::artifact_mismatch("verify_artifact", e))?;
    }
    drop(file);
    if not_modified {
        return Response::builder()
            .status(StatusCode::NOT_MODIFIED)
            .header(header::ETAG, strong_etag)
            .header(header::CACHE_CONTROL, "no-store")
            .body(Body::empty())
            .map_err(|e| ApiHttpError::internal("read_artifact", e));
    }
    if unsatisfiable {
        return Response::builder()
            .status(StatusCode::RANGE_NOT_SATISFIABLE)
            .header(header::CONTENT_RANGE, format!("bytes */{}", artifact.bytes))
            .header(header::ACCEPT_RANGES, "bytes")
            .body(Body::empty())
            .map_err(|e| ApiHttpError::internal("read_artifact", e));
    }
    let content_type = artifact
        .mime
        .unwrap_or_else(|| content_type_for_name(&artifact.path).to_string());
    // Ranges and full responses stream this verified slice in bounded chunks and stop on shutdown (E05/E16).
    use tokio::io::AsyncReadExt as _;
    let reader = std::io::Cursor::new(verified_bytes);
    let shutdown = state.shutdown.clone();
    let stream = tokio_util::io::ReaderStream::with_capacity(reader.take(length), 64 * 1024)
        .take_until(async move { shutdown.cancelled().await })
        .map(move |chunk| {
            let _keep_reservation = &reservation;
            chunk
        });
    let mut response = Response::builder()
        .status(if partial {
            StatusCode::PARTIAL_CONTENT
        } else {
            StatusCode::OK
        })
        .header(header::CONTENT_TYPE, content_type)
        .header(header::CONTENT_DISPOSITION, content_disposition)
        .header(header::CONTENT_LENGTH, length)
        .header(header::ACCEPT_RANGES, "bytes")
        .header(header::ETAG, strong_etag)
        .header(header::CACHE_CONTROL, "no-store");
    if partial {
        response = response.header(
            header::CONTENT_RANGE,
            format!("bytes {start}-{}/{}", start + length - 1, artifact.bytes),
        );
    }
    response
        .body(Body::from_stream(stream))
        .map_err(|e| ApiHttpError::internal("read_artifact", e))
}
pub(crate) async fn read_artifacts_zip(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<Response, ApiHttpError> {
    ReadContext::new(&id, None)
        .scope(async {
            let run_dir = state
                .service
                .run_dir_for(&id)
                .await
                .map_err(|e| ApiHttpError::from_api("read_artifacts_zip", e))?;
            let limits = state.artifact_limits.effective();
            let body = archive_body(
                state.shutdown.clone(),
                "artifacts",
                "artifacts_zip_stream_failed",
                move |writer| {
                    service::write_artifacts_zip_stream_with_limits(&run_dir, writer, &limits)
                },
            );
            Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, "application/zip")
                .header(
                    header::CONTENT_DISPOSITION,
                    format!("attachment; filename=\"{id}-artifacts.zip\""),
                )
                .header(header::CACHE_CONTROL, "no-store")
                .body(body)
                .map_err(|e| ApiHttpError::internal("read_artifacts_zip", e))
        })
        .await
}

// Streaming ZIPs have no ETag: use the snapshot or artifact list as the validator (E16).
fn archive_body(
    shutdown: tokio_util::sync::CancellationToken,
    archive: &'static str,
    diagnostic_code: &'static str,
    write: impl FnOnce(ChannelWriter) -> Result<(), service::ServiceError> + Send + 'static,
) -> Body {
    let (sender, receiver) = mpsc::channel(4);
    let disconnect_sender = sender.clone();
    let read = ReadContext::current();
    let blocking = tokio::task::spawn_blocking(move || {
        let writer = ChannelWriter {
            sender: sender.clone(),
        };
        if let Err(error) = write(writer) {
            tracing::warn!(
                diagnostic_code, operation = "write_archive", archive, run_id = read.run_id,
                cause = %super::super::error::service_cause(&error),
                "archive stream failed"
            );
            // Disconnect or shutdown can close the receiver before error delivery (E05).
            if sender.blocking_send(Err(io::Error::other(error))).is_err() {
                tracing::warn!(
                    diagnostic_code = "archive_error_delivery_failed",
                    operation = "send_archive_error",
                    archive,
                    run_id = read.run_id,
                    cause = "receiver_closed",
                    "failed to deliver archive error; receiver is gone"
                );
            }
        }
    });
    let (stream, _watcher) = zip_response_stream(
        receiver,
        disconnect_sender,
        blocking,
        shutdown,
        ReadContext::current(),
        archive,
    );
    Body::from_stream(stream)
}

// The body is the sole strong receiver owner: disconnect drops it. The watcher
// closes it on shutdown even if Hyper stops polling under socket backpressure.
// Abort only prevents queued blocking work; receiver closure stops started sends.
// Both cancellation paths join the worker (E05), including error delivery through
// the same bounded channel. No forwarding task or extra chunk buffer is needed.
// The returned handle allows tests to observe the watcher's join, not just EOF.
pub(super) fn zip_response_stream(
    receiver: mpsc::Receiver<Result<Vec<u8>, io::Error>>,
    sender: mpsc::Sender<Result<Vec<u8>, io::Error>>,
    mut blocking: tokio::task::JoinHandle<()>,
    shutdown: tokio_util::sync::CancellationToken,
    read: Arc<ReadContext>,
    archive: &'static str,
) -> (
    impl futures_util::Stream<Item = Result<Vec<u8>, io::Error>> + Send + 'static,
    tokio::task::JoinHandle<()>,
) {
    let receiver = Arc::new(std::sync::Mutex::new(receiver));
    // A strong watcher reference would keep a disconnected receiver alive.
    let weak = Arc::downgrade(&receiver);
    let shutdown_watch = shutdown.clone();
    let watcher = tokio::spawn(async move {
        tokio::select! {
            _ = shutdown_watch.cancelled() => {
                if let Some(receiver) = weak.upgrade() {
                    // Close before awaiting: abort cannot interrupt blocking_send.
                    // This must not depend on the body's next poll or its drop.
                    receiver.lock().unwrap_or_else(|e| e.into_inner()).close();
                }
                blocking.abort();
                if let Err(error) = blocking.await
                    && !error.is_cancelled()
                {
                    tracing::warn!(
                        diagnostic_code = "zip_writer_failed",
                        operation = "shutdown_abort", archive, run_id = read.run_id, task_id = %error.id(),
                        cause = "panic",
                        "zip writer failed during shutdown abort"
                    );
                }
            }
            // Dropping the body closes the receiver, so blocking_send fails.
            // Abort alone cannot stop a started writer; always join it (E05).
            _ = sender.closed() => {
                blocking.abort();
                if let Err(error) = blocking.await
                    && !error.is_cancelled()
                {
                    tracing::warn!(
                        diagnostic_code = "zip_writer_failed",
                        operation = "disconnect_abort", archive, run_id = read.run_id, task_id = %error.id(),
                        cause = "panic",
                        "zip writer failed during disconnect abort"
                    );
                }
            }
            result = &mut blocking => {
                // Normal completion needs no abort; artifact limits bound the task.
                // Dropping this watcher's sender lets the body finish draining.
                if let Err(error) = result
                    && !error.is_cancelled()
                {
                    tracing::warn!(
                        diagnostic_code = "zip_writer_failed",
                        operation = "join", archive, run_id = read.run_id, task_id = %error.id(), cause = "panic",
                        "zip writer task failed"
                    );
                }
            }
        }
    });
    // Lock only around nonblocking poll_recv/close, never an await or send.
    let stream = futures_util::stream::poll_fn(move |cx| {
        receiver
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .poll_recv(cx)
    })
    // Closing rejects sends; take_until also discards queued chunks at shutdown.
    // It is not responsible for releasing the writer under socket backpressure.
    // Read endpoints remain admissible during drain; only mutations are refused
    // with 503. A ZIP admitted during drain follows this same cancellation path.
    // The response ends rather than holding graceful drain open (E05).
    .take_until(async move { shutdown.cancelled().await });
    (stream, watcher)
}
pub(super) struct ChannelWriter {
    pub(super) sender: mpsc::Sender<Result<Vec<u8>, io::Error>>,
}
impl Write for ChannelWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.sender
            .blocking_send(Ok(buf.to_vec()))
            .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "zip response stream closed"))?;
        Ok(buf.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub(crate) fn content_type_for_name(path: &str) -> &'static str {
    match path.rsplit('.').next() {
        Some("css") => "text/css; charset=utf-8",
        Some("js" | "mjs") => "text/javascript; charset=utf-8",
        Some("json") => "application/json; charset=utf-8",
        Some("svg") => "image/svg+xml",
        Some("png") => "image/png",
        Some("jpg" | "jpeg") => "image/jpeg",
        Some("webp") => "image/webp",
        Some("gif") => "image/gif",
        Some("ico") => "image/x-icon",
        Some("html" | "htm") => "text/html; charset=utf-8",
        Some("wasm") => "application/wasm",
        Some("woff2") => "font/woff2",
        Some("csv") => "text/csv; charset=utf-8",
        Some("xml") => "application/xml; charset=utf-8",
        Some("yaml" | "yml") => "application/yaml; charset=utf-8",
        Some("toml") => "application/toml; charset=utf-8",
        Some("pdf") => "application/pdf",
        Some("zip") => "application/zip",
        Some("md") => "text/markdown; charset=utf-8",
        Some("txt") => "text/plain; charset=utf-8",
        _ => "application/octet-stream",
    }
}
fn content_disposition_attachment(path: &str) -> String {
    let file_name = path
        .rsplit('/')
        .next()
        .unwrap_or("artifact")
        .replace(['"', '\\', '\r', '\n'], "_");
    format!("attachment; filename=\"{file_name}\"")
}
/// Verify a singly-served artifact against its manifest before delivery.
/// Size alone cannot detect a same-length post-completion swap, so the
/// sha256 is always compared, matching the ZIP/bundle verification.
/// Single comparison contract for the verified artifact snapshot before
/// conditional headers or response bytes are produced.
pub(crate) fn verify_artifact_measurement(
    artifact: &model::OutputArtifact,
    actual_len: u64,
    actual_sha256: &str,
) -> Result<(), &'static str> {
    if actual_len != artifact.bytes {
        return Err("bytes mismatch");
    }
    if actual_sha256 != artifact.sha256 {
        return Err("content mismatch");
    }
    Ok(())
}
