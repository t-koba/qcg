use api::{ApiError, ProblemDetails, ProblemFieldError};
use axum::Json;
use axum::http::{HeaderValue, StatusCode, header};
use std::sync::Arc;

#[derive(Debug)]
pub(crate) struct ApiHttpError {
    pub(crate) problem: Box<ProblemDetails>,
    pub(crate) location: Option<HeaderValue>,
}

// Even io::Error can wrap arbitrary user text.
pub(super) fn io_cause(error: &std::io::Error) -> String {
    match error.raw_os_error() {
        Some(code) => format!("{:?} (os error {code})", error.kind()),
        None => format!("{:?}", error.kind()),
    }
}

pub(super) fn service_cause(error: &service::ServiceError) -> String {
    use service::ServiceError::*;
    match error {
        Io(error) => return io_cause(error),
        Json(error) => return error.safe_cause(),
        Zip(error) => {
            if let Some(io) = std::error::Error::source(error).and_then(|e| e.downcast_ref()) {
                return io_cause(io);
            }
            "zip"
        }
        Invalid(_) => "invalid",
        ForkTreeCommitUnavailable(_) => "fork_tree_commit_unavailable",
        ArtifactEntries => "artifact_entries",
        TooLarge { .. } => "too_large",
        PreconditionFailed(_) => "precondition_failed",
        InvalidAnswer(_) => "invalid_answer",
    }
    .into()
}

tokio::task_local! {
    // Router template only, never the request URI or path parameters.
    pub(super) static ROUTE: axum::extract::MatchedPath;
    static READ: Arc<ReadContext>;
}

pub(super) struct ReadContext {
    pub(super) run_id: String,
    artifact_path: Option<String>,
}

fn sanitized(value: &str) -> String {
    // Strip even relative queries and remove controls before checking names.
    let path = value.split(['?', '#']).next().unwrap_or_default();
    let safe = if path.contains(char::is_control) {
        policy::sanitize_diagnostic_value(&path.replace(char::is_control, ""))
    } else {
        policy::sanitize_diagnostic_value(path)
    };
    // Policy recognizes HTTP(S); fail closed on other URL-like userinfo.
    if safe.contains("//") && safe.contains('@') {
        return "[REDACTED]".into();
    }
    safe
}

impl ReadContext {
    pub(super) fn new(id: &str, artifact: Option<&str>) -> Self {
        Self {
            run_id: sanitized(id),
            artifact_path: artifact.map(sanitized),
        }
    }

    // Nested HTTP conversions share the context; streams and detached tasks
    // take a handle before leaving the handler's scope.
    pub(super) async fn scope<F: Future>(self, read: F) -> F::Output {
        READ.scope(Arc::new(self), read).await
    }

    pub(super) fn current() -> Arc<Self> {
        READ.get()
    }
}

// Only fixed classifications or explicitly redacted typed errors cross this boundary.
pub(super) trait HttpCause {
    fn safe_cause(&self) -> String;
}
impl HttpCause for &'static str {
    fn safe_cause(&self) -> String {
        (*self).into()
    }
}
impl HttpCause for std::io::Error {
    fn safe_cause(&self) -> String {
        io_cause(self)
    }
}
impl HttpCause for serde_json::Error {
    fn safe_cause(&self) -> String {
        format!(
            "json_{:?} at {}:{}",
            self.classify(),
            self.line(),
            self.column()
        )
    }
}
impl HttpCause for service::ServiceError {
    fn safe_cause(&self) -> String {
        service_cause(self)
    }
}
impl HttpCause for tokio::task::JoinError {
    fn safe_cause(&self) -> String {
        join_cause(self).into()
    }
}
impl HttpCause for axum::http::Error {
    fn safe_cause(&self) -> String {
        "invalid_http_response".into()
    }
}

pub(super) fn join_cause(error: &tokio::task::JoinError) -> &'static str {
    if error.is_panic() {
        "panic"
    } else {
        "cancelled"
    }
}

impl ApiHttpError {
    pub(crate) fn bad_request(message: impl Into<String>) -> Self {
        Self::new(
            StatusCode::BAD_REQUEST,
            "Invalid request",
            "invalid_request",
            message,
            "",
            Vec::new(),
        )
    }

    pub(crate) fn bad_request_field(field: impl Into<String>, reason: impl Into<String>) -> Self {
        let reason = reason.into();
        Self::new(
            StatusCode::BAD_REQUEST,
            "Invalid request",
            "invalid_request",
            reason.clone(),
            "",
            vec![ProblemFieldError {
                field: field.into(),
                reason,
            }],
        )
    }

    #[track_caller]
    pub(super) fn internal(operation: &'static str, error: impl HttpCause) -> Self {
        Self::report(operation, "internal_error", &error.safe_cause(), None, None)
    }

    #[track_caller]
    pub(super) fn internal_in(
        operation: &'static str,
        object: &'static str,
        error: impl HttpCause,
    ) -> Self {
        Self::report(
            operation,
            "internal_error",
            &error.safe_cause(),
            None,
            Some(object),
        )
    }

    #[track_caller]
    pub(super) fn artifact_mismatch(operation: &'static str, cause: &'static str) -> Self {
        Self::report(operation, "artifact_integrity_mismatch", cause, None, None)
    }

    #[track_caller]
    fn report(
        operation: &'static str,
        diagnostic_code: &'static str,
        cause: &str,
        generator_path: Option<&str>,
        object: Option<&str>,
    ) -> Self {
        let read = READ.try_with(Arc::clone).ok();
        match object {
            Some(object) => tracing::error!(
                diagnostic_code, operation, generator_path, object,
                run_id = read.as_ref().map(|r| r.run_id.as_str()),
                artifact_path = read.as_ref().and_then(|r| r.artifact_path.as_deref()),
                route = ROUTE.try_with(|path| path.as_str().to_owned()).ok(),
                site = %std::panic::Location::caller(), cause,
                "internal HTTP error"
            ),
            None => tracing::error!(
                diagnostic_code, operation, generator_path,
                run_id = read.as_ref().map(|r| r.run_id.as_str()),
                artifact_path = read.as_ref().and_then(|r| r.artifact_path.as_deref()),
                route = ROUTE.try_with(|path| path.as_str().to_owned()).ok(),
                site = %std::panic::Location::caller(), cause,
                "internal HTTP error"
            ),
        }
        Self::internal_response()
    }

    pub(super) fn internal_response() -> Self {
        Self::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Internal server error",
            "internal_error",
            "An internal error occurred.",
            "",
            Vec::new(),
        )
    }

    pub(crate) fn unauthorized(detail: impl Into<String>) -> Self {
        Self::new(
            StatusCode::UNAUTHORIZED,
            "Unauthorized",
            "unauthorized",
            detail,
            "",
            Vec::new(),
        )
    }

    pub(crate) fn forbidden(detail: impl Into<String>) -> Self {
        Self::new(
            StatusCode::FORBIDDEN,
            "Forbidden",
            "forbidden",
            detail,
            "",
            Vec::new(),
        )
    }

    pub(crate) fn too_many_requests(detail: impl Into<String>) -> Self {
        Self::new(
            StatusCode::TOO_MANY_REQUESTS,
            "Too many requests",
            "rate_limited",
            detail,
            "",
            Vec::new(),
        )
    }

    pub(crate) fn service_unavailable(detail: impl Into<String>) -> Self {
        Self::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "Service unavailable",
            "service_unavailable",
            detail,
            "",
            Vec::new(),
        )
    }

    #[track_caller]
    pub(crate) fn from_api(operation: &'static str, error: ApiError) -> Self {
        match error {
            ApiError::NotFound { detail } => Self::new(
                StatusCode::NOT_FOUND,
                "Resource not found",
                "not_found",
                detail,
                "",
                Vec::new(),
            ),
            ApiError::Invalid { field, reason } => {
                let errors: Vec<ProblemFieldError> = field
                    .map(|field| ProblemFieldError {
                        field,
                        reason: reason.clone(),
                    })
                    .into_iter()
                    .collect();
                let status = if errors.is_empty() {
                    StatusCode::BAD_REQUEST
                } else {
                    StatusCode::UNPROCESSABLE_ENTITY
                };
                Self::new(
                    status,
                    "Invalid request",
                    if status == StatusCode::UNPROCESSABLE_ENTITY {
                        "validation_failed"
                    } else {
                        "invalid_request"
                    },
                    reason,
                    "",
                    errors,
                )
            }
            ApiError::TooLarge {
                limit_bytes,
                actual_bytes,
            } => Self::new(
                StatusCode::PAYLOAD_TOO_LARGE,
                "Payload too large",
                "payload_too_large",
                format!("payload is {actual_bytes} bytes; limit is {limit_bytes} bytes"),
                "",
                Vec::new(),
            ),
            ApiError::Conflict { detail } => Self::new(
                StatusCode::CONFLICT,
                "Resource conflict",
                "conflict",
                detail,
                "",
                Vec::new(),
            ),
            ApiError::Unsupported { detail } => Self::new(
                StatusCode::UNPROCESSABLE_ENTITY,
                "Unsupported operation",
                "unsupported",
                detail,
                "",
                Vec::new(),
            ),
            ApiError::Unavailable { detail } => Self::service_unavailable(detail),
            ApiError::Internal { .. } => Self::internal(operation, "api_internal"),
            ApiError::Generator { path, failure } => {
                use api::GeneratorFailure::*;
                let (code, cause) = match failure {
                    Read(error) => ("generator_manifest_read_error", io_cause(&error)),
                    Parse(offset) => (
                        "generator_manifest_parse_error",
                        offset.map_or_else(|| "toml".into(), |n| format!("toml at byte {n}")),
                    ),
                    Manifest(rule) => ("generator_manifest_validation_error", format!("{rule:?}")),
                    Graph(rule) => ("generator_graph_validation_error", format!("{rule:?}")),
                    DirectoryOpen(e) => ("generator_directory_open_error", io_cause(&e)),
                    DirectoryEntry(e) => ("generator_directory_entry_error", io_cause(&e)),
                    CandidateMetadata(e) => ("generator_candidate_metadata_error", io_cause(&e)),
                    ManifestLookup(e) => ("generator_manifest_lookup_error", io_cause(&e)),
                    Identity(failure) => (
                        "generator_package_identity_error",
                        match *failure {
                            api::IdentityFailure::Io { operation, error } => {
                                format!("{operation}: {}", io_cause(&error))
                            }
                            api::IdentityFailure::Invalid { operation, reason } => {
                                format!("{operation}: {reason}")
                            }
                        },
                    ),
                    RootResolve(e) => ("generator_root_resolve_error", io_cause(&e)),
                    AssetResolve(e) => ("generator_asset_resolve_error", io_cause(&e)),
                    AssetMetadata(e) => ("generator_asset_metadata_error", io_cause(&e)),
                    AssetOpen(e) => ("generator_asset_open_error", io_cause(&e)),
                    AssetHandleMetadata(e) => {
                        ("generator_asset_handle_metadata_error", io_cause(&e))
                    }
                    AssetRead(e) => ("generator_asset_read_error", io_cause(&e)),
                    AssetProbe(e) => ("generator_asset_probe_error", io_cause(&e)),
                    DirectoryLimit(limit) => (
                        "generator_directory_scan_error",
                        format!("entry limit {limit} exceeded"),
                    ),
                    DirectoryNonUtf8 => ("generator_directory_scan_error", "non_utf8_path".into()),
                    AssetNonUtf8 => ("generator_asset_resolve_error", "non_utf8_path".into()),
                    AssetUnsafe => ("generator_asset_resolve_error", "unsafe_path".into()),
                    AssetSizeOverflow => ("generator_asset_allocate_error", "size_overflow".into()),
                    AssetAllocation => {
                        ("generator_asset_allocate_error", "allocation_failed".into())
                    }
                    AssetGrowth(len) => (
                        "generator_asset_probe_error",
                        format!("grew beyond {len} bytes"),
                    ),
                };
                Self::report(operation, code, &cause, Some(&sanitized(&path)), None)
            }
        }
    }

    pub(crate) fn new(
        status: StatusCode,
        title: impl Into<String>,
        code: impl Into<String>,
        detail: impl Into<String>,
        instance: impl Into<String>,
        errors: Vec<ProblemFieldError>,
    ) -> Self {
        let code = code.into();
        Self {
            location: None,
            problem: Box::new(ProblemDetails {
                problem_type: format!("https://example.invalid/problems/{code}"),
                title: title.into(),
                status: status.as_u16(),
                detail: detail.into(),
                instance: instance.into(),
                code,
                errors,
            }),
        }
    }
}

impl std::fmt::Display for ApiHttpError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.problem.title, self.problem.detail)
    }
}

impl axum::response::IntoResponse for ApiHttpError {
    fn into_response(self) -> axum::response::Response {
        let status =
            StatusCode::from_u16(self.problem.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
        let mut response = (status, Json(self.problem)).into_response();
        if let Some(location) = self.location {
            response.headers_mut().insert(header::LOCATION, location);
        }
        response.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/problem+json"),
        );
        response
    }
}

/// Global tracing subscribers are process-wide: tests that install one
/// (`set_default`/`with_default` plus an interest-cache rebuild) must not
/// run concurrently, or one test's rebuild can suppress another's events
/// and a swapped default can divert them. Every log-capturing test takes
/// this lock for its capture's duration.
#[cfg(test)]
pub(crate) fn log_capture_lock() -> std::sync::MutexGuard<'static, ()> {
    static LOG_CAPTURE_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
    LOG_CAPTURE_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

#[cfg(test)]
pub(super) fn capture_logs<T>(operation: impl FnOnce() -> T) -> (T, String) {
    let _capture_guard = log_capture_lock();
    #[derive(Clone)]
    struct CapturedLogs(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

    impl std::io::Write for CapturedLogs {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0
                .lock()
                .expect("log buffer should not be poisoned")
                .extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for CapturedLogs {
        type Writer = Self;

        fn make_writer(&'a self) -> Self::Writer {
            self.clone()
        }
    }

    let buffer = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::WARN)
        .with_ansi(false)
        .without_time()
        .with_writer(CapturedLogs(std::sync::Arc::clone(&buffer)))
        .finish();
    let result = tracing::subscriber::with_default(subscriber, || {
        tracing::callsite::rebuild_interest_cache();
        operation()
    });
    let logs = String::from_utf8(
        buffer
            .lock()
            .expect("log buffer should not be poisoned")
            .clone(),
    )
    .expect("log output should be UTF-8");
    (result, logs)
}
