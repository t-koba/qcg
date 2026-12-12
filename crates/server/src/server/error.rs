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

impl ReadContext {
    pub(super) fn new(id: &str, artifact: Option<&str>) -> Self {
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
        let cause = error.safe_cause();
        Self::report(operation, internal_diagnostic_code(&cause), &cause)
    }

    #[track_caller]
    pub(super) fn classified(
        operation: &'static str,
        detail: &str,
        fallback: &'static str,
    ) -> Self {
        let code = internal_diagnostic_code(detail);
        Self::report(
            operation,
            code,
            if code == "internal_error" {
                fallback
            } else {
                code
            },
        )
    }

    #[track_caller]
    fn report(operation: &'static str, diagnostic_code: &'static str, cause: &str) -> Self {
        let read = READ.try_with(Arc::clone).ok();
        tracing::error!(
            diagnostic_code, operation,
            run_id = read.as_ref().map(|r| r.run_id.as_str()),
            artifact_path = read.as_ref().and_then(|r| r.artifact_path.as_deref()),
            route = ROUTE.try_with(|path| path.as_str().to_owned()).ok(),
            site = %std::panic::Location::caller(), cause,
            "internal HTTP error"
        );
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
            ApiError::Internal { detail } => Self::classified(operation, &detail, "api_internal"),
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

pub(crate) const ARTIFACT_INTEGRITY_MISMATCH: &str = "artifact integrity mismatch";

fn internal_diagnostic_code(prefix: &str) -> &'static str {
    if prefix.starts_with("expired legacy idempotency claim has no operation identity") {
        "idempotency_reconciliation_required"
    } else if prefix.starts_with("failed to load idempotency record") {
        "idempotency_record_load_error"
    } else if prefix.starts_with(ARTIFACT_INTEGRITY_MISMATCH) {
        "artifact_integrity_mismatch"
    } else if prefix.starts_with("failed to parse manifest") {
        "generator_manifest_parse_error"
    } else if prefix.starts_with("failed to read manifest") {
        "generator_manifest_read_error"
    } else if prefix.starts_with("invalid manifest") {
        "generator_manifest_validation_error"
    } else if prefix.starts_with("invalid graph") {
        "generator_graph_validation_error"
    } else {
        "internal_error"
    }
}

#[cfg(test)]
mod internal_diagnostic_tests {
    use super::*;

    #[test]
    fn manifest_parse_code_hides_path_and_arbitrary_source_text() {
        let raw = "failed to parse manifest `/private/root/qcg.toml`: TOML parse error\nprompt = \"confidential customer text\"";
        assert_eq!(
            internal_diagnostic_code(raw),
            "generator_manifest_parse_error"
        );
    }

    #[test]
    fn manifest_load_and_validation_failures_have_safe_categories() {
        for (raw, expected) in [
            (
                "failed to read manifest `/private/root/qcg.toml`: permission denied",
                "generator_manifest_read_error",
            ),
            (
                "invalid manifest: confidential source line",
                "generator_manifest_validation_error",
            ),
            (
                "invalid graph: confidential source line",
                "generator_graph_validation_error",
            ),
        ] {
            assert_eq!(internal_diagnostic_code(raw), expected);
        }
    }

    #[test]
    fn corrupt_idempotency_record_has_a_static_category() {
        let raw =
            "failed to load idempotency record: /private/runs/record.json contains secret=canary";
        assert_eq!(
            internal_diagnostic_code(raw),
            "idempotency_record_load_error"
        );
    }

    #[test]
    fn artifact_integrity_failure_has_a_static_category() {
        let raw =
            format!("{ARTIFACT_INTEGRITY_MISMATCH}: /private/artifact; customer bytes are secret");
        assert_eq!(
            internal_diagnostic_code(&raw),
            "artifact_integrity_mismatch"
        );
    }

    #[test]
    fn manual_reconciliation_has_a_distinguishable_static_code() {
        let raw = "expired legacy idempotency claim has no operation identity; quiescence and reconciliation required";
        assert_eq!(
            internal_diagnostic_code(raw),
            "idempotency_reconciliation_required"
        );
    }

    #[test]
    fn unknown_diagnostics_never_reach_the_log_code() {
        let raw =
            "internal failure with token=secret and https://example.invalid/path?api_key=secret";
        assert_eq!(internal_diagnostic_code(raw), "internal_error");
    }
}
