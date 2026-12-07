use api::{ApiError, ProblemDetails, ProblemFieldError};
use axum::Json;
use axum::http::{HeaderValue, StatusCode, header};

#[derive(Debug)]
pub(crate) struct ApiHttpError {
    pub(crate) problem: Box<ProblemDetails>,
    pub(crate) location: Option<HeaderValue>,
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

    pub(crate) fn internal(error: impl std::fmt::Display) -> Self {
        // Never log arbitrary Display text: parser errors can contain user
        // source. A fixed code preserves safe operator context without it.
        tracing::error!(
            diagnostic_code = internal_diagnostic_code(&error),
            "internal HTTP error"
        );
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

    pub(crate) fn from_api(error: ApiError) -> Self {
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
            ApiError::Internal { detail } => Self::internal(detail),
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

// Classification uses only these fixed prefixes; cap formatting so raw error
// source is never copied wholesale just to choose a safe log code.
const INTERNAL_DIAGNOSTIC_PREFIX_BYTES: usize = 128;
pub(crate) const ARTIFACT_INTEGRITY_MISMATCH: &str = "artifact integrity mismatch";

struct DiagnosticPrefix {
    text: String,
}

impl std::fmt::Write for DiagnosticPrefix {
    fn write_str(&mut self, value: &str) -> std::fmt::Result {
        let remaining = INTERNAL_DIAGNOSTIC_PREFIX_BYTES.saturating_sub(self.text.len());
        let mut end = value.len().min(remaining);
        while !value.is_char_boundary(end) {
            end -= 1;
        }
        self.text.push_str(&value[..end]);
        if end == value.len() {
            Ok(())
        } else {
            Err(std::fmt::Error)
        }
    }
}

fn internal_diagnostic_code(error: &impl std::fmt::Display) -> &'static str {
    use std::fmt::Write as _;

    let mut prefix = DiagnosticPrefix {
        text: String::new(),
    };
    let _ = write!(&mut prefix, "{error}");
    let prefix = prefix.text.as_str();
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
            internal_diagnostic_code(&raw),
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
            assert_eq!(internal_diagnostic_code(&raw), expected);
        }
    }

    #[test]
    fn corrupt_idempotency_record_has_a_static_category() {
        let raw =
            "failed to load idempotency record: /private/runs/record.json contains secret=canary";
        assert_eq!(
            internal_diagnostic_code(&raw),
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
            internal_diagnostic_code(&raw),
            "idempotency_reconciliation_required"
        );
    }

    #[test]
    fn unknown_diagnostics_never_reach_the_log_code() {
        let raw =
            "internal failure with token=secret and https://example.invalid/path?api_key=secret";
        assert_eq!(internal_diagnostic_code(&raw), "internal_error");
        assert_eq!(
            internal_diagnostic_code(&"x".repeat(INTERNAL_DIAGNOSTIC_PREFIX_BYTES * 10)),
            "internal_error"
        );
    }
}
