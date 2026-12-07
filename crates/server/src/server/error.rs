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
        // Keep internal detail out of HTTP responses, but retain a bounded,
        // redacted diagnostic for operators to distinguish recovery failures.
        tracing::error!(
            diagnostic = %safe_internal_diagnostic(&error),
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

const MAX_INTERNAL_DIAGNOSTIC_BYTES: usize = 1024;
const OVERSIZED_INTERNAL_DIAGNOSTIC: &str = "[internal diagnostic omitted: exceeds 1024 bytes]";

struct BoundedDiagnostic {
    text: String,
    exceeded_limit: bool,
}

impl std::fmt::Write for BoundedDiagnostic {
    fn write_str(&mut self, value: &str) -> std::fmt::Result {
        if self.text.len().saturating_add(value.len()) > MAX_INTERNAL_DIAGNOSTIC_BYTES {
            self.exceeded_limit = true;
            return Err(std::fmt::Error);
        }
        self.text.push_str(value);
        Ok(())
    }
}

fn safe_internal_diagnostic(error: &impl std::fmt::Display) -> String {
    use std::fmt::Write as _;

    let mut bounded = BoundedDiagnostic {
        text: String::new(),
        exceeded_limit: false,
    };
    if write!(&mut bounded, "{error}").is_err() || bounded.exceeded_limit {
        return OVERSIZED_INTERNAL_DIAGNOSTIC.to_owned();
    }

    let redacted =
        policy::redact_credential_assignments_in_text(&policy::redact_urls_in_text(&bounded.text));
    if redacted.len() > MAX_INTERNAL_DIAGNOSTIC_BYTES {
        return OVERSIZED_INTERNAL_DIAGNOSTIC.to_owned();
    }
    let single_line = redacted
        .chars()
        .map(|character| {
            if character.is_control() {
                ' '
            } else {
                character
            }
        })
        .collect::<String>();
    if single_line.len() > MAX_INTERNAL_DIAGNOSTIC_BYTES {
        OVERSIZED_INTERNAL_DIAGNOSTIC.to_owned()
    } else {
        single_line
    }
}

#[cfg(test)]
mod internal_diagnostic_tests {
    use super::*;

    #[test]
    fn internal_diagnostic_redacts_credentials_and_urls_and_is_single_line() {
        let raw = "manifest /private/root/qcg.toml api_key=key-secret https://example.invalid/a?token=url-secret\nparse failed";
        let safe = safe_internal_diagnostic(&raw);
        assert!(safe.contains("/private/root/qcg.toml"));
        assert!(safe.contains("api_key=[REDACTED]"));
        assert!(safe.contains("token=[REDACTED]"));
        assert!(!safe.contains("key-secret"));
        assert!(!safe.contains("url-secret"));
        assert!(!safe.contains('\n'));
    }

    #[test]
    fn oversized_internal_diagnostic_is_omitted() {
        let raw = "x".repeat(MAX_INTERNAL_DIAGNOSTIC_BYTES + 1);
        assert_eq!(
            safe_internal_diagnostic(&raw),
            OVERSIZED_INTERNAL_DIAGNOSTIC
        );
    }

    #[test]
    fn manual_reconciliation_diagnostic_is_preserved_for_operator_logs() {
        let raw = "expired legacy idempotency claim has no operation identity; quiescence and reconciliation required";
        assert_eq!(safe_internal_diagnostic(&raw), raw);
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
