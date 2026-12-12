//! Only fixed reasons, OS categories and schema locations cross the log boundary.
use super::*;
use camino::Utf8Path;

#[derive(Debug)]
pub(crate) struct StoreError {
    pub(super) operation: &'static str,
    pub(super) path: String,
    cause: String,
    summary: Option<&'static str>,
}
impl StoreError {
    fn new(operation: &'static str, path: &Utf8Path, cause: String) -> Self {
        Self {
            operation,
            path: policy::sanitize_diagnostic_value(path.as_str()).replace(char::is_control, "�"),
            cause,
            summary: None,
        }
    }
    pub(super) fn invalid(operation: &'static str, path: &Utf8Path, reason: &'static str) -> Self {
        Self::new(operation, path, reason.into())
    }
    pub(super) fn pending_json(path: &Utf8Path, error: serde_json::Error) -> Self {
        use crate::server::error::HttpCause;
        Self::new("parse_pending", path, error.safe_cause())
    }
    pub(super) fn too_large(path: &Utf8Path) -> Self {
        Self::new(
            "read_file",
            path,
            format!("idempotency file exceeds {MAX_IDEMPOTENCY_FILE_BYTES} bytes"),
        )
    }
    pub(super) fn io(operation: &'static str, path: &Utf8Path, error: io::Error) -> Self {
        let cause = match error
            .get_ref()
            .and_then(|e| e.downcast_ref::<InvalidFile>())
        {
            Some(reason) => reason.to_string(),
            None => io_cause(&error),
        };
        Self::new(operation, path, cause)
    }
    pub(super) fn summary(mut self, message: &'static str) -> Self {
        self.summary = Some(message);
        self
    }
    pub(crate) fn record_http(self) -> ApiHttpError {
        tracing::error!(diagnostic_code = "idempotency_record_load_error", operation = self.operation,
            path = %self.path, cause = %self.cause, "idempotency record access failed");
        ApiHttpError::internal_response()
    }
    pub(crate) fn gate_http(self) -> ApiHttpError {
        tracing::error!(diagnostic_code = "idempotency_execution_gate_failed", operation = self.operation,
            path = %self.path, cause = %self.cause, "idempotency execution gate acquisition failed");
        ApiHttpError::internal_response()
    }
    pub(super) fn warn_maintenance(self) {
        tracing::warn!(diagnostic_code = "idempotency_maintenance_incomplete", operation = self.operation,
            path = %self.path, cause = %self.cause, "idempotency maintenance incomplete; will retry");
    }
}
// Legacy callers must never receive the private path.
impl std::fmt::Display for StoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.summary.unwrap_or(&self.cause))
    }
}
impl From<StoreError> for String {
    fn from(error: StoreError) -> Self {
        error.to_string()
    }
}
#[derive(Debug)]
pub(super) struct InvalidFile(pub(super) &'static str);
impl std::fmt::Display for InvalidFile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}
impl std::error::Error for InvalidFile {}

pub(super) trait StoreIo<T> {
    fn at(self, operation: &'static str, path: &Utf8Path) -> Result<T, StoreError>;
}
impl<T> StoreIo<T> for io::Result<T> {
    fn at(self, operation: &'static str, path: &Utf8Path) -> Result<T, StoreError> {
        self.map_err(|e| StoreError::io(operation, path, e))
    }
}
