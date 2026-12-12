//! Only fixed reasons, OS categories and schema locations cross the log boundary.
use super::*;
use camino::Utf8Path;

#[derive(Debug)]
pub(crate) struct StoreError {
    pub(in crate::server::idempotency) operation: &'static str,
    pub(super) path: String,
    cause: Cause,
}
#[derive(Debug)]
enum Cause {
    Io(io::Error),
    Safe(String),
}
impl StoreError {
    fn new(operation: &'static str, path: &Utf8Path, cause: Cause) -> Self {
        Self {
            operation,
            path: policy::sanitize_diagnostic_value(path.as_str()).replace(char::is_control, "�"),
            cause,
        }
    }
    pub(super) fn invalid(operation: &'static str, path: &Utf8Path, reason: &'static str) -> Self {
        Self::new(operation, path, Cause::Safe(reason.into()))
    }
    pub(super) fn service(
        operation: &'static str,
        path: &Utf8Path,
        error: service::ServiceError,
    ) -> Self {
        Self::new(
            operation,
            path,
            Cause::Safe(crate::server::error::service_cause(&error)),
        )
    }
    pub(super) fn json(operation: &'static str, path: &Utf8Path, error: serde_json::Error) -> Self {
        use crate::server::error::HttpCause;
        Self::new(operation, path, Cause::Safe(error.safe_cause()))
    }
    pub(super) fn too_large(path: &Utf8Path) -> Self {
        Self::new(
            "read_file",
            path,
            Cause::Safe(format!(
                "idempotency file exceeds {MAX_IDEMPOTENCY_FILE_BYTES} bytes"
            )),
        )
    }
    pub(super) fn io(operation: &'static str, path: &Utf8Path, error: io::Error) -> Self {
        let cause = match error
            .get_ref()
            .and_then(|e| e.downcast_ref::<InvalidFile>())
        {
            Some(reason) => Cause::Safe(reason.to_string()),
            // Keep OS identity but never retain arbitrary payloads, even for Debug.
            None => Cause::Io(
                error
                    .raw_os_error()
                    .map(io::Error::from_raw_os_error)
                    .unwrap_or_else(|| error.kind().into()),
            ),
        };
        Self::new(operation, path, cause)
    }
    pub(crate) fn task(operation: &'static str, error: tokio::task::JoinError) -> Self {
        Self::invalid(
            operation,
            Utf8Path::new("idempotency"),
            crate::server::error::join_cause(&error),
        )
    }
    pub(crate) fn file(&self) -> Option<&str> {
        Utf8Path::new(&self.path).file_name()
    }
    pub(crate) fn internal_http(self) -> ApiHttpError {
        self.http("internal_error")
    }
    pub(crate) fn record_http(self) -> ApiHttpError {
        self.http("idempotency_record_load_error")
    }
    pub(super) fn http(self, diagnostic_code: &'static str) -> ApiHttpError {
        tracing::error!(diagnostic_code, operation = self.operation,
            path = %self.path, cause = %self, "idempotency record access failed");
        ApiHttpError::internal_response()
    }
    pub(crate) fn gate_http(self) -> ApiHttpError {
        tracing::error!(diagnostic_code = "idempotency_execution_gate_failed", operation = self.operation,
            path = %self.path, cause = %self, "idempotency execution gate acquisition failed");
        ApiHttpError::internal_response()
    }
    pub(super) fn warn_maintenance(self) {
        tracing::warn!(diagnostic_code = "idempotency_maintenance_incomplete", operation = self.operation,
            path = %self.path, cause = %self, "idempotency maintenance incomplete; will retry");
    }
}
// Display is the safe cause field, never the private path.
impl std::fmt::Display for StoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.cause {
            Cause::Safe(reason) => f.write_str(reason),
            Cause::Io(error) => f.write_str(&io_cause(error)),
        }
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
