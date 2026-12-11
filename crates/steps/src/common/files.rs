use engine::StepError;
use sha2::{Digest, Sha256};
use std::io::Read as _;

pub(crate) async fn bounded_transform_text(
    fs: &engine::FsGateway,
    path: &camino::Utf8Path,
    limit: Option<usize>,
    node_id: &str,
) -> Result<String, StepError> {
    captured_transform_text(fs, path, limit, None, node_id)
}

/// Optional evidence covers exactly the buffer decoded and parsed by the
/// caller, never a second pathname read. Failure to retain evidence does not
/// change the result of a safe read.
///
/// Gateway open failures are sanitized through `StepError::from_gateway`
/// (cancellation maps to `Cancelled`); handle-read, limit and UTF-8
/// failures keep their non-gateway messages.
pub(crate) fn captured_transform_text(
    fs: &engine::FsGateway,
    path: &camino::Utf8Path,
    limit: Option<usize>,
    reads: Option<&contract::ReadRecorder>,
    node_id: &str,
) -> Result<String, StepError> {
    let result: Result<String, StepError> = (|| {
        let open = || fs.open_read_resolved(path).map(|file| (file, None));
        #[cfg(windows)]
        let opened = if reads.is_some() {
            fs.open_evidence_read_resolved(path)
                .map(|(file, key)| (file, Some(key)))
        } else {
            open()
        };
        #[cfg(not(windows))]
        let opened = open();
        let (file, key) = opened.map_err(|error| StepError::from_gateway(node_id, error))?;
        let regular =
            reads.is_some() && (key.is_some() || file.metadata().is_ok_and(|m| m.is_file()));
        let bytes = read_opened_bounded(file, limit, "transform input")
            .map_err(|error| StepError::failed(node_id, error))?;
        if let Some(reads) = reads {
            let key = key.or_else(|| fs.workspace_relative_key(path).ok());
            if let Some(key) = key.filter(|_| regular) {
                if reads.is_recording() {
                    reads.record(
                        &key.split('/').map(str::to_owned).collect::<Vec<_>>(),
                        contract::ReadKind::WorkspaceFile,
                        contract::ReadIdentity::Digest(Sha256::digest(&bytes).into()),
                    );
                }
            } else {
                reads.unsupported();
            }
        }
        String::from_utf8(bytes).map_err(|error| {
            StepError::failed(
                node_id,
                format!("transform input is not valid UTF-8: {error}"),
            )
        })
    })();
    if result.is_err()
        && let Some(reads) = reads
    {
        reads.unsupported();
    }
    result
}

pub(crate) fn ensure_bounded_file_tree(
    fs: &engine::FsGateway,
    path: &camino::Utf8Path,
    limit: Option<usize>,
    count_limit: Option<usize>,
    node_id: &str,
) -> Result<(), StepError> {
    fs.bounded_tree_stats(path, limit, count_limit)
        .map_err(|error| StepError::from_gateway(node_id, error))
}

/// Bounded read over an already-opened handle, used for workspace files
/// opened through the gateway's handle-relative walk (E13a).
pub(crate) fn read_opened_bounded(
    file: std::fs::File,
    limit: Option<usize>,
    resource: &str,
) -> Result<Vec<u8>, String> {
    let mut bytes = Vec::new();
    let reader = file;
    let read_limit = limit.map_or(u64::MAX, |limit| limit.saturating_add(1) as u64);
    reader
        .take(read_limit)
        .read_to_end(&mut bytes)
        .map_err(|error| error.to_string())?;
    if let Some(limit) = limit
        && bytes.len() > limit
    {
        return Err(format!("{resource} exceeds {limit} bytes"));
    }
    Ok(bytes)
}

pub(crate) fn hash_opened_bounded(
    file: std::fs::File,
    limit: Option<usize>,
) -> Result<String, String> {
    let mut hasher = Sha256::new();
    let mut total = 0_usize;
    let mut reader = std::io::BufReader::new(file);
    let mut buffer = [0_u8; 64 * 1024];
    loop {
        let read =
            std::io::Read::read(&mut reader, &mut buffer).map_err(|error| error.to_string())?;
        if read == 0 {
            break;
        }
        total = total
            .checked_add(read)
            .ok_or_else(|| "file input size overflowed".to_owned())?;
        if let Some(limit) = limit
            && total > limit
        {
            return Err(format!("file input exceeds {limit} bytes"));
        }
        hasher.update(&buffer[..read]);
    }
    Ok(hex::encode(hasher.finalize()))
}

pub(crate) async fn write_atomic(
    fs: &engine::FsGateway,
    node_id: &str,
    path: &camino::Utf8Path,
    bytes: &[u8],
    unix_mode: Option<u32>,
) -> Result<(), StepError> {
    // Handle-relative replace through the gateway: a parent swapped after
    // resolution cannot redirect the staged file or the rename (E13).
    // Gateway failures are sanitized; cancellation maps to `Cancelled`.
    fs.write_file_atomic_with_mode(path, bytes, unix_mode.map(|mode| mode & 0o777))
        .await
        .map_err(|error| StepError::from_gateway(node_id, error))
}

pub(crate) async fn write_transform_output(
    fs: &engine::FsGateway,
    node_id: &str,
    path: &camino::Utf8Path,
    bytes: &[u8],
    limit: Option<usize>,
) -> Result<(), StepError> {
    if let Some(limit) = limit
        && bytes.len() > limit
    {
        return Err(StepError::failed(
            node_id,
            format!("transform output exceeds effective output_file_limit_bytes ({limit} bytes)"),
        ));
    }
    write_atomic(fs, node_id, path, bytes, None).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::json_test_helpers::Harness;

    #[tokio::test]
    async fn helpers_sanitize_gateway_paths_and_preserve_cancellation() {
        let harness = Harness::new("common-files-sanitize");
        let sentinel = "SENTINEL_FILES_a1b2c3";
        let outside = camino::Utf8PathBuf::from(format!("/tmp/{sentinel}_outside"));
        // Bounded-tree helper: gateway `PathDenied` sanitizes.
        let error =
            ensure_bounded_file_tree(&harness.run.fs, &outside, Some(1024), Some(10), "files")
                .unwrap_err();
        let message = error.to_string();
        assert!(
            !message.contains(sentinel),
            "bounded tree leaked sentinel: {message}"
        );
        assert!(!error.is_cancelled());
        // Captured-text helper: open sanitizes the same way.
        let error = captured_transform_text(&harness.run.fs, &outside, Some(1024), None, "files")
            .unwrap_err();
        let message = error.to_string();
        assert!(
            !message.contains(sentinel),
            "captured open leaked sentinel: {message}"
        );
        assert!(!error.is_cancelled());
        // Bounded helper delegates to the same sanitized path.
        let error = bounded_transform_text(&harness.run.fs, &outside, Some(1024), "files")
            .await
            .unwrap_err();
        assert!(!error.to_string().contains(sentinel));
        assert!(!error.is_cancelled());
        // Write helper: an outside target sanitizes instead of echoing.
        let target = camino::Utf8PathBuf::from(format!("/tmp/{sentinel}_write"));
        let error = write_atomic(&harness.run.fs, "files", &target, b"hi", None)
            .await
            .unwrap_err();
        assert!(!error.to_string().contains(sentinel));
        assert!(!error.is_cancelled());
        // Cancellation maps to `Cancelled`, other gateway errors to `Failed`.
        let cancelled = StepError::from_gateway("files", engine::GatewayError::Canceled);
        assert!(cancelled.is_cancelled());
        let denied = StepError::from_gateway(
            "files",
            engine::GatewayError::PathDenied {
                path: camino::Utf8PathBuf::from(format!("/tmp/{sentinel}")),
                workspace: camino::Utf8PathBuf::from("/tmp/workspace"),
            },
        );
        assert!(!denied.is_cancelled());
        assert!(matches!(denied, StepError::Failed { .. }));
    }

    #[tokio::test]
    async fn captured_text_preserves_non_gateway_limit_message() {
        let harness = Harness::new("common-files-limit");
        let path = harness.run.fs.resolve_write("small.txt").unwrap();
        // A limit failure from the opened-handle read is not a gateway
        // error, so its budget message is preserved verbatim.
        std::fs::write(harness.run.workspace.join("small.txt"), b"hello").unwrap();
        let resolved = harness.run.fs.resolve_read("small.txt").unwrap();
        let error = captured_transform_text(&harness.run.fs, &resolved, Some(2), None, "files")
            .unwrap_err();
        assert!(
            error.to_string().contains("exceeds 2 bytes"),
            "limit message must be preserved: {error}"
        );
        assert!(!error.is_cancelled());
        let _ = path;
    }
}
