use crate::file_info::{FileIdentity, file_identity};
use crate::package::ArtifactZipLimits;
use crate::summaries::{run_meta_dir, run_workspace_dir};
use crate::types::ServiceError;
use api::{ApiError, RunEvent};
use camino::{Utf8Path, Utf8PathBuf};
use engine::open_artifact_file;
use model::OutputManifest;
use sha2::{Digest, Sha256};
use std::cell::Cell;
use std::fs::File;
use std::io::{Cursor, Read as _, Write};
use zip::write::SimpleFileOptions;

pub fn read_artifacts_zip(run_dir: &Utf8Path) -> Result<Vec<u8>, ServiceError> {
    read_artifacts_zip_with_limits(run_dir, &ArtifactZipLimits::default())
}

pub fn read_artifacts_zip_with_limits(
    run_dir: &Utf8Path,
    limits: &ArtifactZipLimits,
) -> Result<Vec<u8>, ServiceError> {
    let mut cursor = Cursor::new(Vec::new());
    write_artifacts_zip_stream_with_limits(run_dir, &mut cursor, limits)?;
    Ok(cursor.into_inner())
}

/// Verified manifest entry without an open file. The filesystem path is
/// retained only for bundle output alias preflight, never for reading.
#[derive(Debug, Clone)]
pub struct VerifiedArtifact {
    pub path: String,
    pub fs_path: Utf8PathBuf,
    workspace: Utf8PathBuf,
    identity: Option<FileIdentity>,
    pub bytes: u64,
    pub sha256: String,
}

impl VerifiedArtifact {
    fn reader(&self) -> Result<File, ServiceError> {
        let file = open_artifact_file(&self.workspace, &self.path)?;
        let identity = file
            .metadata()
            .and_then(|metadata| file_identity(&file, &metadata))
            .ok()
            .flatten();
        if identity.is_none() || identity != self.identity {
            return Err(ServiceError::Invalid(format!(
                "artifact `{}` changed after verification",
                self.path
            )));
        }
        Ok(file)
    }
}

pub(crate) fn collect_verified_with_limits(
    run_dir: &Utf8Path,
    limits: &ArtifactZipLimits,
) -> Result<Vec<VerifiedArtifact>, ServiceError> {
    let meta = run_meta_dir(run_dir);
    let file = File::open(meta.join("outputs.json"))?;
    // Standalone workspace exports have no journal or run contract.
    let manifest = if meta.join(engine::JOURNAL_IDENTITY_FILE).try_exists()?
        || meta.join("journal.jsonl").try_exists()?
    {
        let bounds = crate::read_store::ReadStore::resolve_bounds(run_dir)?;
        engine::read_output_manifest_file_with_bounds(file, bounds.output, limits.max_bytes)?
    } else {
        // Standalone workspace exports have no journal or run contract; use
        // the shipped default operational limits explicitly.
        let output = engine::OutputLimits::from_runtime_with_limits(
            &contract::RuntimeLimits::default(),
            &policy::OperationalLimits::default(),
        )
        .map_err(ServiceError::Io)?;
        engine::read_output_manifest_file_with_bounds(file, output, limits.max_bytes)?
    };
    if let Some(limit) = limits.max_entries
        && manifest.artifacts.len() > limit
    {
        return Err(ServiceError::Invalid(format!(
            "artifact entries exceed limit: {} > {limit}",
            manifest.artifacts.len()
        )));
    }
    verify_manifest_artifacts(run_dir, &manifest)
}

/// Checks each manifest artifact's path and on-disk size against the workspace.
pub(crate) fn verify_manifest_artifacts(
    run_dir: &Utf8Path,
    manifest: &OutputManifest,
) -> Result<Vec<VerifiedArtifact>, ServiceError> {
    engine::validate_output_manifest_paths(manifest)?;
    let workspace = run_workspace_dir(run_dir);
    let mut verified = Vec::new();
    for artifact in &manifest.artifacts {
        let file = open_artifact_file(&workspace, &artifact.path)?;
        let metadata = file.metadata()?;
        let bytes = metadata.len();
        if bytes != artifact.bytes {
            return Err(ServiceError::Invalid(format!(
                "artifact `{}` bytes mismatch: manifest={}, actual={bytes}",
                artifact.path, artifact.bytes
            )));
        }
        let identity = file_identity(&file, &metadata).ok().flatten();
        drop(file);
        verified.push(VerifiedArtifact {
            path: artifact.path.clone(),
            fs_path: workspace.join(&artifact.path),
            workspace: workspace.clone(),
            identity,
            bytes,
            sha256: artifact.sha256.clone(),
        });
    }
    Ok(verified)
}

pub(crate) fn check_verified_artifact_hashes(
    verified: &[VerifiedArtifact],
) -> Result<(), ServiceError> {
    for artifact in verified {
        let (actual_sha256, bytes) = files::hash_opened_file_sha256(
            &mut artifact.reader()?,
            Some(artifact.bytes.saturating_add(1)),
            |_| std::io::Error::other("artifact exceeds manifest size"),
        )?;
        if bytes != artifact.bytes || actual_sha256 != artifact.sha256 {
            return Err(ServiceError::Invalid(format!(
                "artifact `{}` sha256 mismatch: manifest={}, actual={actual_sha256}",
                artifact.path, artifact.sha256
            )));
        }
    }
    Ok(())
}

pub fn write_artifacts_zip_stream_with_limits<W: Write>(
    run_dir: &Utf8Path,
    writer: W,
    limits: &ArtifactZipLimits,
) -> Result<(), ServiceError> {
    let verified = collect_verified_with_limits(run_dir, limits)?;
    let total_bytes = verified
        .iter()
        .try_fold(0_u64, |t, a| t.checked_add(a.bytes))
        .ok_or_else(|| ServiceError::Invalid("artifact zip size overflowed".into()))?;
    if let Some(limit) = limits.max_bytes
        && total_bytes > limit
    {
        return Err(ServiceError::Invalid(format!(
            "artifact zip source bytes exceed limit: {total_bytes} > {limit}"
        )));
    }
    let mut directories = std::collections::BTreeMap::new();
    for artifact in &verified {
        let mut parent = Utf8Path::new(&artifact.path).parent();
        while let Some(directory) = parent.filter(|directory| !directory.as_str().is_empty()) {
            directories
                .entry(policy::path_collision_key(directory.as_str()))
                .or_insert_with(|| directory.to_path_buf());
            if limits
                .max_entries
                .is_some_and(|limit| directories.len().saturating_add(verified.len()) > limit)
            {
                return Err(ServiceError::Invalid(
                    "artifact zip entries exceed limit".into(),
                ));
            }
            parent = directory.parent();
        }
    }
    let directories: std::collections::BTreeSet<_> = directories.into_values().collect();
    check_verified_artifact_hashes(&verified)?;
    write_artifact_archive(writer, limits, "artifact zip", |zip| {
        for directory in directories {
            // Synthetic directory entries carry fixed metadata, matching the
            // bundle path. Reading directory metadata from a pathname here
            // could follow a symlink installed after verification and leak
            // the outside directory's mode/mtime.
            zip.add_directory(format!("{directory}/"), bundle_entry_options(true))?;
        }
        for artifact in verified {
            let file = artifact.reader()?;
            let metadata = file.metadata()?;
            let mut file = file.take(artifact.bytes.saturating_add(1));
            zip.start_file(&artifact.path, artifact_zip_options(&metadata)?)?;
            copy_verified_artifact(&mut file, zip, &artifact)?;
        }
        Ok(())
    })
}

// One owner blocks implicit ZIP finalization after any entry-writing failure.
fn write_artifact_archive<W: Write>(
    writer: W,
    limits: &ArtifactZipLimits,
    label: &str,
    write: impl FnOnce(
        &mut zip::ZipWriter<zip::write::StreamWriter<CountingWriter<W>>>,
    ) -> Result<(), ServiceError>,
) -> Result<(), ServiceError> {
    let mut zip = zip::ZipWriter::new_stream(CountingWriter::new(writer, limits.max_bytes));
    if let Err(error) = write(&mut zip) {
        if let Some(writer) = zip.get_ref() {
            writer.get_ref().aborted.set(true);
        }
        let (cause, failure_kind, os_code) = error.diagnostic_fields();
        tracing::warn!(
            diagnostic_code = "streamed_archive_write_failed",
            operation = "write_archive_entries",
            object = label,
            cause, failure_kind = ?failure_kind, os_code = ?os_code,
            "streamed archive write failed; archive aborted"
        );
        // Convert ZIP I/O only after capturing the original kind and OS code.
        return Err(match error {
            ServiceError::Zip(error) => artifact_zip_error(error),
            other => other,
        });
    }
    let writer = zip.finish().map_err(artifact_zip_error)?.into_inner();
    if let Some(limit) = writer.limit.filter(|_| writer.exceeded) {
        return Err(ServiceError::Invalid(format!(
            "{label} output exceeds {limit} bytes"
        )));
    }
    Ok(())
}

fn artifact_zip_error(error: zip::result::ZipError) -> ServiceError {
    match error {
        zip::result::ZipError::Io(error) => ServiceError::Invalid(error.to_string()),
        error => ServiceError::Zip(error),
    }
}

impl crate::types::RunBundleParts {
    /// Refuse a bundle output that aliases a source file. Preflight only.
    pub fn validate_output_path(&self, output: &Utf8Path) -> Result<(), ServiceError> {
        let meta = [
            "journal.jsonl",
            "audit.jsonl",
            "outputs.json",
            "invalidation.json",
        ]
        .map(|name| self.journal.with_file_name(name));
        for source in meta.iter().chain(self.verified.iter().map(|a| &a.fs_path)) {
            match same_file::is_same_file(output.as_std_path(), source.as_std_path()) {
                Ok(true) => {
                    return Err(ServiceError::Invalid(format!(
                        "bundle output `{output}` aliases source `{source}`"
                    )));
                }
                Ok(false) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
        }
        Ok(())
    }
}

/// Recheck prepared admission against caller limits, then stream pinned lengths.
pub fn write_run_bundle_stream_with_limits<W: Write>(
    parts: &crate::types::RunBundleParts,
    writer: W,
    limits: &ArtifactZipLimits,
) -> Result<(), ServiceError> {
    check_bundle_limits(parts.source_bytes, parts.entry_count, limits)?;
    write_artifact_archive(writer, limits, "run bundle", |zip| {
        let mut metas = vec![
            ("snapshot.json", &parts.snapshot_bytes),
            ("inputs.json", &parts.inputs_bytes),
        ];
        if let Some(bytes) = &parts.outputs_bytes {
            metas.push(("outputs.json", bytes));
        }
        for (name, bytes) in metas {
            zip.start_file(name, bundle_entry_options(false))?;
            zip.write_all(bytes)?;
        }
        for (name, path, len) in
            std::iter::once(("journal", parts.journal.clone(), parts.journal_len)).chain(
                parts
                    .audit_len
                    .map(|len| ("audit", parts.journal.with_file_name("audit.jsonl"), len)),
            )
        {
            zip.start_file(format!("{name}.jsonl"), bundle_entry_options(false))?;
            let mut src = File::open(path)?.take(len);
            if std::io::copy(&mut src, zip)? != len {
                return Err(short_archive_source(name));
            }
        }
        for dir in &parts.directories {
            zip.add_directory(format!("{dir}/"), bundle_entry_options(true))?;
        }
        for artifact in &parts.verified {
            let mut src = artifact.reader()?.take(artifact.bytes);
            zip.start_file(
                format!("artifacts/{}", artifact.path),
                bundle_entry_options(false),
            )?;
            copy_verified_artifact(&mut src, zip, artifact)?;
        }
        Ok(())
    })
}

fn short_archive_source(name: &str) -> ServiceError {
    let detail = format!("{name} shorter than prepared length");
    std::io::Error::new(std::io::ErrorKind::UnexpectedEof, detail).into()
}

fn copy_verified_artifact<W: Write>(
    mut src: impl std::io::Read,
    zip: &mut zip::ZipWriter<zip::write::StreamWriter<CountingWriter<W>>>,
    artifact: &VerifiedArtifact,
) -> Result<(), ServiceError> {
    let mut hash = Sha256::new();
    let mut copied = 0_u64;
    let mut buffer = [0; 8192];
    loop {
        let count = match src.read(&mut buffer) {
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            result => result?,
        };
        if count == 0 {
            break;
        }
        zip.write_all(&buffer[..count])?;
        hash.update(&buffer[..count]);
        copied += count as u64;
    }
    if copied < artifact.bytes {
        return Err(short_archive_source("artifact"));
    }
    if copied != artifact.bytes || hex::encode(hash.finalize()) != artifact.sha256 {
        return Err(ServiceError::Invalid(
            "streamed artifact bytes mismatch or sha256 mismatch".into(),
        ));
    }
    Ok(())
}

pub(crate) fn json_size<T: serde::Serialize>(value: &T) -> Result<u64, ServiceError> {
    let mut out = CountingWriter::new(std::io::sink(), None);
    serde_json::to_writer_pretty(&mut out, value)?;
    Ok(out.written)
}

pub(crate) fn check_bundle_limits(
    bytes: u64,
    entries: usize,
    limits: &ArtifactZipLimits,
) -> Result<(), ServiceError> {
    if let Some(limit) = limits.max_bytes
        && bytes > limit
    {
        return Err(ServiceError::TooLarge {
            actual: usize::try_from(bytes)
                .map_err(|_| ServiceError::Invalid("bundle size overflow".into()))?,
            limit: usize::try_from(limit)
                .map_err(|_| ServiceError::Invalid("bundle limit overflow".into()))?,
        });
    }
    if limits.max_entries.is_some_and(|limit| entries > limit) {
        return Err(ServiceError::ArtifactEntries);
    }
    Ok(())
}

pub(crate) struct CountingWriter<W> {
    pub(crate) inner: W,
    pub(crate) written: u64,
    limit: Option<u64>,
    pub(crate) exceeded: bool,
    aborted: Cell<bool>,
}

impl<W> CountingWriter<W> {
    pub(crate) fn new(inner: W, limit: Option<u64>) -> Self {
        Self {
            inner,
            written: 0,
            limit,
            exceeded: false,
            aborted: Cell::new(false),
        }
    }
}

impl<W: Write> Write for CountingWriter<W> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        // Stay aborted unless the entire operation succeeds, including finish writes.
        if self.aborted.replace(true) {
            return Err(std::io::Error::other("artifact archive aborted"));
        }
        let remaining = match self.limit {
            Some(limit) => usize::try_from(limit.saturating_sub(self.written))
                .map_err(|_| std::io::Error::other("artifact zip output size overflowed"))?
                .min(bytes.len()),
            None => bytes.len(),
        };
        self.inner.write_all(&bytes[..remaining])?;
        self.written = self
            .written
            .checked_add(bytes.len() as u64)
            .ok_or_else(|| std::io::Error::other("artifact zip output size overflowed"))?;
        self.exceeded |= remaining < bytes.len();
        self.aborted.set(false);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        if self.aborted.replace(true) {
            return Err(std::io::Error::other("artifact archive aborted"));
        }
        self.inner.flush()?;
        self.aborted.set(false);
        Ok(())
    }
}

/// Explicit zip options for a file artifact, built from the metadata of its
/// pinned handle. Unix file modes come from the source file itself; no path
/// relies on the zip default and no platform synthesizes a different readonly
/// fallback: every entry declares its mode explicitly (E15). Synthetic
/// directory entries use `bundle_entry_options` instead and never consult a
/// workspace pathname.
fn artifact_zip_options(metadata: &std::fs::Metadata) -> Result<SimpleFileOptions, ServiceError> {
    // Share the explicit platform/compression defaults, then apply source metadata.
    let modified = jiff::Timestamp::try_from(metadata.modified()?).map_err(|error| {
        ServiceError::Invalid(format!(
            "artifact modification time is not a valid timestamp: {error}"
        ))
    })?;
    let modified = jiff::tz::Offset::UTC.to_datetime(modified);
    let modified = zip::DateTime::try_from(modified).map_err(|error| {
        ServiceError::Invalid(format!(
            "artifact modification time is not representable in ZIP: {error}"
        ))
    })?;
    let options = bundle_entry_options(false).last_modified_time(modified);
    #[cfg(unix)]
    let mode = {
        use std::os::unix::fs::PermissionsExt as _;
        let mode = metadata.permissions().mode() & 0o777;
        if mode == 0 {
            return Err(ServiceError::Invalid(
                "artifact file mode is zero; refusing to archive a modeless entry".into(),
            ));
        }
        mode
    };
    // No silent default: non-Unix metadata carries no Unix mode, so
    // declare the entry mode from the readonly bit instead of letting the
    // zip writer synthesize one (E15).
    #[cfg(not(unix))]
    let mode = if metadata.permissions().readonly() {
        0o444
    } else {
        0o644
    };
    Ok(options.unix_permissions(mode))
}

/// Fixed zip options for synthesized bundle entries (no source file metadata).
/// The mode is always explicit (0o755 for directories, 0o644 for files) on
/// every platform: callers must not rely on zip defaults or platform
/// readonly synthesis (E15).
fn bundle_entry_options(directory: bool) -> SimpleFileOptions {
    let compression = if directory {
        zip::CompressionMethod::Stored
    } else {
        zip::CompressionMethod::Deflated
    };
    SimpleFileOptions::default()
        .system(zip::System::Unix)
        .compression_method(compression)
        .unix_permissions(if directory { 0o755 } else { 0o644 })
}

pub(crate) fn api_internal(error: impl std::fmt::Display) -> ApiError {
    ApiError::internal(error.to_string())
}

/// Whether every live event is present in durable journal truth.
///
/// `(seq, kind)` identifies an event. The journal is authoritative for both
/// content and order, so a live tail only has to be a subset of it: the writer
/// appends before broadcasting, and a resumed direct run broadcasts only its
/// own new events while the journal also holds the earlier execution. Offset
/// and order in the live tail are therefore not evidence of divergence; a
/// live event with no durable counterpart is.
pub(crate) fn event_stream_matches_journal(collected: &[RunEvent], journal: &[RunEvent]) -> bool {
    let durable: std::collections::HashSet<(u64, &str)> = journal
        .iter()
        .map(|event| (event.seq, event.kind.as_str()))
        .collect();
    collected
        .iter()
        .all(|event| durable.contains(&(event.seq, event.kind.as_str())))
}

/// Resolves a direct run's live tail against the journal, the authoritative
/// source of every durable event. Empty, lagged, and wholly durable tails
/// converge onto the journal; `None` means an event was streamed without ever
/// reaching the journal, so the run must fail instead of trusting one side.
pub(crate) fn accepted_direct_events(
    collected: Vec<RunEvent>,
    journal: Vec<RunEvent>,
) -> Option<Vec<RunEvent>> {
    let converged = collected.is_empty()
        || collected.iter().any(|event| event.kind == "lagged")
        || event_stream_matches_journal(&collected, &journal);
    converged.then_some(journal)
}

#[test]
fn archive_zip_io_diagnostic_precedes_public_error_conversion() {
    let diagnostics = crate::tests::cancel_observation::ObservationDiagnostics::default();
    let _subscriber = tracing::subscriber::set_default(diagnostics.clone());
    let io = std::io::Error::from_raw_os_error(5);
    let kind = io.kind();
    let detail = io.to_string();
    let error = write_artifact_archive(
        std::io::sink(),
        &ArtifactZipLimits::default(),
        "artifact zip",
        |_| Err(zip::result::ZipError::Io(io).into()),
    )
    .unwrap_err();
    assert!(matches!(error, ServiceError::Invalid(message) if message == detail));
    let events = diagnostics.0.lock().unwrap();
    let warning = &events[0];
    assert!(warning.contains("streamed_archive_write_failed"));
    assert!(warning.contains(&format!("failure_kind=Some({kind:?})")));
    assert!(warning.contains("os_code=Some(5)"));
    assert!(!warning.contains(&detail));
}

#[cfg(test)]
mod event_stream_convergence_tests {
    use super::{accepted_direct_events, event_stream_matches_journal};
    use api::RunEvent;
    use serde_json::json;

    fn event(seq: u64, kind: &str) -> RunEvent {
        serde_json::from_value(json!({
            "seq": seq,
            "ts": "2026-01-01T00:00:00Z",
            "run_id": "test-run",
            "trace_id": "test-trace",
            "span_id": "test-span",
            "kind": kind,
            "data": {},
        }))
        .expect("test event should decode")
    }

    fn coords(events: &[RunEvent]) -> Vec<(u64, String)> {
        events
            .iter()
            .map(|event| (event.seq, event.kind.clone()))
            .collect()
    }

    fn assert_resolves_to(input: Vec<RunEvent>, journal: &[RunEvent]) {
        let resolved = accepted_direct_events(input, journal.to_vec())
            .expect("live tail should converge onto the journal");
        assert_eq!(coords(&resolved), coords(journal));
    }

    #[test]
    fn collected_prefix_accepts_journal_tail() {
        // The CI race: the last append reached the journal before the
        // broadcast drained, so the live tail stops one event early.
        let collected = vec![event(1, "stream_open"), event(2, "stream_delta")];
        let journal = vec![
            event(1, "stream_open"),
            event(2, "stream_delta"),
            event(3, "stream_close"),
        ];

        assert!(event_stream_matches_journal(&collected, &journal));
        assert_resolves_to(collected, &journal);
    }

    #[test]
    fn conflicting_event_at_same_position_is_divergence() {
        let collected = vec![event(1, "stream_open"), event(2, "stream_delta")];
        let journal = vec![event(1, "stream_open"), event(2, "stream_close")];

        assert!(!event_stream_matches_journal(&collected, &journal));
        assert!(
            accepted_direct_events(collected, journal).is_none(),
            "a conflicting event at the same position must still fail the run"
        );
    }

    #[test]
    fn event_absent_from_journal_is_divergence() {
        let collected = vec![event(1, "stream_open"), event(2, "stream_delta")];
        let journal = vec![event(1, "stream_open")];

        assert!(!event_stream_matches_journal(&collected, &journal));
        assert!(accepted_direct_events(collected, journal).is_none());
    }

    #[test]
    fn same_kinds_with_different_seq_is_divergence() {
        let collected = vec![event(1, "stream_open"), event(3, "stream_delta")];
        let journal = vec![event(1, "stream_open"), event(2, "stream_delta")];

        assert!(!event_stream_matches_journal(&collected, &journal));
        assert!(accepted_direct_events(collected, journal).is_none());
    }

    #[test]
    fn full_equality_converges() {
        let collected = vec![event(1, "stream_open"), event(2, "stream_close")];
        let journal = collected.clone();

        assert!(event_stream_matches_journal(&collected, &journal));
        assert_resolves_to(collected, &journal);
    }

    #[test]
    fn empty_collected_converges() {
        let journal = vec![event(1, "stream_open"), event(2, "stream_close")];

        assert!(event_stream_matches_journal(&[], &journal));
        assert_resolves_to(Vec::new(), &journal);
    }

    #[test]
    fn resumed_tail_is_suffix_of_journal() {
        // A resumed direct run only broadcasts the events it appended; the
        // journal still holds the earlier execution's events. The live tail
        // is a suffix, not a prefix, and must still converge onto the journal.
        let journal = vec![
            event(1, "stream_open"),
            event(2, "stream_close"),
            event(3, "stream_open"),
            event(4, "stream_delta"),
            event(5, "stream_close"),
        ];
        let collected = vec![
            event(3, "stream_open"),
            event(4, "stream_delta"),
            event(5, "stream_close"),
        ];

        assert!(event_stream_matches_journal(&collected, &journal));
        assert_resolves_to(collected, &journal);
    }

    #[test]
    fn lagged_tail_converges_to_journal() {
        let journal = vec![event(1, "stream_open"), event(2, "stream_close")];
        let collected = vec![event(1, "stream_open"), RunEvent::lagged("test-run", 9)];

        assert_resolves_to(collected, &journal);
    }
}
