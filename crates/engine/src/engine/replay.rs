use crate::{FilePin, JournalWriter, NodeOutcome, OutputLimits, RunState, StepError};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use super::checkpoint::{CheckpointAccounting, hash_file_bounded, is_symlink_no_follow};
use super::types::{EngineError, RunContext, io_failure_kind};

#[derive(Debug)]
pub(crate) struct JournalReplay {
    pub(crate) steps: BTreeMap<String, ReplayedStep>,
    pub(crate) state: RunState,
}

#[derive(Debug, Clone)]
pub(crate) struct ReplayedStep {
    pub(crate) status: String,
    pub(crate) output: Option<Value>,
    pub(crate) files: Vec<FilePin>,
}

impl JournalReplay {
    pub(crate) fn from_state(state: RunState) -> Self {
        let steps = state
            .nodes
            .iter()
            .filter_map(|(path, outcome)| match outcome {
                NodeOutcome::Success { output, files } => Some((
                    path.as_str().to_string(),
                    ReplayedStep {
                        status: "success".into(),
                        output: output.clone(),
                        files: files.clone(),
                    },
                )),
                NodeOutcome::Skipped { .. } | NodeOutcome::Failed { .. } => None,
            })
            .collect();
        Self { steps, state }
    }

    pub(crate) fn verify_files(
        &self,
        workspace: &camino::Utf8Path,
        metadata: &camino::Utf8Path,
        limits: OutputLimits,
        accounting: &Arc<Mutex<CheckpointAccounting>>,
    ) -> Result<BTreeMap<String, String>, EngineError> {
        // One collection walk over successful steps and historical pins
        // builds the deduplicated blob set, the workspace-projection set,
        // and the success set together (E06). Verification then runs in two
        // passes over those sets (blobs, then workspace projections);
        // Failed-only paths and successful-step pins both contribute blob
        // requirements; the deduplicated union is verified exactly once per
        // digest (digest-unit dedup via the in-memory cache below, not once
        // per path-revision pair). Node iteration order is irrelevant under
        // this rule.
        // Single-handle semantics (E06): every file is opened once with
        // `O_NOFOLLOW`, validated via `fstat` as a regular file, read FROM
        // THAT FD, hashed over THOSE bytes, compared to the pin, and those
        // bytes (via their digest/count) are what the caller uses — never a
        // second open/hash of the same source. The parent walk below is a
        // pre-check only; the leaf `O_NOFOLLOW` open is authoritative. A
        // parent swapped between walk and open can still redirect the open;
        // deployments with untrusted concurrent workspace writers must
        // isolate the workspace (Unix handle isolation in the gateway path)
        // and must not rely on this pre-check alone. Non-Unix is pre+post
        // best-effort (see `files::open_read_nofollow`).
        // Residual verify-to-use window (E06): verification pins the digest
        // at verify time, but a non-cooperative writer can replace workspace
        // bytes before a later step uses them; that window is outside the
        // guaranteed boundary and relies on gateway plus operational
        // isolation above.
        // Handoff (E06): the returned map threads verified workspace
        // digests to the caller (`materialize_file_inputs_with_preverified`)
        // so it must not re-hash the same source. `run_dirs` (FOREIGN)
        // double-hashing and copy-follows remain foreign; this side
        // eliminates its own duplication via this map.
        // Invariant (E06): the latest revision per path is decided by
        // journal order, never by iteration order. All pins are collected
        // into order-independent sets first (see below), so `BTreeMap`
        // traversal order cannot affect which revision wins.
        let mut successful_paths: BTreeSet<camino::Utf8PathBuf> = BTreeSet::new();
        let mut blobs: BTreeSet<(camino::Utf8PathBuf, String)> = BTreeSet::new();
        let mut paths: BTreeSet<camino::Utf8PathBuf> = BTreeSet::new();
        for step in self.steps.values() {
            for pin in &step.files {
                successful_paths.insert(pin.path.clone());
                blobs.insert((pin.path.clone(), pin.sha256.clone()));
                paths.insert(pin.path.clone());
            }
        }
        for (path, digests) in &self.state.historical_file_pins {
            let path = camino::Utf8PathBuf::from(path);
            paths.insert(path.clone());
            for digest in digests {
                blobs.insert((path.clone(), digest.clone()));
            }
        }
        for path in &self.state.removed_files {
            paths.insert(camino::Utf8PathBuf::from(path));
        }
        for path in self.state.latest_file_pins.keys() {
            paths.insert(camino::Utf8PathBuf::from(path));
        }
        // The latest pin value itself is an explicit blob requirement: do
        // not rely on the fold invariant that latest is always a subset of
        // historical (E06). A journal that names a latest revision without
        // its blob must fail closed here.
        for (path, digest) in &self.state.latest_file_pins {
            blobs.insert((camino::Utf8PathBuf::from(path), digest.clone()));
        }
        for path in &paths {
            // Fork journals and workspace writes share one safety rule:
            // absolute or traversing paths are never resumable.
            if path.is_absolute() || !policy::is_safe_relative_path(path.as_str()) {
                return Err(EngineError::Failed(format!(
                    "cannot safely resume: journal contains unsafe output path `{path}`"
                )));
            }
        }
        policy::path::validate_path_tree_set(
            self.state
                .latest_file_pins
                .keys()
                .map(|p| (p.as_str(), false)),
        )?;
        // Per-digest in-memory cache for this resume: the same immutable
        // blob is hashed once even when many paths or revisions name it
        // (E06). The cache holds digests verified during this call only.
        let blob_limit = per_blob_verification_limit(limits);
        let mut verified_digests: HashSet<String> = HashSet::new();
        for (path, digest) in &blobs {
            if !verified_digests.contains(digest) {
                verify_pinned_blob(metadata, path, digest, blob_limit)?;
                verified_digests.insert(digest.clone());
            }
        }
        // Verified workspace digests threaded to the caller to avoid a
        // second open/hash of the same source (E06 handoff).
        let mut preverified: BTreeMap<String, String> = BTreeMap::new();
        for path in &paths {
            let removed = self.state.removed_files.contains(path.as_str());
            let successful = successful_paths.contains(path);
            let has_latest_pin = self.state.latest_file_pins.contains_key(path.as_str());
            // Blobs are always verified, but the workspace projection is
            // only required for paths a successful step produced or a
            // latest pin names: requiring it for failed-only revisions
            // would reject a legitimate resume, while skipping a named
            // latest pin would accept a phantom revision (E06). Recorded
            // removals instead require an absent workspace projection.
            if !successful && !has_latest_pin && !removed {
                // Fail-closed for failed-only workspace bytes (E06): a
                // failed step replays from its verified blob, but stray
                // workspace bytes that match no journaled revision are
                // tampering, not irrelevant. When the file is absent the
                // revision verifies by blob alone; when present its bytes
                // must match a historical digest, otherwise the file is
                // quarantined aside and resume is refused.
                // Single-handle: no separate existence probe before the
                // hash. The parent walk is the pre-check, the `O_NOFOLLOW`
                // open inside `hash_file_bounded` is authoritative, and `NotFound`
                // from that single open reads as absent-ok (E06).
                let candidate = workspace.join(path);
                reject_symlinked_workspace_path(workspace, &candidate).map_err(|error| {
                    EngineError::Failed(format!(
                        "cannot safely resume: output `{path}` is not a directly rooted regular file: {error}"
                    ))
                })?;
                let digest = match hash_file_bounded(&candidate, blob_limit) {
                    Ok(Some(digest)) => digest,
                    Ok(None) => {
                        let bound = match blob_limit {
                            Some(limit) => format!(
                                "exceeds its historical per-blob verification bound of {limit} bytes"
                            ),
                            None => "has an unrepresentable byte count".to_owned(),
                        };
                        return Err(EngineError::Failed(format!(
                            "cannot safely resume: output `{path}` {bound}"
                        )));
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(error) => {
                        return Err(EngineError::Failed(format!(
                            "cannot safely resume: output `{path}` is unreadable: {error}"
                        )));
                    }
                };
                let Some(digests) = self.state.historical_file_pins.get(path.as_str()) else {
                    quarantine_workspace_file(metadata, path, &candidate);
                    return Err(EngineError::Failed(format!(
                        "cannot safely resume: output `{path}` has workspace bytes without a journaled revision; quarantined"
                    )));
                };
                if !digests.contains(&digest.sha256) {
                    quarantine_workspace_file(metadata, path, &candidate);
                    return Err(EngineError::Failed(format!(
                        "cannot safely resume: output `{path}` does not match any journaled revision (got {}); quarantined",
                        digest.sha256
                    )));
                }
                // Thread the verified historical digest for the file-input
                // handoff (E06): the caller reuses it without re-hashing.
                preverified.insert(path.to_string(), digest.sha256.clone());
                continue;
            }
            let candidate = workspace.join(path);
            // The workspace projection follows the same symlink standard as
            // the blob side: a terminal symlink or any symlinked parent
            // between the workspace root and the file is planted tampering
            // and refuses resume (E06). The parent walk and the hash open
            // are separate syscalls: the walk is a pre-check, the leaf
            // open with O_NOFOLLOW is authoritative. A parent swapped
            // between walk and open can still redirect the open; deployments
            // with untrusted concurrent workspace writers must isolate the
            // workspace (Unix handle isolation in the gateway path) and must
            // not rely on this pre-check alone.
            reject_symlinked_workspace_path(workspace, &candidate).map_err(|error| {
                EngineError::Failed(format!(
                    "cannot safely resume: output `{path}` is not a directly rooted regular file: {error}"
                ))
            })?;
            if removed {
                match std::fs::symlink_metadata(&candidate) {
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                    _ => {
                        return Err(EngineError::Failed(format!(
                            "cannot safely resume: removed output `{path}` is not absent"
                        )));
                    }
                }
            }
            let mut accounting_guard = accounting.lock().map_err(|error| {
                EngineError::Failed(format!(
                    "cannot safely resume: checkpoint accounting lock for `{path}` was poisoned: {error}"
                ))
            })?;
            let remaining = accounting_guard.remaining_total_bytes(path, limits)?;
            let aggregate_bound = match (limits.file_bytes, remaining) {
                (None, Some(remaining)) => Some(remaining),
                (Some(file_limit), Some(remaining)) if remaining < file_limit => Some(remaining),
                _ => None,
            };
            let hash_limit = aggregate_bound.or(limits.file_bytes);
            let digest = match hash_file_bounded(&candidate, hash_limit) {
                Ok(Some(digest)) => digest,
                Ok(None) => {
                    let bound = match aggregate_bound {
                        Some(remaining) => format!(
                            "exceeds the remaining aggregate output allowance of {remaining} bytes"
                        ),
                        None => match limits.file_bytes {
                            Some(limit) => {
                                format!("exceeds the per-file output limit of {limit} bytes")
                            }
                            None => "has an unrepresentable byte count".to_owned(),
                        },
                    };
                    return Err(EngineError::Failed(format!(
                        "cannot safely resume: output `{path}` {bound}"
                    )));
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    return Err(EngineError::Failed(format!(
                        "cannot safely resume: output `{path}` is missing: {error}"
                    )));
                }
                Err(error) => {
                    return Err(EngineError::Failed(format!(
                        "cannot safely resume: output `{path}` is unreadable: {error}"
                    )));
                }
            };
            match self.state.latest_file_pins.get(path.as_str()) {
                // The workspace must project the latest pinned revision;
                // matching an older revision is a rollback (rewind), not
                // corruption and not a resume. It carries the explicit
                // Rewound variant so operators can tell it apart (E06).
                Some(expected) => {
                    if &digest.sha256 != expected {
                        drop(accounting_guard);
                        quarantine_workspace_file(metadata, path, &candidate);
                        return Err(EngineError::Rewound(format!(
                            "cannot safely resume: output `{path}` does not match its latest pinned revision {expected} (got {}); quarantined",
                            digest.sha256
                        )));
                    }
                }
                // A successful step that pinned this path always records the
                // latest revision; missing bookkeeping is corruption.
                None => {
                    return Err(EngineError::Failed(format!(
                        "cannot safely resume: output `{path}` has no recorded latest pin"
                    )));
                }
            }
            accounting_guard.record(path, digest.bytes, limits)?;
            drop(accounting_guard);
            // Thread the verified digest to the caller so file-input
            // materialization reuses THOSE bytes without a second open.
            preverified.insert(path.to_string(), digest.sha256.clone());
        }
        // Failed-only present files already threaded their digest via `preverified` above.
        Ok(preverified)
    }
}

/// Moves a mismatched workspace file aside under the run metadata
/// quarantine directory so it can neither influence a later resume nor be
/// silently left in place after a fail-closed refusal (E06). Best-effort:
/// a quarantine failure never masks the original refusal.
/// Quarantine-parent pinning (E06): the parent is created then verified
/// post-create with `symlink_metadata` fail-closed. On Unix the ideal is
/// `O_NOFOLLOW` open + `mkdirat` semantics; the portable minimum here
/// verifies every component from the metadata root to the quarantine parent
/// is not a symlink after `create_dir_all`, and refuses the move (leaving
/// the original in place with a warn) when it is.
fn quarantine_workspace_file(
    metadata: &camino::Utf8Path,
    path: &camino::Utf8Path,
    candidate: &camino::Utf8Path,
) {
    // Keep the stable code; local logs add operation, sanitized host paths, the
    // typed OS cause, and the OS error display as `cause`. Never log file bytes
    // or generator text.
    let quarantine = metadata.join("quarantine").join(path);
    if let Some(parent) = quarantine.parent()
        && let Err(error) = std::fs::create_dir_all(parent.as_std_path())
    {
        tracing::warn!(
            diagnostic_code = "workspace_quarantine_parent_create_failed",
            operation = "workspace_quarantine",
            candidate = %policy::sanitize_diagnostic_value(candidate.as_str()),
            quarantine = %policy::sanitize_diagnostic_value(quarantine.as_str()),
            metadata = %policy::sanitize_diagnostic_value(metadata.as_str()),
            failure_kind = io_failure_kind(error.kind()),
            os_code = ?error.raw_os_error(),
            cause = %error,
            "workspace quarantine parent creation failed; the mismatched file was left in place"
        );
        return;
    }
    // Post-create pin: every component from the metadata root to the
    // quarantine parent must not be a symlink; otherwise the move could be
    // redirected outside the run metadata dir (E06).
    if let Some(parent) = quarantine.parent()
        && let Err(error) = reject_symlinked_workspace_path(metadata, parent)
    {
        tracing::warn!(
            diagnostic_code = "workspace_quarantine_parent_check_failed",
            operation = "workspace_quarantine",
            candidate = %policy::sanitize_diagnostic_value(candidate.as_str()),
            quarantine = %policy::sanitize_diagnostic_value(quarantine.as_str()),
            metadata = %policy::sanitize_diagnostic_value(metadata.as_str()),
            failure_kind = io_failure_kind(error.kind()),
            os_code = ?error.raw_os_error(),
            "workspace quarantine parent check failed; the mismatched file was left in place"
        );
        return;
    }
    if std::fs::rename(candidate.as_std_path(), quarantine.as_std_path()).is_err() {
        // A rename across filesystems or over an existing quarantine entry
        // falls back to copy-then-remove; every failure is best-effort.
        match std::fs::copy(candidate.as_std_path(), quarantine.as_std_path()) {
            Ok(_) => {
                let _ = std::fs::remove_file(candidate.as_std_path());
            }
            Err(error) => {
                // Operational note (E06): the mismatched bytes stay in place, so
                // every later resume re-detects and re-refuses them — noisy but
                // fail-closed. Remove or restore the file out of band to stop
                // the repeat refusals; never hand-edit it into a different
                // tampered shape.
                tracing::warn!(
                    diagnostic_code = "workspace_quarantine_failed",
                    operation = "workspace_quarantine",
                            candidate = %policy::sanitize_diagnostic_value(candidate.as_str()),
                    quarantine = %policy::sanitize_diagnostic_value(quarantine.as_str()),
                    metadata = %policy::sanitize_diagnostic_value(metadata.as_str()),
                    failure_kind = io_failure_kind(error.kind()),
                    os_code = ?error.raw_os_error(),
                    cause = %error,
                    "workspace quarantine failed; the mismatched file was left in place"
                );
            }
        }
    }
}

/// Rejects a workspace candidate whose terminal component or any parent
/// strictly inside the workspace is a symlink. Only the workspace-relative
/// prefix is walked (top-down from the workspace root): ancestors above the
/// root (for example a symlinked `/var` on macOS) belong to the platform,
/// not to the run, and the run setup already anchors on the canonical root.
/// Inspection failures fail closed: an unreadable path is refused, never
/// treated as safe (E06).
fn reject_symlinked_workspace_path(
    workspace: &camino::Utf8Path,
    candidate: &camino::Utf8Path,
) -> Result<(), std::io::Error> {
    if is_symlink_no_follow(candidate)? {
        return Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            format!("`{candidate}` is a symbolic link"),
        ));
    }
    let relative = candidate.strip_prefix(workspace).map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            format!("`{candidate}` is outside the workspace"),
        )
    })?;
    let Some(parent) = relative.parent() else {
        return Ok(());
    };
    let mut current = workspace.to_path_buf();
    for component in parent.components() {
        let camino::Utf8Component::Normal(part) = component else {
            return Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                format!("`{candidate}` is outside the workspace"),
            ));
        };
        current = current.join(part);
        if is_symlink_no_follow(&current)? {
            return Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                format!("parent `{current}` of `{candidate}` is a symbolic link"),
            ));
        }
    }
    Ok(())
}

// Historical revisions are bounded one blob at a time; only latest paths
// consume the live aggregate allowance below.
fn per_blob_verification_limit(limits: OutputLimits) -> Option<u64> {
    match (limits.file_bytes, limits.total_bytes) {
        (Some(file), Some(total)) => Some(file.min(total)),
        (Some(file), None) => Some(file),
        (None, Some(total)) => Some(total),
        (None, None) => None,
    }
}

/// Verifies a historical revision against its immutable checkpoint blob.
/// Every current writer stores the blob with the pin, so a missing blob is
/// corruption rather than a resumable state (E06).
fn verify_pinned_blob(
    metadata: &camino::Utf8Path,
    path: &camino::Utf8Path,
    sha256: &str,
    file_limit: Option<u64>,
) -> Result<(), EngineError> {
    // Blob digests name store paths: validate hex shape before any stat so
    // a malformed journal pin cannot probe arbitrary paths (E06).
    if sha256.len() != 64 || !sha256.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(EngineError::Failed(format!(
            "cannot safely resume: historical blob for `{path}` has a malformed sha256 digest"
        )));
    }
    let blob = metadata.join("checkpoint-blobs").join(sha256);
    // A symlink inside the blob store is never followed: it can only be
    // planted tampering, and resolving it could escape the store (E06).
    // Both the leaf and every parent strictly inside the metadata dir are
    // inspected so a swapped parent cannot redirect the blob read.
    // Inspection failures propagate with context instead of reading as
    // absent: an unreadable blob path refuses resume (E06).
    reject_symlinked_workspace_path(metadata, &blob).map_err(|error| {
        EngineError::Failed(format!(
            "cannot safely resume: historical blob for `{path}` is not a directly rooted regular file: {error}"
        ))
    })?;
    let digest = hash_file_bounded(&blob, file_limit)
        .map_err(|error| {
            // A permission (or other non-NotFound) failure is unreadable, not
            // missing: conflating them would misdirect the operator toward
            // restoring a blob that is present but inaccessible (E06).
            if error.kind() == std::io::ErrorKind::NotFound {
                EngineError::Failed(format!(
                    "cannot safely resume: historical blob for `{path}` is missing: {error}"
                ))
            } else {
                EngineError::Failed(format!(
                    "cannot safely resume: historical blob for `{path}` is unreadable: {error}"
                ))
            }
        })?
        .ok_or_else(|| match file_limit {
            Some(limit) => EngineError::Failed(format!(
                "cannot safely resume: historical blob for `{path}` exceeds its per-blob verification bound of {limit} bytes"
            )),
            None => EngineError::Failed(format!(
                "cannot safely resume: historical blob for `{path}` has an unrepresentable byte count"
            )),
        })?;
    if digest.sha256 != sha256 {
        return Err(EngineError::Failed(format!(
            "cannot safely resume: historical blob for `{path}` was tampered (expected {sha256}, got {})",
            digest.sha256
        )));
    }
    Ok(())
}

#[derive(Clone, Copy)]
pub(crate) struct ExecutionEnv<'a> {
    pub(crate) context: &'a RunContext,
    pub(crate) journal: &'a JournalWriter,
}

#[derive(Clone)]
pub(crate) struct BudgetTracker {
    pub(crate) max_total_steps: usize,
    pub(crate) executed_steps: Arc<AtomicUsize>,
}

impl BudgetTracker {
    pub(crate) fn new(max_total_steps: usize, executed_steps: usize) -> Self {
        Self {
            max_total_steps: max_total_steps.max(1),
            executed_steps: Arc::new(AtomicUsize::new(executed_steps)),
        }
    }

    pub(crate) fn consume(&self, node: &str) -> Result<(), StepError> {
        self.executed_steps
            .try_update(Ordering::AcqRel, Ordering::Acquire, |executed| {
                (executed < self.max_total_steps).then_some(executed.saturating_add(1))
            })
            .map(|_| ())
            .map_err(|executed| StepError::GlobalStepBudgetExceeded {
                node: node.into(),
                used: executed as u64,
                allowed: self.max_total_steps as u64,
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{NodeOutcome, RunState};
    use camino::Utf8PathBuf;
    use contract::RuntimeLimits;
    use model::NodePath;
    use sha2::{Digest as _, Sha256};

    fn digest(bytes: &[u8]) -> String {
        hex::encode(Sha256::digest(bytes))
    }

    /// The directory layout every `verify_files` test projects into: a
    /// workspace, a metadata directory, and the checkpoint blob store
    /// under the metadata directory. `label` names the run so a leftover
    /// from a crashed test stays identifiable, and the uuid keeps two
    /// concurrent runs of the same test apart.
    struct ReplayDirs {
        root: std::path::PathBuf,
        workspace: Utf8PathBuf,
        metadata: Utf8PathBuf,
    }

    impl ReplayDirs {
        fn new(label: &str) -> Self {
            let root =
                std::env::temp_dir().join(format!("replay-{label}-{}", uuid::Uuid::now_v7()));
            let workspace = Utf8PathBuf::from_path_buf(root.join("workspace"))
                .expect("workspace path must be UTF-8");
            let metadata =
                Utf8PathBuf::from_path_buf(root.join("meta")).expect("metadata path must be UTF-8");
            std::fs::create_dir_all(workspace.as_std_path()).expect("workspace dir");
            std::fs::create_dir_all(metadata.join("checkpoint-blobs").as_std_path())
                .expect("blob dir");
            Self {
                root,
                workspace,
                metadata,
            }
        }

        /// Creates a real directory at `relative` inside the workspace, for
        /// the test that must remove it again before planting a symlink in
        /// its place. Unix-only like its sole caller: symlink planting has
        /// no portable equivalent, so other platforms must not see an
        /// unused helper.
        #[cfg(unix)]
        fn create_workspace_dir(&self, relative: &str) {
            std::fs::create_dir_all(self.workspace.join(relative).as_std_path())
                .expect("workspace dir");
        }

        /// The immutable blob-store entry named by `sha256`.
        fn blob(&self, sha256: &str) -> std::path::PathBuf {
            self.metadata
                .join("checkpoint-blobs")
                .join(sha256)
                .into_std_path_buf()
        }

        /// Stores `bytes` as the blob for `sha256`. The store is
        /// append-only, so the caller passes the digest it computed.
        fn write_blob(&self, sha256: &str, bytes: &[u8]) {
            std::fs::write(self.blob(sha256), bytes).expect("blob should be written");
        }

        /// Projects `bytes` at `relative` in the workspace: the mutable
        /// side that resume verifies against the latest pin.
        fn write_workspace(&self, relative: &str, bytes: &[u8]) {
            std::fs::write(self.workspace.join(relative).as_std_path(), bytes)
                .expect("workspace file should be written");
        }

        /// Fresh checkpoint accounting for one verification pass. A test
        /// that runs several passes over one state decides whether they
        /// share a single budget or charge each pass separately.
        fn new_accounting() -> Arc<Mutex<CheckpointAccounting>> {
            Arc::new(Mutex::new(CheckpointAccounting::default()))
        }
    }

    /// One `verify_files` pass over `dirs` under `runtime`, charging
    /// `accounting`. The `Result` is returned untouched so callers can
    /// assert on refusals as well as successful projections.
    fn verify_projection_with_runtime(
        replay: &JournalReplay,
        dirs: &ReplayDirs,
        accounting: &Arc<Mutex<CheckpointAccounting>>,
        runtime: &RuntimeLimits,
    ) -> Result<BTreeMap<String, String>, EngineError> {
        replay.verify_files(
            &dirs.workspace,
            &dirs.metadata,
            OutputLimits::from_runtime(runtime)?,
            accounting,
        )
    }

    /// One pass under default runtime limits, charging `accounting`.
    fn verify_projection(
        replay: &JournalReplay,
        dirs: &ReplayDirs,
        accounting: &Arc<Mutex<CheckpointAccounting>>,
    ) -> Result<BTreeMap<String, String>, EngineError> {
        verify_projection_with_runtime(replay, dirs, accounting, &RuntimeLimits::default())
    }

    fn pin_successful_output(state: &mut RunState, node: &str, path: &str, sha256: &str) {
        state.nodes.insert(
            NodePath::root(node),
            NodeOutcome::Success {
                output: None,
                files: vec![FilePin {
                    path: path.into(),
                    sha256: sha256.into(),
                }],
            },
        );
        state.latest_file_pins.insert(path.into(), sha256.into());
        state
            .historical_file_pins
            .entry(path.into())
            .or_default()
            .insert(sha256.into());
    }

    #[test]
    fn latest_projection_hash_uses_remaining_aggregate_allowance() {
        let dirs = ReplayDirs::new("replay-aggregate-bound");
        let first = b"abc";
        let second = b"wxyz";
        let first_sha = digest(first);
        let second_sha = digest(second);
        dirs.write_blob(&first_sha, first);
        dirs.write_blob(&second_sha, second);
        dirs.write_workspace("a.txt", first);
        dirs.write_workspace("b.txt", second);
        let mut state = RunState::default();
        pin_successful_output(&mut state, "first", "a.txt", &first_sha);
        pin_successful_output(&mut state, "second", "b.txt", &second_sha);
        let replay = JournalReplay::from_state(state);
        let runtime = RuntimeLimits {
            output_total_limit_bytes: Some(5),
            ..RuntimeLimits::default()
        };
        let accounting = ReplayDirs::new_accounting();

        let error =
            verify_projection_with_runtime(&replay, &dirs, &accounting, &runtime).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("remaining aggregate output allowance of 2 bytes"),
            "{error}"
        );
        let accounting = accounting.lock().unwrap();
        let limits = OutputLimits::from_runtime(&runtime).unwrap();
        assert_eq!(
            accounting
                .remaining_total_bytes(&Utf8PathBuf::from("b.txt"), limits)
                .unwrap(),
            Some(2)
        );
        let _ = std::fs::remove_dir_all(&dirs.root);
    }

    #[test]
    fn historical_blob_has_its_own_total_byte_verification_bound() {
        let dirs = ReplayDirs::new("replay-historical-blob-bound");
        let old = b"oversized";
        let old_sha = digest(old);
        dirs.write_blob(&old_sha, old);
        let mut state = RunState::default();
        state
            .historical_file_pins
            .entry("out.txt".into())
            .or_default()
            .insert(old_sha);
        let replay = JournalReplay::from_state(state);
        let runtime = RuntimeLimits {
            output_total_limit_bytes: Some(4),
            ..RuntimeLimits::default()
        };

        let error =
            verify_projection_with_runtime(&replay, &dirs, &ReplayDirs::new_accounting(), &runtime)
                .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("per-blob verification bound of 4 bytes"),
            "{error}"
        );
        let _ = std::fs::remove_dir_all(&dirs.root);
    }

    #[test]
    fn historical_revisions_are_bounded_individually_not_as_live_total() {
        let dirs = ReplayDirs::new("replay-multi-revision-bound");
        let old = b"old";
        let latest = b"new!";
        let old_sha = digest(old);
        let latest_sha = digest(latest);
        assert!(old.len() + latest.len() > 5);
        dirs.write_blob(&old_sha, old);
        dirs.write_blob(&latest_sha, latest);
        dirs.write_workspace("out.txt", latest);
        let mut state = RunState::default();
        pin_successful_output(&mut state, "producer", "out.txt", &latest_sha);
        state
            .historical_file_pins
            .entry("out.txt".into())
            .or_default()
            .insert(old_sha);
        let replay = JournalReplay::from_state(state);
        let runtime = RuntimeLimits {
            output_total_limit_bytes: Some(5),
            ..RuntimeLimits::default()
        };
        let accounting = ReplayDirs::new_accounting();

        let verified = verify_projection_with_runtime(&replay, &dirs, &accounting, &runtime)
            .expect("multiple revisions of one path are not a live aggregate");
        assert_eq!(verified.get("out.txt"), Some(&latest_sha));
        assert_eq!(
            accounting
                .lock()
                .unwrap()
                .remaining_total_bytes(
                    &Utf8PathBuf::from("other.txt"),
                    OutputLimits::from_runtime(&runtime).unwrap(),
                )
                .unwrap(),
            Some(1)
        );
        let _ = std::fs::remove_dir_all(&dirs.root);
    }

    #[test]
    fn only_a_recorded_removal_allows_a_missing_successful_output() {
        let dirs = ReplayDirs::new("recorded-removal");
        let bytes = b"producer output";
        let sha = digest(bytes);
        dirs.write_blob(&sha, bytes);
        let mut state = RunState::default();
        state.nodes.insert(
            NodePath::root("producer"),
            NodeOutcome::Success {
                output: None,
                files: vec![FilePin {
                    path: "out.txt".into(),
                    sha256: sha.clone(),
                }],
            },
        );
        state.latest_file_pins.insert("out.txt".into(), sha.clone());
        state
            .historical_file_pins
            .insert("out.txt".into(), BTreeSet::from([sha.clone()]));
        let mut replay = JournalReplay::from_state(state);
        let error = verify_projection(&replay, &dirs, &ReplayDirs::new_accounting()).unwrap_err();
        assert!(error.to_string().contains("is missing"), "{error}");
        replay
            .state
            .apply(&serde_json::json!({
                "t": "agent_file_changes", "seq": 1, "ts": "2026-07-05T00:00:00Z",
                "run_id": "run-1", "trace_id": "trace-1", "span_id": "span-1", "node": "agent",
                "removed_files": ["out.txt"], "written_files": []
            }))
            .unwrap();
        assert!(!replay.state.latest_file_pins.contains_key("out.txt"));
        let verified = verify_projection(&replay, &dirs, &ReplayDirs::new_accounting()).unwrap();
        assert!(
            verified.is_empty(),
            "a removal grants no verified input bytes"
        );
        dirs.write_workspace("out.txt", bytes);
        let error = verify_projection(&replay, &dirs, &ReplayDirs::new_accounting()).unwrap_err();
        assert!(error.to_string().contains("is not absent"), "{error}");
        std::fs::remove_file(dirs.workspace.join("out.txt")).unwrap();
        // A tombstone never exempts immutable history from verification.
        std::fs::remove_file(dirs.blob(&sha)).unwrap();
        let error = verify_projection(&replay, &dirs, &ReplayDirs::new_accounting()).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("historical blob for `out.txt` is missing"),
            "{error}"
        );
        let _ = std::fs::remove_dir_all(&dirs.root);
    }

    #[test]
    fn failed_only_revisions_do_not_require_a_workspace_projection() {
        // E06: a path pinned only by a failed step has a verified blob but
        // no expected workspace revision; requiring one would reject a
        // legitimate resume.
        let dirs = ReplayDirs::new("failed-only");
        let v1 = b"failed revision";
        let digest = digest(v1);
        dirs.write_blob(&digest, v1);
        // No workspace file, no node outcome, no latest pin: the revision
        // only exists in the historical map.
        let mut state = RunState::default();
        state
            .historical_file_pins
            .entry("out.txt".to_string())
            .or_default()
            .insert(digest);
        let replay = JournalReplay::from_state(state);
        let accounting = ReplayDirs::new_accounting();
        verify_projection(&replay, &dirs, &accounting)
            .expect("failed-only revisions must verify by blob alone");
        let _ = std::fs::remove_dir_all(&dirs.root);
    }

    #[cfg(unix)]
    #[test]
    fn historical_symlink_blob_refuses_resume() {
        // E06: a symlink planted in the blob store is refused instead of
        // followed, even when it points at content with the right bytes.
        let dirs = ReplayDirs::new("symlink-blob");
        let v1 = b"v1";
        let digest = digest(v1);
        let outside = dirs.root.join("outside.txt");
        std::fs::write(&outside, v1).expect("outside file");
        std::os::unix::fs::symlink(&outside, dirs.blob(&digest)).expect("planted symlink");
        dirs.write_workspace("out.txt", v1);
        let mut state = RunState::default();
        state.nodes.insert(
            NodePath::root("build"),
            NodeOutcome::Success {
                output: None,
                files: vec![FilePin {
                    path: Utf8PathBuf::from("out.txt"),
                    sha256: digest.clone(),
                }],
            },
        );
        state.latest_file_pins.insert("out.txt".to_string(), digest);
        let replay = JournalReplay::from_state(state);
        let accounting = ReplayDirs::new_accounting();
        let error = verify_projection(&replay, &dirs, &accounting)
            .expect_err("a symlinked blob must refuse resume");
        assert!(
            error.to_string().contains("symbolic link"),
            "the planted link must be named: {error}"
        );
        let _ = std::fs::remove_dir_all(&dirs.root);
    }

    #[test]
    fn journal_order_decides_latest_not_node_name_order() {
        // E06: z_first writes v1 and a_second overwrites v2 for the same
        // path; resume projects v2 (journal order), never v1 (name order).
        let dirs = ReplayDirs::new("order");
        let v1 = b"v1";
        let v2 = b"v2";
        let d1 = digest(v1);
        let d2 = digest(v2);
        for (bytes, d) in [(v1.as_slice(), &d1), (v2.as_slice(), &d2)] {
            dirs.write_blob(d, bytes);
        }
        dirs.write_workspace("out.txt", v2);
        let mut state = RunState::default();
        for (node, d) in [("z_first", d1.clone()), ("a_second", d2.clone())] {
            state.nodes.insert(
                NodePath::root(node),
                NodeOutcome::Success {
                    output: None,
                    files: vec![FilePin {
                        path: Utf8PathBuf::from("out.txt"),
                        sha256: d,
                    }],
                },
            );
        }
        // Journal-latest write wins regardless of node name order.
        state
            .latest_file_pins
            .insert("out.txt".to_string(), d2.clone());
        for d in [d1.clone(), d2.clone()] {
            state
                .historical_file_pins
                .entry("out.txt".to_string())
                .or_default()
                .insert(d);
        }
        let replay = JournalReplay::from_state(state);
        let accounting = ReplayDirs::new_accounting();
        verify_projection(&replay, &dirs, &accounting).expect("v2 projection must verify");
        // A rolled-back workspace (v1) is refused, not resumed.
        dirs.write_workspace("out.txt", v1);
        let accounting = ReplayDirs::new_accounting();
        let error = verify_projection(&replay, &dirs, &accounting)
            .expect_err("a rolled-back projection must refuse resume");
        assert!(
            error.to_string().contains("latest pinned revision"),
            "{error}"
        );
        let _ = std::fs::remove_dir_all(&dirs.root);
    }

    #[test]
    fn historical_pins_missing_blobs_refuse_resume() {
        // E06: every revision recorded in the durable historical map needs
        // its immutable blob, even when a later revision is the workspace
        // latest and its own blob exists.
        let dirs = ReplayDirs::new("missing-blob");
        let v1 = b"v1";
        let v2 = b"v2";
        let latest = FilePin {
            path: Utf8PathBuf::from("out.txt"),
            sha256: digest(v2),
        };
        dirs.write_blob(&latest.sha256, v2);
        dirs.write_workspace("out.txt", v2);
        let mut state = RunState::default();
        state.nodes.insert(
            NodePath::root("build"),
            NodeOutcome::Success {
                output: None,
                files: vec![latest.clone()],
            },
        );
        state
            .latest_file_pins
            .insert("out.txt".to_string(), latest.sha256.clone());
        state
            .historical_file_pins
            .entry("out.txt".to_string())
            .or_default()
            .insert(digest(v1));
        state
            .historical_file_pins
            .get_mut("out.txt")
            .expect("entry")
            .insert(latest.sha256.clone());
        let replay = JournalReplay::from_state(state);
        let accounting = ReplayDirs::new_accounting();
        let error = verify_projection(&replay, &dirs, &accounting)
            .expect_err("a missing historical blob must refuse resume");
        assert!(
            error.to_string().contains("historical blob"),
            "the missing revision must be named: {error}"
        );
        let _ = std::fs::remove_dir_all(&dirs.root);
    }

    #[test]
    fn historical_revisions_verify_against_blobs_not_the_workspace() {
        // E06: step A pinned v1, step B overwrote the same path with v2.
        // Resume must verify A against its immutable blob and the workspace
        // against the latest revision, not reject A because v1 is gone.
        let dirs = ReplayDirs::new("revisions");
        let v1 = b"v1";
        let v2 = b"v2";
        let pin1 = FilePin {
            path: Utf8PathBuf::from("out.txt"),
            sha256: digest(v1),
        };
        let pin2 = FilePin {
            path: Utf8PathBuf::from("out.txt"),
            sha256: digest(v2),
        };
        dirs.write_blob(&pin1.sha256, v1);
        dirs.write_blob(&pin2.sha256, v2);
        dirs.write_workspace("out.txt", v2);
        let mut state = RunState::default();
        state.nodes.insert(
            NodePath::root("a"),
            NodeOutcome::Success {
                output: None,
                files: vec![pin1.clone()],
            },
        );
        state.nodes.insert(
            NodePath::root("b"),
            NodeOutcome::Success {
                output: None,
                files: vec![pin2.clone()],
            },
        );
        state
            .latest_file_pins
            .insert("out.txt".to_string(), pin2.sha256.clone());
        let replay = JournalReplay::from_state(state);
        let accounting = ReplayDirs::new_accounting();
        verify_projection(&replay, &dirs, &accounting)
            .expect("a later revision must not block resume");
        // Restoring the older genuine revision is a rollback, not a resume.
        dirs.write_workspace("out.txt", v1);
        assert!(
            verify_projection(&replay, &dirs, &accounting).is_err(),
            "the workspace must project the latest pinned revision"
        );
        dirs.write_workspace("out.txt", v2);
        // A tampered workspace projection is rejected.
        dirs.write_workspace("out.txt", b"tampered");
        assert!(
            verify_projection(&replay, &dirs, &accounting).is_err(),
            "tampered workspace must be rejected"
        );
        dirs.write_workspace("out.txt", v2);
        // A tampered historical blob is rejected.
        std::fs::write(dirs.blob(&pin1.sha256), b"tampered").expect("tamper blob");
        assert!(
            verify_projection(&replay, &dirs, &accounting).is_err(),
            "tampered historical blob must be rejected"
        );
        let _ = std::fs::remove_dir_all(&dirs.root);
    }

    #[cfg(unix)]
    #[test]
    fn workspace_terminal_symlink_refuses_resume() {
        // E06: the workspace projection follows the same symlink standard
        // as the blob side. A terminal symlink at the pinned path is
        // refused even when it points at bytes matching the pin.
        let dirs = ReplayDirs::new("terminal-symlink");
        let v1 = b"v1";
        let digest = digest(v1);
        dirs.write_blob(&digest, v1);
        let outside = dirs.root.join("outside.txt");
        std::fs::write(&outside, v1).expect("outside file");
        std::os::unix::fs::symlink(&outside, dirs.workspace.join("out.txt").as_std_path())
            .expect("planted terminal symlink");
        let mut state = RunState::default();
        state.nodes.insert(
            NodePath::root("build"),
            NodeOutcome::Success {
                output: None,
                files: vec![FilePin {
                    path: Utf8PathBuf::from("out.txt"),
                    sha256: digest.clone(),
                }],
            },
        );
        state.latest_file_pins.insert("out.txt".to_string(), digest);
        let replay = JournalReplay::from_state(state);
        let accounting = ReplayDirs::new_accounting();
        let error = verify_projection(&replay, &dirs, &accounting)
            .expect_err("a terminal symlink must refuse resume");
        assert!(
            error.to_string().contains("symbolic link"),
            "the planted link must be named: {error}"
        );
        let _ = std::fs::remove_dir_all(&dirs.root);
    }

    #[cfg(unix)]
    #[test]
    fn workspace_parent_symlink_refuses_resume() {
        // E06: a symlinked parent directory between the workspace root and
        // the pinned file is refused, matching the blob-side standard, so
        // verification and use never diverge.
        let dirs = ReplayDirs::new("parent-symlink");
        let v1 = b"v1";
        let digest = digest(v1);
        dirs.write_blob(&digest, v1);
        let outside = dirs.root.join("outside-dir");
        std::fs::create_dir_all(&outside).expect("outside dir");
        std::fs::write(outside.join("out.txt"), v1).expect("outside file");
        dirs.create_workspace_dir("sub");
        std::fs::remove_dir_all(dirs.workspace.join("sub").as_std_path())
            .expect("remove real parent");
        std::os::unix::fs::symlink(&outside, dirs.workspace.join("sub").as_std_path())
            .expect("planted parent symlink");
        let mut state = RunState::default();
        state.nodes.insert(
            NodePath::root("build"),
            NodeOutcome::Success {
                output: None,
                files: vec![FilePin {
                    path: Utf8PathBuf::from("sub/out.txt"),
                    sha256: digest.clone(),
                }],
            },
        );
        state
            .latest_file_pins
            .insert("sub/out.txt".to_string(), digest);
        let replay = JournalReplay::from_state(state);
        let accounting = ReplayDirs::new_accounting();
        let error = verify_projection(&replay, &dirs, &accounting)
            .expect_err("a parent symlink must refuse resume");
        assert!(
            error.to_string().contains("symbolic link"),
            "the planted parent link must be named: {error}"
        );
        let _ = std::fs::remove_dir_all(&dirs.root);
    }

    #[test]
    fn shared_blob_digest_verifies_once_for_two_paths() {
        // E06: two workspace paths pinning identical bytes name one
        // immutable blob. Single-pass collection plus the per-digest
        // in-memory cache verifies it once and projects both paths.
        let dirs = ReplayDirs::new("shared-blob");
        let shared = b"shared bytes";
        let digest = digest(shared);
        dirs.write_blob(&digest, shared);
        dirs.write_workspace("a.txt", shared);
        dirs.write_workspace("b.txt", shared);
        let mut state = RunState::default();
        for (node, path) in [("first", "a.txt"), ("second", "b.txt")] {
            state.nodes.insert(
                NodePath::root(node),
                NodeOutcome::Success {
                    output: None,
                    files: vec![FilePin {
                        path: Utf8PathBuf::from(path),
                        sha256: digest.clone(),
                    }],
                },
            );
            state
                .latest_file_pins
                .insert(path.to_string(), digest.clone());
        }
        let replay = JournalReplay::from_state(state);
        let accounting = ReplayDirs::new_accounting();
        verify_projection(&replay, &dirs, &accounting)
            .expect("one shared blob must verify both projections");
        // Removing the single blob breaks both projections at once.
        std::fs::remove_file(dirs.blob(&digest)).expect("remove shared blob");
        let error = verify_projection(&replay, &dirs, &accounting)
            .expect_err("a missing shared blob must refuse resume");
        assert!(
            error.to_string().contains("historical blob"),
            "the missing blob must be named: {error}"
        );
        let _ = std::fs::remove_dir_all(&dirs.root);
    }

    #[test]
    fn quarantine_file_exists_with_expected_content_after_mismatch() {
        // E06: a tampered workspace projection is quarantined aside with
        // its mismatched bytes preserved for forensics, not silently left
        // in place.
        let dirs = ReplayDirs::new("quarantine");
        let v2 = b"v2";
        let d2 = digest(v2);
        dirs.write_blob(&d2, v2);
        dirs.write_workspace("out.txt", b"tampered");
        let mut state = RunState::default();
        state.nodes.insert(
            NodePath::root("build"),
            NodeOutcome::Success {
                output: None,
                files: vec![FilePin {
                    path: Utf8PathBuf::from("out.txt"),
                    sha256: d2.clone(),
                }],
            },
        );
        state
            .latest_file_pins
            .insert("out.txt".to_string(), d2.clone());
        let replay = JournalReplay::from_state(state);
        let accounting = ReplayDirs::new_accounting();
        verify_projection(&replay, &dirs, &accounting)
            .expect_err("tampered workspace must refuse resume");
        let quarantined = dirs.metadata.join("quarantine").join("out.txt");
        let bytes = std::fs::read(quarantined.as_std_path())
            .expect("quarantine file must exist after mismatch");
        assert_eq!(
            bytes, b"tampered",
            "quarantine must preserve the mismatched bytes"
        );
        let _ = std::fs::remove_dir_all(&dirs.root);
    }

    #[test]
    fn unsafe_path_and_malformed_sha_are_rejected() {
        // E06: absolute/traversing journal paths and malformed blob digests
        // fail closed with explicit messages.
        let dirs = ReplayDirs::new("unsafe");
        // Unsafe absolute path.
        let mut unsafe_state = RunState::default();
        unsafe_state.nodes.insert(
            NodePath::root("build"),
            NodeOutcome::Success {
                output: None,
                files: vec![FilePin {
                    path: Utf8PathBuf::from("/abs/out.txt"),
                    sha256: "a".repeat(64),
                }],
            },
        );
        let replay = JournalReplay::from_state(unsafe_state);
        let accounting = ReplayDirs::new_accounting();
        let error = verify_projection(&replay, &dirs, &accounting)
            .expect_err("absolute journal path must be rejected");
        assert!(
            error.to_string().contains("unsafe output path"),
            "unsafe path must be named: {error}"
        );
        // Traversing path.
        let mut traverse_state = RunState::default();
        traverse_state.nodes.insert(
            NodePath::root("build"),
            NodeOutcome::Success {
                output: None,
                files: vec![FilePin {
                    path: Utf8PathBuf::from("../escape.txt"),
                    sha256: "b".repeat(64),
                }],
            },
        );
        let replay = JournalReplay::from_state(traverse_state);
        let accounting = ReplayDirs::new_accounting();
        verify_projection(&replay, &dirs, &accounting)
            .expect_err("traversing journal path must be rejected");
        // Malformed sha.
        let mut malformed_state = RunState::default();
        malformed_state
            .historical_file_pins
            .entry("out.txt".to_string())
            .or_default()
            .insert("not-hex".to_string());
        let replay = JournalReplay::from_state(malformed_state);
        let accounting = ReplayDirs::new_accounting();
        let error = verify_projection(&replay, &dirs, &accounting)
            .expect_err("malformed sha must be rejected");
        assert!(
            error.to_string().contains("malformed sha256"),
            "malformed digest must be named: {error}"
        );
        let _ = std::fs::remove_dir_all(&dirs.root);
    }
    use crate::test_support::capture_warns;

    #[test]
    fn quarantine_failure_kinds_distinguish_common_filesystem_causes() {
        for (kind, expected) in [
            (std::io::ErrorKind::PermissionDenied, "permission_denied"),
            (std::io::ErrorKind::NotFound, "not_found"),
            (std::io::ErrorKind::StorageFull, "storage_full"),
        ] {
            assert_eq!(io_failure_kind(kind), expected);
        }
    }

    #[test]
    fn quarantine_warnings_carry_actionable_context_without_secrets() {
        // Two affected objects with distinct journal-relative outputs; each
        // failure warns with the stable code plus operation, host paths, and
        // safe OS cause. Planted secret file bytes (including a credential
        // and a URL query value) must never reach the log even though the
        // surrounding host paths do. Settlement is unchanged: both failures
        // leave the mismatched files in place.
        let tag_a = uuid::Uuid::now_v7().simple().to_string();
        let tag_b = uuid::Uuid::now_v7().simple().to_string();
        let secret = format!(
            "SECRET-TOKEN-{}-https://example.test/?token=SECRET-{}",
            tag_a, tag_a
        );
        let root = std::env::temp_dir().join(format!("replay-context-{}", uuid::Uuid::now_v7()));
        let workspace =
            Utf8PathBuf::from_path_buf(root.join("workspace")).expect("workspace utf-8");
        let metadata = Utf8PathBuf::from_path_buf(root.join("meta")).expect("metadata utf-8");
        std::fs::create_dir_all(workspace.as_std_path()).expect("workspace dir");
        std::fs::create_dir_all(metadata.as_std_path()).expect("metadata dir");

        // Parent-creation failure for object A: a regular file blocks the
        // quarantine dir.
        std::fs::write(metadata.join("quarantine").as_std_path(), b"block")
            .expect("quarantine block");
        let rel_a = Utf8PathBuf::from(format!("out-{tag_a}/file.txt"));
        let candidate_a = workspace.join(&rel_a);
        std::fs::create_dir_all(
            candidate_a
                .parent()
                .expect("candidate parent")
                .as_std_path(),
        )
        .expect("candidate parent dir");
        std::fs::write(candidate_a.as_std_path(), secret.as_bytes())
            .expect("candidate bytes carry the planted secret");
        let logs_a = capture_warns(|| {
            quarantine_workspace_file(&metadata, &rel_a, &candidate_a);
        });
        assert!(
            candidate_a.as_std_path().exists(),
            "parent-create failure must leave the mismatched file in place"
        );
        assert!(
            logs_a.contains("workspace_quarantine_parent_create_failed"),
            "static category must stay: {logs_a}"
        );
        for needle in [
            "workspace_quarantine",
            "failure_kind",
            "os_code",
            "cause",
            "operation",
            "candidate",
            "quarantine",
            "metadata",
            &tag_a,
        ] {
            assert!(logs_a.contains(needle), "log must carry {needle}: {logs_a}");
        }
        assert!(
            !logs_a.contains(&secret),
            "file bytes and URL query values must never reach the log: {logs_a}"
        );
        assert!(
            !logs_a.contains("SECRET-TOKEN"),
            "credential text must never reach the log: {logs_a}"
        );

        // Fallback failure for object B: parent creation succeeds but rename
        // and copy both fail, so the file stays in place.
        let _ = std::fs::remove_file(metadata.join("quarantine").as_std_path());
        std::fs::create_dir_all(metadata.join("quarantine").as_std_path()).expect("quarantine dir");
        let rel_b = Utf8PathBuf::from(format!("out-{tag_b}/file.txt"));
        let candidate_b = workspace.join(&rel_b);
        std::fs::create_dir_all(
            candidate_b
                .parent()
                .expect("candidate parent")
                .as_std_path(),
        )
        .expect("candidate parent dir");
        std::fs::write(candidate_b.as_std_path(), secret.as_bytes())
            .expect("candidate bytes carry the planted secret");
        let blocked = metadata.join("quarantine").join(&rel_b);
        std::fs::create_dir_all(blocked.parent().expect("blocked parent").as_std_path())
            .expect("blocked parent dir");
        std::fs::create_dir_all(blocked.as_std_path()).expect("quarantine block dir");
        let logs_b = capture_warns(|| {
            quarantine_workspace_file(&metadata, &rel_b, &candidate_b);
        });
        assert!(
            candidate_b.as_std_path().exists(),
            "quarantine failure must leave the mismatched file in place"
        );
        assert!(
            logs_b.contains("workspace_quarantine_failed"),
            "static category must stay: {logs_b}"
        );
        for needle in [
            "workspace_quarantine",
            "failure_kind",
            "os_code",
            "cause",
            &tag_b,
        ] {
            assert!(logs_b.contains(needle), "log must carry {needle}: {logs_b}");
        }
        assert!(
            !logs_b.contains(&secret),
            "file bytes must never reach the log: {logs_b}"
        );
        assert!(
            !logs_b.contains(&tag_a),
            "object B log must not carry object A identity: {logs_b}"
        );
        assert!(
            !logs_a.contains(&tag_b),
            "object A log must not carry object B identity: {logs_a}"
        );
        assert_ne!(
            logs_a, logs_b,
            "different objects must produce distinguishable logs"
        );
        let _ = std::fs::remove_dir_all(&root);
    }

    #[cfg(unix)]
    #[test]
    fn quarantine_parent_check_warning_carries_context_without_content() {
        // The symlink-rejection error display names the candidate path, so
        // this branch proves the safe typed cause is logged instead of the
        // display: host paths, operation, and `failure_kind` + `os_code`
        // appear while file bytes and credential text do not.
        let tag = uuid::Uuid::now_v7().simple().to_string();
        let secret = format!("SECRET-TOKEN-{tag}-https://example.test/?token=SECRET-{tag}");
        let root = std::env::temp_dir().join(format!("replay-symlink-{}", uuid::Uuid::now_v7()));
        let workspace =
            Utf8PathBuf::from_path_buf(root.join("workspace")).expect("workspace utf-8");
        let metadata = Utf8PathBuf::from_path_buf(root.join("meta")).expect("metadata utf-8");
        std::fs::create_dir_all(workspace.as_std_path()).expect("workspace dir");
        std::fs::create_dir_all(metadata.as_std_path()).expect("metadata dir");
        let target = root.join("target");
        std::fs::create_dir_all(&target).expect("symlink target");
        std::os::unix::fs::symlink(&target, metadata.join("quarantine").as_std_path())
            .expect("quarantine symlink");
        let rel = Utf8PathBuf::from(format!("out-{tag}/file.txt"));
        let candidate = workspace.join(&rel);
        std::fs::create_dir_all(candidate.parent().expect("candidate parent").as_std_path())
            .expect("candidate parent dir");
        std::fs::write(candidate.as_std_path(), secret.as_bytes())
            .expect("candidate bytes carry the planted secret");
        let logs = capture_warns(|| {
            quarantine_workspace_file(&metadata, &rel, &candidate);
        });
        assert!(
            candidate.as_std_path().exists(),
            "symlinked quarantine parent must leave the file in place"
        );
        assert!(
            logs.contains("workspace_quarantine_parent_check_failed"),
            "generic check-failure category must stay: {logs}"
        );
        for needle in [
            "workspace_quarantine",
            "failure_kind",
            "os_code",
            "operation",
            "candidate",
            &tag,
        ] {
            assert!(logs.contains(needle), "log must carry {needle}: {logs}");
        }
        assert!(
            !logs.contains(&secret),
            "file bytes and URL query values must never reach the log: {logs}"
        );
        assert!(
            !logs.contains("SECRET-TOKEN"),
            "credential text must never reach the log: {logs}"
        );
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn quarantine_warning_sanitizes_credential_like_path_segment() {
        // Regression for the secret-path leak: a credential-like filename
        // component carrying a sentinel must be sanitized in the quarantine
        // warning, while safe parent context, operation, cause, and the
        // stable code remain visible. File bytes stay safe here on purpose:
        // the leak under test is the path itself, not the content.
        let safe_tag = uuid::Uuid::now_v7().simple().to_string();
        let secret_tag = uuid::Uuid::now_v7().simple().to_string();
        let secret_component = format!("credential-SENTINEL_SECRET_{secret_tag}");
        let secret_value = format!("SENTINEL_SECRET_{secret_tag}");
        let root = std::env::temp_dir().join(format!("replay-sanitize-{}", uuid::Uuid::now_v7()));
        let workspace =
            Utf8PathBuf::from_path_buf(root.join("workspace")).expect("workspace utf-8");
        let metadata = Utf8PathBuf::from_path_buf(root.join("meta")).expect("metadata utf-8");
        std::fs::create_dir_all(workspace.as_std_path()).expect("workspace dir");
        std::fs::create_dir_all(metadata.as_std_path()).expect("metadata dir");
        // Block the quarantine directory so parent creation fails.
        std::fs::write(metadata.join("quarantine").as_std_path(), b"block")
            .expect("quarantine block");
        let rel = Utf8PathBuf::from(format!("out-{safe_tag}/{secret_component}/file.txt"));
        let candidate = workspace.join(&rel);
        std::fs::create_dir_all(candidate.parent().expect("candidate parent").as_std_path())
            .expect("candidate parent dir");
        std::fs::write(candidate.as_std_path(), b"mismatched").expect("candidate bytes");
        let logs = capture_warns(|| {
            quarantine_workspace_file(&metadata, &rel, &candidate);
        });
        assert!(
            candidate.as_std_path().exists(),
            "sanitized warning must leave the mismatched file in place"
        );
        assert!(
            logs.contains("workspace_quarantine_parent_create_failed"),
            "static category must stay: {logs}"
        );
        for needle in [
            "workspace_quarantine",
            "failure_kind",
            "os_code",
            "cause",
            "operation",
            "candidate",
            "quarantine",
            "metadata",
            &safe_tag,
            "file.txt",
            "[REDACTED]",
        ] {
            assert!(logs.contains(needle), "log must carry {needle}: {logs}");
        }
        assert!(
            !logs.contains(&secret_value),
            "credential-like path value must never reach the log: {logs}"
        );
        assert!(
            !logs.contains("SENTINEL_SECRET"),
            "credential text must never reach the log: {logs}"
        );
        assert!(
            !logs.contains(&secret_component),
            "raw credential segment must be sanitized: {logs}"
        );

        // A free-text redactor stops at whitespace. For path values, the
        // entire suffix after a credential assignment must be hidden so the
        // second token and later path components cannot leak.
        let assignment_component = format!("token=abc {secret_value}");
        let assignment_rel =
            Utf8PathBuf::from(format!("out-{safe_tag}/{assignment_component}/file.txt"));
        let assignment_candidate = workspace.join(&assignment_rel);
        std::fs::create_dir_all(
            assignment_candidate
                .parent()
                .expect("assignment candidate parent")
                .as_std_path(),
        )
        .expect("assignment candidate parent dir");
        std::fs::write(assignment_candidate.as_std_path(), b"mismatched")
            .expect("assignment candidate bytes");
        let assignment_logs = capture_warns(|| {
            quarantine_workspace_file(&metadata, &assignment_rel, &assignment_candidate);
        });
        assert!(
            assignment_candidate.as_std_path().exists(),
            "sanitized warning must leave the mismatched file in place"
        );
        for needle in [
            "workspace_quarantine_parent_create_failed",
            "workspace_quarantine",
            "failure_kind",
            "os_code",
            "cause",
            "operation",
            "candidate",
            &safe_tag,
            "[REDACTED]",
        ] {
            assert!(
                assignment_logs.contains(needle),
                "log must carry {needle}: {assignment_logs}"
            );
        }
        assert!(
            !assignment_logs.contains(&secret_value),
            "assignment suffix must not reach the log: {assignment_logs}"
        );
        assert!(
            !assignment_logs.contains("SENTINEL_SECRET"),
            "no credential suffix may reach the log: {assignment_logs}"
        );

        let _ = std::fs::remove_dir_all(&root);
    }

    #[cfg(unix)]
    #[test]
    fn quarantine_warning_sanitizes_url_shaped_assignment_path() {
        // This reproduces an actual URL-shaped Unix path. The colon in
        // "http://" is not a legal Windows filename character; the raw-path
        // sanitizer regression is covered independently of filesystem paths.
        let safe_tag = uuid::Uuid::now_v7().simple().to_string();
        let secret_tag = uuid::Uuid::now_v7().simple().to_string();
        let url_secret = format!("SENTINEL_VALUE_{secret_tag}");
        let root =
            std::env::temp_dir().join(format!("replay-url-sanitize-{}", uuid::Uuid::now_v7()));
        let workspace =
            Utf8PathBuf::from_path_buf(root.join("workspace")).expect("workspace utf-8");
        let metadata = Utf8PathBuf::from_path_buf(root.join("meta")).expect("metadata utf-8");
        std::fs::create_dir_all(workspace.as_std_path()).expect("workspace dir");
        std::fs::create_dir_all(metadata.as_std_path()).expect("metadata dir");
        std::fs::write(metadata.join("quarantine").as_std_path(), b"block")
            .expect("quarantine block");

        let rel = Utf8PathBuf::from(format!(
            "out-{safe_tag}/http://token=abc@host/{url_secret}/file.txt"
        ));
        let candidate = workspace.join(&rel);
        std::fs::create_dir_all(candidate.parent().expect("candidate parent").as_std_path())
            .expect("candidate parent dir");
        std::fs::write(candidate.as_std_path(), b"mismatched").expect("candidate bytes");
        let logs = capture_warns(|| {
            quarantine_workspace_file(&metadata, &rel, &candidate);
        });
        assert!(
            candidate.as_std_path().exists(),
            "sanitized warning must leave the mismatched file in place"
        );
        for needle in [
            "workspace_quarantine_parent_create_failed",
            "workspace_quarantine",
            "failure_kind",
            "os_code",
            "cause",
            "operation",
            "candidate",
            &safe_tag,
            "[REDACTED]",
        ] {
            assert!(logs.contains(needle), "log must carry {needle}: {logs}");
        }
        assert!(
            !logs.contains(&url_secret),
            "URL-shaped path suffix must not reach the log: {logs}"
        );
        assert!(
            !logs.contains("SENTINEL_VALUE"),
            "URL preprocessing must not expose a secret suffix: {logs}"
        );
        let _ = std::fs::remove_dir_all(&root);
    }
}
