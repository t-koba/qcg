use super::{
    ensure_run_directory, mark_fork_admission_pending, prepare_api_run_directory, refuse_symlink,
    remove_run_directory,
};
use crate::read_store::ReadStore;
use crate::summaries::{
    journal_event_seq, merge_journal_events, read_events_from_meta, run_meta_dir,
    run_workspace_dir, validate_journal_sequence_stream,
};
use crate::types::ServiceError;
use api::ForkStatePatch;
use camino::{Utf8Path, Utf8PathBuf};
use engine::RunState;
use policy::is_safe_relative_path;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{File, OpenOptions};
use std::io::Write as _;
#[cfg(unix)]
use std::os::unix::fs::OpenOptionsExt as _;

/// Returns whether this call created the target directory (cleanup ownership).
#[cfg(test)]
pub(crate) fn prepare_checkpoint_fork(
    source_dir: &Utf8Path,
    source_id: &str,
    target_dir: &Utf8Path,
    target_id: &str,
    at_seq: u64,
    patch: &ForkStatePatch,
) -> Result<bool, ServiceError> {
    prepare_checkpoint_fork_prepared(
        source_dir, source_id, target_dir, target_id, at_seq, patch, None,
    )
    .map(|(created, _)| created)
}

pub(crate) fn prepare_checkpoint_fork_prepared(
    source_dir: &Utf8Path,
    source_id: &str,
    target_dir: &Utf8Path,
    target_id: &str,
    at_seq: u64,
    patch: &ForkStatePatch,
    prepared: Option<&crate::PreparedForkPlan>,
) -> Result<(bool, Option<crate::fork_plan::StagedSource>), ServiceError> {
    // A reset candidate was analyzed against the original inputs and outcomes.
    // Reject changes before creating or writing any child admission state.
    if prepared.is_some_and(crate::PreparedForkPlan::reset_bound) && !fork_patch_is_empty(patch) {
        return Err(ServiceError::Invalid(
            "reset-bound fork cannot accept a state patch".into(),
        ));
    }
    // An incomplete admission may retain its directory for a cancel mailbox.
    // Record actual create-dir ownership before populating; whole-directory
    // cleanup is permitted only for a fresh target, never a pre-existing one.
    let created_fresh = ensure_run_directory(target_dir)?;
    let result = prepare_api_run_directory(target_dir).and_then(|()| {
        // The empty journal is ignored by list readers. Publish the marker
        // before the first copied event can make this look like a live run.
        mark_fork_admission_pending(target_dir)?;
        let staged = prepared
            .map(|plan| plan.stage(source_dir, target_dir))
            .transpose()?;
        populate_checkpoint_fork(
            staged
                .as_ref()
                .map_or(source_dir, |staged| staged.0.as_path()),
            source_id,
            target_dir,
            target_id,
            at_seq,
            patch,
            prepared,
        )?;
        Ok(staged)
    });
    let staged = result.map_err(|error| {
        if created_fresh && let Err(cleanup) = remove_run_directory(target_dir) {
            return ServiceError::Invalid(format!(
                "{error}; failed to clean fresh fork: {cleanup}"
            ));
        }
        error
    })?;
    Ok((created_fresh, staged))
}

fn fork_patch_is_empty(patch: &ForkStatePatch) -> bool {
    patch.inputs.is_empty() && patch.step_outputs.is_empty() && patch.step_statuses.is_empty()
}

fn validate_merged_fork_prefix(
    durable: &[Value],
    observed: &[Value],
    through: u64,
) -> Result<(), ServiceError> {
    let (mut durable_index, mut observed_index) = (0, 0);
    loop {
        let durable_seq = durable
            .get(durable_index)
            .map(journal_event_seq)
            .transpose()?
            .filter(|seq| *seq <= through);
        let observed_seq = observed
            .get(observed_index)
            .map(journal_event_seq)
            .transpose()?
            .filter(|seq| *seq <= through);
        match (durable_seq, observed_seq) {
            (Some(left), Some(right)) if left == right => {
                return Err(ServiceError::Invalid(
                    "durable and audit events have duplicate seq".into(),
                ));
            }
            (Some(left), Some(right)) if left < right => durable_index += 1,
            (Some(_), Some(_)) => observed_index += 1,
            (Some(_), None) => durable_index += 1,
            (None, Some(_)) => observed_index += 1,
            (None, None) => return Ok(()),
        }
    }
}

fn populate_checkpoint_fork(
    source_dir: &Utf8Path,
    source_id: &str,
    target_dir: &Utf8Path,
    target_id: &str,
    at_seq: u64,
    patch: &ForkStatePatch,
    prepared: Option<&crate::PreparedForkPlan>,
) -> Result<(), ServiceError> {
    let overlay = prepared
        .map(crate::PreparedForkPlan::reset_overlay)
        .transpose()?
        .flatten();
    let identity = ReadStore::resolve_identity(source_dir)?;
    let source_limits = identity.read_bounds.journal;
    let source_meta = run_meta_dir(source_dir);
    let source_events = read_events_from_meta(&source_meta)?;
    validate_journal_sequence_stream(&source_events)?;
    let source_audit_path = source_meta.join("audit.jsonl");
    let audit_events = if source_audit_path.exists() {
        engine::read_journal_values(&source_audit_path, identity.read_bounds.audit())
            .map(|scan| scan.events)
            .map_err(ServiceError::invalid)?
    } else {
        Vec::new()
    };
    validate_journal_sequence_stream(&audit_events)?;
    // Zero names the initial state: the sequence of the first `run_started`.
    let at_seq = match at_seq {
        0 => source_events
            .iter()
            .find(|event| event["t"] == "run_started")
            .and_then(|event| event["seq"].as_u64())
            .unwrap_or(0),
        seq => seq,
    };
    if !source_events
        .iter()
        .any(|event| event.get("seq").and_then(Value::as_u64) == Some(at_seq))
    {
        return Err(ServiceError::Invalid(format!(
            "run `{source_id}` has no checkpoint sequence {at_seq}"
        )));
    }
    validate_merged_fork_prefix(&source_events, &audit_events, at_seq)?;
    let selected = source_events
        .into_iter()
        .filter(|event| {
            event
                .get("seq")
                .and_then(Value::as_u64)
                .is_some_and(|seq| seq <= at_seq)
        })
        // Project confirmation pins without carrying the source's pending interaction.
        .filter_map(|mut event| {
            let kind = event.get("t").and_then(Value::as_str).unwrap_or_default();
            if matches!(
                kind,
                "run_finished" | "run_error" | "run_canceled" | "run_interrupted" | "run_waiting"
            ) {
                return None;
            }
            if kind == "confirm_request" {
                event.get("node").and_then(Value::as_str)?;
                let object = event.as_object_mut()?;
                object.remove("confirm");
                object.insert("t".into(), "step_finished".into());
                object.insert("status".into(), "needs_confirm".into());
            }
            Some(event)
        })
        .collect::<Vec<_>>();
    if !selected.iter().any(|event| {
        matches!(
            event.get("t").and_then(Value::as_str),
            Some("run_started" | "run_queued")
        )
    }) {
        return Err(ServiceError::Invalid(format!(
            "checkpoint {source_id}@{at_seq} predates run initialization"
        )));
    }

    // Optional private evidence follows only selected durable journal events.
    // Audit records are merged later and can never supply source identity.
    let mut trace_projection = engine::ForkTraceProjection::new(
        &source_meta.join("journal.jsonl"),
        &selected,
        at_seq,
        source_limits,
    );

    let target_meta = run_meta_dir(target_dir);
    let target_workspace = run_workspace_dir(target_dir);
    std::fs::create_dir_all(&target_workspace)?;
    std::fs::create_dir_all(target_meta.join("checkpoint-blobs"))?;

    let mut latest_files = BTreeMap::<Utf8PathBuf, String>::new();
    // Retain all historical blobs for resume verification; validate digests before stat so malformed pins
    // cannot probe arbitrary store paths. (E06)
    fn validate_blob_digest(path: &Utf8PathBuf, digest: &str) -> Result<(), ServiceError> {
        if digest.len() != 64 || !digest.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(ServiceError::Invalid(format!(
                "checkpoint file `{path}` has a malformed sha256 digest"
            )));
        }
        Ok(())
    }
    let mut required_blobs = BTreeMap::<String, Utf8PathBuf>::new();
    for event in &selected {
        if event["t"] == "agent_file_changes" {
            for path in event["removed_files"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
            {
                latest_files.remove(Utf8Path::new(path));
            }
        }
        if event.get("t").and_then(Value::as_str) != Some("step_finished") {
            continue;
        }
        // Keep success and failure pins: resume verifies every historical blob.
        // Only successful or suspended step outputs project into the workspace.
        let pins = ["files", "failed_files"].into_iter().flat_map(|key| {
            event
                .get(key)
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
        });
        let status = event.get("status").and_then(Value::as_str);
        let projects_workspace = matches!(
            status,
            Some("success" | "repaired" | "routed" | "answered_on_fail" | "regenerated")
        ) || matches!(status, Some("needs_user" | "needs_confirm"));
        for file in pins {
            let path = file
                .get("path")
                .and_then(Value::as_str)
                .ok_or_else(|| ServiceError::Invalid("checkpoint file pin has no path".into()))?;
            let path = Utf8PathBuf::from(path);
            if !is_safe_relative_path(path.as_str()) {
                return Err(ServiceError::Invalid(format!(
                    "checkpoint file path `{path}` is unsafe"
                )));
            }
            let digest = file.get("sha256").and_then(Value::as_str).ok_or_else(|| {
                ServiceError::Invalid(format!("checkpoint file `{path}` has no sha256"))
            })?;
            validate_blob_digest(&path, digest)?;
            required_blobs
                .entry(digest.to_string())
                .or_insert_with(|| path.clone());
            if projects_workspace {
                latest_files.insert(path, digest.to_string());
            }
        }
    }
    policy::path::validate_path_tree_set(latest_files.keys().map(|p| (p.as_str(), false)))?;
    // The target is fresh, but validate every parent to block symlink redirection.
    // This preserves FsGateway's workspace-root confinement invariant.
    std::fs::create_dir_all(&target_workspace)?;
    let canonical_target_root = dunce::canonicalize(&target_workspace).map_err(|error| {
        ServiceError::Invalid(format!("fork target workspace is not canonical: {error}"))
    })?;
    let mut verified_blobs = BTreeSet::<String>::new();
    for (path, digest) in latest_files {
        safe_join_under_root(&target_workspace, &canonical_target_root, &path)?;
        let destination = target_workspace.join(path.as_str());
        if let Some(parent) = destination.parent() {
            ensure_dir_under_root(&target_workspace, &canonical_target_root, parent)?;
        }
        // Reuse prior digest verification across paths to avoid redundant copies/hashes (E06).
        if verified_blobs.contains(&digest) {
            let target_blob = target_meta.join("checkpoint-blobs").join(&digest);
            copy_verified_blob(&target_blob, &destination, &path, &digest)?;
            continue;
        }
        // Fail-closed: a missing blob refuses the fork. The
        // workspace-current fallback was deleted: it let a mutated workspace
        // satisfy a historical pin without the blob store proof the replay
        // side requires (E06).
        let source_blob = source_meta.join("checkpoint-blobs").join(&digest);
        if !regular_file_exists(&source_blob)? {
            return Err(ServiceError::Invalid(format!(
                "checkpoint blob `{digest}` for `{path}` is missing; refusing the fork"
            )));
        }
        // O_NOFOLLOW open plus handle-based hashing: the source workspace
        // and blob store are attacker-influenced, so path-based
        // symlink_metadata-then-open would TOCTOU through a swapped symlink
        // (E06).
        verified_source(&source_blob, &digest, &path)?;
        // Atomic copy via temp + rename with post-copy verification. The
        // bytes come from the verified handle, never a second path open.
        // The repeated hashes below (tmp, destination, blob store) are
        // deliberate defense, not deduplicatable work: each verifies a
        // different durability step (copy fidelity, commit fidelity, store
        // fidelity), and digests already verified for another path are
        // skipped via `verified_blobs` (E06). Note: this copy path opens
        // several handles by design (source handle, tmp, destination), so
        // the replay-side single-handle claim does not extend here — every
        // handle here is independently verified instead (E06).
        let tmp = destination.with_file_name(format!(
            ".{}.part-{}",
            destination.file_name().unwrap_or("blob"),
            uuid::Uuid::now_v7().as_simple()
        ));
        copy_source_handle_to_tmp(&source_blob, &tmp, &digest, &path)?;
        if files::hash_file_sha256(&tmp, None).map(|(hex, _)| hex)? != digest {
            let _ = std::fs::remove_file(&tmp);
            return Err(ServiceError::Invalid(format!(
                "checkpoint file `{path}` changed while it was copied"
            )));
        }
        std::fs::rename(&tmp, &destination)?;
        if let Some(parent) = destination.parent() {
            crate::fork_commit::sync_fork_dir(parent).map_err(ServiceError::Io)?;
        }
        if files::hash_file_sha256(&destination, None).map(|(hex, _)| hex)? != digest {
            return Err(ServiceError::Invalid(format!(
                "checkpoint file `{path}` changed while it was committed"
            )));
        }
        verified_blobs.insert(digest.clone());
        let target_blob = target_meta.join("checkpoint-blobs").join(&digest);
        copy_verified_blob(&destination, &target_blob, &path, &digest)?;
    }
    // Historical revisions come only from the blob store: a missing blob
    // refuses the fork instead of falling back to the mutable workspace
    // (E06).
    for (digest, path) in &required_blobs {
        if !verified_blobs.insert(digest.clone()) {
            continue;
        }
        let target_blob = target_meta.join("checkpoint-blobs").join(digest);
        if regular_file_exists(&target_blob)? {
            // An existing blob is never trusted blindly: verify it like the
            // freshly copied ones so a corrupted store cannot seed a fork.
            verified_source(&target_blob, digest, path)?;
            continue;
        }
        let source_blob = source_meta.join("checkpoint-blobs").join(digest);
        if !regular_file_exists(&source_blob)? {
            return Err(ServiceError::Invalid(format!(
                "checkpoint blob `{digest}` for `{path}` is missing; refusing the fork"
            )));
        }
        verified_source(&source_blob, digest, path)?;
        copy_verified_blob(&source_blob, &target_blob, path, digest)?;
    }

    let journal_path = target_meta.join("journal.jsonl");
    // Direct history build in the fresh fork directory: no concurrent reader
    // exists yet (the directory was just created by this admission), so temp
    // staging is unnecessary; a final sync_all makes the whole prefix durable
    // at once (E06). Durable and observation records are renumbered together
    // in their original seq order and routed back to their own stream, so
    // the fork preserves the merged history the source exposed (ADR 0001).
    let durable_history = selected;
    let mut observed_history = Vec::new();
    for event in audit_events {
        if journal_event_seq(&event)? <= at_seq {
            observed_history.push(event);
        }
    }
    let history = merge_journal_events(durable_history, observed_history)?;
    // A fork inherits its source admission, not today's deployment defaults.
    let bytes = engine::serialize_bounded(
        &identity,
        Some(engine::JOURNAL_IDENTITY_MAX_BYTES),
        "journal identity",
    )
    .map_err(ServiceError::journal)?;
    files::write_sidecar_atomic(&target_meta.join(engine::JOURNAL_IDENTITY_FILE), &bytes)?;
    let mut journal = OpenOptions::new().append(true).open(&journal_path)?;
    let audit_path = target_meta.join("audit.jsonl");
    let mut audit_writer = if history.iter().any(|(_, is_audit, _)| *is_audit) {
        Some(
            OpenOptions::new()
                .create(true)
                .append(true)
                .open(&audit_path)?,
        )
    } else {
        None
    };
    let mut next_seq = 0_u64;
    for (source_seq, is_audit, mut event) in history {
        next_seq = next_seq.saturating_add(1);
        let object = event.as_object_mut().ok_or_else(|| {
            ServiceError::Invalid("checkpoint journal event is not an object".into())
        })?;
        object.insert("seq".into(), Value::Number(next_seq.into()));
        object.insert("run_id".into(), Value::String(target_id.to_string()));
        object.insert(
            "trace_id".into(),
            Value::String(api::trace_id_for_run(target_id)),
        );
        object.insert(
            "span_id".into(),
            Value::String(api::span_id_for_seq(next_seq)),
        );
        if object.contains_key("parent_span_id") {
            let scope = object
                .get("node")
                .and_then(Value::as_str)
                .map(|node| format!("step:{node}"))
                .unwrap_or_else(|| "run".to_string());
            object.insert(
                "parent_span_id".into(),
                Value::String(api::span_id_for_scope(target_id, &scope)),
            );
        }
        let writer: &mut std::fs::File = if is_audit {
            audit_writer
                .as_mut()
                .ok_or_else(|| ServiceError::Invalid("fork audit stream is missing".into()))?
        } else {
            &mut journal
        };
        serde_json::to_writer(&mut *writer, &event)?;
        writer.write_all(b"\n")?;
        if !is_audit
            && let Some(projection) = trace_projection.as_mut()
            && projection.bind(source_seq, &event).is_none()
        {
            trace_projection = None;
        }
    }
    next_seq = next_seq.saturating_add(1);
    let mut fork_event = json!({
        "t": "run_forked",
        "ts": chrono::Utc::now().to_rfc3339(),
        "seq": next_seq,
        "run_id": target_id,
        "trace_id": api::trace_id_for_run(target_id),
        "span_id": api::span_id_for_seq(next_seq),
        "source_run_id": source_id,
        "source_seq": at_seq,
        "fork_tree_commit_version": crate::fork_commit::VERSION,
    });
    if let Some(binding) = prepared.map(crate::PreparedForkPlan::binding) {
        fork_event["binding"] = serde_json::to_value(binding)?;
    }
    if let Some(overlay) = &overlay {
        fork_event["source_contract_sha256"] =
            overlay["candidate"]["source_contract_sha256"].clone();
        fork_event["reset_overlay_sha256"] = Value::String(hex::encode(sha2::Sha256::digest(
            serde_json::to_vec(overlay)?,
        )));
    }
    serde_json::to_writer(&mut journal, &fork_event)?;
    journal.write_all(b"\n")?;
    if !fork_patch_is_empty(patch) {
        next_seq = next_seq.saturating_add(1);
        let patch_event = json!({
            "t": "state_patched",
            "ts": chrono::Utc::now().to_rfc3339(),
            "seq": next_seq,
            "run_id": target_id,
            "trace_id": api::trace_id_for_run(target_id),
            "span_id": api::span_id_for_seq(next_seq),
            "inputs": patch.inputs,
            "step_outputs": patch.step_outputs,
            "step_statuses": patch.step_statuses,
        });
        serde_json::to_writer(&mut journal, &patch_event)?;
        journal.write_all(b"\n")?;
    }
    if let Some(overlay) = overlay {
        next_seq = next_seq.saturating_add(1);
        let event = json!({
            "t": "child_reset_overlay", "ts": chrono::Utc::now().to_rfc3339(),
            "seq": next_seq, "run_id": target_id,
            "trace_id": api::trace_id_for_run(target_id),
            "span_id": api::span_id_for_seq(next_seq), "overlay": overlay,
        });
        let bytes = serde_json::to_vec(&event)?;
        if source_limits
            .max_event_bytes
            .is_some_and(|maximum| bytes.len() > maximum)
        {
            return Err(ServiceError::Invalid(
                "child reset overlay exceeds the configured journal event limit".into(),
            ));
        }
        journal.write_all(&bytes)?;
        journal.write_all(b"\n")?;
    }
    journal.sync_all()?;
    if let Some(audit) = audit_writer.as_mut() {
        audit.sync_all()?;
    }
    // Preparation alone is not a committed child tree. The admission path
    // publishes the tree barrier after appending the child queue identity.
    crate::fork_commit::sync_fork_dir(&target_meta).map_err(ServiceError::Io)?;
    if let Some(projection) = trace_projection {
        projection.publish(&journal_path);
    }
    // A reset-bound child journal ends at child_reset_overlay until its
    // run_queued event is appended during admission; reset_queue_required is
    // still set here. Fold with the pre-queue admission rule (trace restore
    // included) so the persisted snapshot represents that pending state.
    let state = RunState::fold_journal_admission_with_limits(&journal_path, source_limits)
        .map_err(ServiceError::invalid)?;
    state
        .persist_atomic_with_limits(
            &target_meta.join("state.json"),
            source_limits.max_state_bytes,
        )
        .map_err(ServiceError::invalid)?;
    Ok(())
}

/// Distinguishes "absent" from "unreadable" for fork inputs: a permission
/// error must surface instead of being misread as missing (E06).
fn regular_file_exists(path: &Utf8Path) -> Result<bool, ServiceError> {
    match std::fs::symlink_metadata(path) {
        Ok(metadata) if metadata.file_type().is_symlink() => Err(ServiceError::Invalid(format!(
            "checkpoint path `{path}` is a symbolic link"
        ))),
        Ok(metadata) => Ok(metadata.is_file()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(ServiceError::Io(error)),
    }
}

/// No-follow checkpoint source; validate the opened handle as well as the path.
/// Non-Unix retains a pre-open symlink probe, not a race-safe guarantee.
fn open_regular_file_nofollow(path: &Utf8Path) -> Result<std::fs::File, ServiceError> {
    let map_error = |error: std::io::Error| {
        if error.kind() == std::io::ErrorKind::NotFound {
            ServiceError::Invalid(format!("checkpoint path `{path}` is missing"))
        } else {
            ServiceError::Io(error)
        }
    };
    #[cfg(not(unix))]
    if std::fs::symlink_metadata(path)
        .map_err(map_error)?
        .file_type()
        .is_symlink()
    {
        return Err(ServiceError::Invalid(format!(
            "checkpoint path `{path}` is a symbolic link"
        )));
    }
    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    options.custom_flags(libc::O_NOFOLLOW);
    let file = options.open(path).map_err(map_error)?;
    if !file.metadata()?.is_file() {
        return Err(ServiceError::Invalid(format!(
            "checkpoint path `{path}` is not a regular file"
        )));
    }
    Ok(file)
}

/// Hashes an already-open handle without reopening by path, so a symlink
/// swap between validation and hashing cannot redirect the bytes (E06).
fn hash_opened_file(file: &mut std::fs::File) -> Result<String, ServiceError> {
    use std::io::{Read as _, Seek as _};
    file.rewind().map_err(ServiceError::Io)?;
    let mut hasher = Sha256::new();
    let mut chunk = [0u8; 64 * 1024];
    loop {
        let read = file.read(&mut chunk).map_err(ServiceError::Io)?;
        if read == 0 {
            break;
        }
        hasher.update(&chunk[..read]);
    }
    Ok(hex::encode(hasher.finalize()))
}

/// Verifies a checkpoint source digest through its O_NOFOLLOW handle. The
/// digest comparison happens on handle-read bytes, never a second path
/// open that could follow a swapped link (E06).
fn verified_source(
    source: &Utf8Path,
    expected_digest: &str,
    path_label: &Utf8Path,
) -> Result<File, ServiceError> {
    let mut handle = open_regular_file_nofollow(source)?;
    let actual = hash_opened_file(&mut handle)?;
    if actual != expected_digest {
        return Err(ServiceError::Invalid(format!(
            "checkpoint blob `{expected_digest}` for `{path_label}` failed integrity verification"
        )));
    }
    Ok(handle)
}

/// Copy from a verified no-follow handle into an exclusive, synced temp file.
fn copy_source_handle_to_tmp(
    source: &Utf8Path,
    tmp: &Utf8Path,
    expected_digest: &str,
    path_label: &Utf8Path,
) -> Result<(), ServiceError> {
    use std::io::Seek as _;
    let mut handle = verified_source(source, expected_digest, path_label)?;
    handle.rewind().map_err(ServiceError::Io)?;
    let mut tmp_file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(tmp)
        .map_err(ServiceError::Io)?;
    let result = std::io::copy(&mut handle, &mut tmp_file).and_then(|_| tmp_file.sync_all());
    drop(tmp_file);
    if let Err(error) = result {
        let _ = std::fs::remove_file(tmp);
        return Err(ServiceError::Io(error));
    }
    Ok(())
}

/// Copy verified checkpoint bytes through a synced temp, atomic rename, and
/// directory sync. Verify both the staged and committed bytes.
fn copy_verified_blob(
    verified_source: &Utf8Path,
    destination: &Utf8Path,
    path_label: &Utf8Path,
    expected_digest: &str,
) -> Result<(), ServiceError> {
    let tmp = destination.with_file_name(format!(
        ".{}.part-{}",
        destination.file_name().unwrap_or("blob"),
        uuid::Uuid::now_v7().as_simple()
    ));
    copy_source_handle_to_tmp(verified_source, &tmp, expected_digest, path_label)?;
    let copied_digest = match files::hash_file_sha256(&tmp, None) {
        Ok((digest, _)) => digest,
        Err(error) => {
            let _ = std::fs::remove_file(&tmp);
            return Err(ServiceError::Io(error));
        }
    };
    if copied_digest != expected_digest {
        let _ = std::fs::remove_file(&tmp);
        return Err(ServiceError::Invalid(format!(
            "checkpoint file `{path_label}` failed integrity verification after the copy"
        )));
    }
    if let Err(error) = std::fs::rename(&tmp, destination) {
        let _ = std::fs::remove_file(&tmp);
        return Err(ServiceError::Io(error));
    }
    if let Some(parent) = destination.parent() {
        crate::fork_commit::sync_fork_dir(parent).map_err(ServiceError::Io)?;
    }
    if files::hash_file_sha256(destination, None).map(|(hex, _)| hex)? != expected_digest {
        return Err(ServiceError::Invalid(format!(
            "checkpoint file `{path_label}` failed integrity verification after the copy"
        )));
    }
    Ok(())
}

/// Rejects absolute paths, parent traversal, and terminal symlinks while
/// resolving `relative` under an already-canonicalized `root`.
fn safe_join_under_root(
    workspace: &Utf8Path,
    canonical_root: &std::path::PathBuf,
    relative: &Utf8PathBuf,
) -> Result<Utf8PathBuf, ServiceError> {
    if relative.is_absolute()
        || relative
            .components()
            .any(|component| !matches!(component, camino::Utf8Component::Normal(_)))
    {
        return Err(ServiceError::Invalid(format!(
            "checkpoint file path `{relative}` is unsafe"
        )));
    }
    let joined = workspace.join(relative);
    // Walk parents level by level, refusing symlinks and escapes.
    let mut current = canonical_root.clone();
    let parts: Vec<String> = relative
        .components()
        .filter_map(|component| match component {
            camino::Utf8Component::Normal(part) => Some(part.to_string()),
            _ => None,
        })
        .collect();
    let Some((_, parents)) = parts.split_last() else {
        return Err(ServiceError::Invalid(format!(
            "checkpoint file path `{relative}` is unsafe"
        )));
    };
    for part in parents {
        let next = camino::Utf8PathBuf::from_path_buf(current.join(part)).map_err(|_| {
            ServiceError::Invalid(format!("checkpoint path `{relative}` is not UTF-8"))
        })?;
        match std::fs::symlink_metadata(&next) {
            Ok(metadata) if metadata.file_type().is_symlink() => {
                return Err(ServiceError::Invalid(format!(
                    "checkpoint parent `{next}` is a symlink"
                )));
            }
            Ok(metadata) if !metadata.is_dir() => {
                return Err(ServiceError::Invalid(format!(
                    "checkpoint parent `{next}` is not a directory"
                )));
            }
            Ok(_) => {
                let canonical = dunce::canonicalize(&next)?;
                if !canonical.starts_with(canonical_root) {
                    return Err(ServiceError::Invalid(format!(
                        "checkpoint path `{relative}` escapes the workspace"
                    )));
                }
                current = canonical;
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(joined);
            }
            Err(error) => return Err(ServiceError::Io(error)),
        }
    }
    // A missing leaf is a fresh output path and stays admissible; any
    // other probe failure (permissions, I/O) fails closed instead of
    // treating an unscannable leaf as safe (E06).
    refuse_symlink(&joined, true, || {
        format!("checkpoint file `{relative}` is a symlink")
    })?;
    Ok(joined)
}

fn ensure_dir_under_root(
    workspace: &Utf8Path,
    canonical_root: &std::path::PathBuf,
    dir: &Utf8Path,
) -> Result<(), ServiceError> {
    let relative = dir.strip_prefix(workspace).map_err(|_| {
        ServiceError::Invalid(format!(
            "checkpoint directory `{dir}` escapes the workspace"
        ))
    })?;
    if relative.as_str().is_empty() {
        std::fs::create_dir_all(dir)?;
        return Ok(());
    }
    let mut current = canonical_root.clone();
    for part in relative
        .components()
        .filter_map(|component| match component {
            camino::Utf8Component::Normal(part) => Some(part.to_string()),
            _ => None,
        })
    {
        let next = camino::Utf8PathBuf::from_path_buf(current.join(&part)).map_err(|_| {
            ServiceError::Invalid(format!("checkpoint directory `{dir}` is not UTF-8"))
        })?;
        match std::fs::symlink_metadata(&next) {
            Ok(metadata) if metadata.file_type().is_symlink() => {
                return Err(ServiceError::Invalid(format!(
                    "checkpoint parent `{next}` is a symlink"
                )));
            }
            Ok(metadata) if metadata.is_dir() => {
                let canonical = dunce::canonicalize(&next)?;
                if !canonical.starts_with(canonical_root) {
                    return Err(ServiceError::Invalid(format!(
                        "checkpoint directory `{dir}` escapes the workspace"
                    )));
                }
                current = canonical;
            }
            Ok(_) => {
                return Err(ServiceError::Invalid(format!(
                    "checkpoint parent `{next}` is not a directory"
                )));
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                std::fs::create_dir(&next)?;
                let canonical = dunce::canonicalize(&next)?;
                if !canonical.starts_with(canonical_root) {
                    let _ = std::fs::remove_dir(&canonical);
                    return Err(ServiceError::Invalid(format!(
                        "checkpoint directory `{dir}` escapes the workspace"
                    )));
                }
                current = canonical;
            }
            Err(error) => return Err(ServiceError::Io(error)),
        }
    }
    Ok(())
}
