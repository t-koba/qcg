use super::*;

#[cfg(test)]
use super::tests::test_gate;

// Staging-file cleanup grace is independent of Pending adoption.
pub(super) const TEMP_GRACE_SECS: u64 = 60;
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct DurablePendingRecord {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) binding: Option<ForkPlanBinding>,
    pub(super) key: String,
    pub(super) digest: String,
    /// Adoption retains the reserved run across the execution/Ready crash gap.
    pub(super) run_id: Option<String>,
    /// Required operation identity; missing is corrupt, never defaulted.
    pub(super) operation_id: String,
    pub(super) owner: String,
    pub(super) created_at_unix: u64,
    /// Required generation; a superseded committer cannot replace a successor.
    pub(super) generation: u64,
}
impl DurablePendingRecord {
    /// Exact identity a Ready publication resolves: every association field agrees.
    pub(super) fn resolves(&self, ready: &DurableIdempotencyRecord) -> bool {
        self.key == ready.key
            && self.digest == ready.digest
            && self.binding == ready.binding
            && self.run_id.as_deref() == Some(ready.run_id.as_str())
            && self.generation == ready.generation
    }
}
/// A claim belongs to the same request when its digest agrees and its binding
/// does not contradict the requested one.
pub(super) fn claims_request(
    pending: &DurablePendingRecord,
    digest: &str,
    binding: Option<&ForkPlanBinding>,
) -> bool {
    pending.digest == digest && (pending.binding.is_none() || pending.binding.as_ref() == binding)
}
/// Expired equal digests adopt the reserved run; foreign digests always conflict.
#[cfg(test)]
pub(crate) fn claim_durable_pending(
    runs_dir: &Utf8PathBuf,
    key: &str,
    digest: &str,
    reserved_run_id: Option<String>,
    ttl: std::time::Duration,
    _sweep: &IdempotencySweep,
) -> Result<ClaimOutcome, ApiHttpError> {
    let gate = test_gate(runs_dir, key)
        .map_err(|_| ApiHttpError::internal("acquire_test_gate", "gate_unavailable"))?;
    claim_durable_pending_gated(&gate, key, digest, reserved_run_id, ttl, _sweep)
}
#[cfg(test)]
pub(crate) fn claim_durable_pending_gated(
    gate: &ExecutionGate,
    key: &str,
    digest: &str,
    reserved_run_id: Option<String>,
    ttl: std::time::Duration,
    _sweep: &IdempotencySweep,
) -> Result<ClaimOutcome, ApiHttpError> {
    claim_durable_pending_for_target_gated(
        gate,
        key,
        digest,
        reserved_run_id,
        ttl,
        IdempotencyTiming::DEFAULT,
        false,
    )
}
#[cfg(test)]
pub(crate) fn claim_durable_pending_for_target_gated(
    gate: &ExecutionGate,
    key: &str,
    digest: &str,
    reserved_run_id: Option<String>,
    ttl: std::time::Duration,
    timing: IdempotencyTiming,
    require_target: bool,
) -> Result<ClaimOutcome, ApiHttpError> {
    claim_pending_bound(
        gate,
        key,
        digest,
        reserved_run_id,
        ttl,
        timing,
        require_target,
        None,
    )
}
#[allow(clippy::too_many_arguments)] // Exact protocol identity plus boot-frozen timing policy.
pub(crate) fn claim_pending_bound(
    gate: &ExecutionGate,
    key: &str,
    digest: &str,
    reserved_run_id: Option<String>,
    ttl: std::time::Duration,
    timing: IdempotencyTiming,
    require_target: bool,
    binding: Option<&ForkPlanBinding>,
) -> Result<ClaimOutcome, ApiHttpError> {
    let runs_dir = &gate.runs_dir;
    gate.validate(key).map_err(StoreError::internal_http)?;
    // Do not wait for maintenance while holding the key gate. GC snapshots
    // associations under this lease, then releases metadata before run locks.
    let _maintenance = service::try_lock_store_maintenance(runs_dir)
        .map_err(|e| StoreError::service("lock_store_maintenance", runs_dir, e).internal_http())?
        .ok_or_else(|| {
            ApiHttpError::service_unavailable(
                "run store maintenance is busy; retry with the same key",
            )
        })?;
    let _lock_held = acquire_idempotency_lock(runs_dir).map_err(StoreError::record_http)?;
    let mut snapshot = read_key_files_snapshot(runs_dir, key).map_err(StoreError::record_http)?;
    let (committed_opt, ready_generation) =
        reap_expired_ready_snapshot(runs_dir, key, &mut snapshot, ttl)
            .map_err(StoreError::record_http)?;
    if let Some(committed) = committed_opt {
        if !committed.is_committed_for(digest, binding) {
            return Ok(ClaimOutcome::Conflict);
        }
        return Ok(ClaimOutcome::Ready(committed));
    }
    // Expired Pending adopts only for its original digest and run; a foreign
    // digest conflicts rather than replacing unresolved evidence.
    let path = pending_path(runs_dir, key);
    let invalid = |reason| StoreError::invalid("validate_pending", &path, reason).internal_http();
    let mut adopted_binding = None;
    let mut adopted: Option<String> = None;
    let mut operation_id = uuid::Uuid::now_v7().to_string();
    let pending_generation: u64 = match match snapshot.pending.as_deref() {
        Some(bytes) => parse_pending_bytes(runs_dir, key, bytes, timing.pending_lease_secs),
        None => PendingRead::Absent,
    } {
        PendingRead::Present { record, expired } => {
            if !claims_request(&record, digest, binding) {
                return Ok(ClaimOutcome::Conflict);
            }
            if !expired {
                return Ok(ClaimOutcome::Peer);
            }
            if !uuid::Uuid::parse_str(&record.operation_id)
                .is_ok_and(|id| id.to_string() == record.operation_id)
            {
                return Err(invalid("invalid idempotency operation identity"));
            }
            let generation = record.generation;
            operation_id = record.operation_id.clone();
            adopted = record.run_id.clone();
            adopted_binding = record.binding.clone();
            generation
        }
        PendingRead::Absent => 0,
        PendingRead::Unusable(detail) => {
            return Err(detail.record_http());
        }
    };
    let run_id = adopted.or(reserved_run_id);
    if require_target {
        let id = run_id
            .as_deref()
            .filter(|id| policy::is_safe_path_component(id))
            .ok_or_else(|| invalid("mutation claim lacks target"))?;
        let run_dir = runs_dir.join(id);
        service::require_run_directory(&run_dir).map_err(|e| match e {
            api::ApiError::Internal { .. } => {
                StoreError::invalid("validate_target", &run_dir, "api_internal").internal_http()
            }
            other => ApiHttpError::from_api("claim_pending", other),
        })?;
        let journal = run_dir.join("meta/journal.jsonl");
        // Revalidate under maintenance: a target deleted after route preflight
        // must not acquire a dangling Pending association. No run lock needed.
        open_read(&journal).map_err(|e| {
            if e.kind() == io::ErrorKind::NotFound {
                ApiHttpError::from_api(
                    "open_target_journal",
                    api::ApiError::not_found(format!("run `{id}` was not found")),
                )
            } else {
                StoreError::io("open_target_journal", &journal, e).internal_http()
            }
        })?;
    }
    let owner = uuid::Uuid::now_v7().to_string();
    let generation = pending_generation_from_parsed(pending_generation, ready_generation);
    let record = DurablePendingRecord {
        binding: adopted_binding,
        key: key.to_string(),
        digest: digest.to_string(),
        run_id: run_id.clone(),
        operation_id: operation_id.clone(),
        owner: owner.clone(),
        created_at_unix: store_time(&path).map_err(StoreError::internal_http)?,
        generation,
    };
    let bytes =
        encode_json(&record, &path, "serialize_pending").map_err(StoreError::internal_http)?;
    replace_pending(runs_dir, &path, &bytes).map_err(StoreError::internal_http)?;
    // The locked predecessor is expired/absent; live claims returned Peer.
    Ok(ClaimOutcome::Owner {
        operation_id,
        run_id,
        owner,
        generation,
    })
}

#[derive(Debug)]
pub(crate) enum ClaimOutcome {
    Owner {
        operation_id: String,
        run_id: Option<String>,
        owner: String,
        generation: u64,
    },
    Peer,
    /// Locked Ready convergence catches commits racing the last waiter read.
    Ready(DurableIdempotencyRecord),
    /// The key is committed for a different request digest.
    Conflict,
}
/// Release only an exact owner+generation under the shared lock. Lock/read
/// failures retain evidence; a stale reader must never delete its successor.
#[cfg(test)]
pub(crate) fn release_durable_pending(
    runs_dir: &Utf8PathBuf,
    key: &str,
    owner: &str,
    generation: u64,
) -> Result<(), StoreError> {
    let gate = test_gate(runs_dir, key)?;
    release_durable_pending_gated(&gate, key, owner, generation)
}
pub(crate) fn release_durable_pending_gated(
    gate: &ExecutionGate,
    key: &str,
    owner: &str,
    generation: u64,
) -> Result<(), StoreError> {
    let runs_dir = &gate.runs_dir;
    gate.validate(key)?;
    let _lock_held = acquire_idempotency_lock(runs_dir)?;
    let path = pending_path(runs_dir, key);
    // Absence is released/adopted; unreadable evidence must not be hidden.
    let bytes = match read_bounded_idempotency_file(&path) {
        BoundedRead::Present(bytes) => bytes,
        BoundedRead::Absent => return Ok(()),
        BoundedRead::Unreadable(error) => return Err(error),
    };
    let current: DurablePendingRecord = serde_json::from_slice(&bytes)
        .map_err(|error| pending_parse_error(&path, &bytes, error))?;
    // A foreign-key file must survive for operator reconciliation.
    if current.key != key {
        return Err(StoreError::invalid(
            "release_pending",
            &path,
            "key_hash_mismatch",
        ));
    }
    if current.binding.is_some() {
        return Err(StoreError::invalid("release_pending", &path, "bound_claim"));
    }
    if current.owner == owner && current.generation == generation {
        std::fs::remove_file(&path).at("remove_file", &path)?;
    }
    Ok(())
}
#[derive(Debug)]
pub(crate) enum BindPendingError {
    Conflict,
    Storage(StoreError),
}
impl From<StoreError> for BindPendingError {
    fn from(value: StoreError) -> Self {
        Self::Storage(value)
    }
}

/// Bind once under metadata only: caller already holds target/source leases.
/// Never acquire store maintenance here (it must precede a run lease).
pub(crate) fn bind_pending_gated(
    gate: &ExecutionGate,
    key: &str,
    digest: &str,
    owner: &str,
    generation: u64,
    run_id: &str,
    binding: &ForkPlanBinding,
) -> Result<(), BindPendingError> {
    gate.validate(key)?;
    let runs = &gate.runs_dir;
    let _metadata = acquire_idempotency_lock(runs)?;
    let Some(mut current) = read_durable_pending(runs, key, u64::MAX).evidence()? else {
        return Err(
            StoreError::invalid("bind_pending", &pending_path(runs, key), "missing_claim").into(),
        );
    };
    if current.key != key
        || current.digest != digest
        || current.owner != owner
        || current.generation != generation
        || current.run_id.as_deref() != Some(run_id)
        || current
            .binding
            .as_ref()
            .is_some_and(|stored| stored != binding)
    {
        return Err(BindPendingError::Conflict);
    }
    if current.binding.is_none() {
        current.binding = Some(binding.clone());
        let path = pending_path(runs, key);
        let bytes = encode_json(&current, &path, "serialize_pending")?;
        return replace_pending(runs, &path, &bytes).map_err(Into::into);
    }
    // Exact replay retries the same directory sync if the original was unresolved.
    sync_store_dir(&idempotency_dir(runs)).map_err(Into::into)
}

/// Caller owns the metadata lock; failed staging never replaces the predecessor.
pub(super) fn replace_pending(
    runs: &Utf8PathBuf,
    path: &Utf8Path,
    bytes: &[u8],
) -> Result<(), StoreError> {
    let dir = expiry::temp_dir(runs)?;
    let mut retries = 2;
    let (tmp, stage) = loop {
        let name = path.with_extension(format!("tmp-{}", uuid::Uuid::now_v7()));
        let tmp = dir.join(name.file_name().unwrap());
        if let Some(stage) = stage_pending(&tmp, bytes, retries > 0)? {
            break (tmp, stage);
        }
        retries -= 1;
    };
    publish_stage(stage, &tmp, path, "rename_pending")?;
    ready_sync(runs)
}

/// None means retry an exclusive-create collision. Only successful creation
/// transfers cleanup responsibility; the predecessor survives until rename.
pub(super) fn stage_pending(
    tmp: &Utf8Path,
    bytes: &[u8],
    retry_collision: bool,
) -> Result<Option<AnchoredFile>, StoreError> {
    let file = match create_stage(tmp) {
        Ok(file) => file,
        Err(e) => {
            let retry = retry_collision && e.kind() == io::ErrorKind::AlreadyExists;
            let error = StoreError::io("open_pending_stage", tmp, e);
            if !retry {
                return Err(error);
            }
            tracing::warn!(diagnostic_code = "idempotency_claim_staging_collision",
                operation = error.operation, path = %error.path, cause = %error,
                "claim staging collision; retrying with a fresh id");
            return Ok(None);
        }
    };
    write_stage(file, tmp, bytes).map(Some)
}

pub(super) fn write_stage(
    mut stage: AnchoredFile,
    tmp: &Utf8Path,
    bytes: &[u8],
) -> Result<AnchoredFile, StoreError> {
    let file = &mut stage.file;
    let result = file.write_all(bytes).at("write_file", tmp).and_then(|()| {
        #[cfg(test)]
        if FAIL_STAGE_SYNC.with(|fail| fail.replace(false)) {
            return Err(io::Error::other("injected sync failure")).at("sync_file", tmp);
        }
        file.sync_all().at("sync_file", tmp)
    });
    result.inspect_err(|_| remove_stage(tmp, &stage))?;
    Ok(stage)
}

pub(super) fn publish_stage(
    stage: AnchoredFile,
    tmp: &Utf8Path,
    path: &Utf8Path,
    operation: &'static str,
) -> Result<(), StoreError> {
    rename_from(tmp, path, Some(&stage))
        .at(operation, path)
        .inspect_err(|_| remove_stage(tmp, &stage))
}

fn remove_stage(tmp: &Utf8Path, stage: &AnchoredFile) {
    if let Err(error) = unlink_stage(tmp, stage).at("remove_stage", tmp) {
        tracing::warn!(diagnostic_code = "idempotency_stage_cleanup_failed",
            operation = error.operation, path = %error.path, cause = %error,
            "idempotency staging cleanup failed");
    }
}

/// What a pre-execution ownership recheck found (E02).
pub(crate) enum OwnerCheck {
    /// Our claim still owns the key: safe to execute.
    Current,
    /// Successor ownership: re-enter claim rather than execute an orphan.
    Superseded,
    /// Absent claim: re-enter claim as for a superseded owner.
    Absent,
}
/// Recheck exact key/owner/generation/digest under metadata lock; damage fails closed.
/// The gate keeps an expired holder authoritative until release, not just until its lease.
#[cfg(test)]
pub(crate) fn check_pending_owner(
    runs_dir: &Utf8PathBuf,
    key: &str,
    owner: &str,
    generation: u64,
    expected_digest: &str,
) -> Result<OwnerCheck, StoreError> {
    let gate = test_gate(runs_dir, key)?;
    check_pending_owner_gated(&gate, key, owner, generation, expected_digest)
}
pub(crate) fn check_pending_owner_gated(
    gate: &ExecutionGate,
    key: &str,
    owner: &str,
    generation: u64,
    expected_digest: &str,
) -> Result<OwnerCheck, StoreError> {
    let runs_dir = &gate.runs_dir;
    gate.validate(key)?;
    let _lock_held = acquire_idempotency_lock(runs_dir)?;
    match read_durable_pending(runs_dir, key, u64::MAX).evidence()? {
        Some(current)
            if current.owner == owner
                && current.generation == generation
                && current.digest == expected_digest =>
        {
            Ok(OwnerCheck::Current)
        }
        Some(_) => Ok(OwnerCheck::Superseded),
        None => Ok(OwnerCheck::Absent),
    }
}
pub(super) enum PendingRead {
    /// Claim evidence; `expired` means a same-digest retry may adopt its run.
    Present {
        record: DurablePendingRecord,
        expired: bool,
    },
    Absent,
    /// Unusable evidence: never overwrite or wait over potentially live ownership.
    Unusable(StoreError),
}
impl PendingRead {
    /// Live or expired evidence, or absence; damaged evidence is an error.
    fn evidence(self) -> Result<Option<DurablePendingRecord>, StoreError> {
        match self {
            Self::Present { record, .. } => Ok(Some(record)),
            Self::Absent => Ok(None),
            Self::Unusable(error) => Err(error),
        }
    }
}
use service::MAX_IDEMPOTENCY_FILE_BYTES;
/// Bounded reads distinguish absence (including concurrent release) from damage.
pub(super) enum BoundedRead {
    Present(Vec<u8>),
    Absent,
    Unreadable(StoreError),
}
pub(super) fn read_bounded_idempotency_file(path: &camino::Utf8Path) -> BoundedRead {
    use io::Read as _;
    // No pre-open probe: planted links, non-regular files and FIFOs fail
    // closed through the shared no-follow, nonblocking open.
    let file = match open_read(path) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            return BoundedRead::Absent;
        }
        Err(error) => return BoundedRead::Unreadable(StoreError::io("open_file", path, error)),
    };
    let mut bytes = Vec::new();
    if let Err(error) = file
        .take(MAX_IDEMPOTENCY_FILE_BYTES.saturating_add(1))
        .read_to_end(&mut bytes)
    {
        return BoundedRead::Unreadable(StoreError::io("read_file", path, error));
    }
    if bytes.len() as u64 > MAX_IDEMPOTENCY_FILE_BYTES {
        return BoundedRead::Unreadable(StoreError::too_large(path));
    }
    BoundedRead::Present(bytes)
}
/// Absent is `None`; unreadable evidence is an error, never treated as absent.
pub(super) fn read_optional_file(path: &camino::Utf8Path) -> Result<Option<Vec<u8>>, StoreError> {
    match read_bounded_idempotency_file(path) {
        BoundedRead::Present(bytes) => Ok(Some(bytes)),
        BoundedRead::Absent => Ok(None),
        BoundedRead::Unreadable(error) => Err(error),
    }
}
pub(super) fn read_durable_pending(
    runs_dir: &Utf8PathBuf,
    key: &str,
    lease_secs: u64,
) -> PendingRead {
    let path = pending_path(runs_dir, key);
    let bytes = match read_bounded_idempotency_file(&path) {
        BoundedRead::Present(bytes) => bytes,
        BoundedRead::Absent => return PendingRead::Absent,
        BoundedRead::Unreadable(error) => return PendingRead::Unusable(error),
    };
    parse_pending_bytes(runs_dir, key, &bytes, lease_secs)
}
/// Retire only a Pending resolved by the complete Ready identity; caller holds
/// the metadata lock, and publication also checks the claim owner.
/// Expiry has no owner to compare, so it matches key, digest, run and generation.
/// Return true only after exact unlink and directory sync; ambiguous evidence
/// remains untouched regardless of age.
pub(super) fn retire_ready_pending(
    runs_dir: &Utf8PathBuf,
    ready: &DurableIdempotencyRecord,
    owner: Option<&str>,
) -> Result<bool, StoreError> {
    if ready.binding.is_some() {
        ready_sync(runs_dir)?;
    }
    let path = pending_path(runs_dir, &ready.key);
    let bytes = match read_bounded_idempotency_file(&path) {
        // Retry sync when Pending was already unlinked but its sync failed.
        BoundedRead::Absent => {
            ready_sync(runs_dir)?;
            return Ok(false);
        }
        BoundedRead::Present(bytes) => bytes,
        BoundedRead::Unreadable(cause) => {
            tracing::warn!(
                diagnostic_code = "idempotency_ready_pending_unreadable",
                operation = cause.operation,
                file = cause.file(),
                cause = %cause,
                "unreadable pending retained after Ready resolution"
            );
            return Ok(false);
        }
    };
    let pending: DurablePendingRecord = match serde_json::from_slice(&bytes) {
        Ok(pending) => pending,
        Err(error) => {
            tracing::warn!(
                diagnostic_code = "idempotency_ready_pending_corrupt",
                operation = "parse_pending", file = path.file_name(), cause = ?error.classify(),
                line = error.line(), column = error.column(),
                "corrupt pending retained after Ready resolution"
            );
            return Ok(false);
        }
    };
    if !pending.resolves(ready) || owner.is_some_and(|owner| pending.owner != owner) {
        tracing::warn!(
            diagnostic_code = "idempotency_ready_pending_mismatch",
            operation = "retire_pending",
            file = path.file_name(),
            generation = ready.generation,
            cause = "identity_mismatch",
            "mismatched pending retained after Ready resolution"
        );
        return Ok(false);
    }
    std::fs::remove_file(&path).at("remove_file", &path)?;
    if let Err(error) = ready_sync(runs_dir) {
        if ready.binding.is_some() {
            // Restore exact Pending evidence if its retirement sync is unresolved.
            replace_pending(runs_dir, &path, &bytes)?;
        }
        return Err(error);
    }
    Ok(true)
}
/// Read live digest before package preflight so exact pending retries can join.
pub(crate) fn load_durable_pending_digest_result(
    runs_dir: &Utf8PathBuf,
    key: &str,
    lease_secs: u64,
) -> Result<Option<String>, StoreError> {
    match read_durable_pending(runs_dir, key, lease_secs) {
        PendingRead::Present {
            record,
            expired: false,
        } => Ok(Some(record.digest)),
        PendingRead::Present { .. } | PendingRead::Absent => Ok(None),
        PendingRead::Unusable(detail) => Err(detail),
    }
}
/// Missing (or null) operation identity is the pre-operation-id form, not a
/// generic JSON failure: name it so reconciliation never adopts it silently.
fn pending_parse_error(
    path: &camino::Utf8Path,
    bytes: &[u8],
    error: serde_json::Error,
) -> StoreError {
    let pre_operation_id = serde_json::from_slice::<serde_json::Value>(bytes)
        .ok()
        .is_some_and(|value| {
            value
                .get("operation_id")
                .is_none_or(|identity| identity.is_null())
        });
    if pre_operation_id {
        return StoreError::invalid(
            "parse_pending",
            path,
            "pre-operation-id pending record lacks operation identity",
        );
    }
    StoreError::json("parse_pending", path, error)
}
/// Shared pending classifier for claim snapshots and waiter observations.
pub(super) fn parse_pending_bytes(
    runs_dir: &Utf8PathBuf,
    key: &str,
    bytes: &[u8],
    lease_secs: u64,
) -> PendingRead {
    let invalid = |operation, cause| {
        PendingRead::Unusable(StoreError::invalid(
            operation,
            &pending_path(runs_dir, key),
            cause,
        ))
    };
    let record = match serde_json::from_slice::<DurablePendingRecord>(bytes) {
        Ok(record) => record,
        Err(error) => {
            return PendingRead::Unusable(pending_parse_error(
                &pending_path(runs_dir, key),
                bytes,
                error,
            ));
        }
    };
    if record.key != key {
        return invalid("validate_pending", "key_hash_mismatch");
    }
    let Ok(now) = now_unix() else {
        return invalid("read_clock", "before_unix_epoch");
    };
    PendingRead::Present {
        expired: now.saturating_sub(record.created_at_unix) >= lease_secs,
        record,
    }
}
