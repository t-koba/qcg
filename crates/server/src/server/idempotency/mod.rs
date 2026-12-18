//! Idempotent mutation admission, wait and commit: equal key/digest replays;
//! changed content conflicts across restarts/peers. See [`config`] for memory,
//! [`durable`] for gated ownership, [`guard`] for request-local cleanup.

pub(crate) mod config;
pub(crate) mod durable;
pub(crate) mod guard;

pub(crate) use config::{
    IdempotencyEntry, effective_idempotency_max_entries, effective_idempotency_ttl,
    prune_idempotency,
};
pub(crate) use durable::{
    ClaimOutcome, ExecutionGate, OwnerCheck, StoreReadyError, WaitOutcome,
    load_durable_ready_result,
};
#[cfg(test)]
pub(crate) use durable::{check_pending_owner, claim_durable_pending, release_durable_pending};
pub(crate) use guard::PendingIdempotencyGuard;

use anyhow::Result;
use api::ApiError;
use axum::http::HeaderMap;
use axum::response::Response;
use policy::IDEMPOTENCY_HEADER;
use sha2::{Digest, Sha256};
use std::sync::Arc;
use std::time::Instant;

use crate::server::config::AppState;
use crate::server::error::ApiHttpError;
use crate::server::runs::respond_with_snapshot;

/// Scopes that reserve and adopt a child run id. Their claim target is not a
/// pre-existing run directory, unlike ordinary mutations on a known run.
fn creates_run(scope: &str) -> bool {
    matches!(scope, "start_run" | "fork_run" | "continue_run")
}

pub(crate) fn request_digest(
    scope: &str,
    target: &str,
    body: &[u8],
    context: Option<&[u8]>,
) -> String {
    let mut digest_input = Vec::with_capacity(scope.len() + target.len() + body.len() + 2);
    digest_input.extend_from_slice(scope.as_bytes());
    digest_input.push(0);
    digest_input.extend_from_slice(target.as_bytes());
    digest_input.push(0);
    digest_input.extend_from_slice(body);
    if let Some(context) = context {
        digest_input.push(0);
        digest_input.extend_from_slice(context);
    }
    hex::encode(Sha256::digest(&digest_input))
}

pub(crate) fn idempotency_key(headers: &HeaderMap) -> Result<Option<String>, ApiHttpError> {
    Ok(headers
        .get(IDEMPOTENCY_HEADER)
        .map(|value| value.to_str())
        .transpose()
        .map_err(|_| ApiHttpError::bad_request("Idempotency-Key must be valid ASCII"))?
        .map(str::trim)
        .filter(|key| !key.is_empty())
        .map(str::to_string))
}

/// Private HTTP executor inputs; service receives no HTTP claim policy.
pub(crate) struct ExecutorContext {
    pub(crate) reserved_run_id: Option<String>,
    pub(crate) operation_id: Option<String>,
}

pub(crate) struct IdempotentCall<'a, F, Fut>
where
    F: FnOnce(ExecutorContext) -> Fut,
    Fut: std::future::Future<Output = Result<String, ApiError>>,
{
    pub(crate) state: &'a Arc<AppState>,
    pub(crate) headers: &'a HeaderMap,
    pub(crate) scope: &'a str,
    pub(crate) target: &'a str,
    pub(crate) body: &'a [u8],
    /// Additional request identity, used only by start runs. Other mutation
    /// digests remain byte-for-byte unchanged when this is `None`.
    pub(crate) digest_context: Option<&'a [u8]>,
    pub(crate) created: bool,
    /// Start/fork reservation, or mutation target checked against any adopted id.
    pub(crate) reserved_run_id: Option<String>,
    pub(crate) execute: F,
}

/// Read-only status of a start request's current idempotency claim.
pub(crate) enum StartIdempotencyLookup {
    Ready(Response),
    Pending,
    Absent,
}

/// One bounded snapshot body and validator for initial responses and all replays.
async fn snapshot_response(
    state: &Arc<AppState>,
    run_id: String,
    created: bool,
) -> Result<Response, ApiHttpError> {
    let result = async {
        // Snapshot bodies share response-budget admission on success and replay.
        // Response failure must not undo the already committed Ready record.
        #[cfg(test)]
        execution_gate_tests::snapshot_barrier(&state.runs_dir).await;
        let snapshot = state
            .service
            .snapshot_with_limits(run_id.clone(), &state.artifact_limits)
            .await
            .map_err(|e| ApiHttpError::from_api("snapshot_run", e))?;
        let (body, reservation) = super::artifact_response::serialize_json(
            &snapshot,
            state.artifact_limits.effective().max_bytes.unwrap(),
            &state.artifact_response_budget,
        )?;
        respond_with_snapshot(body, Some(reservation), run_id.clone(), created)
    }
    .await;
    result.map_err(|mut error| {
        if created {
            error.location = format!("/api/runs/{run_id}").parse().ok();
        }
        error
    })
}

/// Replay/join before package preflight; absent/expired claims need current-package validation.
pub(crate) async fn lookup_start_idempotency<F, Fut>(
    call: &IdempotentCall<'_, F, Fut>,
) -> Result<StartIdempotencyLookup, ApiHttpError>
where
    F: FnOnce(ExecutorContext) -> Fut,
    Fut: std::future::Future<Output = Result<String, ApiError>>,
{
    let Some(key) = idempotency_key(call.headers)? else {
        return Ok(StartIdempotencyLookup::Absent);
    };
    require_current_index(call.state, false).await?;
    let digest = request_digest(call.scope, call.target, call.body, call.digest_context);
    let memory_pending = {
        let entries = call.state.idempotency.lock().await;
        match entries.get(&key) {
            Some(IdempotencyEntry::Pending {
                digest: stored,
                created_at,
                ..
            }) if created_at.elapsed() < call.state.idempotency_ttl => {
                if stored != &digest {
                    return Err(idempotency_conflict());
                }
                true
            }
            _ => false,
        }
    };
    if let Some(record) = load_durable_ready_async(
        call.state.runs_dir.clone(),
        key.clone(),
        call.state.idempotency_ttl,
    )
    .await?
        && let Some(response) = replay_ready(call.state, record, call.created, &digest).await?
    {
        return Ok(StartIdempotencyLookup::Ready(response));
    }

    if memory_pending {
        return Ok(StartIdempotencyLookup::Pending);
    }
    if let Some(pending_digest) = load_pending_digest_async(
        call.state.runs_dir.clone(),
        key.clone(),
        call.state.idempotency_timing.pending_lease_secs,
    )
    .await?
    {
        if pending_digest != digest {
            return Err(idempotency_conflict());
        }
        return Ok(StartIdempotencyLookup::Pending);
    }

    // A pending owner can publish Ready between the first Ready read and the
    // pending observation. Re-read before declaring this request new.
    if let Some(record) = load_durable_ready_async(
        call.state.runs_dir.clone(),
        key.clone(),
        call.state.idempotency_ttl,
    )
    .await?
        && let Some(response) = replay_ready(call.state, record, call.created, &digest).await?
    {
        return Ok(StartIdempotencyLookup::Ready(response));
    }
    Ok(StartIdempotencyLookup::Absent)
}

/// Digest-gated mutations: start/fork reserve and adopt; other mutations require
/// the adopted reservation to match their target. None context preserves legacy digests.
pub(crate) async fn with_idempotency<F, Fut>(
    call: IdempotentCall<'_, F, Fut>,
) -> Result<Response, ApiHttpError>
where
    F: FnOnce(ExecutorContext) -> Fut,
    Fut: std::future::Future<Output = Result<String, ApiError>>,
{
    with_prepared_fork(call, None).await
}

/// Internal-only plumbing; no route/CLI selects a prepared plan.
pub(crate) async fn with_prepared_fork<F, Fut>(
    call: IdempotentCall<'_, F, Fut>,
    prepared: Option<service::PreparedForkPlan>,
) -> Result<Response, ApiHttpError>
where
    F: FnOnce(ExecutorContext) -> Fut,
    Fut: std::future::Future<Output = Result<String, ApiError>>,
{
    let binding = prepared.as_ref().map(service::PreparedForkPlan::binding);
    if prepared.is_some() && (call.scope != "fork_run" || idempotency_key(call.headers)?.is_none())
    {
        return Err(ApiHttpError::internal(
            "admit_idempotency_claim",
            "prepared fork requires a keyed fork claim",
        ));
    }
    let IdempotentCall {
        state,
        headers,
        scope,
        target,
        body,
        digest_context,
        created,
        reserved_run_id,
        execute,
    } = call;
    let request_digest = request_digest(scope, target, body, digest_context);
    let Some(idempotency_key) = idempotency_key(headers)? else {
        // Unkeyed starts still need their reservation; mutations validate it against their target.
        let run_id = execute(ExecutorContext {
            reserved_run_id: reserved_run_id.clone(),
            operation_id: None,
        })
        .await
        .map_err(|e| ApiHttpError::from_api("execute_mutation", e))?;
        return snapshot_response(state, run_id, created).await;
    };
    require_current_index(state, true).await?;
    // Use only boot-frozen policy, never per-request environment reads.
    let policy_ttl = state.idempotency_ttl;
    let policy_max_entries = state.idempotency_max_entries;
    // Carry waiter run association across retries. Owner/generation and the
    // acceptance ID always come from the latest gated durable Owner outcome.
    let mut carried_adopted: Option<String> = None;
    let mut execution_gate = None;
    let mut claim_owner: Option<String> = None;
    let mut claim_generation: Option<u64> = None;
    let mut operation_id = None;
    let (owner_id, adopted_run_id, mut pending_guard) = 'admit: loop {
        let (owner_id, adopted_run_id, mut pending_guard) = loop {
            let (wait, owner_id, adopted_run_id) = {
                let mut idempotency = state.idempotency.lock().await;
                prune_idempotency(
                    &mut idempotency,
                    Instant::now(),
                    durable::now_unix().map_err(|_| {
                        ApiHttpError::internal("read_idempotency_clock", "before_unix_epoch")
                    })?,
                    policy_ttl,
                    policy_max_entries,
                );
                match idempotency.get(&idempotency_key) {
                    Some(IdempotencyEntry::Ready { record, .. }) => {
                        let record = record.clone();
                        drop(idempotency);
                        if let Some(response) =
                            replay_bound(state, record.clone(), created, &request_digest, binding)
                                .await?
                        {
                            return Ok(response);
                        }
                        let mut entries = state.idempotency.lock().await;
                        if matches!(entries.get(&idempotency_key), Some(IdempotencyEntry::Ready { record: current, .. }) if current == &record)
                        {
                            entries.remove(&idempotency_key);
                        }
                        continue;
                    }
                    Some(IdempotencyEntry::Pending {
                        digest,
                        binding: stored_binding,
                        completed,
                        ..
                    }) => {
                        if digest != &request_digest || stored_binding.as_ref() != binding {
                            return Err(idempotency_conflict());
                        }
                        (Some(completed.subscribe()), None, None)
                    }
                    None => {
                        // Durable claims arbitrate peers; recheck memory after off-thread I/O.
                        drop(idempotency);
                        // Canonical Ready outranks a new execution, including after restart.
                        let runs_dir = state.runs_dir.clone();
                        let key = idempotency_key.clone();
                        if let Some(durable) =
                            load_durable_ready_async(runs_dir, key, policy_ttl).await?
                            && let Some(response) =
                                replay_bound(state, durable, created, &request_digest, binding)
                                    .await?
                        {
                            return Ok(response);
                        }
                        // Only run creation needs orphan-sidecar discovery.
                        // Mutations bind to their target without a store scan.
                        if carried_adopted.is_none() && creates_run(scope) {
                            let runs_dir = state.runs_dir.clone();
                            let key = idempotency_key.clone();
                            if let Some(orphan) = {
                                let binding = binding.cloned();
                                storage("find_orphan", move || {
                                    durable::find_orphan_bound(
                                        &runs_dir,
                                        &key,
                                        policy_ttl,
                                        binding.as_ref(),
                                    )
                                })
                            }
                            .await
                            .map_err(durable::StoreError::internal_http)?
                            {
                                if orphan.digest != request_digest
                                    || orphan.binding.as_ref() != binding
                                {
                                    return Err(idempotency_conflict());
                                }
                                carried_adopted = Some(orphan.run_id);
                            }
                        }
                        let key = idempotency_key.clone();
                        let digest = request_digest.clone();
                        let reserved = carried_adopted.clone().or(reserved_run_id.clone());
                        let gate = acquire_execution_gate(
                            state.runs_dir.clone(),
                            idempotency_key.clone(),
                            request_digest.clone(),
                            state.idempotency_timing,
                        )
                        .await?;
                        execution_gate = Some(Arc::clone(&gate));
                        let adopted = match claim_durable_pending_async(
                            gate,
                            key,
                            digest,
                            reserved,
                            policy_ttl,
                            state.idempotency_timing,
                            !creates_run(scope),
                            binding.cloned(),
                        )
                        .await?
                        {
                            ClaimOutcome::Peer => {
                                execution_gate.take();
                                match durable::wait_for_peer_bound(
                                    &state.runs_dir,
                                    &idempotency_key,
                                    &request_digest,
                                    policy_ttl,
                                    state.idempotency_timing,
                                    binding,
                                )
                                .await?
                                {
                                    WaitOutcome::Ready(record) => {
                                        if let Some(response) = replay_bound(
                                            state,
                                            record,
                                            created,
                                            &request_digest,
                                            binding,
                                        )
                                        .await?
                                        {
                                            return Ok(response);
                                        }
                                        continue;
                                    }
                                    // The owner died before committing: loop back
                                    // and claim (adopting its run id) instead of
                                    // wedging on 503.
                                    WaitOutcome::RetryClaim { adopted_run_id } => {
                                        carried_adopted = carried_adopted.or(adopted_run_id);
                                        continue;
                                    }
                                }
                            }
                            ClaimOutcome::Owner {
                                operation_id: accepted_id,
                                run_id,
                                owner,
                                generation,
                            } => {
                                operation_id = Some(accepted_id);
                                claim_owner = Some(owner);
                                claim_generation = Some(generation);
                                run_id
                            }
                            ClaimOutcome::Ready(record) => {
                                // Committed between our last look and the claim.
                                execution_gate.take();
                                if let Some(response) =
                                    replay_bound(state, record, created, &request_digest, binding)
                                        .await?
                                {
                                    return Ok(response);
                                }
                                continue;
                            }
                            ClaimOutcome::Conflict => {
                                return Err(idempotency_conflict());
                            }
                        };
                        // Disk work raced local registration: recheck before
                        // inserting, releasing our durable claim on divergence.
                        let mut idempotency = state.idempotency.lock().await;
                        // Clone only the fields needed after the lock drops:
                        // the entry holds an unclonable watch sender.
                        enum Reexamined {
                            Ready,
                            Pending {
                                digest: String,
                                binding: Option<service::ForkPlanBinding>,
                                waiter: tokio::sync::watch::Receiver<bool>,
                            },
                            Absent,
                        }
                        let reexamined = match idempotency.get(&idempotency_key) {
                            Some(IdempotencyEntry::Ready { record, .. })
                                if !record.expired_at(
                                    durable::now_unix().map_err(|_| {
                                        ApiHttpError::internal(
                                            "read_idempotency_clock",
                                            "before_unix_epoch",
                                        )
                                    })?,
                                    policy_ttl,
                                ) =>
                            {
                                Reexamined::Ready
                            }
                            Some(IdempotencyEntry::Pending {
                                digest,
                                binding: stored_binding,
                                completed,
                                ..
                            }) => Reexamined::Pending {
                                digest: digest.clone(),
                                binding: stored_binding.clone(),
                                waiter: completed.subscribe(),
                            },
                            None | Some(IdempotencyEntry::Ready { .. }) => Reexamined::Absent,
                        };
                        match reexamined {
                            Reexamined::Ready => {
                                // We have not executed: release our exact claim
                                // and replay. Release failures must surface as 503.
                                let release = claim_owner.clone().zip(claim_generation);
                                drop(idempotency);
                                if let Some((owner, generation)) = release {
                                    release_durable_pending_or_503(
                                        Arc::clone(execution_gate.as_ref().ok_or_else(|| {
                                            ApiHttpError::internal(
                                                "admit_idempotency_claim",
                                                "missing execution gate",
                                            )
                                        })?),
                                        idempotency_key.clone(),
                                        owner,
                                        generation,
                                    )
                                    .await?;
                                }
                                execution_gate.take();
                                continue;
                            }
                            Reexamined::Pending {
                                digest,
                                binding: stored_binding,
                                waiter,
                            } => {
                                let release = claim_owner.clone().zip(claim_generation);
                                drop(idempotency);
                                if let Some((owner, generation)) = release {
                                    // Fail fast with 503 on release failure
                                    // (E02): a corrupt claim must not degrade
                                    // to warn plus wait-until-TTL.
                                    release_durable_pending_or_503(
                                        Arc::clone(execution_gate.as_ref().ok_or_else(|| {
                                            ApiHttpError::internal(
                                                "admit_idempotency_claim",
                                                "missing execution gate",
                                            )
                                        })?),
                                        idempotency_key.clone(),
                                        owner,
                                        generation,
                                    )
                                    .await?;
                                }
                                if digest != request_digest || stored_binding.as_ref() != binding {
                                    return Err(idempotency_conflict());
                                }
                                // A peer owns this key in memory: wait on its
                                // completion instead of executing twice. The
                                // next Owner arm overwrites the claim identity
                                // before any read, so no reset is needed here.
                                execution_gate.take();
                                (Some(waiter), None, None)
                            }
                            Reexamined::Absent => {
                                if idempotency.len() >= policy_max_entries {
                                    // Retain durable Pending across 503 so retries adopt the same run.
                                    drop(idempotency);
                                    return Err(ApiHttpError::service_unavailable(
                                        "too many idempotent requests are still in progress",
                                    ));
                                }
                                let (completed, _) = tokio::sync::watch::channel(false);
                                let owner_id = uuid::Uuid::now_v7();
                                idempotency.insert(
                                    idempotency_key.clone(),
                                    IdempotencyEntry::Pending {
                                        digest: request_digest.clone(),
                                        binding: binding.cloned(),
                                        owner_id,
                                        created_at: Instant::now(),
                                        completed,
                                    },
                                );
                                // Arm memory cleanup under the registration lock, before
                                // any fallible await (including the owner recheck).
                                let guard = PendingIdempotencyGuard::new(
                                    Arc::clone(state),
                                    idempotency_key.clone(),
                                    owner_id,
                                );
                                (None, Some((owner_id, guard)), adopted)
                            }
                        }
                    }
                }
            };
            if let Some((owner_id, guard)) = owner_id {
                break (owner_id, adopted_run_id, guard);
            }
            if let Some(mut completed) = wait {
                if !*completed.borrow() {
                    let _ = completed.changed().await;
                }
                continue;
            }
            // Fail closed on a broken admission invariant.
            return Err(ApiHttpError::internal(
                "admit_idempotency_claim",
                "idempotency admission must wait or assign an owner",
            ));
        };
        // Fail closed if the owner arm omitted its claim identity.
        let (owner, generation) = claim_owner.clone().zip(claim_generation).ok_or_else(|| {
            ApiHttpError::internal(
                "admit_idempotency_claim",
                "idempotency admission completed without a claim identity",
            )
        })?;
        // The gate spans claim/validation/service acceptance; expiry cannot replace its owner.
        match check_pending_owner_async(
            Arc::clone(execution_gate.as_ref().ok_or_else(|| {
                ApiHttpError::internal("admit_idempotency_claim", "missing execution gate")
            })?),
            idempotency_key.clone(),
            owner,
            generation,
            request_digest.clone(),
        )
        .await?
        {
            OwnerCheck::Current => break 'admit (owner_id, adopted_run_id, pending_guard),
            OwnerCheck::Superseded | OwnerCheck::Absent => {
                // Withdraw memory/wake waiters, then reclaim carrying the adopted ID.
                PendingIdempotencyGuard::withdraw(
                    Arc::clone(state),
                    idempotency_key.clone(),
                    owner_id,
                )
                .await;
                pending_guard.disarm();
                carried_adopted = carried_adopted.or(adopted_run_id);
                execution_gate.take();
                continue 'admit;
            }
        }
    };
    // Admission must carry a complete claim identity; never release with defaults.
    let ((claim_owner, claim_generation), operation_id) = claim_owner
        .zip(claim_generation)
        .zip(operation_id)
        .ok_or_else(|| {
            ApiHttpError::internal(
                "admit_idempotency_claim",
                "idempotency admission completed without a claim identity",
            )
        })?;
    let gate = Arc::clone(execution_gate.as_ref().ok_or_else(|| {
        ApiHttpError::internal("admit_idempotency_claim", "missing execution gate")
    })?);
    let execution = async {
        if let Some(plan) = prepared.as_ref() {
            let request: api::ForkRun = serde_json::from_slice(body)
                .map_err(|e| ApiHttpError::internal("decode_prepared_fork", e))?;
            let reserved = adopted_run_id
                .as_deref()
                .ok_or_else(|| ApiHttpError::internal("execute_prepared_fork", "missing_child"))?
                .to_owned();
            let mut bind_error = None;
            state
                .service
                .fork_run_prepared(target, request, adopted_run_id.clone(), Some(plan), || {
                    durable::bind_pending_gated(
                        &gate,
                        &idempotency_key,
                        &request_digest,
                        &claim_owner,
                        claim_generation,
                        &reserved,
                        plan.binding(),
                    )
                    .map_err(|error| match error {
                        durable::BindPendingError::Conflict => ApiError::Conflict {
                            detail: "fork binding CAS conflict".into(),
                        },
                        durable::BindPendingError::Storage(error) => {
                            bind_error = Some(error);
                            ApiError::internal("binding failed")
                        }
                    })
                })
                .await
                .map_err(|e| match bind_error {
                    Some(error) => error.internal_http(),
                    None => ApiHttpError::from_api("execute_prepared_fork", e),
                })
        } else {
            execute(ExecutorContext {
                reserved_run_id: adopted_run_id,
                operation_id: Some(operation_id),
            })
            .await
            .map_err(|e| ApiHttpError::from_api("execute_mutation", e))
        }
    };
    let run_id = match service::with_acceptance_guard(gate.clone(), execution).await {
        Ok(run_id) => run_id,
        Err(error) => {
            // Errors cannot prove absence of effects. Retain durable evidence/acceptance ID;
            // only memory waiters withdraw, including for an unreconciled effect-free failure.
            PendingIdempotencyGuard::withdraw(Arc::clone(state), idempotency_key.clone(), owner_id)
                .await;
            pending_guard.disarm();
            return Err(error);
        }
    };
    // Start/fork sidecars recover Ready loss; mutation targets need neither scan nor sidecar.
    if creates_run(scope)
        && let Err(error) = write_orphan_record_async(
            gate.clone(),
            state.runs_dir.clone(),
            run_id.clone(),
            idempotency_key.clone(),
            request_digest.clone(),
            binding.cloned(),
        )
        .await
    {
        tracing::warn!(
            diagnostic_code = "idempotency_orphan_write_failed",
            operation = error.operation, file = error.file(), run_id = %policy::sanitize_diagnostic_value(&run_id),
            path = "meta/idempotency.json", cause = %error,
            "idempotency orphan record write failed; Ready commit remains primary"
        );
    }
    // Commit before memory publication or HTTP success. Damaged/external state
    // may make a same-digest winner differ: cancel surplus execution, surfacing
    // settlement errors. The gate excludes such races among conforming peers.
    let settle_orphan = |run_id: String| {
        let gate = gate.clone();
        async move {
            service::with_acceptance_guard(gate, state.service.cancel(run_id))
                .await
                .map_err(|e| ApiHttpError::from_api("cancel_orphan", e))
        }
    };
    let mut snapshot_guard = Some(lock_snapshot(&state.service, &run_id).await?);
    let committed = match store_durable_ready_async(
        gate.clone(),
        idempotency_key.clone(),
        request_digest.clone(),
        run_id.clone(),
        claim_owner.clone(),
        claim_generation,
        policy_ttl,
        binding.cloned(),
    )
    .await
    {
        Ok(committed) => {
            if committed.run_id != run_id {
                snapshot_guard.take();
                // Settle surplus execution before returning the winner.
                settle_orphan(run_id.clone()).await?;
            }
            committed
        }
        Err(error) => {
            snapshot_guard.take();
            let StoreReadyError::Storage(error) = error else {
                if binding.is_some() {
                    return Err(idempotency_conflict());
                }
                release_durable_pending_or_503(
                    gate.clone(),
                    idempotency_key.clone(),
                    claim_owner.clone(),
                    claim_generation,
                )
                .await?;
                settle_orphan(run_id.clone()).await?;
                return Err(idempotency_conflict());
            };
            let failure = error.internal_http();
            // Only a committed same-digest winner proves surplus execution.
            // Otherwise preserve the executed run for adoption, not cancellation.
            if let Ok(Some(committed)) = load_durable_ready_async(
                state.runs_dir.clone(),
                idempotency_key.clone(),
                policy_ttl,
            )
            .await
                && binding.is_none()
                && committed.digest == request_digest
                && committed.binding.as_ref() == binding
                && committed.run_id != run_id
            {
                settle_orphan(run_id.clone()).await?;
                // Owner-checked release protects successors; preserve the original storage error.
                if let Err(error) = release_durable_pending_async(
                    gate.clone(),
                    idempotency_key.clone(),
                    claim_owner.clone(),
                    claim_generation,
                )
                .await
                {
                    tracing::warn!(
                        diagnostic_code = "idempotency_orphan_release_failed",
                        operation = "release_orphan_pending",
                        key_digest = %hex::encode(&Sha256::digest(idempotency_key.as_bytes())[..8]),
                        run_id = %policy::sanitize_diagnostic_value(&run_id),
                        generation = claim_generation,
                        error_operation = error.operation,
                        file = error.file(),
                        cause = %error,
                        "idempotency orphan claim release failed after surplus settlement; original storage error preserved"
                    );
                }
            }
            // Withdraw memory only; retain durable Pending and its executed run for
            // reconciliation. Age alone never retires ambiguous evidence.
            let completed = {
                let mut idempotency = state.idempotency.lock().await;
                if matches!(
                    idempotency.get(&idempotency_key),
                    Some(IdempotencyEntry::Pending {
                        owner_id: current,
                        ..
                    }) if *current == owner_id
                ) {
                    match idempotency.remove(&idempotency_key) {
                        Some(IdempotencyEntry::Pending { completed, .. }) => Some(completed),
                        _ => None,
                    }
                } else {
                    None
                }
            };
            pending_guard.disarm();
            if let Some(completed) = completed {
                let _ = completed.send(true);
            }
            return Err(failure);
        }
    };
    let committed_record = committed.clone();
    let committed_run_id = committed.run_id.clone();
    let completed = {
        let mut idempotency = state.idempotency.lock().await;
        let completed = if matches!(
            idempotency.get(&idempotency_key),
            Some(IdempotencyEntry::Pending {
                owner_id: current,
                ..
            }) if *current == owner_id
        ) {
            match idempotency.remove(&idempotency_key) {
                Some(IdempotencyEntry::Pending { completed, .. }) => Some(completed),
                _ => None,
            }
        } else {
            None
        };
        idempotency.insert(idempotency_key.clone(), IdempotencyEntry::ready(committed));
        completed
    };
    release_durable_pending_or_503(
        Arc::clone(execution_gate.as_ref().ok_or_else(|| {
            ApiHttpError::internal("admit_idempotency_claim", "missing execution gate")
        })?),
        idempotency_key.clone(),
        claim_owner.clone(),
        claim_generation,
    )
    .await?;
    pending_guard.disarm();
    if let Some(completed) = completed {
        let _ = completed.send(true);
    }
    drop(gate);
    drop(execution_gate);
    if snapshot_guard.is_some() {
        snapshot_response(state, committed_run_id, created).await
    } else {
        replay_bound(state, committed_record, created, &request_digest, binding)
            .await?
            .ok_or_else(|| {
                ApiHttpError::service_unavailable(
                    "idempotency mapping changed; retry with the same key",
                )
            })
    }
}

async fn lock_snapshot(
    service: &service::LocalService,
    id: &str,
) -> Result<service::RunAdmissionLock, ApiHttpError> {
    use service::SnapshotLockError::*;
    service
        .lock_idempotency_snapshot(id)
        .await
        .map_err(|error| {
            let (path, cause) = match error {
                InvalidId => return ApiHttpError::bad_request("invalid idempotency run id"),
                Shutdown { target } => (target, "shutdown".into()),
                Lock { target, source } => (target, crate::server::error::service_cause(&source)),
            };
            tracing::error!(
                diagnostic_code = "idempotency_snapshot_lock_failed", operation = "lock_snapshot",
                run_id = %crate::server::error::ReadContext::new(id, None).run_id,
                path, cause, "idempotency snapshot admission failed"
            );
            ApiHttpError::internal_response()
        })
}

/// Admission precedes the final exact canonical identity/TTL check. Expiry or
/// replacement falls through to normal claiming; cached records cannot replay
/// a journal that GC was allowed to collect. No execution-gate read lock.
async fn replay_ready(
    state: &Arc<AppState>,
    record: durable::DurableIdempotencyRecord,
    created: bool,
    expected_digest: &str,
) -> Result<Option<Response>, ApiHttpError> {
    replay_bound(state, record, created, expected_digest, None).await
}
async fn replay_bound(
    state: &Arc<AppState>,
    record: durable::DurableIdempotencyRecord,
    created: bool,
    expected_digest: &str,
    binding: Option<&service::ForkPlanBinding>,
) -> Result<Option<Response>, ApiHttpError> {
    let _admission = lock_snapshot(&state.service, &record.run_id).await?;
    let dir = state.runs_dir.clone();
    let key = record.key.clone();
    let current = storage("read_ready", move || durable::read_ready(&dir, &key))
        .await
        .map_err(durable::StoreError::internal_http)?;
    let expired = record.expired_at(
        durable::now_unix()
            .map_err(|_| ApiHttpError::internal("read_idempotency_clock", "before_unix_epoch"))?,
        state.idempotency_ttl,
    );
    if current.as_ref() != Some(&record) || expired {
        if current.is_none() && !expired {
            return Err(ApiHttpError::internal(
                "admit_idempotency_claim",
                "unexpired idempotency Ready disappeared",
            ));
        }
        return Ok(None);
    }
    if record.digest != expected_digest || record.binding.as_ref() != binding {
        return Err(idempotency_conflict());
    }
    state
        .idempotency
        .lock()
        .await
        .insert(record.key.clone(), IdempotencyEntry::ready(record.clone()));
    snapshot_response(state, record.run_id, created)
        .await
        .map(Some)
}

pub(crate) fn idempotency_conflict() -> ApiHttpError {
    ApiHttpError::from_api(
        "admit_idempotency_claim",
        ApiError::Conflict {
            detail: "Idempotency-Key was already used with a different request".into(),
        },
    )
}

/// Release failure surfaces as 503, never silent waiting over damaged evidence.
async fn release_durable_pending_or_503(
    gate: Arc<ExecutionGate>,
    key: String,
    owner: String,
    generation: u64,
) -> Result<(), ApiHttpError> {
    if release_durable_pending_async(gate, key, owner, generation)
        .await
        .is_err()
    {
        return Err(ApiHttpError::service_unavailable(
            "idempotent request is still in progress elsewhere; retry with the same key",
        ));
    }
    Ok(())
}

/// Dropping this future stops retries; no blocking lock wait survives it.
async fn acquire_execution_gate(
    runs_dir: camino::Utf8PathBuf,
    key: String,
    digest: String,
    timing: config::IdempotencyTiming,
) -> Result<Arc<ExecutionGate>, ApiHttpError> {
    let started = tokio::time::Instant::now();
    loop {
        let dir = runs_dir.clone();
        let key = key.clone();
        let expected = digest.clone();
        let (gate, conflict) = tokio::task::spawn_blocking(move || {
            let gate = ExecutionGate::try_acquire(&dir, &key)?;
            // Observation can reject conflicts, never grant ownership.
            let conflict = gate.is_none()
                && durable::load_durable_pending_digest_result(
                    &dir,
                    &key,
                    timing.pending_lease_secs,
                )?
                .is_some_and(|stored| stored != expected);
            Ok((gate, conflict))
        })
        .await
        .map_err(|e| ApiHttpError::internal("acquire_execution_gate", e))?
        .map_err(durable::StoreError::gate_http)?;
        if conflict {
            return Err(idempotency_conflict());
        }
        if let Some(gate) = gate {
            return Ok(Arc::new(gate));
        }
        if started.elapsed() >= timing.peer_wait {
            return Err(ApiHttpError::service_unavailable(
                "idempotent request is still in progress elsewhere; retry with the same key",
            ));
        }
        tokio::time::sleep(timing.poll_delay(started.elapsed())).await;
    }
}

/// Off-thread claim publication under the execution gate.
#[allow(clippy::too_many_arguments)] // Same durable protocol identity across the blocking boundary.
async fn claim_durable_pending_async(
    gate: Arc<ExecutionGate>,
    key: String,
    digest: String,
    reserved_run_id: Option<String>,
    ttl: std::time::Duration,
    timing: config::IdempotencyTiming,
    require_target: bool,
    binding: Option<service::ForkPlanBinding>,
) -> Result<ClaimOutcome, ApiHttpError> {
    tokio::task::spawn_blocking(move || {
        durable::claim_pending_bound(
            &gate,
            &key,
            &digest,
            reserved_run_id,
            ttl,
            timing,
            require_target,
            binding.as_ref(),
        )
    })
    .await
    .map_err(|error| ApiHttpError::internal("claim_pending", error))?
}

async fn require_current_index(state: &AppState, initialize: bool) -> Result<(), ApiHttpError> {
    let runs = state.runs_dir.clone();
    storage("check_idempotency_index", move || {
        durable::ensure_current(&runs, initialize)
    })
    .await
    .map_err(|error| match error.operation {
        "require_index" => ApiHttpError::service_unavailable(error.to_string()),
        _ => error.internal_http(),
    })
}

async fn load_pending_digest_async(
    directory: camino::Utf8PathBuf,
    pending_key: String,
    lease_secs: u64,
) -> Result<Option<String>, ApiHttpError> {
    storage("load_pending_digest", move || {
        durable::load_durable_pending_digest_result(&directory, &pending_key, lease_secs)
    })
    .await
    .map_err(durable::StoreError::record_http)
}

async fn load_durable_ready_async(
    runs_dir: camino::Utf8PathBuf,
    key: String,
    ttl: std::time::Duration,
) -> Result<Option<durable::DurableIdempotencyRecord>, ApiHttpError> {
    storage("load_durable_ready", move || {
        load_durable_ready_result(&runs_dir, &key, ttl)
    })
    .await
    .map_err(durable::StoreError::internal_http)
}

/// Every filesystem storage closure runs off Tokio; join/I/O errors fail closed.
async fn storage<T: Send + 'static, E: From<durable::StoreError> + Send + 'static>(
    operation: &'static str,
    work: impl FnOnce() -> Result<T, E> + Send + 'static,
) -> Result<T, E> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|error| durable::StoreError::task(operation, error))?
}

#[allow(clippy::too_many_arguments)] // Same durable protocol identity across the blocking boundary.
async fn store_durable_ready_async(
    gate: Arc<ExecutionGate>,
    key: String,
    digest: String,
    run_id: String,
    owner: String,
    generation: u64,
    ttl: std::time::Duration,
    binding: Option<service::ForkPlanBinding>,
) -> Result<durable::DurableIdempotencyRecord, durable::StoreReadyError> {
    storage("commit_ready", move || {
        durable::store_ready_bound(
            &gate,
            &key,
            &digest,
            &run_id,
            &owner,
            generation,
            ttl,
            binding.as_ref(),
        )
    })
    .await
}

async fn release_durable_pending_async(
    gate: Arc<ExecutionGate>,
    key: String,
    owner: String,
    generation: u64,
) -> Result<(), durable::StoreError> {
    storage("release_pending", move || {
        durable::release_durable_pending_gated(&gate, &key, &owner, generation)
    })
    .await
    .inspect_err(|error| {
        tracing::warn!(
            diagnostic_code = "idempotency_release_failed",
            operation = error.operation, file = error.file(), generation,
            cause = %error,
            "idempotency claim release failed"
        );
    })
}

async fn check_pending_owner_async(
    gate: Arc<ExecutionGate>,
    key: String,
    owner: String,
    generation: u64,
    expected_digest: String,
) -> Result<OwnerCheck, ApiHttpError> {
    #[cfg(test)]
    tests::owner_recheck_boundary().await;
    storage("check_pending_owner", move || {
        durable::check_pending_owner_gated(&gate, &key, &owner, generation, &expected_digest)
    })
    .await
    .map_err(durable::StoreError::internal_http)
}

async fn write_orphan_record_async(
    gate: Arc<ExecutionGate>,
    runs_dir: camino::Utf8PathBuf,
    run_id: String,
    key: String,
    digest: String,
    binding: Option<service::ForkPlanBinding>,
) -> Result<(), durable::StoreError> {
    storage("write_orphan", move || {
        let _gate = gate;
        durable::write_orphan_bound(&runs_dir, &key, &digest, &run_id, binding.as_ref())
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::{BTreeMap, BTreeSet};

    fn observation_path(root: &camino::Utf8Path, path: &camino::Utf8Path) -> camino::Utf8PathBuf {
        path.strip_prefix(root)
            .unwrap()
            .components()
            .map(|component| component.as_str())
            .collect::<Vec<_>>()
            .join("/")
            .into()
    }

    #[test]
    fn prepared_fork_observation_paths_are_host_independent() {
        let root = camino::Utf8Path::new("source-run");
        let path = root.join("workspace").join("files").join("private.json");
        let observed_path = observation_path(root, &path);
        assert_eq!(
            observed_path,
            camino::Utf8PathBuf::from("workspace/files/private.json")
        );
        let _plan = service::PreparedForkPlan::new(
            &"a".repeat(64),
            vec![service::ForkFileObservation {
                path: observed_path,
                length: 1,
                sha256: "b".repeat(64),
            }],
        )
        .unwrap();
    }

    // Task-local one-shot boundary: no global hook or wall-clock scheduling race.
    tokio::task_local! {
        static OWNER_RECHECK: std::cell::RefCell<Option<(
            tokio::sync::oneshot::Sender<()>, tokio::sync::oneshot::Receiver<()>,
        )>>;
    }

    pub(super) async fn owner_recheck_boundary() {
        let hook = OWNER_RECHECK
            .try_with(|hook| hook.borrow_mut().take())
            .ok()
            .flatten();
        if let Some((reached, resume)) = hook {
            let _ = reached.send(());
            let _ = resume.await;
        }
    }

    #[tokio::test]
    async fn owner_recheck_abort_and_error_wake_memory_waiters_and_allow_retry() {
        use std::time::Duration;
        for mode in ["abort", "error"] {
            let runs = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir())
                .unwrap()
                .join(format!("mod-recheck-{mode}-{}", uuid::Uuid::now_v7()));
            let _temp_guard = ModTempGuard(runs.clone());
            let state = mod_test_state(&runs);
            let reserved = state
                .service
                .reserve_start_run_id("hello-template")
                .unwrap();
            let key = "recheck-boundary";
            let mut headers = HeaderMap::new();
            headers.insert(policy::IDEMPOTENCY_HEADER, key.parse().unwrap());
            let (reached, at_boundary) = tokio::sync::oneshot::channel();
            let (resume, wait) = tokio::sync::oneshot::channel();
            let owner_state = state.clone();
            let owner_headers = headers.clone();
            let owner_reserved = reserved.clone();
            let owner = tokio::spawn(OWNER_RECHECK.scope(
                std::cell::RefCell::new(Some((reached, wait))),
                async move {
                    with_idempotency(IdempotentCall {
                        state: &owner_state,
                        headers: &owner_headers,
                        scope: "start_run",
                        target: "",
                        body: b"recheck",
                        digest_context: None,
                        created: true,
                        reserved_run_id: Some(owner_reserved),
                        execute: |_| async { panic!("failed owner must not execute") },
                    })
                    .await
                },
            ));
            tokio::time::timeout(Duration::from_secs(5), at_boundary)
                .await
                .unwrap()
                .unwrap();
            let mut completed = match state.idempotency.lock().await.get(key).unwrap() {
                IdempotencyEntry::Pending { completed, .. } => completed.subscribe(),
                _ => panic!("owner must be Pending before recheck"),
            };
            let path = runs.join("idempotency").join(format!(
                "{}.pending.json",
                hex::encode(Sha256::digest(key.as_bytes()))
            ));
            let original = std::fs::read(&path).unwrap();
            if mode == "abort" {
                owner.abort();
                assert!(owner.await.unwrap_err().is_cancelled());
                assert_eq!(std::fs::read(&path).unwrap(), original);
            } else {
                // Real recheck error, not a mocked outcome. Restore the exact
                // evidence afterward so retry exercises the normal claim path.
                std::fs::write(&path, b"not-json").unwrap();
                resume.send(()).unwrap();
                assert_eq!(owner.await.unwrap().unwrap_err().problem.status, 500);
                std::fs::write(&path, &original).unwrap();
            }
            tokio::time::timeout(Duration::from_secs(5), completed.changed())
                .await
                .unwrap()
                .unwrap();
            assert!(*completed.borrow());
            assert!(!state.idempotency.lock().await.contains_key(key));
            // Expire only the test claim; keep real run creation under retry.
            let request = api::StartRun {
                generator_id: "hello-template".into(),
                inputs: BTreeMap::from([("name".into(), serde_json::json!("recheck"))]),
                ..Default::default()
            };
            let mut claim: serde_json::Value = serde_json::from_slice(&original).unwrap();
            claim["created_at_unix"] = 1.into();
            std::fs::write(&path, serde_json::to_vec(&claim).unwrap()).unwrap();
            let expected = reserved.clone();
            let retry_state = state.clone();
            let service = state.service.clone();
            let (entered, wait) = tokio::sync::oneshot::channel();
            let retry = tokio::spawn(async move {
                with_idempotency(IdempotentCall {
                    state: &retry_state,
                    headers: &headers,
                    scope: "start_run",
                    target: "",
                    body: b"recheck",
                    digest_context: None,
                    created: true,
                    reserved_run_id: None,
                    execute: move |context| async move {
                        let adopted = context.reserved_run_id;
                        assert_eq!(adopted.as_ref(), Some(&expected));
                        entered.send(()).unwrap();
                        tokio::task::yield_now().await;
                        service.start_run_with_id(request, adopted).await
                    },
                })
                .await
            });
            match tokio::time::timeout(Duration::from_secs(5), wait).await {
                Ok(Ok(())) => {}
                result => {
                    retry.abort();
                    panic!("retry did not reach run creation: {result:?}");
                }
            }
            let result = retry.await.unwrap().unwrap();
            assert_eq!(result.status(), axum::http::StatusCode::CREATED);
            assert_eq!(
                durable::load_durable_ready_result(&runs, key, policy::IDEMPOTENCY_TTL)
                    .unwrap()
                    .unwrap()
                    .run_id,
                reserved
            );
            assert!(!path.exists());
        }
    }

    #[tokio::test]
    async fn withdrawn_memory_owner_cannot_remove_successor() {
        let runs = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir())
            .unwrap()
            .join(format!("mod-successor-{}", uuid::Uuid::now_v7()));
        let _temp_guard = ModTempGuard(runs.clone());
        let state = mod_test_state(&runs);
        let key = "successor".to_owned();
        let old_owner = uuid::Uuid::now_v7();
        let successor = uuid::Uuid::now_v7();
        let (completed, mut waiter) = tokio::sync::watch::channel(false);
        state.idempotency.lock().await.insert(
            key.clone(),
            IdempotencyEntry::Pending {
                binding: None,
                digest: "digest".into(),
                owner_id: successor,
                created_at: Instant::now(),
                completed,
            },
        );
        // Await the exact cleanup used by Drop, with a superseded identity;
        // no scheduler timing is needed to prove the successor survives it.
        PendingIdempotencyGuard::withdraw(state.clone(), key.clone(), old_owner).await;
        assert!(matches!(state.idempotency.lock().await.get(&key),
            Some(IdempotencyEntry::Pending { owner_id, .. }) if *owner_id == successor));
        assert!(!waiter.has_changed().unwrap());
        PendingIdempotencyGuard::withdraw(state.clone(), key.clone(), successor).await;
        waiter.changed().await.unwrap();
        assert!(*waiter.borrow());
        assert!(!state.idempotency.lock().await.contains_key(&key));
    }

    /// Removes the temp runs dir on drop so a failed assertion cannot leak
    /// test directories.
    struct ModTempGuard(camino::Utf8PathBuf);
    impl Drop for ModTempGuard {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(self.0.as_std_path());
        }
    }

    fn mod_test_state(runs: &camino::Utf8PathBuf) -> Arc<AppState> {
        let workspace = camino::Utf8PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .and_then(|path| path.parent())
            .expect("workspace root should exist")
            .to_path_buf();
        Arc::new(AppState {
            service: crate::test_service(workspace.join("fixtures/generators"), runs.clone(), None)
                .expect("service should initialize"),
            runs_dir: runs.clone(),
            oauth_origin: None,
            oauth_allowed_origins: BTreeSet::new(),
            oauth_callback_url: None,
            idempotency: tokio::sync::Mutex::new(BTreeMap::new()),
            idempotency_timing: crate::server::idempotency::config::IdempotencyTiming::DEFAULT,
            idempotency_ttl: policy::IDEMPOTENCY_TTL,
            idempotency_max_entries: policy::IDEMPOTENCY_MAX_ENTRIES,
            idempotency_sweep: Default::default(),
            api_token_digest: None,
            artifact_limits: service::ArtifactZipLimits::default(),
            artifact_response_budget:
                crate::server::artifact_response::ArtifactResponseBudget::new(None).unwrap(),
            asset_limit: None,
            max_request_bytes: None,
            metrics_policy: crate::server::MetricsPolicy::default(),
            shutdown: tokio_util::sync::CancellationToken::new(),
        })
    }

    #[tokio::test]
    async fn recall_recheck_decision_withdraws_and_reclaims_with_real_state() {
        // The `with_idempotency` admit loop cannot be unit-isolated without
        // mocks: admission intertwines the async memory map, the blocking
        // durable file lock, and the service snapshot. Isolating the loop
        // body would require stubbing AppState or the filesystem, which is
        // forbidden. This test therefore drives the loop decision function
        // (`check_pending_owner`) in isolation with real tempdir-backed
        // durable state plus the exact memory-withdrawal step the loop runs
        // on Superseded/Absent, then reclaims through the real claim path.
        let runs = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir())
            .expect("temporary directory path should be UTF-8")
            .join(format!("mod-recall-{}", uuid::Uuid::now_v7()));
        let _temp_guard = ModTempGuard(runs.clone());
        let state = mod_test_state(&runs);
        let key = "recall-decision".to_string();
        let digest = "digest".to_string();
        let owner_id = uuid::Uuid::now_v7();
        {
            let (completed, _) = tokio::sync::watch::channel(false);
            state.idempotency.lock().await.insert(
                key.clone(),
                IdempotencyEntry::Pending {
                    binding: None,
                    digest: digest.clone(),
                    owner_id,
                    created_at: Instant::now(),
                    completed,
                },
            );
        }
        // A live foreign claim reads as Superseded for a stale identity.
        let (owner, generation) = match claim_durable_pending(
            &runs,
            &key,
            &digest,
            Some("run-A".into()),
            policy::IDEMPOTENCY_TTL,
            &state.idempotency_sweep,
        )
        .expect("claim should not error")
        {
            ClaimOutcome::Owner {
                owner, generation, ..
            } => (owner, generation),
            other => panic!("expected owner, got {other:?}"),
        };
        assert!(matches!(
            check_pending_owner(&runs, &key, "stale-owner", 0, &digest),
            Ok(OwnerCheck::Superseded)
        ));
        assert!(matches!(
            check_pending_owner(&runs, &key, &owner, generation, &digest),
            Ok(OwnerCheck::Current)
        ));
        // The loop withdraws only its own memory entry on Superseded/Absent:
        // replicate that exact step with real state.
        {
            let mut idempotency = state.idempotency.lock().await;
            if matches!(
                idempotency.get(&key),
                Some(IdempotencyEntry::Pending {
                    owner_id: current,
                    ..
                }) if *current == owner_id
            ) {
                idempotency.remove(&key);
            }
        }
        assert!(
            !state.idempotency.lock().await.contains_key(&key),
            "a superseded owner must withdraw its memory entry before reclaiming"
        );
        // A released claim reads as Absent and reclaims as a fresh Owner.
        release_durable_pending(&runs, &key, &owner, generation).expect("release should succeed");
        assert!(matches!(
            check_pending_owner(&runs, &key, &owner, generation, &digest),
            Ok(OwnerCheck::Absent)
        ));
        match claim_durable_pending(
            &runs,
            &key,
            &digest,
            Some("run-A".into()),
            policy::IDEMPOTENCY_TTL,
            &state.idempotency_sweep,
        )
        .expect("reclaim should not error")
        {
            ClaimOutcome::Owner { .. } => {}
            other => panic!("absent claim must reclaim as owner, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn with_idempotency_recall_loop_converges_on_one_run() {
        // Smallest real harness for the full `with_idempotency`
        // Superseded/Gone recall-and-reclaim loop at the mod layer: two
        // concurrent same-key admissions through `with_idempotency` itself
        // (not the HTTP handler) with a real service and real tempdir
        // storage. Exactly one executes and both converge on one run.
        use api::StartRun;
        use axum::http::{HeaderMap, HeaderValue};
        use serde_json::json;

        let runs = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir())
            .expect("temporary directory path should be UTF-8")
            .join(format!("mod-recall-loop-{}", uuid::Uuid::now_v7()));
        let _temp_guard = ModTempGuard(runs.clone());
        let state = mod_test_state(&runs);
        let request = StartRun {
            generator_id: "hello-template".into(),
            inputs: BTreeMap::from([("name".into(), json!("test"))]),
            ..Default::default()
        };
        let body = serde_json::to_vec(&request).expect("request should serialize");
        let mut headers = HeaderMap::new();
        headers.insert(
            policy::IDEMPOTENCY_HEADER,
            HeaderValue::from_static("mod-recall-loop"),
        );
        let call_once = |state: Arc<AppState>,
                         headers: HeaderMap,
                         body: Vec<u8>,
                         request: StartRun| async move {
            let reserved = state
                .service
                .reserve_start_run_id(&request.generator_id)
                .expect("reservation should succeed");
            let service = state.service.clone();
            let req = request.clone();
            with_idempotency(IdempotentCall {
                state: &state,
                headers: &headers,
                scope: "start_run",
                target: "",
                body: &body,
                digest_context: None,
                created: true,
                reserved_run_id: Some(reserved),
                execute: |context| async move {
                    let adopted = context.reserved_run_id;
                    let Some(adopted) = adopted else {
                        return Err(api::ApiError::Internal {
                            detail: "idempotency reservation is missing; commit refused".into(),
                        });
                    };
                    service.start_run_with_id(req, Some(adopted)).await
                },
            })
            .await
        };
        let (first, second) = tokio::join!(
            call_once(
                Arc::clone(&state),
                headers.clone(),
                body.clone(),
                request.clone()
            ),
            call_once(Arc::clone(&state), headers, body, request)
        );
        let first = first.expect("first recall request should succeed");
        let second = second.expect("second recall request should converge");
        assert_eq!(
            first.headers().get(axum::http::header::LOCATION),
            second.headers().get(axum::http::header::LOCATION),
            "recall-and-reclaim must converge on one run"
        );
        assert_eq!(
            state
                .service
                .list_run_items()
                .await
                .expect("runs should list")
                .len(),
            1,
            "exactly one run must execute"
        );
    }

    #[tokio::test]
    async fn execute_error_preserves_durable_claim_for_ambiguous_acceptance() {
        // Observed ambiguous acceptance: `service.cancel` publishes its
        // durable mailbox before returning Conflict/error. The `with_idempotency`
        // execution error must therefore preserve the durable Pending claim;
        // only the process-local waiter entry is withdrawn and woken. A
        // same-key retry must rejoin as Peer, never immediately execute as a
        // fresh owner. Real service and tempdir storage, no mocks.
        use axum::http::{HeaderMap, HeaderValue};

        let runs = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir())
            .expect("temporary directory path should be UTF-8")
            .join(format!("mod-ambiguous-{}", uuid::Uuid::now_v7()));
        let _temp_guard = ModTempGuard(runs.clone());
        let state = mod_test_state(&runs);
        let key = "ambiguous-acceptance";
        let scope = "cancel";
        let run_id = state
            .service
            .start_run(api::StartRun {
                generator_id: "ask-user".into(),
                ..Default::default()
            })
            .await
            .expect("mutation target should exist before claim publication");
        let target = run_id.as_str();
        let body = b"cancel-payload";
        let digest = request_digest(scope, target, body, None);
        let mut headers = HeaderMap::new();
        headers.insert(
            policy::IDEMPOTENCY_HEADER,
            HeaderValue::from_str(key).expect("key should be a valid header"),
        );
        let side_effect = runs.join("mailbox-side-effect");
        let side_effect_for_execute = side_effect.clone();
        let error = with_idempotency(IdempotentCall {
            state: &state,
            headers: &headers,
            scope,
            target,
            body,
            digest_context: None,
            created: false,
            reserved_run_id: Some(target.to_string()),
            execute: |context| async move {
                let reserved = context.reserved_run_id;
                assert_eq!(
                    reserved.as_deref(),
                    Some(target),
                    "reservation must ride into execution"
                );
                // Simulate the accepted cancel mailbox before the error.
                std::fs::write(&side_effect_for_execute, b"mailbox").map_err(|error| {
                    api::ApiError::Internal {
                        detail: format!("test setup failed: {error}"),
                    }
                })?;
                Err(api::ApiError::Conflict {
                    detail: "run `run-1` is executing elsewhere; cancel was signaled".into(),
                })
            },
        })
        .await
        .expect_err("ambiguous execution error must surface");
        assert_eq!(
            error.problem.status,
            axum::http::StatusCode::CONFLICT.as_u16(),
            "ambiguous cancel error must surface as 409, got: {error:?}"
        );
        assert!(
            side_effect.is_file(),
            "the accepted side effect must exist before the error is assessed"
        );
        // Durable evidence remains under the same identity.
        assert_eq!(
            durable::load_durable_pending_digest_result(
                &runs,
                key,
                state.idempotency_timing.pending_lease_secs
            )
            .expect("pending digest should read"),
            Some(digest.clone()),
            "the durable claim digest must survive the execution error"
        );
        let pending_path = runs.join("idempotency").join(format!(
            "{}.pending.json",
            hex::encode(Sha256::digest(key.as_bytes()))
        ));
        let before = std::fs::read(pending_path.as_std_path())
            .expect("pending claim file must survive the execution error");
        assert!(
            !state.idempotency.lock().await.contains_key(key),
            "the process-local waiter entry must be withdrawn on execution error"
        );
        // Same-key same-digest work cannot immediately execute as a fresh
        // owner: it rejoins as Peer. A different digest still conflicts.
        assert!(
            matches!(
                claim_durable_pending(
                    &runs,
                    key,
                    &digest,
                    Some("run-fresh".into()),
                    policy::IDEMPOTENCY_TTL,
                    &state.idempotency_sweep,
                )
                .expect("reclaim should not fail"),
                ClaimOutcome::Peer
            ),
            "preserved claim must force a same-digest retry into Peer, never Owner"
        );
        assert!(
            matches!(
                claim_durable_pending(
                    &runs,
                    key,
                    "different-digest",
                    Some("run-fresh".into()),
                    policy::IDEMPOTENCY_TTL,
                    &state.idempotency_sweep,
                )
                .expect("conflict check should not fail"),
                ClaimOutcome::Conflict
            ),
            "preserved claim must still conflict a different digest"
        );
        assert_eq!(
            std::fs::read(pending_path.as_std_path()).expect("pending should still read"),
            before,
            "a failed fresh claim must not replace the preserved evidence"
        );
    }

    #[tokio::test]
    async fn stale_commit_with_ready_present_cancels_surplus_through_with_idempotency() {
        // Defensive behavior under externally damaged state: gate-aware peers
        // cannot supersede a live execution, so this test deliberately bypasses
        // the protocol to plant Ready plus a corrupt Pending. The refusal must
        // still settle a surplus run. This is not a supported peer takeover.
        // Real service and tempdir storage, no mocks.
        use api::StartRun;
        use axum::http::{HeaderMap, HeaderValue};
        use serde_json::json;
        use sha2::Digest as _;

        let runs = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir())
            .expect("temporary directory path should be UTF-8")
            .join(format!("mod-orphan-{}", uuid::Uuid::now_v7()));
        let _temp_guard = ModTempGuard(runs.clone());
        let state = mod_test_state(&runs);
        // Winner run that the planted Ready will point to.
        let winner = state
            .service
            .start_run(StartRun {
                generator_id: "hello-template".into(),
                inputs: BTreeMap::from([("name".into(), json!("winner"))]),
                ..Default::default()
            })
            .await
            .expect("winner run should start");
        let request = StartRun {
            generator_id: "hello-template".into(),
            inputs: BTreeMap::from([("name".into(), json!("orphan"))]),
            ..Default::default()
        };
        let body = serde_json::to_vec(&request).expect("request should serialize");
        let mut headers = HeaderMap::new();
        headers.insert(
            policy::IDEMPOTENCY_HEADER,
            HeaderValue::from_static("orphan-cleanup-key"),
        );
        // Digest as `with_idempotency` computes it for scope start_run.
        let mut digest_input = Vec::with_capacity("start_run".len() + body.len() + 2);
        digest_input.extend_from_slice(b"start_run");
        digest_input.push(0);
        digest_input.push(0);
        digest_input.extend_from_slice(&body);
        let digest = hex::encode(sha2::Sha256::digest(&digest_input));
        let runs_for_execute = runs.clone();
        let winner_for_execute = winner.clone();
        let digest_for_execute = digest.clone();
        let key_for_execute = "orphan-cleanup-key".to_string();
        let reserved = state
            .service
            .reserve_start_run_id(&request.generator_id)
            .expect("reservation should succeed");
        let service = state.service.clone();
        let req = request.clone();
        let error = with_idempotency(IdempotentCall {
            state: &state,
            headers: &headers,
            scope: "start_run",
            target: "",
            body: &body,
            digest_context: None,
            created: true,
            reserved_run_id: Some(reserved),
            execute: |context| async move {
                let adopted = context.reserved_run_id;
                let Some(adopted) = adopted else {
                    return Err(api::ApiError::Internal {
                        detail: "idempotency reservation is missing; commit refused".into(),
                    });
                };
                // Execute the surplus run first.
                let surplus = service.start_run_with_id(req, Some(adopted)).await?;
                // Race: a same-digest Ready wins before our commit, and our
                // pending claim is damaged (Unusable) so the commit refuses
                // as stale instead of converging.
                let idempotency_dir = runs_for_execute.join("idempotency");
                std::fs::create_dir_all(idempotency_dir.as_std_path()).map_err(|error| {
                    api::ApiError::Internal {
                        detail: format!("test setup failed: {error}"),
                    }
                })?;
                let ready_path = idempotency_dir.join(format!(
                    "{}.json",
                    hex::encode(sha2::Sha256::digest(key_for_execute.as_bytes())),
                ));
                let now = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|duration| duration.as_secs())
                    .unwrap_or(1);
                let ready = serde_json::json!({
                    "key": key_for_execute,
                    "digest": digest_for_execute,
                    "run_id": winner_for_execute,
                    "created_at_unix": now,
                    "generation": 1u64,
                    "publication_id": uuid::Uuid::now_v7().to_string(),
                });
                std::fs::write(
                    ready_path.as_std_path(),
                    serde_json::to_vec(&ready).map_err(|error| api::ApiError::Internal {
                        detail: format!("test setup failed: {error}"),
                    })?,
                )
                .map_err(|error| api::ApiError::Internal {
                    detail: format!("test setup failed: {error}"),
                })?;
                let pending_path = idempotency_dir.join(format!(
                    "{}.pending.json",
                    hex::encode(sha2::Sha256::digest(key_for_execute.as_bytes())),
                ));
                std::fs::write(pending_path.as_std_path(), b"{torn").map_err(|error| {
                    api::ApiError::Internal {
                        detail: format!("test setup failed: {error}"),
                    }
                })?;
                Ok(surplus)
            },
        })
        .await
        .expect_err("stale commit with Ready present must fail closed");
        assert_eq!(
            error.problem.status,
            axum::http::StatusCode::INTERNAL_SERVER_ERROR.as_u16(),
            "stale storage refusal must surface as 500, got: {error:?}"
        );
        // The surplus orphan must be settled (canceled to terminal), not
        // left running: the backstop cancels it even though the commit was
        // refused.
        let surplus_id = {
            let items = state
                .service
                .list_run_items()
                .await
                .expect("runs should list");
            items
                .iter()
                .map(|item| item.run_id.clone())
                .find(|id| *id != winner)
                .expect("surplus run should exist")
        };
        let snapshot = state
            .service
            .snapshot(surplus_id.clone())
            .await
            .expect("surplus snapshot should load");
        assert!(
            snapshot.state.is_terminal(),
            "stale surplus run must be settled to terminal, got: {:?}",
            snapshot.state
        );
    }

    // Holding the log-capture lock across awaits is the serialization
    // mechanism itself; see error::log_capture_lock.
    #[allow(clippy::await_holding_lock)]
    async fn capture_warns_async<T>(
        operation: impl std::future::Future<Output = T>,
    ) -> (T, String) {
        use std::sync::{Arc, Mutex};

        let _capture_guard = crate::server::error::log_capture_lock();

        struct Capture(Arc<Mutex<String>>);

        impl tracing::Subscriber for Capture {
            fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
                *metadata.level() <= tracing::Level::WARN
            }

            fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
                tracing::span::Id::from_u64(1)
            }

            fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
            fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}

            fn event(&self, event: &tracing::Event<'_>) {
                struct Recorder<'a>(&'a mut String);

                impl tracing::field::Visit for Recorder<'_> {
                    fn record_debug(
                        &mut self,
                        field: &tracing::field::Field,
                        value: &dyn std::fmt::Debug,
                    ) {
                        use std::fmt::Write as _;
                        let _ = write!(self.0, " {field}={value:?}");
                    }
                }

                let mut text = String::new();
                event.record(&mut Recorder(&mut text));
                text.push('\n');
                self.0.lock().expect("log buffer").push_str(&text);
            }

            fn enter(&self, _: &tracing::span::Id) {}
            fn exit(&self, _: &tracing::span::Id) {}
        }

        // Thread-local dispatcher: the current-thread runtime below keeps
        // every polled future on this thread, so the capture sees the
        // orphan-settlement warn without touching any global subscriber.
        // Blocking-pool work keeps its own threads and is not captured.
        let buffer = Arc::new(Mutex::new(String::new()));
        let dispatch = tracing::Dispatch::new(Capture(Arc::clone(&buffer)));
        let _guard = tracing::dispatcher::set_default(&dispatch);
        tracing::callsite::rebuild_interest_cache();
        let output = operation.await;
        (output, buffer.lock().expect("log buffer").clone())
    }

    #[tokio::test]
    async fn orphan_settlement_release_failure_warns_and_preserves_storage_error() {
        for (key, digest) in [
            ("run-abc123", "7dfbd8a7dbf135ff"),
            ("orphan-release-warn-token", "1859c87beed5e0fe"),
        ] {
            assert_orphan_release_warning(key, digest).await;
        }
    }

    async fn assert_orphan_release_warning(key: &'static str, key_digest: &str) {
        // The orphan-settlement path settles a surplus run, then releases the
        // damaged Pending claim without letting the release outcome replace
        // the original storage error. A structurally obstructed Pending
        // (torn JSON, root-proof because no permission bit is involved) makes
        // the owner-checked release fail after the settle: the failure must
        // warn in this file's diagnostic style while the original 500 still
        // surfaces unchanged. Real service and tempdir storage, no mocks.
        use api::StartRun;
        use axum::http::{HeaderMap, HeaderValue};
        use serde_json::json;
        use sha2::Digest as _;

        let runs = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir())
            .expect("temporary directory path should be UTF-8")
            .join(format!("mod-orphan-release-{}", uuid::Uuid::now_v7()));
        let _temp_guard = ModTempGuard(runs.clone());
        let state = mod_test_state(&runs);
        // Winner run that the planted Ready will point to.
        let winner = state
            .service
            .start_run(StartRun {
                generator_id: "hello-template".into(),
                inputs: BTreeMap::from([("name".into(), json!("winner"))]),
                ..Default::default()
            })
            .await
            .expect("winner run should start");
        let request = StartRun {
            generator_id: "hello-template".into(),
            inputs: BTreeMap::from([("name".into(), json!("orphan"))]),
            ..Default::default()
        };
        let body = serde_json::to_vec(&request).expect("request should serialize");
        let mut headers = HeaderMap::new();
        headers.insert(policy::IDEMPOTENCY_HEADER, HeaderValue::from_static(key));
        // Digest as `with_idempotency` computes it for scope start_run.
        let mut digest_input = Vec::with_capacity("start_run".len() + body.len() + 2);
        digest_input.extend_from_slice(b"start_run");
        digest_input.push(0);
        digest_input.push(0);
        digest_input.extend_from_slice(&body);
        let digest = hex::encode(sha2::Sha256::digest(&digest_input));
        let runs_for_execute = runs.clone();
        let winner_for_execute = winner.clone();
        let digest_for_execute = digest.clone();
        let key_for_execute = key.to_string();
        let reserved = state
            .service
            .reserve_start_run_id(&request.generator_id)
            .expect("reservation should succeed");
        let service = state.service.clone();
        let req = request.clone();
        let (result, logs) = capture_warns_async(with_idempotency(IdempotentCall {
            state: &state,
            headers: &headers,
            scope: "start_run",
            target: "",
            body: &body,
            digest_context: None,
            created: true,
            reserved_run_id: Some(reserved),
            execute: |context| async move {
                let adopted = context.reserved_run_id;
                let Some(adopted) = adopted else {
                    return Err(api::ApiError::Internal {
                        detail: "idempotency reservation is missing; commit refused".into(),
                    });
                };
                // Execute the surplus run first.
                let surplus = service.start_run_with_id(req, Some(adopted)).await?;
                // Race: a same-digest Ready wins before our commit, and our
                // pending claim is damaged (Unusable) so the commit refuses
                // as stale instead of converging.
                let idempotency_dir = runs_for_execute.join("idempotency");
                std::fs::create_dir_all(idempotency_dir.as_std_path()).map_err(|error| {
                    api::ApiError::Internal {
                        detail: format!("test setup failed: {error}"),
                    }
                })?;
                let ready_path = idempotency_dir.join(format!(
                    "{}.json",
                    hex::encode(sha2::Sha256::digest(key_for_execute.as_bytes())),
                ));
                let now = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|duration| duration.as_secs())
                    .unwrap_or(1);
                let ready = serde_json::json!({
                    "key": key_for_execute,
                    "digest": digest_for_execute,
                    "run_id": winner_for_execute,
                    "created_at_unix": now,
                    "generation": 1u64,
                    "publication_id": uuid::Uuid::now_v7().to_string(),
                });
                std::fs::write(
                    ready_path.as_std_path(),
                    serde_json::to_vec(&ready).map_err(|error| api::ApiError::Internal {
                        detail: format!("test setup failed: {error}"),
                    })?,
                )
                .map_err(|error| api::ApiError::Internal {
                    detail: format!("test setup failed: {error}"),
                })?;
                // Torn Pending: the owner-checked release after the settle
                // cannot parse it, so the release fails structurally.
                let pending_path = idempotency_dir.join(format!(
                    "{}.pending.json",
                    hex::encode(sha2::Sha256::digest(key_for_execute.as_bytes())),
                ));
                std::fs::write(pending_path.as_std_path(), b"{torn").map_err(|error| {
                    api::ApiError::Internal {
                        detail: format!("test setup failed: {error}"),
                    }
                })?;
                Ok(surplus)
            },
        }))
        .await;
        let error = result.expect_err("stale commit with Ready present must fail closed");
        // The release failure must not replace the original storage error.
        assert_eq!(
            error.problem.status,
            axum::http::StatusCode::INTERNAL_SERVER_ERROR.as_u16(),
            "stale storage refusal must surface as 500, got: {error:?}"
        );
        assert!(
            logs.contains("idempotency_orphan_release_failed"),
            "orphan release failure must warn, got: {logs}"
        );
        assert!(
            logs.contains("release_orphan_pending"),
            "warn must name the release operation, got: {logs}"
        );
        assert!(
            !logs.contains(key),
            "warn must never echo the raw client-supplied key, got: {logs}"
        );
        assert!(
            logs.contains(&format!("key_digest={key_digest}")),
            "warn must identify the key by digest, got: {logs}"
        );
        assert!(
            logs.contains("hello-template-"),
            "warn must carry the sanitized surplus run id, got: {logs}"
        );
        // The surplus orphan must still be settled (canceled to terminal):
        // the release failure changes nothing about the settlement.
        let surplus_id = {
            let items = state
                .service
                .list_run_items()
                .await
                .expect("runs should list");
            items
                .iter()
                .map(|item| item.run_id.clone())
                .find(|id| *id != winner)
                .expect("surplus run should exist")
        };
        let snapshot = state
            .service
            .snapshot(surplus_id.clone())
            .await
            .expect("surplus snapshot should load");
        assert!(
            snapshot.state.is_terminal(),
            "stale surplus run must be settled to terminal, got: {:?}",
            snapshot.state
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn prepared_fork_binds_lineage_and_replays_ready_without_source() {
        let runs = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir())
            .unwrap()
            .join(format!("prepared-coordinator-{}", uuid::Uuid::now_v7()));
        let _temp_guard = ModTempGuard(runs.clone());
        let state = mod_test_state(&runs);
        let source = state
            .service
            .start_run(api::StartRun {
                generator_id: "hello-template".into(),
                inputs: BTreeMap::from([("name".into(), serde_json::json!("prepared"))]),
                ..Default::default()
            })
            .await
            .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while !state
                .service
                .snapshot(source.clone())
                .await
                .unwrap()
                .state
                .is_terminal()
            {
                tokio::task::yield_now().await;
            }
            let lease = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(runs.join(&source).join("meta/execution.lock"))
                .unwrap();
            while lease.try_lock().is_err() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let source_dir = runs.join(&source);
        fn observe(
            root: &camino::Utf8Path,
            dir: &camino::Utf8Path,
            files: &mut Vec<service::ForkFileObservation>,
        ) {
            for entry in std::fs::read_dir(dir).unwrap() {
                let entry = entry.unwrap();
                let path = camino::Utf8PathBuf::from_path_buf(entry.path()).unwrap();
                if entry.file_type().unwrap().is_dir() {
                    observe(root, &path, files);
                } else if entry.file_type().unwrap().is_file() {
                    let bytes = std::fs::read(&path).unwrap();
                    files.push(service::ForkFileObservation {
                        path: observation_path(root, &path),
                        length: bytes.len() as u64,
                        sha256: hex::encode(Sha256::digest(&bytes)),
                    });
                }
            }
        }
        let mut files = Vec::new();
        observe(&source_dir, &source_dir, &mut files);
        let plan = service::PreparedForkPlan::new(&"a".repeat(64), files.clone()).unwrap();
        let binding = plan.binding().clone();
        let journal = std::fs::read_to_string(source_dir.join("meta/journal.jsonl")).unwrap();
        let at_seq = journal
            .lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
            .find(|event| event["t"] == "run_started")
            .unwrap()["seq"]
            .as_u64()
            .unwrap();
        let body = serde_json::to_vec(&api::ForkRun {
            at_seq,
            ..Default::default()
        })
        .unwrap();
        let mut headers = HeaderMap::new();
        headers.insert(policy::IDEMPOTENCY_HEADER, "prepared-key".parse().unwrap());
        let call = || IdempotentCall {
            state: &state,
            headers: &headers,
            scope: "fork_run",
            target: &source,
            body: &body,
            digest_context: None,
            created: true,
            reserved_run_id: Some("prepared-child".into()),
            execute: |_| async { panic!("prepared path must use coordinated service admission") },
        };
        // A modified source stream binds the claim but cannot publish child content.
        let workspace_file = files
            .iter()
            .find(|file| file.path.starts_with("workspace"))
            .unwrap();
        let changing = source_dir.join(&workspace_file.path);
        let original = std::fs::read(&changing).unwrap();
        std::fs::write(&changing, b"changed after preparation").unwrap();
        assert!(
            with_prepared_fork(call(), Some(plan.clone()))
                .await
                .is_err()
        );
        let pending_path = runs.join("idempotency").join(format!(
            "{}.pending.json",
            hex::encode(Sha256::digest(b"prepared-key"))
        ));
        let mut pending: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&pending_path).unwrap()).unwrap();
        assert_eq!(pending["binding"], serde_json::to_value(&binding).unwrap());
        assert_eq!(pending["run_id"], "prepared-child");
        assert!(!runs.join("prepared-child").exists());
        // Re-observing the changed stream cannot pair it with the original
        // binding, even while the original bound Pending is recoverable.
        let mut changed_files = files.clone();
        let changed_file = changed_files
            .iter_mut()
            .find(|file| source_dir.join(&file.path) == changing)
            .unwrap();
        let changed_bytes = std::fs::read(&changing).unwrap();
        changed_file.length = changed_bytes.len() as u64;
        changed_file.sha256 = hex::encode(Sha256::digest(&changed_bytes));
        let changed_plan = service::PreparedForkPlan::new(&"a".repeat(64), changed_files).unwrap();
        assert_ne!(plan.binding(), changed_plan.binding());
        let mismatch = with_prepared_fork(call(), Some(changed_plan))
            .await
            .unwrap_err();
        assert_eq!(mismatch.problem.status, 409);
        assert!(!runs.join("prepared-child").exists());
        std::fs::write(&changing, original).unwrap();
        pending["created_at_unix"] = serde_json::json!(0);
        std::fs::write(&pending_path, serde_json::to_vec(&pending).unwrap()).unwrap();
        let response = with_prepared_fork(call(), Some(plan.clone()))
            .await
            .unwrap();
        let location = response
            .headers()
            .get(axum::http::header::LOCATION)
            .cloned();
        let child = runs.join("prepared-child");
        let lineage = std::fs::read_to_string(child.join("meta/journal.jsonl"))
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
            .find(|event| event["t"] == "run_forked")
            .unwrap();
        assert_eq!(lineage["binding"], serde_json::to_value(&binding).unwrap());
        assert!(child.join("meta/fork-tree.commit.json").exists());
        assert!(!child.join(".prepared-source").exists());
        assert!(child.join("generator-package").is_dir());
        let ready = durable::read_ready(&runs, "prepared-key").unwrap().unwrap();
        assert_eq!(ready.binding, Some(binding));
        std::fs::remove_dir_all(&source_dir).unwrap();
        for disk_replay in [false, true] {
            if disk_replay {
                state.idempotency.lock().await.clear();
            }
            let replay = with_prepared_fork(call(), Some(plan.clone()))
                .await
                .unwrap();
            assert_eq!(
                replay.headers().get(axum::http::header::LOCATION),
                location.as_ref()
            );
        }
        let unbound = with_idempotency(call()).await.unwrap_err();
        assert_eq!(unbound.problem.status, 409);
        // Same diagnostic, different manifest must not replay the bound Ready.
        files.retain(|file| !file.path.starts_with("workspace"));
        let plan = service::PreparedForkPlan::new(&"a".repeat(64), files).unwrap();
        let mismatch = with_prepared_fork(call(), Some(plan)).await.unwrap_err();
        assert_eq!(mismatch.problem.status, 409);
    }

    #[test]
    fn start_digest_includes_package_identity_but_other_mutation_digests_stay_unchanged() {
        let body = br#"{"generator_id":"demo","inputs":{}}"#;
        let first = request_digest("start_run", "", body, Some(&[b'a'; 64]));
        let second = request_digest("start_run", "", body, Some(&[b'b'; 64]));
        assert_ne!(
            first, second,
            "a changed package identity changes start request identity"
        );

        let mut legacy = Vec::new();
        legacy.extend_from_slice(b"answer");
        legacy.push(0);
        legacy.extend_from_slice(b"run-1");
        legacy.push(0);
        legacy.extend_from_slice(body);
        assert_eq!(
            request_digest("answer", "run-1", body, None),
            hex::encode(Sha256::digest(&legacy)),
            "other mutation digests preserve the prior byte layout",
        );
    }
}

#[cfg(test)]
#[path = "tests/execution_gate.rs"]
mod execution_gate_tests;
