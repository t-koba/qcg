use super::*;

impl FsGateway {
    /// Remove a workspace file that was returned by [`Self::resolve_read`].
    /// Unix removes handle-relative from the workspace root with
    /// `O_NOFOLLOW` at every component, so a parent swap cannot redirect
    /// the unlink outside the workspace (E13).
    ///
    /// G02/G02-03: deletions hold the same per-file exclusion as writes
    /// and patches, so a patch that observed "present" (or "absent") keeps
    /// that expectation through commit instead of racing a concurrent
    /// delete/recreate silently.
    pub async fn remove_file_resolved(&self, target: &Utf8Path) -> Result<(), GatewayError> {
        let _guard = super::super::lock_patch_paths(&[target]).await;
        self.remove_file_resolved_under_guard(target, &_guard).await
    }

    /// [`Self::remove_file_resolved`] with the per-file exclusion already
    /// held (G02-04): proof-of-ownership variant for callers that own the
    /// guard across a read-delete or delete-create sequence.
    pub async fn remove_file_resolved_under_guard(
        &self,
        target: &Utf8Path,
        _guard: &super::super::PatchPathsGuard,
    ) -> Result<(), GatewayError> {
        let workspace = dunce::canonicalize(&self.workspace)?;
        let workspace =
            Utf8PathBuf::from_path_buf(workspace).map_err(|_| GatewayError::PathDenied {
                path: target.to_path_buf(),
                workspace: self.workspace.clone(),
            })?;
        let Some(parent) = target.parent() else {
            return Err(GatewayError::PathDenied {
                path: target.to_path_buf(),
                workspace: self.workspace.clone(),
            });
        };
        let canonical_parent =
            dunce::canonicalize(parent).map_err(|_| GatewayError::PathDenied {
                path: target.to_path_buf(),
                workspace: self.workspace.clone(),
            })?;
        let canonical_parent =
            Utf8PathBuf::from_path_buf(canonical_parent).map_err(|_| GatewayError::PathDenied {
                path: target.to_path_buf(),
                workspace: self.workspace.clone(),
            })?;
        let Some(file_name) = target.file_name() else {
            return Err(GatewayError::PathDenied {
                path: target.to_path_buf(),
                workspace: self.workspace.clone(),
            });
        };
        let resolved = canonical_parent.join(file_name);
        if !resolved.starts_with(&workspace) {
            return Err(GatewayError::PathDenied {
                path: target.to_path_buf(),
                workspace: self.workspace.clone(),
            });
        }
        // Terminal pre-check: advisory on Unix (the handle-relative unlink
        // below enforces it) and the enforcement on non-Unix, where no
        // O_NOFOLLOW unlink exists; both documented here (E13). Inspection
        // failures fail closed instead of reading as absent.
        match std::fs::symlink_metadata(&resolved) {
            Ok(metadata) if metadata.file_type().is_symlink() => {
                return Err(GatewayError::PathDenied {
                    path: target.to_path_buf(),
                    workspace: self.workspace.clone(),
                });
            }
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(GatewayError::Io(error)),
        }
        #[cfg(unix)]
        {
            let workspace = workspace.clone();
            let resolved = resolved.clone();
            tokio::task::spawn_blocking(move || super::super::handle::unlink(&workspace, &resolved))
                .await
                .map_err(std::io::Error::other)?
                .map_err(GatewayError::Io)
        }
        #[cfg(not(unix))]
        {
            tokio::fs::remove_file(&resolved)
                .await
                .map_err(GatewayError::Io)
        }
    }

    /// Removal of orphaned staging files left by a killed process (E13b).
    /// Only regular files (and symlinks, which are removed as links, never
    /// followed) whose name contains `name_fragment` and whose mtime is
    /// older than `ttl` are removed: unique staging names mean a live
    /// concurrent writer's files are always young, so the age gate keeps
    /// the sweep from touching them even without holding a lease. Failures
    /// fail closed: unreadable directories and removal errors propagate
    /// instead of being silently skipped (E13). A missing sweep root is not
    /// an error (nothing to reap).
    ///
    /// Returns the number of entries removed.
    pub fn sweep_orphaned_staging_files(
        dir: &Utf8Path,
        name_fragment: &str,
        ttl: std::time::Duration,
    ) -> Result<usize, std::io::Error> {
        // A clock behind the file mtimes would make everything look young;
        // saturating to "now" fails the sweep closed (removes nothing)
        // instead of wiping fresh files.
        let cutoff = std::time::SystemTime::now()
            .checked_sub(ttl)
            .unwrap_or(std::time::SystemTime::now());
        #[cfg(unix)]
        {
            super::super::handle::sweep_staging_files(dir, name_fragment, cutoff)
        }
        #[cfg(not(unix))]
        {
            Self::sweep_staging_files_path(dir, name_fragment, cutoff)
        }
    }

    /// Non-Unix pathname sweep: no handle exists that can express
    /// O_NOFOLLOW directory iteration on this platform, so this
    /// pathname walk is the only available validation and is documented
    /// as best-effort here (E13). Symlinked directories are never
    /// descended into (`symlink_metadata` never reports a symlink as a
    /// dir), and symlinks are removed as links, never followed.
    #[cfg(not(unix))]
    fn sweep_staging_files_path(
        dir: &Utf8Path,
        fragment: &str,
        cutoff: std::time::SystemTime,
    ) -> Result<usize, std::io::Error> {
        const MAX_ENTRIES: usize = 10_000;
        const MAX_DEPTH: usize = 32;
        fn walk(
            dir: &std::path::Path,
            depth: usize,
            fragment: &str,
            cutoff: std::time::SystemTime,
            budget: &mut usize,
            removed: &mut usize,
        ) -> Result<(), std::io::Error> {
            if depth > MAX_DEPTH {
                return Err(std::io::Error::other(
                    "staging sweep exceeded the maximum directory depth",
                ));
            }
            let entries = match std::fs::read_dir(dir) {
                Ok(entries) => entries,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
                Err(error) => return Err(error),
            };
            for entry in entries {
                if *budget == 0 {
                    return Err(std::io::Error::other(
                        "staging sweep exceeded the maximum entry budget",
                    ));
                }
                *budget -= 1;
                // A directory listing is fail-closed: an unreadable entry
                // propagates instead of being silently skipped (E13). Only
                // a file that vanished between listing and inspection is
                // gone already and needs no action.
                let entry = entry?;
                let path = entry.path();
                let metadata = match std::fs::symlink_metadata(&path) {
                    Ok(metadata) => metadata,
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(error) => return Err(error),
                };
                if metadata.file_type().is_dir() {
                    walk(&path, depth + 1, fragment, cutoff, budget, removed)?;
                    continue;
                }
                let name = path
                    .file_name()
                    .map(|name| name.to_string_lossy().into_owned())
                    .unwrap_or_default();
                // Anchored staging match: dot-prefixed `.part-`
                // fragments only, so an unrelated real file merely
                // containing the substring is never reaped (E13).
                if !(name.starts_with('.') && name.contains(fragment)) {
                    continue;
                }
                // An unreadable mtime cannot prove age: the file stays
                // (fail closed, remove nothing) instead of being reaped.
                let old_enough = match metadata.modified() {
                    Ok(mtime) => mtime <= cutoff,
                    Err(_) => false,
                };
                if !old_enough {
                    continue;
                }
                // `remove_file` on a symlink removes the link itself. A
                // file that vanished concurrently is already gone.
                match std::fs::remove_file(&path) {
                    Ok(()) => {
                        *removed = removed.checked_add(1).ok_or_else(|| {
                            std::io::Error::other("staging sweep removal count overflowed")
                        })?;
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                    Err(error) => return Err(error),
                }
            }
            Ok(())
        }
        let mut budget = MAX_ENTRIES;
        let mut removed = 0;
        match std::fs::symlink_metadata(dir.as_std_path()) {
            Ok(metadata) if metadata.file_type().is_symlink() => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "staging sweep root is a symbolic link",
                ));
            }
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(0),
            Err(error) => return Err(error),
        }
        walk(
            dir.as_std_path(),
            0,
            fragment,
            cutoff,
            &mut budget,
            &mut removed,
        )?;
        Ok(removed)
    }

    /// Atomically write bytes to an already-resolved workspace path.
    ///
    /// The target must have been returned by `resolve_write`. The terminal
    /// component is re-checked for symlinks and the parent is re-validated
    /// against the workspace before the rename, then the content is staged
    /// to a `create_new` temporary file and renamed over the target. Rename
    /// replaces a terminal symlink itself, but we deny that case outright.
    pub async fn write_file_atomic(
        &self,
        target: &Utf8Path,
        bytes: &[u8],
    ) -> Result<(), GatewayError> {
        self.write_file_atomic_with_mode(target, bytes, None).await
    }

    /// [`Self::write_file_atomic`] with an explicit owner permission mode
    /// applied to the staged file before the replace (E13). Callers pass an
    /// already-masked mode.
    ///
    /// G02: every unconditional writer holds the process-wide per-file
    /// exclusion for its target, so a concurrent conditional patch either
    /// lands fully before this write (then the patch base check sees it)
    /// or waits until after (then this write lands first and the patch
    /// re-check sees it). Overlap can only serialize, never silently lose
    /// an intervening update.
    pub async fn write_file_atomic_with_mode(
        &self,
        target: &Utf8Path,
        bytes: &[u8],
        mode: Option<u32>,
    ) -> Result<(), GatewayError> {
        let _guard = super::super::lock_patch_paths(&[target]).await;
        self.write_file_atomic_with_mode_under_guard(target, bytes, mode, &_guard)
            .await
    }

    /// [`Self::write_file_atomic_with_mode`] with the per-file exclusion
    /// already held (G02): patch and repair bodies that own the guard call
    /// this instead of re-locking, because `tokio::sync::Mutex` is not
    /// reentrant and re-acquiring our own shard would self-deadlock
    /// (G02-04). The `_guard` parameter is proof of ownership only.
    pub async fn write_file_atomic_with_mode_under_guard(
        &self,
        target: &Utf8Path,
        bytes: &[u8],
        mode: Option<u32>,
        _guard: &super::super::PatchPathsGuard,
    ) -> Result<(), GatewayError> {
        let (workspace, resolved) = self.resolve_atomic_target(target)?;
        // `workspace` travels only into the Unix handle path below; keep
        // the binding visible without an unused warning on platforms whose
        // fallback never consumes it.
        #[cfg(not(unix))]
        let _ = &workspace;
        // Unix: staging and commit are split around the await. The staging
        // leaf name is generated here so this future owns the staging path
        // across the blocking stage: dropping the future aborts the owned
        // tasks and unlinks the staging file even when a blocking task is
        // detached and still running, and the commit only runs after the
        // stage succeeds without cancellation (E13a/E13b). A single opened
        // parent handle travels from stage to commit: the workspace tree is
        // walked once, and both steps re-check the leaf on the same
        // descriptor with `O_NOFOLLOW`, rejecting symlinks at every
        // component.
        #[cfg(unix)]
        {
            let workspace = workspace.clone();
            let resolved = resolved.clone();
            let bytes = bytes.to_vec();
            let mode = Self::staged_mode(mode);
            // Fail closed on a missing leaf (C-4): `resolve_atomic_target`
            // denies the workspace root itself, so this is unreachable in
            // practice, but a default name would stage under a guessed leaf.
            let leaf = resolved
                .file_name()
                .ok_or_else(|| {
                    std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        "atomic write target has no file name",
                    )
                })?
                .to_string();
            let staging = super::super::handle::staging_name_for(&leaf);
            let mut guard =
                AsyncStagingGuard::new(workspace.clone(), resolved.clone(), staging.clone());
            // H03: the fence is commit authority for both workers below.
            // A cancelled outer future revokes it on drop; each worker
            // refuses to commit once revoked, so a stale worker cannot
            // overwrite a newer writer (spawn_blocking abort is best-effort
            // only and never stops a started worker).
            let stage_fence = guard.fence();
            let stage_task = tokio::task::spawn_blocking(move || {
                if stage_fence.is_revoked() {
                    return Err::<_, std::io::Error>(super::super::staging::interrupted_error());
                }
                let parent = super::super::handle::ParentHandle::open(&workspace, &resolved, true)?;
                parent.stage(&staging, mode, |file| {
                    use std::io::Write as _;
                    file.write_all(&bytes)?;
                    Ok(())
                })?;
                Ok::<_, std::io::Error>(parent)
            });
            guard.track(&stage_task);
            let parent = stage_task
                .await
                .map_err(std::io::Error::other)?
                .map_err(GatewayError::Io)?;
            // H03: the outer future may have been cancelled while the stage
            // worker ran (guard would already be revoked on the abort path,
            // but a racing cancel lands here): refuse before committing.
            if guard.fence().is_revoked() {
                return Err(GatewayError::Io(super::super::staging::interrupted_error()));
            }
            let staging_commit = guard.staging().to_string();
            let commit_fence = guard.fence();
            let commit_task = tokio::task::spawn_blocking(move || {
                if commit_fence.is_revoked() {
                    return Err(super::super::staging::interrupted_error());
                }
                parent.commit_with_mode(&staging_commit, mode)
            });
            guard.track(&commit_task);
            commit_task
                .await
                .map_err(std::io::Error::other)?
                .map_err(GatewayError::Io)?;
            guard.disarm();
            Ok(())
        }
        #[cfg(not(unix))]
        {
            // Fail closed on a missing leaf (C-4): unreachable via
            // `resolve_atomic_target`, never a guessed default.
            let file_name = resolved
                .file_name()
                .ok_or_else(|| GatewayError::PathDenied {
                    path: target.to_path_buf(),
                    workspace: self.workspace.clone(),
                })?
                .to_string();
            let temporary = resolved.with_file_name(format!(
                ".{file_name}.part-{}",
                uuid::Uuid::now_v7().as_simple()
            ));
            // Apply the same staged-mode mapping as the stream path so the
            // non-stream fallback honors explicit modes instead of ignoring
            // them (E15).
            let staged = Self::staged_mode(mode);
            // Own the staging file for the whole write: if this future is
            // dropped mid-flight (node timeout, cancellation, shutdown), Drop
            // reclaims it instead of leaving `.part-*` behind (E13b).
            let mut staging = AsyncStreamGuard::new(temporary.clone());
            let result = async {
                let mut file = tokio::fs::OpenOptions::new()
                    .create_new(true)
                    .write(true)
                    .open(&temporary)
                    .await?;
                tokio::io::AsyncWriteExt::write_all(&mut file, bytes).await?;
                file.sync_all().await?;
                // Non-Unix cannot carry POSIX modes; map the owner-write bit
                // to the read-only flag so an explicit 0o4xx mode is still
                // honored instead of silently ignored (E15).
                let readonly = staged & 0o200 == 0;
                let mut permissions = file.metadata().await?.permissions();
                permissions.set_readonly(readonly);
                tokio::fs::set_permissions(&temporary, permissions).await?;
                drop(file);
                // H03 barrier 3 (byte path): refuse the replace itself when
                // the outer future was cancelled while staging ran, so a
                // stale byte write never overwrites a newer writer's result.
                // The residual window is the atomic rename itself.
                if staging.fence().is_revoked() {
                    let _ = tokio::fs::remove_file(&temporary).await;
                    return Err(super::super::staging::interrupted_error());
                }
                replace_file(&temporary, &resolved).await
            }
            .await;
            if result.is_err() {
                // Reclaim the staging file on failure. Best-effort and
                // documented here: the write error below stays authoritative
                // and the startup sweep reaps anything left behind (E13).
                let _ = tokio::fs::remove_file(&temporary).await;
            }
            if result.is_ok() {
                staging.disarm();
            }
            result.map_err(GatewayError::Io)
        }
    }

    /// [`Self::write_file_atomic`] with a streaming producer: `write` runs
    /// against the staged handle, so large generated content never has to be
    /// buffered in memory and a failed producer leaves the target untouched
    /// (E13 cleanup).
    ///
    /// G02: holds the same per-file exclusion as the byte-slice write, so
    /// streaming writers serialize against conditional patches too.
    pub async fn write_file_atomic_stream<T, F>(
        &self,
        target: &Utf8Path,
        mode: Option<u32>,
        write: F,
    ) -> Result<T, GatewayError>
    where
        T: Send + 'static,
        F: FnOnce(&mut std::fs::File) -> std::io::Result<T> + Send + 'static,
    {
        let _guard = super::super::lock_patch_paths(&[target]).await;
        self.write_file_atomic_stream_under_guard(target, mode, write, &_guard)
            .await
    }

    /// [`Self::write_file_atomic_stream`] with the per-file exclusion
    /// already held (G02/G02-04): proof-of-ownership variant, see
    /// [`Self::write_file_atomic_with_mode_under_guard`].
    pub async fn write_file_atomic_stream_under_guard<T, F>(
        &self,
        target: &Utf8Path,
        mode: Option<u32>,
        write: F,
        _guard: &super::super::PatchPathsGuard,
    ) -> Result<T, GatewayError>
    where
        T: Send + 'static,
        F: FnOnce(&mut std::fs::File) -> std::io::Result<T> + Send + 'static,
    {
        let (workspace, resolved) = self.resolve_atomic_target(target)?;
        #[cfg(unix)]
        {
            let workspace = workspace.clone();
            let resolved = resolved.clone();
            let mode = Self::staged_mode(mode);
            // Fail closed on a missing leaf (C-4): unreachable via
            // `resolve_atomic_target`, never a guessed default.
            let leaf = resolved
                .file_name()
                .ok_or_else(|| {
                    std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        "atomic stream target has no file name",
                    )
                })?
                .to_string();
            let staging = super::super::handle::staging_name_for(&leaf);
            let mut guard =
                AsyncStagingGuard::new(workspace.clone(), resolved.clone(), staging.clone());
            // H03: same commit fence as the byte-write path (see above).
            let stage_fence = guard.fence();
            let stage_task = tokio::task::spawn_blocking(move || {
                if stage_fence.is_revoked() {
                    return Err::<_, std::io::Error>(super::super::staging::interrupted_error());
                }
                let parent = super::super::handle::ParentHandle::open(&workspace, &resolved, true)?;
                let value = parent.stage(&staging, mode, write)?;
                // H03: a cancel that landed during the producer must not
                // commit its partial staging afterwards.
                if stage_fence.is_revoked() {
                    return Err(super::super::staging::interrupted_error());
                }
                Ok::<_, std::io::Error>((parent, value))
            });
            guard.track(&stage_task);
            let stage_outcome: Result<(super::super::handle::ParentHandle, T), GatewayError> =
                stage_task
                    .await
                    .map_err(std::io::Error::other)?
                    .map_err(GatewayError::Io);
            let (parent, value) = match stage_outcome {
                Ok(pair) => pair,
                Err(error) => {
                    // H03: a revoked producer stages nothing committable;
                    // surface cancellation instead of committing.
                    return Err(error);
                }
            };
            if guard.fence().is_revoked() {
                return Err(GatewayError::Io(super::super::staging::interrupted_error()));
            }
            let staging_commit = guard.staging().to_string();
            let commit_fence = guard.fence();
            let commit_task = tokio::task::spawn_blocking(move || {
                if commit_fence.is_revoked() {
                    return Err(super::super::staging::interrupted_error());
                }
                parent.commit_with_mode(&staging_commit, mode)
            });
            guard.track(&commit_task);
            commit_task
                .await
                .map_err(std::io::Error::other)?
                .map_err(GatewayError::Io)?;
            guard.disarm();
            Ok(value)
        }
        #[cfg(not(unix))]
        {
            let _workspace = workspace;
            // Symmetric with the Unix path above: the staging leaf is
            // generated before spawning so this future owns it across the
            // await, and the guard tracks the blocking task (E13).
            // H03: the fence is commit authority for the single blocking
            // worker below (see Unix path); abort cannot stop a started
            // worker, so the worker refuses to commit once revoked.
            let leaf = resolved
                .file_name()
                .ok_or_else(|| GatewayError::PathDenied {
                    path: target.to_path_buf(),
                    workspace: self.workspace.clone(),
                })?
                .to_string();
            let temporary = resolved
                .with_file_name(format!(".{leaf}.part-{}", uuid::Uuid::now_v7().as_simple()));
            let mut guard = AsyncStreamGuard::new(temporary.clone());
            let fence = guard.fence();
            let stage_task = tokio::task::spawn_blocking(move || {
                write_file_atomic_stream_path(
                    &resolved,
                    &temporary,
                    Self::staged_mode(mode),
                    fence,
                    write,
                )
            });
            guard.track(&stage_task);
            let value = stage_task
                .await
                .map_err(std::io::Error::other)?
                .map_err(GatewayError::Io)?;
            // H03: a cancel that landed while the worker ran must surface
            // here (the worker already refused to commit when revoked).
            if guard.fence().is_revoked() {
                return Err(GatewayError::Io(super::super::staging::interrupted_error()));
            }
            guard.disarm();
            Ok(value)
        }
    }

    /// Hash-anchored modify over an already-resolved path.
    ///
    /// Mechanism only: reads the current snapshot through the
    /// handle-relative open, verifies `expected_base` and every anchor,
    /// then commits atomically. Policy (permissions, approval, budgets,
    /// retry) is resolved by the caller before invoking this method.
    /// The read-verify-write sequence holds the process-wide per-file
    /// exclusion, so a concurrent in-process writer either lands fully
    /// before the read (then the base check sees it) or waits until after
    /// the commit (then its own base check sees this write): overlap can
    /// only surface as an explicit base mismatch, never a silent merge.
    /// Cross-process writers are outside this boundary and still rely on
    /// base mismatch to fail closed.
    ///
    /// G06: a content edit preserves the target's existing sanitized mode
    /// (executability survives a one-line patch); brand-new files keep the
    /// owner-only default. Setuid/setgid/sticky bits are never preserved.
    pub async fn apply_anchored_patch(
        &self,
        target: &Utf8Path,
        expected_base: Option<&str>,
        edits: Vec<files::PatchEdit>,
        limits: files::PatchLimits,
    ) -> Result<files::PatchOutcome, GatewayError> {
        use std::io::Read as _;
        // Q01: fail fast when the caller asks for more than the effective
        // patch ceiling instead of failing later at the commit re-check.
        if limits.max_result_bytes > self.patch_commit_recheck_bytes() {
            return Err(files::AnchoredPatchError::ResultTooLarge {
                bytes: limits.max_result_bytes,
                limit: self.patch_commit_recheck_bytes(),
            }
            .into());
        }
        let _guard = super::super::lock_patch_paths(&[target]).await;
        let current = {
            let file = self.open_read_resolved(target)?;
            let cap = limits.max_result_bytes.saturating_add(1) as u64;
            let mut bytes = Vec::new();
            file.take(cap).read_to_end(&mut bytes)?;
            if bytes.len() > limits.max_result_bytes {
                return Err(files::AnchoredPatchError::ResultTooLarge {
                    bytes: bytes.len(),
                    limit: limits.max_result_bytes,
                }
                .into());
            }
            String::from_utf8(bytes).map_err(|_| GatewayError::PatchNotUtf8 {
                path: target.to_string(),
            })?
        };
        // G06: capture the pre-edit mode while holding the exclusion, so a
        // concurrent chmod racing the commit cannot divert the inherited
        // mode silently; the commit-time re-check below still gates content.
        let preserved_mode = Self::existing_sanitized_mode(target);
        let outcome = files::apply_anchored_patch(&current, expected_base, &edits, limits)?;
        self.commit_anchored_patch_under_guard(target, &current, &outcome, preserved_mode, &_guard)
            .await?;
        Ok(outcome)
    }

    /// Commit the calculated patch only if its observed content still owns
    /// the target. The held process-local guard excludes in-process writers;
    /// this final read also refuses direct or cross-process edits before the
    /// atomic replacement.
    pub(super) async fn commit_anchored_patch_under_guard(
        &self,
        target: &Utf8Path,
        observed_text: &str,
        outcome: &files::PatchOutcome,
        preserved_mode: Option<u32>,
        guard: &super::super::PatchPathsGuard,
    ) -> Result<(), GatewayError> {
        self.require_unchanged_since(target, Some(&files::base_sha256(observed_text)))
            .await?;
        self.write_file_atomic_with_mode_under_guard(
            target,
            outcome.new_text.as_bytes(),
            preserved_mode,
            guard,
        )
        .await
    }

    /// Sanitized mode of the existing target, if it is a regular file
    /// (G06): content edits inherit executability (0755 stays executable)
    /// while setuid/setgid/sticky/world-writable bits are stripped by
    /// [`files::sanitize_mode_bits`]. Returns `None` for absent targets
    /// (callers fall back to the owner-only default) and for non-Unix
    /// platforms (no POSIX bits to inherit). Symlinks are never followed:
    /// a symlinked leaf is refused elsewhere, and here it reads as "no
    /// inheritable mode" instead of the link target's mode.
    pub(super) fn existing_sanitized_mode(target: &Utf8Path) -> Option<u32> {
        #[cfg(unix)]
        {
            match std::fs::symlink_metadata(target.as_std_path()) {
                Ok(meta) if meta.file_type().is_file() => {
                    Some(files::sanitized_metadata_mode(&meta))
                }
                _ => None,
            }
        }
        #[cfg(not(unix))]
        {
            let _ = target;
            None
        }
    }

    /// Content-edit write with the per-file exclusion already held that
    /// preserves the target's existing sanitized mode (G06). Repair and
    /// other edit-not-replace paths call this instead of the unconditional
    /// `write_file_atomic_*`: a 0755 script stays executable after its
    /// content is repaired, while brand-new files keep the owner-only
    /// default. Refused edits never reach this call, so content and mode
    /// stay jointly untouched on rejection (G06-03).
    pub async fn write_file_atomic_preserving_mode_under_guard(
        &self,
        target: &Utf8Path,
        bytes: &[u8],
        _guard: &super::super::PatchPathsGuard,
    ) -> Result<(), GatewayError> {
        let preserved = Self::existing_sanitized_mode(target);
        self.write_file_atomic_with_mode_under_guard(target, bytes, preserved, _guard)
            .await
    }

    /// Current content digest of a patch target, or `None` when it does not
    /// exist. Pairs with [`Self::require_unchanged_since`]: observe before
    /// patching, verify immediately before committing.
    pub async fn observe_patch_state(
        &self,
        target: &Utf8Path,
    ) -> Result<Option<String>, GatewayError> {
        use std::io::Read as _;
        let file = match self.open_read_resolved(target) {
            Ok(file) => file,
            Err(GatewayError::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(None);
            }
            Err(error) => return Err(error),
        };
        let mut bytes = Vec::new();
        file.take(self.patch_commit_recheck_bytes().saturating_add(1) as u64)
            .read_to_end(&mut bytes)
            .map_err(GatewayError::from)?;
        if bytes.len() > self.patch_commit_recheck_bytes() {
            // Too large to hash within the commit bound: refuse rather than
            // claim a base this node never read.
            return Err(files::AnchoredPatchError::ResultTooLarge {
                bytes: bytes.len(),
                limit: self.patch_commit_recheck_bytes(),
            }
            .into());
        }
        // The patch path hashes decoded text, so the observation must decode
        // the same way: a file that is no longer valid UTF-8 has drifted, not
        // silently hashed differently.
        let text = String::from_utf8(bytes).map_err(|_| GatewayError::PatchNotUtf8 {
            path: target.to_string(),
        })?;
        Ok(Some(files::base_sha256(&text)))
    }

    /// Refuses when `target` no longer matches the state a patch was computed
    /// from: `Some(digest)` requires that exact content, `None` requires the
    /// file to still be absent.
    ///
    /// The lock held by [`Self::apply_anchored_patch`] only excludes writers
    /// inside this process, so a second qcg process or a direct workspace edit
    /// can still land between the read and the replace; re-reading the leaf here
    /// surfaces that as a base mismatch instead of a silent overwrite. The
    /// residual window is the rename itself, which no portable primitive closes.
    pub async fn require_unchanged_since(
        &self,
        target: &Utf8Path,
        expected: Option<&str>,
    ) -> Result<(), GatewayError> {
        let observed = self.observe_patch_state(target).await?;
        if observed.as_deref() != expected {
            return Err(files::AnchoredPatchError::BaseMismatch {
                expected: expected.unwrap_or("missing").to_string(),
                actual: observed.unwrap_or_else(|| "missing".to_string()),
            }
            .into());
        }
        Ok(())
    }

    /// Validates workspace containment and the terminal non-symlink
    /// invariant shared by every atomic replace. On Unix missing parents
    /// are allowed: they are created handle-relative inside the write, so
    /// validation performs no `mkdir` side effect (E13).
    fn resolve_atomic_target(
        &self,
        target: &Utf8Path,
    ) -> Result<(Utf8PathBuf, Utf8PathBuf), GatewayError> {
        let (workspace, relative) = self.resolved_workspace_path(target)?;
        let denied = || GatewayError::PathDenied {
            path: target.to_path_buf(),
            workspace: self.workspace.clone(),
        };
        if relative.as_str().is_empty() {
            return Err(denied());
        }
        #[cfg(unix)]
        {
            // Unix performs no pathname parent walk here: containment above
            // is lexical only, and the single opened parent handle
            // (`ParentHandle`) enforces the symlink invariant
            // handle-relative at stage and commit time. A pathname walk
            // here would be the first of three walks over the same tree
            // (resolve, stage, commit) with a TOCTOU window between each;
            // the single handle replaces all three (E13).
        }
        #[cfg(not(unix))]
        {
            // Non-Unix pathname fallback: no handle exists that can express
            // O_NOFOLLOW parent validation on this platform, so the
            // canonicalized parent check below is the only available
            // validation and is documented as best-effort here (E13).
            let Some(parent) = target.parent() else {
                return Err(denied());
            };
            let canonical_parent = dunce::canonicalize(parent).map_err(|_| denied())?;
            let canonical_parent =
                Utf8PathBuf::from_path_buf(canonical_parent).map_err(|_| denied())?;
            if !canonical_parent.starts_with(&workspace) {
                return Err(denied());
            }
        }
        let resolved = workspace.join(relative);
        // The terminal symlink pre-check below is advisory on Unix (the
        // stage/commit leaf checks on the open parent handle enforce it)
        // and the enforcement on non-Unix, where no O_NOFOLLOW open
        // exists; both are documented here (E13). Inspection failures fail
        // closed instead of reading as absent.
        match std::fs::symlink_metadata(&resolved) {
            Ok(metadata) if metadata.file_type().is_symlink() => {
                return Err(denied());
            }
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(GatewayError::Io(error)),
        }
        Ok((workspace, resolved))
    }
}

/// Rejects symlinked destination parents before creating or writing a
/// snapshot destination: a planted link in the destination tree would
/// otherwise divert the copy outside the run meta dir (E13). Shared by the
/// Unix handle-relative snapshot path and the non-Unix pathname fallback
/// (which documents its best-effort status at its own site).
///
/// E13n: containment is enforced, not merely documented. Every ancestor
/// symlink is refused fail-closed, including contained diversions three or
/// more levels above the destination that previously passed as
/// self-consistent. Platform links (`/var` to `/private/var`, `/tmp` to
/// `/private/tmp`) are tolerated only when they resolve inside their own
/// canonical parent AND the destination itself was created by the run
/// (parent/grandparent levels, which hold run-created snapshot directories,
/// allow no link at all). Any other link is planted and refused. Missing
/// components will be created fresh below and carry nothing to check;
/// inspection failures other than absence fail closed. Callers re-run this
/// after creating directories (see `create_dest_dir`) to close the
/// plant-between-check-and-create window.
pub(super) fn reject_symlinked_dest_parents(dest: &Utf8Path) -> std::io::Result<()> {
    let Some(parent) = dest.parent() else {
        return Ok(());
    };
    // Lexical ancestors top-down, from the filesystem root toward the
    // destination parent.
    let mut ancestors = Vec::new();
    let mut current = parent.as_std_path();
    loop {
        ancestors.push(current.to_path_buf());
        match current.parent() {
            Some(next) => current = next,
            None => break,
        }
    }
    ancestors.reverse();
    // Strict levels: the two ancestors closest to the destination hold
    // run-created directories; any link there is planted, contained or not.
    let strict_from = ancestors.len().saturating_sub(2);
    for (index, ancestor) in ancestors.iter().enumerate() {
        let metadata = match std::fs::symlink_metadata(ancestor) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        };
        if !metadata.file_type().is_symlink() {
            continue;
        }
        if index >= strict_from {
            return Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                format!(
                    "snapshot destination parent `{}` is a symbolic link",
                    ancestor.display()
                ),
            ));
        }
        // E13n: contained diversions are also refused. Only the two known
        // platform links (`/var` and `/tmp` resolving inside `/private`)
        // are tolerated; any other symlink — escaping or contained — is
        // planted and refused fail-closed.
        let ancestor_str = ancestor.to_string_lossy();
        let is_platform_link =
            ancestor_str == "/var" || ancestor_str == "/tmp" || ancestor_str == "/private";
        let lexical_parent = ancestor.parent().unwrap_or(ancestor);
        let canonical_parent = dunce::canonicalize(lexical_parent).map_err(|error| {
            std::io::Error::other(format!(
                "snapshot destination ancestor `{}` cannot be resolved: {error}",
                lexical_parent.display()
            ))
        })?;
        let canonical_ancestor = dunce::canonicalize(ancestor).map_err(|error| {
            std::io::Error::other(format!(
                "snapshot destination link `{}` cannot be resolved: {error}",
                ancestor.display()
            ))
        })?;
        let contained = canonical_ancestor.starts_with(&canonical_parent);
        let platform_target = canonical_ancestor.starts_with("/private");
        if !(contained && is_platform_link && platform_target) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                format!(
                    "snapshot destination parent `{}` is a symbolic link; refusing",
                    ancestor.display()
                ),
            ));
        }
    }
    Ok(())
}

#[cfg(not(unix))]
pub(super) fn replace_file_blocking(
    temporary: &Utf8Path,
    target: &Utf8Path,
) -> std::io::Result<()> {
    #[cfg(windows)]
    {
        use std::iter::once;
        use std::os::windows::ffi::OsStrExt as _;
        use windows_sys::Win32::Storage::FileSystem::{
            MOVEFILE_REPLACE_EXISTING, MOVEFILE_WRITE_THROUGH, MoveFileExW,
        };
        let source = temporary
            .as_std_path()
            .as_os_str()
            .encode_wide()
            .chain(once(0))
            .collect::<Vec<_>>();
        let destination = target
            .as_std_path()
            .as_os_str()
            .encode_wide()
            .chain(once(0))
            .collect::<Vec<_>>();
        // SAFETY: both paths are NUL-terminated UTF-16 strings owned for this call.
        let moved = unsafe {
            MoveFileExW(
                source.as_ptr(),
                destination.as_ptr(),
                MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH,
            )
        };
        if moved == 0 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(())
    }
    #[cfg(not(windows))]
    {
        std::fs::rename(temporary.as_std_path(), target.as_std_path())
    }
}

/// Blocking pathname-based streaming replace for non-Unix targets: the
/// ownership guard reclaims a staging file when the producer fails. The
/// staging path is pre-generated by the async caller so the outer future
/// owns it across the `spawn_blocking` await (symmetric with the Unix
/// `AsyncStagingGuard` path); the inner guard covers producer failures,
/// the outer `AsyncStreamGuard` covers outer abandonment (E13).
///
/// H03: `fence` is commit authority shared with the outer future. The
/// worker checks it before creating, after the producer, and immediately
/// before the replace: a cancelled outer future revokes the fence on drop,
/// and the worker refuses to commit instead of overwriting a newer writer
/// (abort cannot stop this started worker). On refusal the staging file is
/// reclaimed and `Interrupted` is returned.
#[cfg(not(unix))]
pub(super) fn write_file_atomic_stream_path<T>(
    target: &Utf8Path,
    temporary: &Utf8Path,
    mode: u32,
    fence: super::super::staging::CommitFence,
    write: impl FnOnce(&mut std::fs::File) -> std::io::Result<T>,
) -> std::io::Result<T> {
    let mut staging = AsyncStreamGuard::new(temporary.to_path_buf());
    let result = (|| -> std::io::Result<T> {
        // H03 barrier 1: worker started but outer already gone.
        if fence.is_revoked() {
            return Err(super::super::staging::interrupted_error());
        }
        let mut file = std::fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(temporary.as_std_path())?;
        let value = write(&mut file)?;
        // H03 barrier 2: producer ran while the outer was cancelled.
        if fence.is_revoked() {
            drop(file);
            let _ = std::fs::remove_file(temporary.as_std_path());
            return Err(super::super::staging::interrupted_error());
        }
        file.sync_all()?;
        // Non-Unix cannot carry POSIX modes; map the owner-write bit to the
        // read-only flag so an explicit 0o4xx mode is still honored instead
        // of silently ignored (E15).
        let mut permissions = file.metadata()?.permissions();
        permissions.set_readonly(mode & 0o200 == 0);
        std::fs::set_permissions(temporary.as_std_path(), permissions)?;
        drop(file);
        // H03 barrier 3: refuse the replace itself when revoked, so a stale
        // worker never overwrites the newer writer's committed result.
        if fence.is_revoked() {
            let _ = std::fs::remove_file(temporary.as_std_path());
            return Err(super::super::staging::interrupted_error());
        }
        replace_file_blocking(temporary, target)?;
        Ok(value)
    })();
    if result.is_err() {
        // Best-effort reclaim documented here: the producer error below
        // stays authoritative and the staging guard also reclaims on drop
        // (E13).
        let _ = std::fs::remove_file(temporary.as_std_path());
    }
    if result.is_ok() {
        staging.disarm();
    }
    result
}
