//! Artifacts operations.
use super::*;
impl LocalService {
    pub async fn artifacts(&self, id: String) -> Result<OutputManifest, ApiError> {
        Ok(self.artifact_manifest_with_limits(&id, None).await?.0)
    }
    pub async fn read_artifact(
        &self,
        id: String,
        path: String,
    ) -> Result<(OutputArtifact, std::fs::File), ApiError> {
        self.read_artifact_inner(id, path, None).await
    }
    pub async fn artifact_manifest_with_limits(
        &self,
        id: &str,
        limits: Option<&crate::package::ArtifactZipLimits>,
    ) -> Result<(OutputManifest, Utf8PathBuf), ApiError> {
        let run_dir = self.run_dir_for(id).await?;
        // Use the cached run's resolved runtime bounds when present; reads
        // genuinely lacking a contract stay deployment-bound.
        let runtime = self
            .inner
            .runs
            .read()
            .await
            .get(id)
            .map(|record| record.contract.manifest.runtime.clone())
            .unwrap_or_default();
        let Some(limits) = limits else {
            return Ok((
                engine::read_output_manifest_with_limits(&run_meta_dir(&run_dir), &runtime)
                    .map_err(api_internal)?,
                run_dir,
            ));
        };
        let eff = limits.effective();
        let capped = eff.max_bytes.unwrap();
        let path = run_meta_dir(&run_dir).join("outputs.json");
        let file = std::fs::File::open(&path).map_err(api_internal)?;
        let staged = file.metadata().map_err(api_internal)?.len();
        check_json_size(staged, capped)?;
        let manifest = engine::read_output_manifest_file_with_runtime(file, &runtime, Some(capped))
            .map_err(api_internal)?;
        if manifest.artifacts.len() > eff.max_entries.unwrap() {
            return Err(ApiError::invalid_field(
                "artifacts",
                "artifact count exceeds limit",
            ));
        }
        Ok((manifest, run_dir))
    }
    pub async fn snapshot_with_limits(
        &self,
        id: String,
        limits: &crate::package::ArtifactZipLimits,
    ) -> Result<RunSnapshot, ApiError> {
        let eff = limits.effective();
        let limit = eff.max_bytes.unwrap();
        let memory = self.inner.runs.read().await.get(&id).cloned();
        let run_dir = match &memory {
            Some(r) => r.run_dir.clone(),
            None => self.run_dir_for(&id).await?,
        };
        let view = self.read_view(run_dir.clone()).await?; // Read before outputs.json for terminal consistency.
        #[cfg(test)]
        crate::tests::terminal_manifest::after_first_read(&run_dir);
        let artifacts = match memory.as_ref().and_then(|r| r.artifacts.clone()) {
            Some(m) => {
                // The cached manifest bypasses the deployment-validated disk read, so
                // enforce the effective per-run size/total/count/path policy here
                // without mutating the contract or its digest.
                let runtime = &memory
                    .as_ref()
                    .expect("cached manifest implies cached record")
                    .contract
                    .manifest
                    .runtime;
                engine::validate_output_manifest_with_runtime(&m, runtime).map_err(api_internal)?;
                Some(m)
            }
            None => {
                let path = run_meta_dir(&run_dir).join("outputs.json");
                match std::fs::File::open(&path) {
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
                    Err(e) => return Err(api_internal(e)),
                    Ok(f) => {
                        let staged = f.metadata().map_err(api_internal)?.len();
                        // Byte caps stay checked before a single content byte is buffered:
                        // `staged` is the exact file length and `limit` is always set via
                        // `effective()`, so `take(limit.saturating_add(1))` below cannot
                        // overflow and an oversized file is refused before deserialization.
                        // The single engine reader enforces the cached run's resolved
                        // runtime bounds plus the route cap; without a record the
                        // default runtime keeps the deployment-bound read.
                        check_json_size(staged, limit)?;
                        let runtime = memory
                            .as_ref()
                            .map(|record| record.contract.manifest.runtime.clone())
                            .unwrap_or_default();
                        let manifest = engine::read_output_manifest_file_with_runtime(
                            f,
                            &runtime,
                            Some(limit),
                        )
                        .map_err(api_internal)?;
                        Some(manifest)
                    }
                }
            }
        };
        if let Some(m) = &artifacts
            && m.artifacts.len() > eff.max_entries.unwrap()
        {
            return Err(ApiError::invalid_field(
                "artifacts",
                "artifact count exceeds limit",
            ));
        }
        #[cfg(test)]
        crate::tests::terminal_manifest::after_first_read(&run_dir);
        self.assemble_snapshot_from_read(
            id,
            memory,
            &run_dir,
            SnapshotRead {
                events: &view.events,
                state: &view.state,
                include_private_question: true,
            },
            artifacts,
        )
        .await
    }
    pub async fn read_artifact_with_limits(
        &self,
        id: String,
        path: String,
        limits: &crate::package::ArtifactZipLimits,
    ) -> Result<(OutputArtifact, std::fs::File), ApiError> {
        self.read_artifact_inner(id, path, Some(limits)).await
    }
    async fn read_artifact_inner(
        &self,
        id: String,
        path: String,
        limits: Option<&crate::package::ArtifactZipLimits>,
    ) -> Result<(OutputArtifact, std::fs::File), ApiError> {
        let (manifest, run_dir) = self.artifact_manifest_with_limits(&id, limits).await?;
        let artifact = manifest
            .artifacts
            .into_iter()
            .find(|artifact| artifact.path == path)
            .ok_or_else(|| ApiError::not_found(format!("artifact `{path}` was not found")))?;
        if let Some(limit) = limits.and_then(|l| l.effective().max_bytes)
            && artifact.bytes > limit
        {
            return Err(ApiError::TooLarge {
                actual_bytes: artifact.bytes as usize,
                limit_bytes: limit as usize,
            });
        }
        let file = engine::open_artifact_file(&run_workspace_dir(&run_dir), &artifact.path)
            .map_err(api_internal)?;
        Ok((artifact, file))
    }

    /// Opens the run journal for constant-memory streaming delivery. Limits
    /// come from the run contract, and a configured total bound is enforced
    /// against the file size before a single content byte is served, so no
    /// path allocates beyond its checked bound.
    pub async fn open_journal_stream(
        &self,
        id: String,
    ) -> Result<crate::types::JournalStream, ApiError> {
        let run_dir = self.run_dir_for(&id).await?;
        let state = crate::summaries::fold_run_state(&run_dir).map_err(api_internal)?;
        let contract = if state.package_sha256.is_some() {
            crate::run_package::load(&run_dir, &state).map_err(api_internal)?
        } else {
            // Read-only access to historical/direct journals is not recovery.
            let generator_path = read_run_generator_path(&run_dir).map_err(api_internal)?;
            Contract::load(&generator_path).map_err(api_internal)?
        };
        let limits = JournalLimits::from(&contract.manifest.runtime);
        let path = run_meta_dir(&run_dir).join("journal.jsonl");
        let file = tokio::fs::File::open(&path).await.map_err(api_internal)?;
        let len = file.metadata().await.map_err(api_internal)?.len();
        if let Some(limit) = limits.max_total_bytes
            && len > limit as u64
        {
            return Err(ApiError::TooLarge {
                actual_bytes: len as usize,
                limit_bytes: limit,
            });
        }
        let audit_path = path.with_file_name("audit.jsonl");
        let audit_limit =
            policy::AuditLimits::from_config(&contract.manifest.audit).max_total_bytes;
        let (audit, audit_len) = match tokio::fs::File::open(&audit_path).await {
            Ok(file) => {
                let len = file.metadata().await.map_err(api_internal)?.len();
                // Same rule as the durable stream: an oversized observation
                // stream is refused before delivery, never truncated into a
                // silently incomplete merged view.
                if let Some(limit) = audit_limit
                    && len > limit as u64
                {
                    return Err(ApiError::TooLarge {
                        actual_bytes: len as usize,
                        limit_bytes: limit,
                    });
                }
                (Some(file), len)
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => (None, 0),
            Err(error) => return Err(api_internal(error)),
        };
        Ok(crate::types::JournalStream {
            file,
            len,
            limit: limits.max_total_bytes,
            audit,
            audit_len,
            audit_limit,
        })
    }
}

pub(crate) fn check_json_size(actual: u64, limit: u64) -> Result<(), ApiError> {
    if actual > limit {
        return Err(ApiError::TooLarge {
            actual_bytes: actual as usize,
            limit_bytes: limit as usize,
        });
    }
    Ok(())
}
