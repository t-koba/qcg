use crate::package::{IdentityCause, PackageLimits, identity_with_context};
use crate::types::LocalService;
use api::GeneratorFailure as Failure;
use api::{
    ApiError, GeneratorDetail, GeneratorSummary, LlmCatalogCapabilities, LlmCatalogCostTier,
    LlmCatalogModel, LlmCatalogProvider, LlmCatalogResponse, LlmCatalogSource,
};
use camino::Utf8PathBuf;
use contract::{Contract, ContractError, PackagePathError};
use policy::is_safe_relative_path;
use tokio::io::AsyncReadExt as _;

/// Open generator asset handle: the already-open file plus its exact
/// metadata length after the per-asset limit check.
#[derive(Debug)]
pub struct OpenGeneratorAsset {
    file: tokio::fs::File,
    len: u64,
    path: String,
}

impl OpenGeneratorAsset {
    pub fn size_bytes(&self) -> u64 {
        self.len
    }

    /// Read exactly the opened file's admitted length and reject shrink/growth.
    /// The caller can reserve `size_bytes()` before calling this method.
    pub async fn read_stable(self) -> Result<Vec<u8>, ApiError> {
        let fail = |failure| generator_error(&self.path, failure);
        let capacity = usize::try_from(self.len).map_err(|_| fail(Failure::AssetSizeOverflow))?;
        let mut bytes = Vec::new();
        bytes
            .try_reserve_exact(capacity)
            .map_err(|_| fail(Failure::AssetAllocation))?;
        bytes.resize(capacity, 0);
        let mut file = self.file;
        file.read_exact(&mut bytes)
            .await
            .map_err(|e| fail(Failure::AssetRead(e)))?;
        // Probe separately so growth detection never reallocates beyond the
        // admitted response length.
        if file
            .read(&mut [0])
            .await
            .map_err(|e| fail(Failure::AssetProbe(e)))?
            != 0
        {
            return Err(fail(Failure::AssetGrowth(self.len)));
        }
        Ok(bytes)
    }
}

#[cfg(test)]
mod generator_asset_read_tests {
    use super::*;

    #[tokio::test]
    async fn stable_asset_read_rejects_shrink_and_growth() {
        for (original_len, changed_len) in [(4_u64, 3_u64), (3_u64, 4_u64)] {
            let path =
                std::env::temp_dir().join(format!("qcg-generator-asset-{}", uuid::Uuid::now_v7()));
            std::fs::write(&path, vec![b'x'; original_len as usize])
                .expect("temporary asset should be created");
            let file = tokio::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(&path)
                .await
                .expect("temporary asset should open");
            let asset = OpenGeneratorAsset {
                file,
                len: original_len,
                path: path.display().to_string(),
            };
            asset
                .file
                .set_len(changed_len)
                .await
                .expect("open asset should change length");
            assert!(
                asset.read_stable().await.is_err(),
                "stable reader must reject length change from {original_len} to {changed_len}"
            );
            std::fs::remove_file(path).expect("temporary asset should be removed");
        }
    }
}

pub(crate) fn load_contract(
    root: &camino::Utf8Path,
    limits: &policy::OperationalLimits,
) -> Result<Contract, ApiError> {
    use api::GeneratorFailure::*;
    Contract::load_classified_with_operational_limits(root, None, limits).map_err(
        |(error, rule)| ApiError::Generator {
            path: root.join(contract::MANIFEST_FILE).into_string(),
            failure: match error {
                ContractError::Read { source, .. } => Read(source),
                ContractError::Parse { source, .. } => Parse(source.span().map(|span| span.start)),
                ContractError::Invalid(_) | ContractError::PayloadTooLarge { .. } => Manifest(rule),
                ContractError::Graph(_) => Graph(rule),
            },
        },
    )
}

fn generator_error(path: impl ToString, failure: Failure) -> ApiError {
    ApiError::Generator {
        path: path.to_string(),
        failure,
    }
}

// A regular file alongside generators is not a package. Check the candidate
// itself so a non-directory *root* or a failed lookup is not silently skipped.
pub(crate) fn has_manifest(path: &std::path::Path) -> Result<bool, ApiError> {
    match path.metadata() {
        Ok(info) if info.is_dir() => {
            let manifest = path.join(contract::MANIFEST_FILE);
            manifest
                .try_exists()
                .map_err(|e| generator_error(manifest.display(), Failure::ManifestLookup(e)))
        }
        Ok(_) => Ok(false),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(generator_error(
            path.display(),
            Failure::CandidateMetadata(e),
        )),
    }
}

impl LocalService {
    pub async fn list_generators(&self) -> Result<Vec<GeneratorSummary>, ApiError> {
        let mut generators = Vec::new();
        let mut seen = std::collections::BTreeSet::new();
        for root in &self.inner.generator_roots {
            let entries = match std::fs::read_dir(root) {
                Ok(entries) => entries,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) => return Err(generator_error(root, Failure::DirectoryOpen(e))),
            };
            let limit = self.inner.deployment_policy.max_directory_scan_entries;
            for (index, entry) in entries.enumerate() {
                let entry = entry.map_err(|e| generator_error(root, Failure::DirectoryEntry(e)))?;
                if index >= limit {
                    return Err(generator_error(root, Failure::DirectoryLimit(limit)));
                }
                let path = entry.path();
                if !has_manifest(&path)? {
                    continue;
                }
                let path = Utf8PathBuf::from_path_buf(path)
                    .map_err(|path| generator_error(path.display(), Failure::DirectoryNonUtf8))?;
                let contract = load_contract(&path, &self.inner.llm_runtime.operational_limits)?;
                if seen.insert(contract.manifest.generator.id.clone()) {
                    generators.push(GeneratorSummary {
                        id: contract.manifest.generator.id,
                        name: contract.manifest.generator.name,
                        version: contract.manifest.generator.version,
                        description: contract.manifest.generator.description,
                    });
                }
            }
        }
        Ok(generators)
    }

    pub async fn describe(&self, id: &str) -> Result<GeneratorDetail, ApiError> {
        let contract = self.load_generator(id)?;
        let package_sha256 = identity_with_context(
            &contract.root,
            &PackageLimits::from_operational(&self.inner.llm_runtime.operational_limits),
        )
        .map_err(|e| {
            let operation = e.operation;
            generator_error(
                e.path,
                Failure::Identity(Box::new(match e.cause {
                    IdentityCause::Io(error, _) => api::IdentityFailure::Io { operation, error },
                    IdentityCause::Invalid(reason, _) => {
                        api::IdentityFailure::Invalid { operation, reason }
                    }
                })),
            )
        })?;
        Ok(GeneratorDetail {
            generator: contract.manifest.generator,
            package_sha256,
            inputs: contract.manifest.inputs,
            assets: contract.manifest.assets,
            permissions: contract.manifest.permissions,
        })
    }

    /// Open a declared generator asset for buffered serving.
    ///
    /// The declared path is validated, resolved with symlink containment,
    /// and opened; the returned handle pins the file whose metadata length
    /// is reported. The per-asset limit is enforced against that exact
    /// metadata length before the caller reserves response budget or reads
    /// a content byte, so the HTTP layer can admit the exact size first.
    pub async fn open_generator_asset_with_limit(
        &self,
        id: &str,
        path: &str,
        max_bytes: Option<usize>,
    ) -> Result<OpenGeneratorAsset, ApiError> {
        let contract = self.load_generator(id)?;
        if !is_safe_relative_path(path)
            || path.to_ascii_lowercase().contains("%2e")
            || path.to_ascii_lowercase().contains("%2f")
            || path.to_ascii_lowercase().contains("%5c")
        {
            return Err(ApiError::invalid(format!(
                "generator asset path `{path}` is not allowed"
            )));
        }
        let exact = contract
            .manifest
            .assets
            .files
            .iter()
            .any(|file| file == path);
        let in_dir = contract.manifest.assets.dirs.iter().any(|dir| {
            path.strip_prefix(dir)
                .is_some_and(|suffix| suffix.starts_with('/') && suffix.len() > 1)
        });
        if !exact && !in_dir {
            return Err(ApiError::not_found(format!(
                "generator asset `{path}` was not declared"
            )));
        }
        let missing = || ApiError::not_found(format!("generator asset `{path}` was not found"));
        let requested = contract
            .resolve_package_path(path)
            .map_err(|error| match error {
                PackagePathError::Path { source, .. }
                    if source.kind() == std::io::ErrorKind::NotFound =>
                {
                    missing()
                }
                PackagePathError::Escapes { .. } => missing(),
                PackagePathError::Root { root, source } => {
                    generator_error(root, Failure::RootResolve(source))
                }
                PackagePathError::Path { path, source } => {
                    generator_error(path, Failure::AssetResolve(source))
                }
                PackagePathError::NonUtf8 { path } => {
                    generator_error(path.display(), Failure::AssetNonUtf8)
                }
                PackagePathError::Unsafe { path } => {
                    generator_error(contract.root.join(path), Failure::AssetUnsafe)
                }
            })?;
        let resolved = &requested;
        let before_open = |failure: fn(std::io::Error) -> Failure| {
            move |e: std::io::Error| {
                if e.kind() == std::io::ErrorKind::NotFound {
                    missing()
                } else {
                    generator_error(resolved, failure(e))
                }
            }
        };
        // Reject FIFOs before opening; then bind type and length to the handle.
        if !requested
            .metadata()
            .map_err(before_open(Failure::AssetMetadata))?
            .is_file()
        {
            return Err(missing());
        }
        let file = tokio::fs::File::open(&requested)
            .await
            .map_err(before_open(Failure::AssetOpen))?;
        let metadata = file
            .metadata()
            .await
            .map_err(|e| generator_error(&requested, Failure::AssetHandleMetadata(e)))?;
        if !metadata.is_file() {
            return Err(missing());
        }
        let len = metadata.len();
        // An unset operator limit is not "unbounded": a package asset is read
        // into memory to be served, so it inherits the hard default.
        let limit = max_bytes.unwrap_or(policy::DEFAULT_MAX_ASSET_BYTES);
        if len > limit as u64 {
            return Err(ApiError::TooLarge {
                actual_bytes: usize::try_from(len).unwrap_or(usize::MAX),
                limit_bytes: limit,
            });
        }
        Ok(OpenGeneratorAsset {
            file,
            len,
            path: requested.into_string(),
        })
    }

    pub async fn read_generator_asset_with_limit(
        &self,
        id: String,
        path: String,
        max_bytes: Option<usize>,
    ) -> Result<Vec<u8>, ApiError> {
        let open = self
            .open_generator_asset_with_limit(&id, &path, max_bytes)
            .await?;
        open.read_stable().await
    }
}

impl LocalService {
    /// Selectable LLM provider/model metadata. `refresh` re-fetches external
    /// catalog sources; discovery still runs on demand.
    pub async fn llm_catalog(&self, refresh: bool) -> Result<LlmCatalogResponse, ApiError> {
        let view = self.inner.llm_runtime.catalog.view(refresh).await;
        Ok(map_llm_catalog(view))
    }
}

fn map_llm_catalog(view: llm::CatalogView) -> LlmCatalogResponse {
    LlmCatalogResponse {
        fetched_at: view.fetched_at,
        stale: view.stale,
        sources: view
            .sources
            .into_iter()
            .map(|source| LlmCatalogSource {
                kind: source.kind,
                location: source.location,
                fetched_at: source.fetched_at,
                error: source.error,
            })
            .collect(),
        providers: view
            .providers
            .into_iter()
            .map(|provider| LlmCatalogProvider {
                id: provider.id,
                label: provider.label,
                available: provider.available,
                discovery: provider.discovery,
                error: provider.error,
                models: provider
                    .models
                    .into_iter()
                    .map(|model| LlmCatalogModel {
                        id: model.id,
                        warning: model.warning,
                        label: model.label,
                        enabled: model.enabled,
                        source: model.source,
                        reasoning_effort: model
                            .reasoning_effort
                            .into_iter()
                            .map(|effort| effort.as_str().to_string())
                            .collect(),
                        input_cost_per_million_usd: model.input_cost_per_million_usd,
                        cache_creation_input_cost_per_million_usd: model
                            .cache_creation_input_cost_per_million_usd,
                        cache_read_input_cost_per_million_usd: model
                            .cache_read_input_cost_per_million_usd,
                        output_cost_per_million_usd: model.output_cost_per_million_usd,
                        cost_tiers: model
                            .cost_tiers
                            .into_iter()
                            .map(|tier| LlmCatalogCostTier {
                                threshold_tokens: tier.threshold_tokens,
                                input_cost_per_million_usd: tier.input_cost_per_million_usd,
                                cache_read_input_cost_per_million_usd: tier
                                    .cache_read_input_cost_per_million_usd,
                                cache_creation_input_cost_per_million_usd: tier
                                    .cache_creation_input_cost_per_million_usd,
                                output_cost_per_million_usd: tier.output_cost_per_million_usd,
                            })
                            .collect(),
                        context_tokens: model.context_tokens,
                        max_output_tokens: model.max_output_tokens,
                        capabilities: LlmCatalogCapabilities {
                            tool_use: model.capabilities.tool_use,
                            json_schema: model.capabilities.json_schema,
                            json_schema_string_length: model.capabilities.json_schema_string_length,
                            structured_output_with_tools: model
                                .capabilities
                                .structured_output_with_tools,
                            seed: model.capabilities.seed,
                            image_input: model.capabilities.image_input,
                            audio_input: model.capabilities.audio_input,
                            file_input: model.capabilities.file_input,
                            streaming: model.capabilities.streaming,
                            temperature: model.capabilities.temperature,
                            top_p: model.capabilities.top_p,
                            stop_sequences: model.capabilities.stop_sequences,
                            tool_choice: model.capabilities.tool_choice,
                            parallel_tool_calls: model.capabilities.parallel_tool_calls,
                            verbosity: model.capabilities.verbosity,
                        },
                    })
                    .collect(),
            })
            .collect(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{RunStoreMode, ServiceDeploymentPolicy};

    #[tokio::test]
    async fn generator_listing_honors_the_deployment_scan_limit() {
        let dir = std::env::temp_dir().join(format!("qcg-catalog-scan-{}", uuid::Uuid::now_v7()));
        let root = dir.join("generators");
        let runs = dir.join("runs");
        std::fs::create_dir_all(&root).unwrap();
        std::fs::create_dir_all(&runs).unwrap();
        std::fs::write(root.join("one.txt"), "one").unwrap();
        std::fs::write(root.join("two.txt"), "two").unwrap();
        let make = |limit: usize| {
            let policy = ServiceDeploymentPolicy {
                max_directory_scan_entries: limit,
                ..Default::default()
            };
            LocalService::with_generator_roots_policy_and_store_mode(
                vec![camino::Utf8PathBuf::from_path_buf(root.clone()).unwrap()],
                camino::Utf8PathBuf::from_path_buf(runs.clone()).unwrap(),
                None,
                policy::DEFAULT_MAX_ACTIVE_RUNS,
                policy::DEFAULT_MAX_TRACKED_RUNS,
                RunStoreMode::Exclusive,
                policy,
            )
            .unwrap()
        };
        assert!(make(1).list_generators().await.is_err());
        assert!(make(2).list_generators().await.unwrap().is_empty());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn catalog_preserves_model_capabilities_warnings_and_effective_tiers() {
        let warning = "external tier schedule could not be used".to_string();
        let response = map_llm_catalog(llm::CatalogView {
            fetched_at: None,
            stale: false,
            sources: Vec::new(),
            providers: vec![llm::CatalogProviderView {
                id: "openai".into(),
                label: None,
                available: true,
                discovery: false,
                error: None,
                models: [("tiered-model", false), ("bounded-model", true)]
                    .into_iter()
                    .map(|(id, json_schema_string_length)| llm::CatalogModelView {
                        id: id.into(),
                        warning: Some(warning.clone()),
                        label: None,
                        enabled: true,
                        source: "external".into(),
                        capabilities: llm::Capabilities {
                            json_schema: true,
                            json_schema_string_length,
                            ..Default::default()
                        },
                        reasoning_effort: Vec::new(),
                        input_cost_per_million_usd: None,
                        cache_creation_input_cost_per_million_usd: None,
                        cache_read_input_cost_per_million_usd: None,
                        output_cost_per_million_usd: None,
                        cost_tiers: vec![llm::CatalogCostTierView {
                            threshold_tokens: 200_000,
                            input_cost_per_million_usd: Some(6.0),
                            cache_read_input_cost_per_million_usd: Some(0.0),
                            cache_creation_input_cost_per_million_usd: Some(3.0),
                            output_cost_per_million_usd: None,
                        }],
                        context_tokens: None,
                        max_output_tokens: None,
                    })
                    .collect(),
            }],
        });

        let mut json = serde_json::to_value(&response).unwrap();
        let models = &json["providers"][0]["models"];
        for (index, supported) in [false, true].into_iter().enumerate() {
            let capabilities = &models[index]["capabilities"];
            assert_eq!(capabilities["json_schema"], true);
            assert_eq!(capabilities["json_schema_string_length"], supported);
        }
        assert_eq!(
            models[0]["cost_tiers"],
            serde_json::json!([{
                "threshold_tokens": 200_000,
                "input_cost_per_million_usd": 6.0,
                "cache_read_input_cost_per_million_usd": 0.0,
                "cache_creation_input_cost_per_million_usd": 3.0,
                "output_cost_per_million_usd": null
            }])
        );
        let roundtrip: LlmCatalogResponse = serde_json::from_value(json.clone()).unwrap();
        assert_eq!(serde_json::to_value(roundtrip).unwrap(), json);
        // Old servers omit the new field; new clients accept that as no tiers.
        json["providers"][0]["models"][0]
            .as_object_mut()
            .unwrap()
            .remove("cost_tiers");
        let legacy: LlmCatalogResponse = serde_json::from_value(json).unwrap();
        assert!(legacy.providers[0].models[0].cost_tiers.is_empty());
        assert_eq!(
            serde_json::to_value(legacy).unwrap()["providers"][0]["models"][0]["cost_tiers"],
            serde_json::json!([])
        );

        let provider = &response.providers[0];
        assert!(provider.error.is_none());
        assert_eq!(
            provider.models[0].warning.as_deref(),
            Some(warning.as_str())
        );
    }

    #[tokio::test]
    async fn describe_honors_the_deployment_package_limits() {
        let dir =
            std::env::temp_dir().join(format!("qcg-catalog-package-{}", uuid::Uuid::now_v7()));
        let root = dir.join("generators");
        let runs = dir.join("runs");
        let generator = root.join("limited");
        std::fs::create_dir_all(&generator).unwrap();
        std::fs::create_dir_all(&runs).unwrap();
        std::fs::write(
            generator.join(contract::MANIFEST_FILE),
            "[generator]\nid = \"limited\"\nname = \"Limited\"\nversion = \"0.1.0\"\n",
        )
        .unwrap();
        for name in ["one.txt", "two.txt"] {
            std::fs::write(generator.join(name), name).unwrap();
        }
        // The package holds three entries (qcg.toml plus two files); the
        // deployment admits at most two.
        let runtime = std::sync::Arc::new(
            llm::LlmRouter::parse_text("[operational_limits]\npackage_max_entries = 2\n")
                .expect("providers registry with a lowered package entry limit")
                .into_runtime(),
        );
        let generator_root = camino::Utf8PathBuf::from_path_buf(root).unwrap();
        let service = LocalService::with_generator_roots_policy_and_store_mode_and_runtime(
            vec![generator_root.clone()],
            camino::Utf8PathBuf::from_path_buf(runs).unwrap(),
            runtime,
            policy::DEFAULT_MAX_ACTIVE_RUNS,
            policy::DEFAULT_MAX_TRACKED_RUNS,
            RunStoreMode::Exclusive,
            ServiceDeploymentPolicy::default(),
        )
        .unwrap();
        let error = service
            .describe("limited")
            .await
            .expect_err("describe must enforce the deployment package entry limit");
        match error {
            ApiError::Generator {
                path,
                failure: Failure::Identity(cause),
            } => {
                assert_eq!(
                    camino::Utf8Path::new(&path).parent(),
                    Some(generator_root.join("limited").as_path()),
                    "the refused entry must belong to the generator package"
                );
                match *cause {
                    api::IdentityFailure::Invalid { operation, reason } => {
                        assert_eq!(operation, "count_entries");
                        assert_eq!(reason, "entry limit exceeded");
                    }
                    other => panic!("expected an invalid identity failure, got {other:?}"),
                }
            }
            other => panic!("expected a generator identity failure, got {other:?}"),
        }
        drop(service);
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
