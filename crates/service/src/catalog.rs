use crate::artifacts::api_internal;
use crate::package::{PackageLimits, package_identity_sha256};
use crate::types::LocalService;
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
        let capacity = usize::try_from(self.len)
            .map_err(|_| api_internal("generator asset size exceeds address space"))?;
        let mut bytes = Vec::new();
        bytes.try_reserve_exact(capacity).map_err(api_internal)?;
        bytes.resize(capacity, 0);
        let mut file = self.file;
        file.read_exact(&mut bytes).await.map_err(|error| {
            api_internal(format!(
                "generator asset `{}` changed during read: expected {} bytes: {error}",
                self.path, self.len
            ))
        })?;
        // Probe separately so growth detection never reallocates beyond the
        // admitted response length.
        let mut extra = [0_u8; 1];
        if file.read(&mut extra).await.map_err(api_internal)? != 0 {
            return Err(api_internal(format!(
                "generator asset `{}` changed during read: more than {} bytes",
                self.path, self.len
            )));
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

pub(crate) fn load_contract(root: &camino::Utf8Path) -> Result<Contract, ApiError> {
    use api::GeneratorFailure::*;
    Contract::load_classified(root, None).map_err(|(error, rule)| ApiError::Generator {
        path: root.join(contract::MANIFEST_FILE).into_string(),
        failure: match error {
            ContractError::Read { source, .. } => Read(source),
            ContractError::Parse { source, .. } => Parse(source.span().map(|span| span.start)),
            ContractError::Invalid(_) | ContractError::PayloadTooLarge { .. } => Manifest(rule),
            ContractError::Graph(_) => Graph(rule),
        },
    })
}

fn generator_io(path: &camino::Utf8Path) -> impl FnOnce(std::io::Error) -> ApiError + '_ {
    |error| ApiError::Generator {
        path: path.to_string(),
        failure: api::GeneratorFailure::Io(error),
    }
}

impl LocalService {
    pub async fn list_generators(&self) -> Result<Vec<GeneratorSummary>, ApiError> {
        let mut generators = Vec::new();
        let mut seen = std::collections::BTreeSet::new();
        for root in &self.inner.generator_roots {
            if !root.exists() {
                continue;
            }
            let limit = self.inner.deployment_policy.max_directory_scan_entries;
            let entries = std::fs::read_dir(root).map_err(generator_io(root))?;
            let mut entry_count = 0_usize;
            for entry in entries {
                entry_count = entry_count.saturating_add(1);
                if entry_count > limit {
                    return Err(api_internal(format!(
                        "generator directory `{root}` contains more than {limit} entries"
                    )));
                }
                let entry = entry.map_err(generator_io(root))?;
                let path = Utf8PathBuf::from_path_buf(entry.path()).map_err(|path| {
                    api_internal(format!(
                        "generator path is not valid UTF-8: {}",
                        path.display()
                    ))
                })?;
                if !path.join(contract::MANIFEST_FILE).exists() {
                    continue;
                }
                let contract = load_contract(&path)?;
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
        let package_sha256 = package_identity_sha256(&contract.root, &PackageLimits::default())
            .map_err(|_| api_internal("failed to compute generator package identity"))?;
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
        let requested = match contract.resolve_package_path(path) {
            Ok(path) => path,
            Err(PackagePathError::Path { source, .. })
                if source.kind() == std::io::ErrorKind::NotFound =>
            {
                return Err(ApiError::not_found(format!(
                    "generator asset `{path}` was not found"
                )));
            }
            Err(PackagePathError::Escapes { .. }) => {
                return Err(ApiError::not_found(format!(
                    "generator asset `{path}` was not found"
                )));
            }
            Err(error) => return Err(api_internal(error)),
        };
        // Keep the pre-open regular-file check: opening a FIFO can block
        // before metadata is available. Recheck the already-open handle below
        // to bind the reported type and length to the file we read.
        if !requested.is_file() {
            return Err(ApiError::not_found(format!(
                "generator asset `{path}` was not found"
            )));
        }
        let file = tokio::fs::File::open(&requested).await.map_err(|error| {
            if error.kind() == std::io::ErrorKind::NotFound {
                ApiError::not_found(format!("generator asset `{path}` was not found"))
            } else {
                generator_io(&requested)(error)
            }
        })?;
        let metadata = file.metadata().await.map_err(generator_io(&requested))?;
        if !metadata.is_file() {
            return Err(ApiError::not_found(format!(
                "generator asset `{path}` was not found"
            )));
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
            path: path.to_string(),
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
    fn model_warning_and_effective_tiers_are_preserved_in_catalog_response() {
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
                models: vec![llm::CatalogModelView {
                    id: "tiered-model".into(),
                    warning: Some(warning.clone()),
                    label: None,
                    enabled: true,
                    source: "external".into(),
                    capabilities: llm::Capabilities::default(),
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
                }],
            }],
        });

        let mut json = serde_json::to_value(&response).unwrap();
        assert_eq!(
            json["providers"][0]["models"][0]["cost_tiers"],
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
}
