use crate::{EngineError, RunContext};
use async_trait::async_trait;
use camino::Utf8PathBuf;
use contract::{ResourceDef, ResourceKind};
use serde::Serialize;
use std::collections::BTreeMap;

use super::file_loaders::{DirResourceLoader, FileResourceLoader};
use super::hash::{resolve_resource_path, resolve_resource_path_for_engine};
use super::remote_exec::{ExecResourceLoader, RemoteResourceLoader};
use super::run_ref::RunRefResourceLoader;
use super::skill::{SkillLibraryResourceLoader, SkillResourceLoader};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResourceSelector {
    Named(String),
    Operations { tag: Option<String> },
    File { path: String },
}

#[derive(Debug, Clone, Serialize)]
pub struct ResourceSnapshot {
    pub name: String,
    #[serde(rename = "type")]
    pub resource_type: String,
    pub source: ResourceSnapshotSource,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub snapshot: Option<Utf8PathBuf>,
    pub sha256: String,
    pub bytes: usize,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub files: Vec<ResourceFileSnapshot>,
    pub cache: ResourceCacheStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pin_sha256: Option<String>,
    pub trust: String,
    pub llm_visible: bool,
    /// Lenient specification violations found while inspecting the resource.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub diagnostics: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ResourceSnapshotSource {
    Path {
        path: Utf8PathBuf,
    },
    Url {
        url: String,
        final_url: String,
    },
    Command {
        command: Vec<String>,
    },
    /// Snapshot copied from another run's declared artifact.
    RunRef {
        run_id: String,
        artifact: String,
    },
}

#[derive(Debug, Clone, Serialize)]
pub struct ResourceFileSnapshot {
    pub path: String,
    pub sha256: String,
    pub bytes: usize,
}

#[derive(Debug, Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ResourceCacheStatus {
    NotApplicable,
    Local,
    Hit,
    Miss,
}

#[async_trait]
pub(crate) trait ResourceLoader: Send + Sync {
    fn type_id(&self) -> &'static str;

    async fn snapshot(
        &self,
        context: &RunContext,
        name: &str,
        resource: &ResourceDef,
    ) -> Result<ResourceSnapshot, EngineError>;

    fn select(
        &self,
        context: &RunContext,
        name: &str,
        resource: &ResourceDef,
        selector: Option<&ResourceSelector>,
    ) -> Result<String, ResourceError>;
}

#[derive(Debug, thiserror::Error)]
pub enum ResourceError {
    #[error("resource `{resource}` does not support selectors")]
    UnsupportedSelector { resource: String },
    #[error("resource `{resource}` does not support selector `{selector}`")]
    UnsupportedNamedSelector { resource: String, selector: String },
    #[error("resource `{resource}` requires {field}")]
    MissingField {
        resource: String,
        field: &'static str,
    },
    #[error("resource `{resource}` file selector is not safe")]
    UnsafeFileSelector { resource: String },
    #[error("resource `{resource}` file escapes its root")]
    FileEscapesRoot { resource: String },
    #[error("resource `{resource}` path is invalid: {source}")]
    PackagePath {
        resource: String,
        source: contract::PackagePathError,
    },
    #[error("resource `{resource}` has invalid configuration: {message}")]
    InvalidConfiguration { resource: String, message: String },
    #[error("skill resource `{resource}` is invalid: {message}")]
    InvalidSkill { resource: String, message: String },
    #[error("skill resource `{resource}` is invalid: {source}")]
    SkillParse {
        resource: String,
        source: contract::SkillParseError,
    },
    #[error("failed to read resource `{path}`: {source}")]
    Read {
        path: Utf8PathBuf,
        source: std::io::Error,
    },
    #[error("invalid OpenAPI JSON for resource `{resource}`: {source}")]
    OpenApiJson {
        resource: String,
        source: serde_json::Error,
    },
    #[error("OpenAPI resource `{resource}` has no paths object")]
    OpenApiMissingPaths { resource: String },
    #[error("unsupported OpenAPI operations selector `{selector}` for resource `{resource}`")]
    UnsupportedOpenApiOperationsSelector { resource: String, selector: String },
    #[error(transparent)]
    Json(#[from] serde_json::Error),
}

static FILE_RESOURCE_LOADER: FileResourceLoader = FileResourceLoader;
static DIR_RESOURCE_LOADER: DirResourceLoader = DirResourceLoader;
static SKILL_RESOURCE_LOADER: SkillResourceLoader = SkillResourceLoader;
static SKILL_LIBRARY_RESOURCE_LOADER: SkillLibraryResourceLoader = SkillLibraryResourceLoader;
static URL_RESOURCE_LOADER: RemoteResourceLoader = RemoteResourceLoader { type_id: "url" };
static OPENAPI_RESOURCE_LOADER: RemoteResourceLoader = RemoteResourceLoader { type_id: "openapi" };
static EXEC_RESOURCE_LOADER: ExecResourceLoader = ExecResourceLoader;
static RUN_REF_RESOURCE_LOADER: RunRefResourceLoader = RunRefResourceLoader;

fn resource_loader(kind: ResourceKind) -> &'static dyn ResourceLoader {
    match kind {
        ResourceKind::File => &FILE_RESOURCE_LOADER,
        ResourceKind::Dir => &DIR_RESOURCE_LOADER,
        ResourceKind::Skill => &SKILL_RESOURCE_LOADER,
        ResourceKind::SkillLibrary => &SKILL_LIBRARY_RESOURCE_LOADER,
        ResourceKind::Url => &URL_RESOURCE_LOADER,
        ResourceKind::Openapi => &OPENAPI_RESOURCE_LOADER,
        ResourceKind::Exec => &EXEC_RESOURCE_LOADER,
        ResourceKind::RunRef => &RUN_REF_RESOURCE_LOADER,
    }
}

pub fn select_resource(
    context: &RunContext,
    name: &str,
    resource: &ResourceDef,
    selector: Option<&ResourceSelector>,
) -> Result<String, ResourceError> {
    if let Some(path) = resource.path.as_deref() {
        resolve_resource_path(context, name, path)?;
    }
    resource_loader(resource.kind).select(context, name, resource, selector)
}

/// Snapshot-writing resources must not share a sanitized snapshot filename:
/// the second writer would skip the existing file yet record a digest of its
/// own source bytes, so the reported path and digest would disagree (and a
/// later cache hit could serve the first resource's bytes under the second's
/// pin). Refuse the whole set before any loader runs.
pub(super) fn reject_snapshot_name_collisions(
    resources: &BTreeMap<String, ResourceDef>,
) -> Result<(), EngineError> {
    use super::content::snapshot_file_name;
    let mut seen: BTreeMap<String, &str> = BTreeMap::new();
    for (name, resource) in resources {
        if !matches!(
            resource.kind,
            ResourceKind::Url | ResourceKind::Openapi | ResourceKind::Exec
        ) {
            continue;
        }
        let key = policy::path::path_collision_key(&snapshot_file_name(name));
        if let Some(previous) = seen.insert(key, name.as_str()) {
            return Err(EngineError::Failed(format!(
                "resources `{previous}` and `{name}` map to the same snapshot file; rename one so pinned bytes stay distinct"
            )));
        }
    }
    Ok(())
}

pub async fn collect_resource_hashes(
    context: &RunContext,
) -> Result<Vec<ResourceSnapshot>, EngineError> {
    reject_snapshot_name_collisions(&context.contract.manifest.resources)?;
    let mut resources = Vec::new();
    for (name, resource) in &context.contract.manifest.resources {
        if let Some(path) = resource.path.as_deref() {
            resolve_resource_path_for_engine(context, name, path)?;
        }
        resources.push(
            resource_loader(resource.kind)
                .snapshot(context, name, resource)
                .await?,
        );
    }
    Ok(resources)
}
