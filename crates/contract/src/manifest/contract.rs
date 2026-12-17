use crate::graph::Graph;
use camino::{Utf8Path, Utf8PathBuf};
use sha2::{Digest, Sha256};
use std::io::Read as _;

use super::validate::{Manifest, validate_asset_files, validate_resource_files};

/// Source-free classification of a failing generator load check.
#[derive(Debug, Clone, Copy)]
pub enum LoadRule {
    ManifestRead,
    ManifestSize,
    Toml,
    AssetFiles,
    ResourceFiles,
    SkillFile,
    SkillFrontmatter,
    Audit,
    GeneratorMetadata,
    Inputs,
    Resources,
    Flow,
    Hooks,
    CommandPermission,
    ContainerNetwork,
    ContainerResources,
    Tools,
    Outputs,
    Assets,
    Parallel,
    ImplicitDependencies,
    DuplicateNode,
    UnknownDependency,
    OnFailReference,
    MissingSubflow,
    UnknownBlock,
    BlockChildDependencies,
    DependencyCycle,
}

#[derive(Debug, thiserror::Error)]
pub enum ContractError {
    #[error("failed to read manifest `{path}`: {source}")]
    Read {
        path: Utf8PathBuf,
        source: std::io::Error,
    },
    #[error("failed to parse manifest `{path}`: {source}")]
    Parse {
        path: Utf8PathBuf,
        source: Box<toml::de::Error>,
    },
    #[error("invalid manifest: {0}")]
    Invalid(String),
    #[error("input `{field}` is too large: {actual_bytes} bytes exceeds {limit_bytes} bytes")]
    PayloadTooLarge {
        field: String,
        actual_bytes: usize,
        limit_bytes: usize,
    },
    #[error("invalid graph: {0}")]
    Graph(String),
}

#[derive(Debug, Clone)]
pub struct Contract {
    pub root: Utf8PathBuf,
    pub manifest: Manifest,
    pub graph: Graph,
    pub sha256: String,
    pub operational_limits: policy::OperationalLimits,
}

impl Contract {
    /// Convenience entry point using `OperationalLimits::default()`.
    /// Production callers with a runtime policy use
    /// [`Self::load_with_operational_limits`].
    pub fn load(root: impl AsRef<Utf8Path>) -> Result<Self, ContractError> {
        Self::load_with_operational_limits(root, &policy::OperationalLimits::default())
    }

    /// Load a contract validated against explicit operational limits.
    pub fn load_with_operational_limits(
        root: impl AsRef<Utf8Path>,
        limits: &policy::OperationalLimits,
    ) -> Result<Self, ContractError> {
        Self::load_checked(root, None, limits, true).map_err(|(error, _)| error)
    }

    /// Raises the contract audit policy to a deployment floor. Deployment
    /// policy may only tighten: durable records are never filtered, and a
    /// `standard` floor restores full observation persistence regardless of
    /// what the generator declared.
    pub fn apply_audit_floor(&mut self, floor: policy::AuditFloor) {
        self.manifest.audit.apply_floor(floor);
    }

    /// H02: applies a journaled per-run raise. Idempotent with
    /// [`Self::apply_audit_floor`]: recovery re-applies both.
    pub fn apply_audit_raise(&mut self, raise: Option<policy::AuditLevel>) {
        self.manifest.audit.apply_raise(raise);
    }

    /// H02: shared effective-audit resolution for admission, recovery, and
    /// peer takeover. See `policy::resolve_effective_audit`.
    pub fn apply_effective_audit(
        &mut self,
        raise: Option<policy::AuditLevel>,
        floor: policy::AuditFloor,
    ) {
        policy::resolve_effective_audit(&mut self.manifest.audit, raise, floor);
    }

    /// Load a contract with the default operational limits, enforcing an
    /// explicit manifest size limit only when set. `None` means no mechanistic
    /// limit; the caller sets a max only when desired.
    pub fn load_with_limit(
        root: impl AsRef<Utf8Path>,
        max_bytes: Option<usize>,
    ) -> Result<Self, ContractError> {
        Self::load_classified(root, max_bytes).map_err(|(error, _)| error)
    }

    /// The static rule identifies the failing check without exposing source text.
    /// Convenience entry point using `OperationalLimits::default()`. Production
    /// callers with a runtime policy use
    /// [`Self::load_classified_with_operational_limits`].
    pub fn load_classified(
        root: impl AsRef<Utf8Path>,
        max_bytes: Option<usize>,
    ) -> Result<Self, (ContractError, LoadRule)> {
        Self::load_classified_with_operational_limits(
            root,
            max_bytes,
            &policy::OperationalLimits::default(),
        )
    }

    /// The static rule identifies the failing check without exposing source text.
    pub fn load_classified_with_operational_limits(
        root: impl AsRef<Utf8Path>,
        max_bytes: Option<usize>,
        limits: &policy::OperationalLimits,
    ) -> Result<Self, (ContractError, LoadRule)> {
        Self::load_checked(root, max_bytes, limits, true)
    }

    /// Only for verified run packages whose output bounds were fixed at
    /// admission. Convenience entry point using `OperationalLimits::default()`;
    /// production callers with a runtime policy use
    /// [`Self::load_pinned_with_operational_limits`].
    pub fn load_pinned(root: impl AsRef<Utf8Path>) -> Result<Self, ContractError> {
        Self::load_pinned_with_operational_limits(root, &policy::OperationalLimits::default())
    }

    /// Only for verified run packages whose output bounds were fixed at admission.
    /// Output-ceiling validation is omitted; all other operational limits apply.
    pub fn load_pinned_with_operational_limits(
        root: impl AsRef<Utf8Path>,
        limits: &policy::OperationalLimits,
    ) -> Result<Self, ContractError> {
        Self::load_checked(root, None, limits, false).map_err(|(error, _)| error)
    }

    fn load_checked(
        root: impl AsRef<Utf8Path>,
        max_bytes: Option<usize>,
        limits: &policy::OperationalLimits,
        enforce_output_ceilings: bool,
    ) -> Result<Self, (ContractError, LoadRule)> {
        let root = root.as_ref().to_path_buf();
        let manifest_path = root.join(crate::MANIFEST_FILE);
        let source = read_manifest_with_limit(&manifest_path, max_bytes).map_err(|e| match e {
            ContractError::Read { .. } => (e, LoadRule::ManifestRead),
            _ => (e, LoadRule::ManifestSize),
        })?;
        let manifest: Manifest = toml::from_str(&source).map_err(|source| {
            (
                ContractError::Parse {
                    path: manifest_path,
                    source: Box::new(source),
                },
                LoadRule::Toml,
            )
        })?;
        let graph = Graph::build_classified(&manifest).map_err(|(error, rule)| {
            (ContractError::Graph(with_line_hint(&source, &error)), rule)
        })?;
        manifest
            .validate_classified(limits, enforce_output_ceilings)
            .map_err(|(error, rule)| (error.with_line_hint(&source), rule))?;
        validate_asset_files(&root, &manifest.assets).map_err(|e| (e, LoadRule::AssetFiles))?;
        validate_resource_files(&root, &manifest.resources, limits)
            .map_err(|e| (e.error, e.rule))?;
        let sha256 = hex::encode(Sha256::digest(source.as_bytes()));
        Ok(Self {
            root,
            manifest,
            graph,
            sha256,
            operational_limits: *limits,
        })
    }

    pub fn line_hint(&self, message: &str) -> String {
        let source = read_manifest_with_limit(&self.root.join(crate::MANIFEST_FILE), None)
            .unwrap_or_default();
        with_line_hint(&source, message)
    }

    /// Resolve an existing path declared by this generator package.
    pub fn resolve_package_path(
        &self,
        relative: &str,
    ) -> Result<Utf8PathBuf, crate::PackagePathError> {
        crate::resolve_package_path(&self.root, relative)
    }
}

pub(crate) fn read_manifest_with_limit(
    path: &Utf8Path,
    max_bytes: Option<usize>,
) -> Result<String, ContractError> {
    let read_error = |source| ContractError::Read {
        path: path.to_path_buf(),
        source,
    };
    let Some(max_bytes) = max_bytes else {
        return std::fs::read_to_string(path).map_err(read_error);
    };
    let file = std::fs::File::open(path).map_err(read_error)?;
    let limit = u64::try_from(max_bytes)
        .expect("manifest byte limit must fit in u64")
        .saturating_add(1);
    let mut bytes = Vec::new();
    file.take(limit)
        .read_to_end(&mut bytes)
        .map_err(read_error)?;
    // The extra byte can be the start of a multibyte character.
    if bytes.len() > max_bytes {
        return Err(ContractError::Invalid(format!(
            "manifest `{path}` exceeds {max_bytes} bytes"
        )));
    }
    String::from_utf8(bytes).map_err(|e| {
        read_error(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            e.utf8_error(),
        ))
    })
}

impl ContractError {
    fn with_line_hint(self, source: &str) -> Self {
        match self {
            ContractError::Invalid(message) => {
                ContractError::Invalid(with_line_hint(source, &message))
            }
            ContractError::Graph(message) => ContractError::Graph(with_line_hint(source, &message)),
            other => other,
        }
    }
}

/// Drop the display prefix so aggregated messages do not repeat it per item.
pub(crate) fn stripped_error_message(error: ContractError) -> String {
    let message = error.to_string();
    message
        .strip_prefix("invalid manifest: ")
        .or_else(|| message.strip_prefix("invalid graph: "))
        .unwrap_or(&message)
        .to_string()
}

fn with_line_hint(source: &str, message: &str) -> String {
    let unknown_field = message
        .split_once("unknown field `")
        .and_then(|(_, rest)| rest.split_once('`'))
        .map(|(field, _)| field);
    let needle = unknown_field.unwrap_or_else(|| {
        message
            .split('`')
            .enumerate()
            .filter(|(index, token)| index % 2 == 1 && !token.is_empty())
            .map(|(_, token)| token)
            .filter(|token| source.contains(token))
            .last()
            .unwrap_or_default()
    });
    if !needle.is_empty()
        && let Some(offset) = source.find(needle)
    {
        let line = source[..offset]
            .bytes()
            .filter(|byte| *byte == b'\n')
            .count()
            + 1;
        return format!("line {line}: {message}");
    }
    format!("line 1: {message}")
}
