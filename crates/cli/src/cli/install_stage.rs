use anyhow::{Context, Result};

use camino::{Utf8Path, Utf8PathBuf};
use contract::{Contract, Graph};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::OpenOptions;
use std::io::{ErrorKind, Read};
use uuid::Uuid;

use super::install::{path_exists, verify_package_bytes};
use super::install_commit::{CleanupPaths, finish_closure, unique_stage_dir_in};
use super::plan::ensure_safe_install_id;

pub(crate) struct StagedInstall {
    pub(crate) path: Utf8PathBuf,
    // Parsed once at stage time; commit threads it without re-opening (E14-1).
    pub(crate) contract: Contract,
    pub(crate) _cleanup: CleanupPaths,
}

/// Visiting stack keys store (id, version) for diagnostics, but cycle
/// detection compares ids only: install targets are keyed by id alone, so a
/// self-dependency with a different version still collides (E14-3).
pub(crate) type Visiting = BTreeSet<(String, String)>;

fn visiting_contains(visiting: &Visiting, id: &str) -> bool {
    visiting.iter().any(|(member, _)| member == id)
}

// Closure-wide selection keyed by install id, distinct from `Visiting`:
// one staged version per id per plan. A repeated id reuses a matching
// selection and refuses conflicts before commit, so diamonds stage once;
// dependency sets are kept so same-version replacement cannot add unwalked
// edges (E14).
pub(crate) type Selected = BTreeMap<String, SelectedPackage>;

pub(crate) struct SelectedPackage {
    pub(crate) version: semver::Version,
    pub(crate) dependencies: BTreeMap<String, String>,
}

impl SelectedPackage {
    pub(crate) fn from_manifest(manifest: &contract::Manifest) -> Result<Self> {
        Ok(Self {
            version: semver::Version::parse(&manifest.generator.version)?,
            dependencies: manifest.dependencies.clone(),
        })
    }
}

/// Reuse check for one closure dependency: no selection yet means stage
/// normally; a matching selection means skip (already staged); a mismatch
/// is a plan conflict that must refuse pre-commit, even with `--force`.
fn selected_compatible(
    selected: &Selected,
    id: &str,
    requirement: &semver::VersionReq,
) -> Result<Option<semver::Version>> {
    match selected.get(id) {
        None => Ok(None),
        Some(package) if requirement.matches(&package.version) => Ok(Some(package.version.clone())),
        Some(package) => Err(anyhow::anyhow!(
            "dependency `{id}` has conflicting requirements in one closure: `{requirement}` does not match already-selected `{id}@{}`",
            package.version
        )),
    }
}

#[derive(Debug)]
struct CycleError {
    message: String,
}

impl std::fmt::Display for CycleError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}", self.message)
    }
}

impl std::error::Error for CycleError {}

pub(crate) fn is_cycle_error(error: &anyhow::Error) -> bool {
    error.chain().any(|cause| cause.is::<CycleError>())
}

fn cycle_error(message: String) -> anyhow::Error {
    anyhow::Error::new(CycleError { message })
}

/// Opens a file without following a terminal symlink on Unix (O_NOFOLLOW at
/// use time); non-Unix pre-checks for one. Lazy contexts keep exact messages.
fn open_nofollow(
    path: &Utf8Path,
    open_context: impl FnOnce() -> String,
    inspect_context: impl FnOnce() -> String,
) -> Result<std::fs::File> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        let _ = inspect_context;
        std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW)
            .open(path)
            .with_context(open_context)
    }
    #[cfg(not(unix))]
    {
        match std::fs::symlink_metadata(path) {
            Ok(metadata) if metadata.file_type().is_symlink() => {
                anyhow::bail!("refusing to open symbolic link `{path}`")
            }
            Ok(_) => std::fs::File::open(path).with_context(open_context),
            Err(error) => Err(error).with_context(inspect_context),
        }
    }
}

fn open_manifest_nofollow(path: &Utf8Path) -> Result<std::fs::File> {
    open_nofollow(
        path,
        || format!("failed to open manifest `{path}`"),
        || format!("failed to inspect manifest `{path}`"),
    )
}

/// Reads an opened handle to the end, taking at most one byte past `limit`
/// so a caller can detect overflow without reading the whole input.
fn read_capped(reader: &mut impl Read, limit: Option<usize>) -> std::io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    match limit {
        Some(limit) => {
            reader
                .take(limit.saturating_add(1) as u64)
                .read_to_end(&mut bytes)?;
        }
        None => {
            reader.read_to_end(&mut bytes)?;
        }
    }
    Ok(bytes)
}

/// Reads the manifest bytes ONCE from the opened handle and parses those
/// exact bytes: no second open between verification and use (E14-1).
fn read_manifest_bytes_pinned(
    manifest_path: &Utf8Path,
    limits: &service::PackageLimits,
) -> Result<String> {
    let mut file = open_manifest_nofollow(manifest_path)?;
    let bytes = read_capped(&mut file, limits.max_metadata_bytes)
        .with_context(|| format!("failed to read manifest `{manifest_path}`"))?;
    if let Some(limit) = limits.max_metadata_bytes
        && bytes.len() > limit
    {
        anyhow::bail!("manifest `{manifest_path}` exceeds {limit} bytes");
    }
    String::from_utf8(bytes)
        .with_context(|| format!("manifest `{manifest_path}` is not valid UTF-8"))
}

/// Builds a `Contract` from pinned manifest bytes without re-opening,
/// validating under the caller-resolved operational limits (like
/// `Contract::load`).
fn contract_from_pinned_bytes(
    root: &Utf8Path,
    source: &str,
    operational_limits: &policy::OperationalLimits,
) -> Result<Contract> {
    let manifest: contract::Manifest =
        toml::from_str(source).with_context(|| format!("failed to parse manifest in `{root}`"))?;
    manifest
        .validate_with_operational_limits(operational_limits)
        .map_err(|error| anyhow::anyhow!("invalid manifest in `{root}`: {error}"))?;
    let graph = Graph::build(&manifest)
        .map_err(|error| anyhow::anyhow!("invalid graph in `{root}`: {error}"))?;
    let sha256 = hex::encode(Sha256::digest(source.as_bytes()));
    Ok(Contract {
        root: root.to_path_buf(),
        manifest,
        graph,
        sha256,
        operational_limits: *operational_limits,
    })
}

/// Verified contract load for installed or staged packages: verifies the
/// SBOM inventory, loads pinned bytes, then cross-checks their hash against
/// the SBOM so a swap between verify and use fails closed (E14-1).
pub(crate) fn load_verified_contract(
    root: &Utf8Path,
    limits: &service::PackageLimits,
    operational_limits: &policy::OperationalLimits,
) -> Result<Contract> {
    service::package::verify_installed_package(root, limits).map_err(|error| {
        anyhow::anyhow!("installed generator failed inventory verification: {error}")
    })?;
    let manifest_path = root.join(contract::MANIFEST_FILE);
    let source = read_manifest_bytes_pinned(&manifest_path, limits)?;
    let contract = contract_from_pinned_bytes(root, &source, operational_limits)?;
    // The pinned bytes must hash to the SBOM-listed qcg.toml digest.
    let sbom_path = root.join("SBOM.spdx.json");
    let sbom_bytes =
        files::read_bounded(&sbom_path, limits.max_metadata_bytes).map_err(|error| {
            let message = if error.kind() == std::io::ErrorKind::NotFound {
                format!("package is missing SBOM.spdx.json in `{root}`: {error}")
            } else {
                format!("failed to read package SBOM.spdx.json in `{root}`: {error}")
            };
            anyhow::Error::msg(message)
        })?;
    let sbom: serde_json::Value = serde_json::from_slice(&sbom_bytes)
        .with_context(|| format!("package SBOM in `{root}` is not valid JSON"))?;
    let expected = sbom
        .pointer("/files")
        .and_then(|files| files.as_array())
        .and_then(|files| {
            files.iter().find_map(|file| {
                (file.get("fileName")?.as_str()? == contract::MANIFEST_FILE)
                    .then(|| file.pointer("/checksums/0/checksumValue")?.as_str())
                    .flatten()
            })
        })
        .with_context(|| format!("package SBOM in `{root}` lists no qcg.toml digest"))?;
    let actual = hex::encode(Sha256::digest(source.as_bytes()));
    if actual != expected {
        anyhow::bail!(
            "manifest in `{root}` changed between verification and use (expected {expected}, got {actual})"
        );
    }
    Ok(contract)
}

/// Loads the staged manifest; the SBOM is REQUIRED (fail-closed, E14), so a
/// package without supply-chain metadata cannot downgrade to hash-only
/// verification. Direct directory sources must carry one too (`package
/// package` emits it).
fn load_staged_manifest(
    staged: &Utf8Path,
    limits: &service::PackageLimits,
    operational_limits: &policy::OperationalLimits,
) -> Result<Contract> {
    if !path_exists(&staged.join("SBOM.spdx.json"))? {
        anyhow::bail!(
            "package in `{staged}` is missing SBOM.spdx.json; refusing to install without supply-chain metadata"
        );
    }
    load_verified_contract(staged, limits, operational_limits)
}

/// Loads the installed manifest; the SBOM is REQUIRED (fail-closed, E14)
/// instead of falling back to pinned-only loads.
fn load_installed_manifest(
    root: &Utf8Path,
    limits: &service::PackageLimits,
    operational_limits: &policy::OperationalLimits,
) -> Result<contract::Manifest> {
    if !path_exists(&root.join("SBOM.spdx.json"))? {
        anyhow::bail!(
            "installed generator in `{root}` is missing SBOM.spdx.json; refusing to trust it without supply-chain metadata"
        );
    }
    Ok(load_verified_contract(root, limits, operational_limits)?.manifest)
}

/// Shared install options for the recursive install chain.
#[derive(Clone, Copy)]
pub(crate) struct InstallConfig<'a> {
    pub(crate) runtime: &'a std::sync::Arc<service::LlmRuntime>,
    pub(crate) generators_dir: &'a Utf8Path,
    pub(crate) yes: bool,
    pub(crate) force: bool,
    pub(crate) limits: &'a service::PackageLimits,
}

/// Install a registry-resolved package plus its dependencies.
pub(crate) fn install_registry_package<'a>(
    config: InstallConfig<'a>,
    id: &'a str,
    requirement: &'a semver::VersionReq,
    visiting: &'a mut Visiting,
    selected: &'a mut Selected,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<String>> + Send + 'a>> {
    Box::pin(async move {
        ensure_safe_install_id(id)?;
        if visiting_contains(visiting, id) {
            return Err(cycle_error(format!(
                "dependency cycle detected at generator `{id}`"
            )));
        }
        // Direct self-dependency fires here too: the parent id is already
        // on the stack. Version and manifest come from the SAME pinned
        // bytes, never two opens (E14-1).
        if let Some((installed, manifest)) = load_installed_version_and_manifest(
            config.generators_dir,
            id,
            config.limits,
            &config.runtime.operational_limits,
        )? && installed_matches_or_forced(id, &installed, requirement, config.force)?
        {
            println!("generator `{id}@{installed}` already satisfies `{requirement}`");
            // The verified load above proved inventory and produced
            // this manifest from the same bytes (E14-1). Stage the FULL
            // closure before ANY commit, as the fresh path does; a
            // failed dependency refuses pre-commit. A satisfied parent
            // is never removed here, even on cycle errors, since it
            // pre-existed this run (user data).
            let staged_closure =
                stage_reused_closure(config, id, &installed, &manifest, visiting, selected).await?;
            finish_closure(config, staged_closure, selected)
                    .with_context(|| format!("dependency closure cannot be satisfied for generator `{id}`; refusing to commit parent"))?;
            return Ok(id.to_string());
        }
        // Fresh installs resolve first; the version-qualified key is pushed
        // by the inner step once the exact version is known.
        install_registry_package_inner(config, id, requirement, visiting, selected).await
    })
}

/// Resolves `id` against the configured registries and loads the trusted
/// keys used to verify it.
async fn resolve_registry_package(
    id: &str,
    requirement: &semver::VersionReq,
) -> Result<(
    crate::registry::ResolvedPackage,
    Vec<crate::registry::TrustedKey>,
)> {
    let home = crate::registry::home_dir()?;
    let registries = crate::registry::load_registries(&home)?;
    let keys = crate::registry::load_trusted_keys(&home)?;
    let resolved = crate::registry::resolve(&registries, id, requirement).await?;
    Ok((resolved, keys))
}

/// Verifies, stages and identity-checks one resolved registry package.
async fn stage_resolved_package(
    config: InstallConfig<'_>,
    id: &str,
    resolved: &crate::registry::ResolvedPackage,
    keys: &[crate::registry::TrustedKey],
) -> Result<StagedInstall> {
    crate::registry::verify_package(&resolved.entry, keys)?;
    // The row signature authenticates registry metadata, not archive bytes.
    // The authenticated SHA-256 binds those bytes; the manifest identity is
    // checked below after staging.
    let staged = stage_install_source(
        &resolved.entry.url,
        Some(&resolved.entry.sha256),
        None,
        config.limits,
        &config.runtime.operational_limits,
    )
    .await?;
    // The staged contract was parsed once at stage time; verify it claims
    // the resolved registry identity before staging the closure. Hash and
    // signature alone prove byte integrity, not id and version.
    if staged.contract.manifest.generator.id != id {
        anyhow::bail!(
            "registry package id mismatch: requested `{id}` but archive contains `{}`",
            staged.contract.manifest.generator.id
        );
    }
    if staged.contract.manifest.generator.version != resolved.entry.version {
        anyhow::bail!(
            "registry package version mismatch for `{id}`: resolved `{}` but archive contains `{}`",
            resolved.entry.version,
            staged.contract.manifest.generator.version
        );
    }
    Ok(staged)
}

async fn install_registry_package_inner<'a>(
    config: InstallConfig<'a>,
    id: &'a str,
    requirement: &'a semver::VersionReq,
    visiting: &'a mut Visiting,
    selected: &'a mut Selected,
) -> Result<String> {
    let (resolved, keys) = resolve_registry_package(id, requirement).await?;
    println!(
        "resolved `{}` to version {} from registry `{}`",
        id, resolved.entry.version, resolved.registry
    );
    let staged = stage_resolved_package(config, id, &resolved, &keys).await?;
    let resolved_version = resolved.entry.version.clone();
    if visiting_contains(visiting, id) {
        return Err(cycle_error(format!(
            "dependency cycle detected at generator `{id}`"
        )));
    }
    let key = (id.to_string(), resolved_version);
    visiting.insert(key.clone());
    // Stage the FULL closure before any commit: a failed dependency refuses
    // the parent pre-commit instead of leaving it behind with a rerun demand.
    let staged_closure = match stage_closure_for_manifest(
        config,
        &staged.contract.manifest,
        visiting,
        selected,
    )
    .await
    {
        Ok(staged) => staged,
        Err(error) => {
            visiting.remove(&key);
            if is_cycle_error(&error) {
                return Err(anyhow::anyhow!(
                    "generator `{id}` dependency cycle: {error}; refusing to commit parent, fix the cycle and retry"
                ));
            }
            return Err(anyhow::anyhow!(
                "dependency closure cannot be satisfied for generator `{id}`: {error}; refusing to commit parent"
            ));
        }
    };
    let mut stages = staged_closure;
    stages.push(staged);
    let result = finish_closure(config, stages, selected);
    visiting.remove(&key);
    result.with_context(|| {
        format!(
            "dependency closure cannot be satisfied for generator `{id}`; refusing to commit parent"
        )
    })?;
    Ok(id.to_string())
}

/// Validates every dependency of `manifest` before any staging: safe id,
/// parseable requirement, and no id already on the visiting stack. Parsed
/// requirements are returned so staging never parses twice.
fn validated_dependencies<'a>(
    manifest: &'a contract::Manifest,
    visiting: &Visiting,
) -> Result<Vec<(&'a String, semver::VersionReq)>> {
    let mut validated = Vec::with_capacity(manifest.dependencies.len());
    for (dependency, requirement) in &manifest.dependencies {
        ensure_safe_install_id(dependency)?;
        let parsed = semver::VersionReq::parse(requirement)
            .with_context(|| format!("dependency `{dependency}` version requirement is invalid"))?;
        if visiting_contains(visiting, dependency) {
            return Err(cycle_error(format!(
                "dependency cycle detected at generator `{dependency}`"
            )));
        }
        validated.push((dependency, parsed));
    }
    Ok(validated)
}

/// Returns whether `installed` satisfies `requirement`; otherwise errors
/// unless `force` allows replacing it.
fn installed_matches_or_forced(
    id: &str,
    installed: &semver::Version,
    requirement: &semver::VersionReq,
    force: bool,
) -> Result<bool> {
    if requirement.matches(installed) {
        return Ok(true);
    }
    if !force {
        anyhow::bail!(
            "generator `{id}@{installed}` is installed but does not satisfy `{requirement}`; pass --force to replace it"
        );
    }
    Ok(false)
}

/// Walks the closure of an already-installed satisfying package without
/// staging the node itself, recording its selection and keeping cycle
/// detection active with a version-qualified key (E14-3).
async fn stage_reused_closure(
    config: InstallConfig<'_>,
    id: &str,
    installed: &semver::Version,
    manifest: &contract::Manifest,
    visiting: &mut Visiting,
    selected: &mut Selected,
) -> Result<Vec<StagedInstall>> {
    selected.insert(id.to_string(), SelectedPackage::from_manifest(manifest)?);
    let key = (id.to_string(), installed.to_string());
    visiting.insert(key.clone());
    let transitive = stage_closure_for_manifest(config, manifest, visiting, selected).await;
    visiting.remove(&key);
    transitive
}

/// Stages the full dependency closure of `manifest` without committing:
/// missing transitive dependencies are resolved and staged privately, and
/// already-installed satisfying packages are verified and their closures
/// walked. Stages come back in commit order (leaf dependencies first).
/// Every dependency is validated (safe id, requirement, cycle) before any
/// staging, so validation failure leaves no partial residue (E14).
pub(crate) fn stage_closure_for_manifest<'a>(
    config: InstallConfig<'a>,
    manifest: &'a contract::Manifest,
    visiting: &'a mut Visiting,
    selected: &'a mut Selected,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<StagedInstall>>> + Send + 'a>> {
    Box::pin(async move {
        // ALL deps validate before ANY staging begins (no partial residue
        // on validation failure); parsed requirements are reused below.
        let validated = validated_dependencies(manifest, visiting)?;
        let mut staged = Vec::new();
        for (dependency, requirement) in validated {
            // Closure-wide selection: reuse an already-selected id when it
            // satisfies the requirement; conflicts refuse even with --force.
            if selected_compatible(selected, dependency, &requirement)?.is_some() {
                continue;
            }
            // Single verified load: version + manifest from the SAME bytes.
            if let Some((installed, installed_manifest)) = load_installed_version_and_manifest(
                config.generators_dir,
                dependency,
                config.limits,
                &config.runtime.operational_limits,
            )? && installed_matches_or_forced(
                dependency,
                &installed,
                &requirement,
                config.force,
            )? {
                // Verified reuse: walk its own closure without staging the
                // installed node, recording the selection for later conflicts.
                staged.extend(
                    stage_reused_closure(
                        config,
                        dependency,
                        &installed,
                        &installed_manifest,
                        visiting,
                        selected,
                    )
                    .await?,
                );
                continue;
            }
            let dep_staged =
                stage_single_with_closure(config, dependency, &requirement, visiting, selected)
                    .await?;
            staged.extend(dep_staged);
        }
        Ok(staged)
    })
}

/// Resolves, verifies, and stages a single missing registry package plus
/// its own transitive closure, returning stages in commit order (deps
/// first, the package itself last). No commit happens here.
fn stage_single_with_closure<'a>(
    config: InstallConfig<'a>,
    id: &'a str,
    requirement: &'a semver::VersionReq,
    visiting: &'a mut Visiting,
    selected: &'a mut Selected,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<StagedInstall>>> + Send + 'a>> {
    Box::pin(async move {
        ensure_safe_install_id(id)?;
        let (resolved, keys) = resolve_registry_package(id, requirement).await?;
        let staged = stage_resolved_package(config, id, &resolved, &keys).await?;
        if visiting_contains(visiting, id) {
            return Err(cycle_error(format!(
                "dependency cycle detected at generator `{id}`"
            )));
        }
        let key = (id.to_string(), resolved.entry.version.clone());
        visiting.insert(key.clone());
        let staged_manifest = staged.contract.manifest.clone();
        let staged_closure =
            stage_closure_for_manifest(config, &staged_manifest, visiting, selected).await;
        visiting.remove(&key);
        let mut transitive = staged_closure?;
        // Record the resolved version so sibling branches reuse it (when
        // compatible) or refuse on conflict instead of staging twice.
        selected.insert(
            id.to_string(),
            SelectedPackage::from_manifest(&staged.contract.manifest)?,
        );
        // Deps first, self last: committing in order never leaves a parent
        // without its dependencies staged.
        transitive.push(staged);
        Ok(transitive)
    })
}

/// Single verified load returning the installed version and manifest from
/// the SAME pinned bytes (E14-1), or `None` when no manifest exists.
fn load_installed_version_and_manifest(
    generators_dir: &Utf8Path,
    id: &str,
    limits: &service::PackageLimits,
    operational_limits: &policy::OperationalLimits,
) -> Result<Option<(semver::Version, contract::Manifest)>> {
    let package_dir = generators_dir.join(id);
    if !path_exists(&package_dir.join(contract::MANIFEST_FILE))? {
        return Ok(None);
    }
    // The version gate must not trust unverified bytes (E14).
    let manifest = load_installed_manifest(&package_dir, limits, operational_limits)?;
    let version = semver::Version::parse(&manifest.generator.version)
        .with_context(|| format!("installed generator `{id}` has an invalid version"))?;
    Ok(Some((version, manifest)))
}

fn is_remote_source(source: &str) -> bool {
    source.starts_with("http://") || source.starts_with("https://")
}

/// Reads and verifies a local archive with a single pinned handle, then
/// stages the verified bytes privately and returns their path.
fn stage_local_archive(
    source: &Utf8Path,
    private_dir: &Utf8Path,
    expected_sha256: Option<&str>,
    signature: Option<(&str, &str)>,
    limits: &service::PackageLimits,
) -> Result<Utf8PathBuf> {
    let archive_limit = limits
        .max_archive_bytes
        .map(|limit| {
            usize::try_from(limit)
                .map_err(|_| std::io::Error::other("package archive limit is not representable"))
        })
        .transpose()?;
    // Pin with one handle: open O_NOFOLLOW, read, verify and stage these
    // bytes (E14-1).
    let mut handle = open_archive_nofollow(source)?;
    let bytes = read_capped(&mut handle, archive_limit)?;
    if let Some(limit) = archive_limit
        && bytes.len() > limit
    {
        anyhow::bail!("package archive exceeds {limit} bytes");
    }
    verify_package_bytes(&bytes, expected_sha256, signature)?;
    // Unpack from a private copy of the verified bytes, never by
    // re-opening the source path (E14).
    write_archive_bytes_private(private_dir, &bytes)
}

pub(crate) async fn stage_install_source(
    source: &str,
    expected_sha256: Option<&str>,
    signature: Option<(&str, &str)>,
    limits: &service::PackageLimits,
    operational_limits: &policy::OperationalLimits,
) -> Result<StagedInstall> {
    let mut cleanup = CleanupPaths::default();
    // Stage inside a private per-process subdir (0700), not the shared tmp.
    let private_dir = private_stage_dir()?;
    cleanup.push(private_dir.clone());
    let mut source_path = if let Some(path) = source.strip_prefix("file://") {
        let path = Utf8PathBuf::from(path);
        if !path_exists(&path)? {
            anyhow::bail!("package file `{path}` was not found");
        }
        path
    } else if is_remote_source(source) {
        let bytes = crate::http::get(source, limits.max_archive_bytes).await?;
        verify_package_bytes(&bytes, expected_sha256, signature)?;
        // One create_new open holds the verified bytes (E14-6).
        write_archive_bytes_private(&private_dir, &bytes)?
    } else {
        Utf8PathBuf::from(source)
    };
    let is_directory = path_exists(&source_path)?
        && std::fs::symlink_metadata(&source_path)?
            .file_type()
            .is_dir();
    if is_directory {
        if expected_sha256.is_some() || signature.is_some() {
            anyhow::bail!("checksum and signature verification require a package archive");
        }
        // Validate names/contents before staging (E14-7): the manifest id
        // and every dependency name must be safe install ids, and the tree
        // must contain no symlinks or unsafe paths.
        validate_direct_source_dir(&source_path, limits, operational_limits)?;
    } else if !is_remote_source(source) {
        // file:// or plain path to an archive file.
        source_path = stage_local_archive(
            &source_path,
            &private_dir,
            expected_sha256,
            signature,
            limits,
        )?;
    }
    let stage = unique_stage_dir_in(&private_dir)?;
    cleanup.push(stage.clone());
    if is_directory {
        // Never return the live directory: copy the verified tree into
        // private staging so later mutation cannot redirect the install (E14).
        service::package::copy_dir_all(&source_path, &stage, limits)
            .map_err(|error| anyhow::anyhow!(error.to_string()))?;
    } else {
        service::package::unpack_package(&source_path, &stage, limits)
            .map_err(|error| anyhow::anyhow!(error.to_string()))?;
    }
    // Parse once here; commit threads the contract without re-opening.
    let contract = load_staged_manifest(&stage, limits, operational_limits)?;
    Ok(StagedInstall {
        path: stage,
        contract,
        _cleanup: cleanup,
    })
}

/// Validates a direct directory source before staging (E14-7): SBOM
/// required, safe manifest/dependency ids, no symlinks or unsafe paths.
fn validate_direct_source_dir(
    source: &Utf8Path,
    limits: &service::PackageLimits,
    operational_limits: &policy::OperationalLimits,
) -> Result<()> {
    // A directory source without an SBOM fails closed here (E14).
    let contract = load_verified_contract(source, limits, operational_limits).map_err(|error| {
        anyhow::anyhow!(
            "direct directory source in `{source}` failed supply-chain verification: {error}"
        )
    })?;
    ensure_safe_install_id(&contract.manifest.generator.id)?;
    for dependency in contract.manifest.dependencies.keys() {
        ensure_safe_install_id(dependency)?;
    }
    // Reject symlinks and unsafe paths up front, mirroring copy_dir_all.
    for entry in files::WalkDir::new(source) {
        let entry = entry.with_context(|| format!("failed to walk package source `{source}`"))?;
        if entry.file_type().is_symlink() {
            anyhow::bail!("package source contains a symbolic link: {}", entry.path());
        }
        let rel = entry
            .path()
            .strip_prefix(source)
            .map_err(|error| anyhow::anyhow!(error.to_string()))?;
        if rel.as_str().is_empty() {
            continue;
        }
        if !policy::is_safe_relative_path(&policy::portable_relative_path(rel)) {
            anyhow::bail!("package source contains an unsafe path `{rel}`");
        }
    }
    Ok(())
}

/// Opens an archive file O_NOFOLLOW at use time.
fn open_archive_nofollow(path: &Utf8Path) -> Result<std::fs::File> {
    open_nofollow(
        path,
        || format!("failed to open package archive `{path}`"),
        || format!("failed to inspect `{path}`"),
    )
}

/// Creates a private per-process staging subdir (0700) under the OS temp
/// dir so a world-writable parent never hosts archives or stages (E14-6).
fn private_stage_dir() -> Result<Utf8PathBuf> {
    let parent = Utf8PathBuf::from_path_buf(std::env::temp_dir()).map_err(|path| {
        anyhow::anyhow!(
            "temporary directory path is not valid UTF-8: {}",
            path.display()
        )
    })?;
    let pid = std::process::id();
    loop {
        let path = parent.join(format!(".install-private-{pid}-{}", Uuid::now_v7()));
        match create_private_dir(&path) {
            Ok(()) => return Ok(path),
            Err(error) if error.kind() == ErrorKind::AlreadyExists => continue,
            Err(error) => {
                return Err(error)
                    .with_context(|| format!("failed to create private staging `{path}`"));
            }
        }
    }
}

fn create_private_dir(path: &Utf8Path) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt as _;
        std::fs::DirBuilder::new().mode(0o700).create(path)
    }
    #[cfg(not(unix))]
    {
        // No owner-only directory mode exists here; uniqueness plus the
        // shared-temp warning in the module docs is the boundary (E14).
        std::fs::create_dir(path)
    }
}

/// Writes verified archive bytes with a single create_new open (E14-6);
/// Unix sets mode `0600` atomically at creation.
fn write_archive_bytes_private(dir: &Utf8Path, bytes: &[u8]) -> Result<Utf8PathBuf> {
    let pid = std::process::id();
    for _ in 0..100 {
        let path = dir.join(format!(".install-archive-{pid}-{}.pkg", Uuid::now_v7()));
        match create_private_archive(&path) {
            Ok(mut file) => {
                use std::io::Write as _;
                file.write_all(bytes)
                    .with_context(|| format!("failed to stage archive `{path}`"))?;
                file.sync_all()
                    .with_context(|| format!("failed to sync archive `{path}`"))?;
                drop(file);
                // Mode is set at creation on Unix; non-Unix has none.
                return Ok(path);
            }
            Err(error) if error.kind() == ErrorKind::AlreadyExists => continue,
            Err(error) => {
                return Err(error)
                    .with_context(|| format!("failed to create archive staging in `{dir}`"));
            }
        }
    }
    Err(anyhow::anyhow!("failed to stage archive bytes in `{dir}`"))
}

fn create_private_archive(path: &Utf8Path) -> std::io::Result<std::fs::File> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(path)
    }
    #[cfg(not(unix))]
    {
        OpenOptions::new().write(true).create_new(true).open(path)
    }
}
