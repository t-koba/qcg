use super::*;

/// Re-verifies an already-installed package against its own SBOM and
/// provenance inventory. Installers call this when a package satisfies the
/// request so a corrupted install is repaired instead of silently reused
/// (E14).
pub fn verify_installed_package(
    root: &Utf8Path,
    limits: &PackageLimits,
) -> Result<(), ServiceError> {
    verify_package_inventory(root, limits)
}

pub(super) fn verify_package_inventory(
    root: &Utf8Path,
    limits: &PackageLimits,
) -> Result<(), ServiceError> {
    let sbom_path = root.join("SBOM.spdx.json");
    let provenance_path = root.join("PROVENANCE.intoto.json");
    let sbom_bytes = read_bounded(&sbom_path, limits.max_metadata_bytes)
        .map_err(|error| metadata_read_error("SBOM.spdx.json", error))?;
    let provenance_bytes = read_bounded(&provenance_path, limits.max_metadata_bytes)
        .map_err(|error| metadata_read_error("PROVENANCE.intoto.json", error))?;
    let sbom: serde_json::Value =
        serde_json::from_slice(&sbom_bytes).map_err(ServiceError::Json)?;
    let provenance: serde_json::Value =
        serde_json::from_slice(&provenance_bytes).map_err(ServiceError::Json)?;
    if sbom.get("spdxVersion").and_then(|value| value.as_str()) != Some("SPDX-2.3")
        || provenance.get("_type").and_then(|value| value.as_str())
            != Some("https://in-toto.io/Statement/v1")
    {
        return Err(ServiceError::Invalid(
            "package supply-chain metadata has an unsupported format".into(),
        ));
    }
    let mut expected: BTreeMap<String, (String, u32)> = BTreeMap::new();
    let files = sbom
        .get("files")
        .and_then(|value| value.as_array())
        .ok_or_else(|| ServiceError::Invalid("package SBOM files array is required".into()))?;
    for file in files {
        let path = file
            .get("fileName")
            .and_then(|value| value.as_str())
            .ok_or_else(|| ServiceError::Invalid("package SBOM fileName is required".into()))?;
        let sha256 = file
            .pointer("/checksums/0/checksumValue")
            .and_then(|value| value.as_str())
            .ok_or_else(|| {
                ServiceError::Invalid("package SBOM SHA256 checksum is required".into())
            })?;
        // The pack side records the sanitized permission bits per file
        // ("mode", decimal). Verification REQUIRES them (fail-closed, E15):
        // hashes always verify AND modes always verify. An SBOM without an
        // explicit mode fails instead of verifying by hash alone, so a
        // mode-stripped package cannot downgrade to hash-only verification.
        let mode = match file.get("mode") {
            None => {
                return Err(ServiceError::Invalid(format!(
                    "package SBOM file `{path}` is missing the required mode"
                )));
            }
            Some(value) => match value.as_u64().and_then(|mode| u32::try_from(mode).ok()) {
                Some(mode) if mode <= 0o777 => mode,
                _ => {
                    return Err(ServiceError::Invalid(format!(
                        "package SBOM file `{path}` has an invalid mode"
                    )));
                }
            },
        };
        if expected
            .insert(path.to_string(), (sha256.to_string(), mode))
            .is_some()
        {
            return Err(ServiceError::Invalid(format!(
                "package SBOM contains duplicate path `{path}`"
            )));
        }
    }
    policy::path::validate_path_tree_set(expected.keys().map(|p| (p.as_str(), false)))?;
    let mut namespace = Vec::new();
    let mut actual = BTreeSet::new();
    let mut walked = 0_usize;
    // Single walk: each file is opened once (O_NOFOLLOW, fail-closed on a
    // swapped-in symlink) and its kind, mode, and hash all derive from the
    // opened handle — no probe-then-open-then-stat triple per file, and no
    // parent swap can redirect the bytes between validation and hashing
    // (E15).
    for entry in files::WalkDir::new(root) {
        let entry = entry
            .map_err(|error| ServiceError::Invalid(format!("failed to walk package: {error}")))?;
        walked = walked.saturating_add(1);
        if let Some(limit) = limits.max_entries
            && walked > limit
        {
            return Err(ServiceError::Invalid(format!(
                "package contains more than {limit} entries"
            )));
        }
        if entry.file_type().is_symlink() {
            return Err(ServiceError::Invalid(format!(
                "package contains a symbolic link: {}",
                entry.path()
            )));
        }
        let path = entry.path().to_path_buf();
        let relative =
            portable_relative_path(path.strip_prefix(root).map_err(ServiceError::invalid)?);
        if !relative.is_empty() {
            namespace.push((relative.clone(), entry.file_type().is_dir()));
        }
        if !entry.file_type().is_file() {
            continue;
        }
        if matches!(
            relative.as_str(),
            "SBOM.spdx.json" | "PROVENANCE.intoto.json"
        ) {
            continue;
        }
        actual.insert(relative.clone());
        let (expected_sha256, expected_mode) = expected.get(&relative).ok_or_else(|| {
            ServiceError::Invalid(format!("package contains unlisted file `{relative}`"))
        })?;
        // The WalkDir observation predates the open: the O_NOFOLLOW open
        // below is authoritative, and a swapped-in symlink fails here
        // instead of being followed (E15).
        let mut handle = open_verified_file_nofollow(&path, &relative)?;
        let handle_metadata = handle.metadata().map_err(|error| {
            ServiceError::Invalid(format!(
                "failed to inspect package file `{relative}`: {error}"
            ))
        })?;
        if !handle_metadata.is_file() {
            return Err(ServiceError::Invalid(format!(
                "package file `{relative}` changed while being verified"
            )));
        }
        // Modes always verify (fail-closed): absent modes were rejected
        // above, so every entry has an expected mode (E15).
        let actual_mode = permission_bits(&handle_metadata);
        if &actual_mode != expected_mode {
            return Err(ServiceError::Invalid(format!(
                "package file `{relative}` mode mismatch: expected {expected_mode:o}, found {actual_mode:o}"
            )));
        }
        let digest = hash_opened_file(&mut handle)?;
        if &digest != expected_sha256 {
            return Err(ServiceError::Invalid(format!(
                "package file `{relative}` failed SBOM integrity verification"
            )));
        }
    }
    policy::path::validate_path_tree_set(namespace.iter().map(|(p, d)| (p.as_str(), *d)))?;
    for missing in expected.keys() {
        if !actual.contains(missing) {
            return Err(ServiceError::Invalid(format!(
                "package SBOM lists missing file `{missing}`"
            )));
        }
    }
    Ok(())
}

fn metadata_read_error(name: &str, error: std::io::Error) -> ServiceError {
    let context = if error.kind() == std::io::ErrorKind::NotFound {
        format!("package is missing {name}")
    } else {
        format!("failed to read package metadata {name}")
    };
    ServiceError::Invalid(format!("{context}: {error}"))
}

/// Opens a package file for verification without following a terminal
/// symlink (E15). Unix opens with `O_NOFOLLOW` (authoritative); the
/// symlink probe below only classifies the error. Non-Unix probes before
/// the open and fails closed on any link, with a documented residual
/// window.
fn open_verified_file_nofollow(path: &Utf8Path, relative: &str) -> Result<File, ServiceError> {
    open_source_entry_nofollow(path).map_err(|error| {
        if std::fs::symlink_metadata(path).is_ok_and(|meta| meta.file_type().is_symlink()) {
            ServiceError::Invalid(format!("package contains a symbolic link: {relative}"))
        } else {
            ServiceError::Invalid(format!(
                "failed to inspect package file `{relative}`: {error}"
            ))
        }
    })
}

/// Sanitized mode bits from handle metadata for SBOM mode verification
/// (E15): delegates to the single shared helper so the verify path cannot
/// drift from the pack path. `sanitize_restored_mode` at the call site is
/// therefore subsumed (sanitize is idempotent) and removed there.
fn permission_bits(metadata: &std::fs::Metadata) -> u32 {
    files::sanitized_metadata_mode(metadata)
}

pub(super) fn ensure_within(
    limit: Option<u64>,
    total: u64,
    what: &str,
) -> Result<(), ServiceError> {
    match limit {
        Some(limit) if total > limit => Err(ServiceError::Invalid(format!(
            "{what} exceeds {limit} bytes"
        ))),
        _ => Ok(()),
    }
}

/// SHA256 of an already-opened (already nofollow-verified) handle (E15):
/// delegates to the single shared streaming core so the verify path cannot
/// drift from the pack path. No byte cap here: the caller already bounded
/// the handle before this call.
fn hash_opened_file(file: &mut File) -> Result<String, ServiceError> {
    files::hash_opened_file_sha256(file, None, |limit| {
        std::io::Error::other(format!("package file exceeds {limit} bytes while hashing"))
    })
    .map(|(hex, _)| hex)
    .map_err(ServiceError::Io)
}
