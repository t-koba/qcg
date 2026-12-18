use super::*;

/// Computes a deterministic SHA-256 identity for a raw generator directory.
/// Every non-root entry contributes its portable relative path, kind, and
/// permission mode; regular-file bytes are streamed into the hash. Timestamps
/// and filesystem traversal order are excluded. Symlinks, special entries,
/// unsafe paths, concurrent changes, and configured entry/byte limit
/// violations fail closed. On Unix, change time is also checked so a same-size
/// in-place edit that restores its modification time is detected while the
/// tree is being scanned.
pub fn package_identity_sha256(
    root: &Utf8Path,
    limits: &PackageLimits,
) -> Result<String, ServiceError> {
    identity_with_context(root, limits).map_err(ServiceError::from)
}

pub(super) fn open_identity_file(path: &Utf8Path) -> Result<File, IdentityError> {
    files::open_read_nofollow(path).map_err(|e| {
        let message = if std::fs::symlink_metadata(path).is_ok_and(|m| m.file_type().is_symlink()) {
            "package source contains a symbolic link"
        } else {
            "failed to open a package file"
        };
        IdentityError {
            path: path.to_string(),
            operation: "open_file",
            cause: IdentityCause::Io(e, Some(message)),
        }
    })
}

pub(super) fn account_identity_bytes(
    path: &Utf8Path,
    total: &mut u64,
    size: u64,
    limits: &PackageLimits,
    overflow: &'static str,
) -> Result<(), IdentityError> {
    *total = total
        .checked_add(size)
        .ok_or_else(|| IdentityError::invalid(path, "count_bytes", overflow))?;
    ensure_within(limits.max_bytes, *total, "package source")
        .map_err(|e| IdentityError::validation(path, "count_bytes", "byte limit exceeded", e))
}

pub(crate) fn identity_with_context(
    root: &Utf8Path,
    limits: &PackageLimits,
) -> Result<String, IdentityError> {
    let initial = collect_identity_entries(root, limits)?;
    let mut digest = sha2::Sha256::new();
    use sha2::Digest as _;
    digest.update(b"qcg-package-identity-v1\0");
    digest.update((initial.len() as u64).to_le_bytes());

    let mut total_bytes = 0_u64;
    for entry in &initial {
        let path_bytes = entry.relative.as_bytes();
        digest.update((path_bytes.len() as u64).to_le_bytes());
        digest.update(path_bytes);
        digest.update([if entry.is_dir { 1 } else { 0 }]);
        digest.update(explicit_source_mode(&entry.metadata, entry.is_dir).to_le_bytes());
        if entry.is_dir {
            continue;
        }

        digest.update(entry.metadata.len().to_le_bytes());
        let path = &entry.path;
        let mut file = open_identity_file(path)?;
        let opened = file.metadata().map_err(|e| IdentityError {
            path: path.to_string(),
            operation: "opened_file_metadata",
            cause: IdentityCause::Io(e, Some("failed to inspect a package file")),
        })?;
        let changed = || {
            IdentityError::invalid(
                path,
                "compare_file",
                "a package file changed while its identity was computed",
            )
        };
        opened
            .modified()
            .map_err(|e| IdentityError::io(path, "opened_file_mtime", e))?;
        if !identity_metadata_matches(entry, &opened, false) {
            return Err(changed());
        }

        let mut file_bytes = 0_u64;
        let mut buffer = [0_u8; 64 * 1024];
        loop {
            use std::io::Read as _;
            let read_len = file
                .read(&mut buffer)
                .map_err(|e| IdentityError::io(path, "read_file", e))?;
            if read_len == 0 {
                break;
            }
            let read_bytes = read_len as u64;
            file_bytes = file_bytes.checked_add(read_bytes).ok_or_else(|| {
                IdentityError::invalid(path, "count_bytes", "package byte count overflowed")
            })?;
            account_identity_bytes(
                path,
                &mut total_bytes,
                read_bytes,
                limits,
                "package byte count overflowed",
            )?;
            digest.update(&buffer[..read_len]);
        }
        let after = file
            .metadata()
            .map_err(|e| IdentityError::io(path, "read_file_metadata", e))?;
        after
            .modified()
            .map_err(|e| IdentityError::io(path, "read_file_mtime", e))?;
        if file_bytes != entry.metadata.len() || !identity_metadata_matches(entry, &after, false) {
            return Err(changed());
        }
    }

    // Compare sorted inventories so additions and removals name the first changed entry.
    let final_inventory = collect_identity_entries(root, limits)?;
    let matched = initial
        .iter()
        .zip(&final_inventory)
        .take_while(|(a, b)| identity_entries_match(a, b))
        .count();
    if let Some(entry) = initial
        .get(matched)
        .into_iter()
        .chain(final_inventory.get(matched))
        .min_by_key(|e| &e.relative)
    {
        return Err(IdentityError::invalid(
            &entry.path,
            "compare_inventory",
            "package source changed while its identity was computed",
        ));
    }
    Ok(hex::encode(digest.finalize()))
}

pub(super) fn collect_identity_entries(
    root: &Utf8Path,
    limits: &PackageLimits,
) -> Result<Vec<IdentityEntry>, IdentityError> {
    let root_metadata =
        std::fs::symlink_metadata(root).map_err(|e| IdentityError::io(root, "root_metadata", e))?;
    let invalid_root = || {
        IdentityError::invalid(
            root,
            "validate_root",
            "package source is not a plain directory",
        )
    };
    if !root_metadata.is_dir() {
        return Err(invalid_root());
    }
    let mut entries = Vec::new();
    let mut total_bytes = 0;
    let mut walk = files::WalkDir::new(root);
    while let Some(entry) = walk.next_with_context() {
        let entry = entry.map_err(|e| IdentityError {
            path: e.path,
            operation: e.operation,
            cause: IdentityCause::Io(e.error, Some("failed to walk package source")),
        })?;
        let path = entry.path();
        let invalid = |reason| IdentityError::invalid(path, "validate_entry", reason);
        let relative_path = path
            .strip_prefix(root)
            .map_err(|_| invalid("package source yielded an invalid relative path"))?;
        let file_type = entry.file_type();
        if relative_path.as_str().is_empty() {
            if !file_type.is_dir() {
                return Err(invalid_root());
            }
            continue;
        }
        let relative = portable_relative_path(relative_path);
        if file_type.is_symlink() {
            return Err(invalid("package source contains a symbolic link"));
        }
        let is_dir = file_type.is_dir();
        if !is_dir && !file_type.is_file() {
            return Err(invalid("package source contains an unsupported entry"));
        }
        let metadata = std::fs::symlink_metadata(path)
            .map_err(|e| IdentityError::io(path, "entry_metadata", e))?;
        if metadata.is_dir() != is_dir || (!is_dir && !metadata.is_file()) {
            return Err(invalid("package source changed while being inspected"));
        }
        let count = entries
            .len()
            .checked_add(1)
            .ok_or_else(|| invalid("package entry count overflowed"))?;
        if let Some(limit) = limits.max_entries
            && count > limit
        {
            return Err(IdentityError::validation(
                path,
                "count_entries",
                "entry limit exceeded",
                ServiceError::Invalid(format!(
                    "package source contains too many entries: {count} > {limit}"
                )),
            ));
        }
        if !is_dir {
            account_identity_bytes(
                path,
                &mut total_bytes,
                metadata.len(),
                limits,
                "package source size overflowed",
            )?;
        }
        metadata
            .modified()
            .map_err(|e| IdentityError::io(path, "entry_mtime", e))?;
        entries.push(IdentityEntry {
            path: entry.path().to_path_buf(),
            relative,
            is_dir,
            metadata,
        });
    }
    entries.sort_by(|left, right| left.relative.cmp(&right.relative));
    policy::path::check_path_tree(entries.iter().map(|e| (e.relative.as_str(), e.is_dir)))
        .map_err(|(path, reason)| {
            IdentityError::validation(
                &root.join(path),
                "validate_paths",
                reason,
                ServiceError::Io(std::io::Error::other(reason)),
            )
        })?;
    Ok(entries)
}

pub(super) fn metadata_identity_matches(
    is_dir: bool,
    left: &std::fs::Metadata,
    right: &std::fs::Metadata,
) -> bool {
    let differs = left.is_dir() != is_dir
        || right.is_dir() != is_dir
        || (!is_dir && (!left.is_file() || !right.is_file()))
        || explicit_source_mode(left, is_dir) != explicit_source_mode(right, is_dir)
        || (!is_dir && left.len() != right.len())
        || left.modified().ok() != right.modified().ok();
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt as _;
        if left.dev() != right.dev()
            || left.ino() != right.ino()
            || left.ctime() != right.ctime()
            || left.ctime_nsec() != right.ctime_nsec()
        {
            return false;
        }
    }
    !differs
}

pub(super) fn identity_metadata_matches(
    entry: &IdentityEntry,
    metadata: &std::fs::Metadata,
    is_dir: bool,
) -> bool {
    is_dir == entry.is_dir && metadata_identity_matches(is_dir, &entry.metadata, metadata)
}

pub(super) fn identity_entries_match(left: &IdentityEntry, right: &IdentityEntry) -> bool {
    left.relative == right.relative
        && left.is_dir == right.is_dir
        && metadata_identity_matches(left.is_dir, &left.metadata, &right.metadata)
}
