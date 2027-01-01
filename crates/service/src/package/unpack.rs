use super::*;

/// Validate raw records, their namespace, and payload ranges before extraction mutates the target.
/// The EOCD/ZIP64 hint is a gate, not a trusted iterator length; duplicates count separately.
/// Extraction makes a second streaming pass with the same parser and handle.
fn validate_archive_entries<R: rawzip::ReaderAt>(
    archive: &rawzip::ZipArchive<R>,
    buffer: &mut [u8],
    limit: Option<usize>,
) -> Result<(), ServiceError> {
    let check = |count: u64| {
        if let Some(limit) = limit
            && count > limit as u64
        {
            return Err(ServiceError::Invalid(format!(
                "archive contains too many entries: {count} > {limit}"
            )));
        }
        Ok(())
    };
    check(archive.entries_hint())?;
    let mut count = 0_u64;
    let mut paths = Vec::new();
    let mut compressed_ranges = Vec::new();
    let mut entries = archive.entries(buffer);
    while let Some(header) = entries.next_entry().map_err(invalid_zip)? {
        count = count
            .checked_add(1)
            .ok_or_else(|| ServiceError::Invalid("archive entry count overflowed".into()))?;
        check(count)?;
        let rel = package_entry_path(header.file_path().as_bytes())?;
        if !rel.as_str().is_empty() {
            paths.push((rel, header.is_dir()));
        }
        let entry = archive.get_entry(header.wayfinder()).map_err(invalid_zip)?;
        compressed_ranges.push(entry.compressed_data_range());
    }
    compressed_ranges.sort_unstable();
    let mut furthest_end = 0;
    let mut has_data = false;
    for (start, end) in compressed_ranges {
        // Empty entries have no payload and therefore cannot overlap data.
        if start == end {
            continue;
        }
        if has_data && start < furthest_end {
            return Err(ServiceError::Invalid(
                "archive contains overlapping compressed data ranges".into(),
            ));
        }
        furthest_end = furthest_end.max(end);
        has_data = true;
    }
    policy::path::validate_path_tree_set(paths.iter().map(|(p, d)| (p.as_str(), *d)))?;
    if count != archive.entries_hint() {
        return Err(ServiceError::Invalid(format!(
            "archive entry count mismatch: {count} != {}",
            archive.entries_hint()
        )));
    }
    Ok(())
}

fn package_entry_path(bytes: &[u8]) -> Result<Utf8PathBuf, ServiceError> {
    let name = std::str::from_utf8(bytes)
        .map_err(|_| ServiceError::Invalid("archive path is not UTF-8".into()))?;
    let unsafe_path = || ServiceError::Invalid(format!("archive contains an unsafe path: {name}"));
    // Normalize both ZIP separators, but never sanitize away an escaping
    // parent or an absolute/drive prefix. rawzip's try_normalize deliberately
    // strips those, which is unsuitable for a fail-closed package reader.
    if name.starts_with(['/', '\\']) || name.contains(['\0', ':']) {
        return Err(unsafe_path());
    }
    let mut rel = Utf8PathBuf::new();
    for part in name.split(['/', '\\']) {
        match part {
            "" | "." => {}
            ".." => {
                if !rel.pop() {
                    return Err(unsafe_path());
                }
            }
            part => rel.push(part),
        }
    }
    Ok(rel)
}

/// Bound actual expanded bytes before writing them and validate CRC/size at
/// EOF, before the staging helper can rename the file. Verifying at EOF keeps
/// the configured stream-budget error authoritative for lying small headers.
fn copy_package_entry(
    input: &mut dyn std::io::Read,
    output: &mut dyn std::io::Write,
    expected: rawzip::ZipVerification,
    remaining: Option<u64>,
    max_bytes: Option<u64>,
) -> std::io::Result<()> {
    use std::io::Read as _;
    let mut input = input.take(remaining.map_or(u64::MAX, |n| n.saturating_add(1)));
    let mut crc = rawzip::Crc32::new();
    let mut copied = 0_u64;
    let mut buffer = [0; 8192];
    loop {
        let read = input.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        copied = copied
            .checked_add(read as u64)
            .ok_or_else(|| std::io::Error::other("archive expanded size overflowed"))?;
        if remaining.is_some_and(|budget| copied > budget) {
            return Err(std::io::Error::other(format!(
                "archive expanded size exceeds {} bytes",
                max_bytes.unwrap_or(u64::MAX)
            )));
        }
        crc.update(&buffer[..read]);
        output.write_all(&buffer[..read])?;
    }
    expected
        .valid(rawzip::ZipVerification {
            crc: crc.checksum(),
            uncompressed_size: copied,
        })
        .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error))
}

pub fn unpack_package(
    archive: &Utf8Path,
    target: &Utf8Path,
    limits: &PackageLimits,
) -> Result<(), ServiceError> {
    // Mode bits ride inside the archive bytes, whose integrity the install
    // layer verifies wholesale (SHA-256 or Ed25519 before staging), so
    // flipping an entry's executable bit without detection requires
    // defeating that outer verification. The inventory below pins content
    // hashes per path; modes are restored through the sanitizer, which
    // never adopts setuid/setgid/world-writable bits (E15).
    let file = open_archive_nofollow(archive)?;
    // Fixed scratch space covers the largest legal central record (three
    // u16-length fields plus the fixed header), not an archive-size policy.
    let mut buffer = vec![0; 46 + 3 * usize::from(u16::MAX)];
    let archive = rawzip::ZipArchive::from_file(file, &mut buffer).map_err(invalid_zip)?;
    validate_archive_entries(&archive, &mut buffer, limits.max_entries)?;
    let mut unpacked_bytes = 0_u64;
    let mut directories = Vec::new();
    // Pin the target directory once (Unix): every parent creation and file
    // staging below runs relative to this fd (E15).
    #[cfg(unix)]
    let target_root = &open_pinned_dir(target)?;
    #[cfg(not(unix))]
    let target_root = target;
    let mut entries = archive.entries(&mut buffer);
    while let Some(header) = entries.next_entry().map_err(invalid_zip)? {
        let rel = package_entry_path(header.file_path().as_bytes())?;
        if rel.as_str().is_empty() {
            continue;
        }
        // Inspect the raw type bits too: a non-Unix creator must not hide a
        // symlink behind rawzip's synthesized DOS/default permissions.
        if header.external_attributes() >> 16 & UNIX_MODE_TYPE_MASK == UNIX_MODE_SYMLINK {
            return Err(ServiceError::Invalid(format!(
                "archive contains a symbolic link `{rel}`"
            )));
        }
        if header.flags().is_encrypted()
            || header.flags().has_strong_encryption()
            || header.flags().is_masked()
        {
            return Err(ServiceError::Invalid(
                "encrypted ZIP entries are unsupported".into(),
            ));
        }
        let method = header.compression_method();
        if !matches!(
            method,
            rawzip::CompressionMethod::STORE | rawzip::CompressionMethod::DEFLATE
        ) {
            return Err(ServiceError::Invalid(
                "unsupported ZIP compression method".into(),
            ));
        }
        let prior_bytes = unpacked_bytes;
        unpacked_bytes = unpacked_bytes
            .checked_add(header.uncompressed_size_hint())
            .ok_or_else(|| ServiceError::Invalid("archive expanded size overflowed".into()))?;
        ensure_within(limits.max_bytes, unpacked_bytes, "archive expanded size")?;
        // Every archive entry must carry a nonzero mode in the high word
        // of external attributes; creator-system metadata does not change
        // where this explicit mode is stored. Mode-less entries are refused
        // instead of inheriting the umask or falling back to silent defaults
        // (E15-8). The raw mode is sanitized on restore so
        // setuid/setgid/sticky never survive and world-writable is cleared
        // (E15-1).
        let raw_mode = header.external_attributes() >> 16;
        if raw_mode == 0 {
            return Err(ServiceError::Invalid(format!(
                "archive entry `{rel}` is missing an explicit Unix mode"
            )));
        }
        let archived_mode = sanitize_restored_mode(raw_mode);
        let local = archive.get_entry(header.wayfinder()).map_err(invalid_zip)?;
        let reader = local.reader();
        let verification = reader.claim_verifier();
        let mut entry: Box<dyn std::io::Read + '_> = match method {
            rawzip::CompressionMethod::STORE => Box::new(reader),
            rawzip::CompressionMethod::DEFLATE => {
                Box::new(flate2::read::DeflateDecoder::new(reader))
            }
            _ => unreachable!("method checked above"),
        };
        let remaining = limits
            .max_bytes
            .map(|limit| limit.saturating_sub(prior_bytes));
        if header.is_dir() {
            copy_package_entry(
                &mut entry,
                &mut std::io::sink(),
                verification,
                remaining,
                limits.max_bytes,
            )?;
            // Keep explicit directories writable while entries are created;
            // restore their archive modes only after all descendants exist.
            // Unix changes remain pinned-handle-relative (E15).
            #[cfg(unix)]
            with_parent_fd(target_root, &rel, |parent, leaf| {
                create_dir_leaf_fd(parent, leaf, PACKAGE_BUILD_DIR_MODE)
            })?;
            #[cfg(not(unix))]
            {
                let out = target.join(&rel);
                if let Some(parent) = out.parent() {
                    create_parent_dirs(target, parent)?;
                }
                package_dir_leaf_path(&out, &rel, PACKAGE_BUILD_DIR_MODE)?;
            }
            directories.push((rel, archived_mode));
        } else {
            // File leaves are staged with the final mode applied BEFORE the
            // rename; no post-rename chmod ever runs (E15).
            #[cfg(unix)]
            with_parent_fd(target_root, &rel, |parent, leaf| {
                stage_file_fd(parent, leaf, archived_mode, |output| {
                    copy_package_entry(
                        &mut entry,
                        output,
                        verification,
                        remaining,
                        limits.max_bytes,
                    )
                })
            })?;
            #[cfg(not(unix))]
            {
                let out = target.join(&rel);
                if let Some(parent) = out.parent() {
                    create_parent_dirs(target, parent)?;
                }
                // Fail closed when the file target is already a symlink,
                // symmetric with the directory path (E15-5). The staging
                // helper re-probes the leaf immediately before the rename
                // and refuses links there as well.
                refuse_symlink(&out, true, || {
                    format!("archive file `{rel}` collides with an existing symbolic link")
                })?;
                stage_file_path(&out, archived_mode, |output| {
                    copy_package_entry(
                        &mut entry,
                        output,
                        verification,
                        remaining,
                        limits.max_bytes,
                    )
                })?;
            }
        }
    }
    verify_package_inventory(target, limits)?;
    restore_directory_modes(directories, target_root)
}

/// Restore final directory modes deepest-first, after all children are materialized.
fn restore_directory_modes(
    mut directories: Vec<(Utf8PathBuf, u32)>,
    #[cfg(unix)] root: &PinnedDir,
    #[cfg(not(unix))] root: &Utf8Path,
) -> Result<(), ServiceError> {
    directories.sort_unstable_by_key(|(path, _)| std::cmp::Reverse(path.components().count()));
    for (rel, mode) in directories {
        #[cfg(unix)]
        with_parent_fd(root, &rel, |parent, leaf| {
            create_dir_leaf_fd(parent, leaf, mode)
        })?;
        #[cfg(not(unix))]
        package_dir_leaf_path(&root.join(&rel), &rel, mode)?;
    }
    Ok(())
}

/// Non-Unix package directory leaf: probe, create, re-probe, then apply the
/// requested mode. The re-probe before the mode change refuses a link planted
/// in the create window; a residual pathname race remains and untrusted
/// concurrent writers are unsupported on non-Unix (E15).
#[cfg(not(unix))]
fn package_dir_leaf_path(out: &Utf8Path, rel: &Utf8Path, mode: u32) -> Result<(), ServiceError> {
    // A pre-existing symlink or file at the directory path must never be
    // created through or chmodded through (E15).
    match std::fs::symlink_metadata(out) {
        Ok(metadata) if metadata.file_type().is_symlink() => {
            return Err(ServiceError::Invalid(format!(
                "archive directory `{rel}` collides with an existing symbolic link"
            )));
        }
        Ok(metadata) if !metadata.is_dir() => {
            return Err(ServiceError::Invalid(format!(
                "archive directory `{rel}` collides with an existing file"
            )));
        }
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            create_plain_dir(out)?;
        }
        Err(error) => return Err(ServiceError::Io(error)),
    }
    refuse_symlink(out, false, || {
        format!(
            "archive directory `{rel}` changed to a symbolic link during unpack; refusing mode change"
        )
    })?;
    apply_restored_mode(out, mode)?;
    Ok(())
}

/// Creates each missing component of `dir` under `target` with least-
/// privilege `0o700`, so implicit parents never land world-accessible and
/// never inherit the process umask (E15-2). Explicit archive entries keep
/// their own sanitized modes; only implicit parents use 0700.
/// Non-Unix path-based fallback for the fd-relative walk above: every level
/// is probed before creation and re-validated after (a symlink planted in
/// the probe/create window is refused at the re-probe instead of being
/// created through), and each created level is canonicalized back under the
/// target root. A residual pathname race remains by platform necessity;
/// untrusted concurrent writers are unsupported on non-Unix (E15).
#[cfg(not(unix))]
fn create_parent_dirs(target: &Utf8Path, dir: &Utf8Path) -> Result<(), ServiceError> {
    let rel = dir.strip_prefix(target).map_err(|_| {
        ServiceError::Invalid(format!("unpack path `{dir}` escapes the target directory"))
    })?;
    let canonical_root = dunce::canonicalize(target).ok();
    let mut current = target.to_path_buf();
    for component in rel.components() {
        let Some(part) = component.as_os_str().to_str() else {
            return Err(ServiceError::Invalid(format!(
                "unpack path component is not UTF-8 under `{target}`"
            )));
        };
        current.push(part);
        match std::fs::symlink_metadata(&current) {
            Ok(metadata) if metadata.file_type().is_symlink() => {
                return Err(ServiceError::Invalid(format!(
                    "unpack path `{current}` traverses a symbolic link"
                )));
            }
            Ok(metadata) if metadata.is_dir() => {}
            Ok(_) => {
                return Err(ServiceError::Invalid(format!(
                    "unpack path `{current}` collides with an existing file"
                )));
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                create_plain_dir(&current)?;
                apply_restored_mode(&current, 0o700)?;
                // Re-validate immediately after creation: refuse a link
                // planted in the probe/create window (E15).
                match std::fs::symlink_metadata(&current) {
                    Ok(metadata) if metadata.file_type().is_symlink() => {
                        return Err(ServiceError::Invalid(format!(
                            "unpack path `{current}` changed to a symbolic link during creation; refusing"
                        )));
                    }
                    Ok(metadata) if metadata.is_dir() => {}
                    Ok(_) => {
                        return Err(ServiceError::Invalid(format!(
                            "unpack path `{current}` collides with an existing file"
                        )));
                    }
                    Err(error) => return Err(ServiceError::Io(error)),
                }
            }
            Err(error) => return Err(ServiceError::Io(error)),
        }
        // Containment re-check while a canonical root is available: a
        // created level that resolves outside the target fails closed.
        if let Some(root) = canonical_root.as_ref() {
            match dunce::canonicalize(&current) {
                Ok(canonical) if canonical.starts_with(root) => {}
                Ok(_) => {
                    return Err(ServiceError::Invalid(format!(
                        "unpack path `{current}` escapes the target directory"
                    )));
                }
                // An unscannable level fails closed instead of being
                // treated as contained (E15).
                Err(error) => return Err(ServiceError::Io(error)),
            }
        }
    }
    Ok(())
}

/// Creates one directory with an owner-only mode first, so the process
/// umask cannot expose a wider window before the caller applies the final
/// mode.
#[cfg(not(unix))]
fn create_plain_dir(path: &Utf8Path) -> Result<(), ServiceError> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt as _;
        let mut builder = std::fs::DirBuilder::new();
        builder.mode(0o700);
        builder.create(path.as_std_path())?;
    }
    #[cfg(not(unix))]
    {
        std::fs::create_dir(path.as_std_path())?;
    }
    Ok(())
}

/// Strips dangerous bits from a restored mode: setuid, setgid, and sticky
/// are removed by the 0o777 mask, and the world-writable bit is cleared so a
/// 0o777 archive entry can never land world-writable (E15-1). Group bits
/// (including group-writable, e.g. 0775) and owner executability are
/// preserved by design: only other-write and special bits are dangers.
/// Staging itself is always owner-only; this sanitize applies at commit.
pub(super) fn sanitize_restored_mode(mode: u32) -> u32 {
    files::sanitize_mode_bits(mode)
}

/// Applies an explicit, sanitized permission mode. Callers must supply the
/// mode; there are no silent defaults (E15-8). Non-Unix targets map the
/// owner-write bit onto the read-only flag (platform limitation, E15-3).
/// Unix opens with `O_NOFOLLOW` and chmods the fd so a symlink swapped in
/// between extraction and chmod cannot redirect the mode change outside
/// the target (E15).
/// Applies an explicit, sanitized permission mode on non-Unix targets
/// (E15): there are no POSIX mode bits, so the owner-write bit maps onto
/// the read-only flag. Exec bits cannot round-trip; warn instead of
/// degrading silently (E15-3). Unix needs no path-based variant: every Unix
/// mode change runs fd-relative (`fchmod`/`fchmodat` on an `O_NOFOLLOW`
/// handle in `stage_file_fd` and the fd-relative directory walk), so a
/// symlink swapped in between extraction and chmod cannot redirect it.
/// A path-based Unix fallback would reintroduce exactly the race the
/// fd-relative path closes, hence only the non-Unix variant exists (E15).
#[cfg(not(unix))]
fn apply_restored_mode(path: &Utf8Path, mode: u32) -> Result<(), ServiceError> {
    apply_package_mode(
        path,
        sanitize_restored_mode(mode),
        "package_restore_mode_degraded",
        "restore_file_mode",
    )
}

#[cfg(not(unix))]
pub(super) fn apply_package_mode(
    path: &Utf8Path,
    mode: u32,
    code: &'static str,
    operation: &'static str,
) -> Result<(), ServiceError> {
    if mode & 0o111 != 0 {
        tracing::warn!(
            diagnostic_code = code, operation, cause = "posix_executability_unsupported",
            object = %policy::sanitize_diagnostic_value(path.as_str()),
            "non-Unix package permissions cannot preserve POSIX executability; degrading to the read-only flag"
        );
    }
    let mut permissions = std::fs::metadata(path)?.permissions();
    permissions.set_readonly(mode & 0o222 == 0);
    std::fs::set_permissions(path, permissions)?;
    Ok(())
}

pub fn copy_dir_all(
    source: &Utf8Path,
    target: &Utf8Path,
    limits: &PackageLimits,
) -> Result<(), ServiceError> {
    collect_identity_entries(source, limits)?;
    let mut entry_count = 0_usize;
    let mut copied_bytes = 0_u64;
    let mut directories = Vec::new();
    // Pin the target once (Unix): destination parents and file staging run
    // relative to this fd (E15).
    #[cfg(unix)]
    let target_root = &open_pinned_dir(target)?;
    #[cfg(not(unix))]
    let target_root = target;
    for entry in files::WalkDir::new(source) {
        let entry = entry.map_err(|error| {
            ServiceError::Invalid(format!("failed to walk `{source}`: {error}"))
        })?;
        let file_type = entry.file_type();
        if file_type.is_symlink() {
            return Err(ServiceError::Invalid(format!(
                "package source contains a symbolic link: {}",
                entry.path()
            )));
        }
        let path = entry.path().to_path_buf();
        let rel = path.strip_prefix(source).map_err(ServiceError::invalid)?;
        if rel.as_str().is_empty() {
            if !file_type.is_dir() {
                return Err(ServiceError::Invalid(format!(
                    "package source is not a directory: {path}"
                )));
            }
            continue;
        }
        entry_count = entry_count
            .checked_add(1)
            .ok_or_else(|| ServiceError::Invalid("package entry count overflowed".into()))?;
        if let Some(limit) = limits.max_entries
            && entry_count > limit
        {
            return Err(ServiceError::Invalid(format!(
                "package source contains too many entries: {entry_count} > {limit}"
            )));
        }
        if !is_safe_relative_path(&portable_relative_path(rel)) {
            return Err(ServiceError::Invalid(format!(
                "package source contains an unsafe path `{rel}`"
            )));
        }
        // Re-check for a symlink at use time: the WalkDir type was observed
        // earlier and the path could have been swapped since (E15-6).
        match std::fs::symlink_metadata(&path) {
            Ok(metadata) if metadata.file_type().is_symlink() => {
                return Err(ServiceError::Invalid(format!(
                    "package source contains a symbolic link: {path}"
                )));
            }
            Ok(_) => {}
            Err(error) => {
                return Err(ServiceError::Invalid(format!(
                    "failed to inspect package entry: {error}"
                )));
            }
        }
        // Open the source handle FIRST (O_NOFOLLOW at use time, so a
        // swapped-in symlink is refused instead of followed) and gate on
        // the handle's own metadata, never on a pre-open following stat:
        // length, kind, and mode all come from the opened file (E15).
        let mut input = open_source_entry_nofollow(&path).map_err(|error| {
            if std::fs::symlink_metadata(&path)
                .is_ok_and(|metadata| metadata.file_type().is_symlink())
            {
                ServiceError::Invalid(format!("package source contains a symbolic link: {path}"))
            } else {
                ServiceError::Invalid(format!("failed to open package entry `{rel}`: {error}"))
            }
        })?;
        let source_metadata = input.metadata().map_err(|error| {
            ServiceError::Invalid(format!("failed to inspect package entry: {error}"))
        })?;
        if file_type.is_dir() {
            if !source_metadata.is_dir() {
                return Err(ServiceError::Invalid(format!(
                    "package source changed while being copied: {path}"
                )));
            }
            let mode = explicit_source_mode(&source_metadata, true);
            #[cfg(unix)]
            with_parent_fd(target_root, rel, |parent, leaf| {
                create_dir_leaf_fd(parent, leaf, PACKAGE_BUILD_DIR_MODE)
            })?;
            #[cfg(not(unix))]
            {
                let dest = target.join(rel);
                package_dir_leaf_path(&dest, rel, PACKAGE_BUILD_DIR_MODE)?;
            }
            directories.push((rel.to_path_buf(), mode));
            continue;
        }
        if !file_type.is_file() {
            return Err(ServiceError::Invalid(format!(
                "package source contains an unsupported entry: {path}"
            )));
        }
        if !source_metadata.is_file() {
            return Err(ServiceError::Invalid(format!(
                "package source changed while being copied: {path}"
            )));
        }
        let metadata = source_metadata;
        copied_bytes = copied_bytes
            .checked_add(metadata.len())
            .ok_or_else(|| ServiceError::Invalid("package source size overflowed".into()))?;
        ensure_within(limits.max_bytes, copied_bytes, "package source")?;
        let explicit_mode = explicit_source_mode(&metadata, false);
        // Handle-relative staging and replace with the final mode applied
        // BEFORE the rename, never post-rename (E15). The source is read
        // from the already-open handle, so content swapped between the
        // length gate above and the copy below is impossible: the gate and
        // the bytes share one inode.
        #[cfg(unix)]
        with_parent_fd(target_root, rel, |parent, leaf| {
            stage_file_fd(parent, leaf, explicit_mode, |output| {
                let copied = std::io::copy(&mut input, output)?;
                if copied != metadata.len() {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        format!("package source changed while being copied: {path}"),
                    ));
                }
                Ok(())
            })
        })?;
        #[cfg(not(unix))]
        {
            let dest = target.join(rel);
            if let Some(parent) = dest.parent() {
                create_parent_dirs(target, parent)?;
            }
            // Fail closed on a symlinked destination, symmetric with the
            // directory path (E15-5); the staging helper re-probes the leaf
            // immediately before the rename and refuses links there too.
            refuse_symlink(&dest, true, || {
                format!("package destination `{dest}` collides with an existing symbolic link")
            })?;
            stage_file_path(&dest, explicit_mode, |output| {
                let copied = std::io::copy(&mut input, output)?;
                if copied != metadata.len() {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        format!("package source changed while being copied: {path}"),
                    ));
                }
                Ok(())
            })?;
        }
    }
    restore_directory_modes(directories, target_root)
}
