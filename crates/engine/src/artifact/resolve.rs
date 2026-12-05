use camino::{Utf8Path, Utf8PathBuf};

pub fn resolve_artifact_path(
    workspace: &Utf8Path,
    artifact_path: &str,
) -> Result<Utf8PathBuf, std::io::Error> {
    validate_relative_artifact_path(artifact_path, false)?;
    let path = workspace.join(artifact_path);
    if !path.is_file() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            format!("artifact `{artifact_path}` was not found"),
        ));
    }
    let canonical_workspace = dunce::canonicalize(workspace).map_err(std::io::Error::other)?;
    let canonical_path = dunce::canonicalize(&path).map_err(std::io::Error::other)?;
    if !canonical_path.starts_with(&canonical_workspace) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            format!("artifact `{artifact_path}` resolves outside the workspace"),
        ));
    }
    Ok(path)
}

pub(crate) fn validate_relative_artifact_path(
    artifact_path: &str,
    allow_glob: bool,
) -> Result<(), std::io::Error> {
    if artifact_path.is_empty()
        || artifact_path.starts_with('/')
        || artifact_path.contains('\0')
        || artifact_path.contains('\\')
        || artifact_path.split('/').any(|part| {
            part.is_empty()
                || part == "."
                || part == ".."
                || (!allow_glob && part.contains(['*', '?']))
        })
    {
        return Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            format!("artifact path `{artifact_path}` is not allowed"),
        ));
    }
    Ok(())
}
