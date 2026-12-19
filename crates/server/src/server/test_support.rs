//! Shared helpers for server tests.

use camino::Utf8PathBuf;

/// Repository root, two levels above this crate's manifest directory.
pub(crate) fn test_workspace_root() -> Utf8PathBuf {
    Utf8PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(|path| path.parent())
        .expect("workspace root should exist")
        .to_path_buf()
}

/// Unique path under the system temporary directory; the caller creates it.
pub(crate) fn temp_runs_dir(prefix: &str) -> Utf8PathBuf {
    Utf8PathBuf::from_path_buf(std::env::temp_dir())
        .expect("temporary directory path should be UTF-8")
        .join(format!("{prefix}-{}", uuid::Uuid::now_v7()))
}

/// Unique temporary directory, created on disk.
pub(crate) fn temp_runs_dir_created(prefix: &str) -> Utf8PathBuf {
    let dir = temp_runs_dir(prefix);
    std::fs::create_dir_all(dir.as_std_path()).expect("temp dir should be created");
    dir
}
