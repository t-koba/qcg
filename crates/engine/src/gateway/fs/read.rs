use super::*;

impl FsGateway {
    /// Opens a workspace-relative file for reading through directory
    /// handles with `O_NOFOLLOW` on every component, so a parent directory
    /// swapped after validation cannot redirect the open outside the
    /// workspace (E13a).
    #[cfg(unix)]
    pub fn open_read(&self, path: &str) -> Result<std::fs::File, GatewayError> {
        self.resolve_read(path)?;
        // Canonicalize for symlinked workspaces (`/var` -> `/private/var`);
        // `O_NOFOLLOW` needs the canonical root (E13).
        let workspace = dunce::canonicalize(&self.workspace).map_err(GatewayError::Io)?;
        let workspace =
            Utf8PathBuf::from_path_buf(workspace).map_err(|_| GatewayError::PathDenied {
                path: Utf8PathBuf::from(path),
                workspace: self.workspace.clone(),
            })?;
        super::super::handle::open_read(&workspace, path).map_err(GatewayError::Io)
    }

    /// Non-Unix fallback: open the already-resolved path. No handle exists
    /// that can express an O_NOFOLLOW open on this platform, so the
    /// resolve-time symlink checks are the only available validation and
    /// are documented as best-effort here (E13).
    #[cfg(not(unix))]
    pub fn open_read(&self, path: &str) -> Result<std::fs::File, GatewayError> {
        let resolved = self.resolve_read(path)?;
        std::fs::File::open(resolved).map_err(GatewayError::Io)
    }

    /// Opens a path previously returned by [`Self::resolve_read`], re-walking
    /// it handle-relative so a parent swapped after resolution cannot
    /// redirect the open (E13a).
    #[cfg(unix)]
    pub fn open_read_resolved(&self, target: &Utf8Path) -> Result<std::fs::File, GatewayError> {
        let (workspace, relative) = self.resolved_workspace_path(target)?;
        super::super::handle::open_read(&workspace, relative.as_str()).map_err(GatewayError::Io)
    }

    #[cfg(not(unix))]
    pub fn open_read_resolved(&self, target: &Utf8Path) -> Result<std::fs::File, GatewayError> {
        std::fs::File::open(target).map_err(GatewayError::Io)
    }

    /// Opens a resolved Windows source for evidence capture. The returned
    /// key is relative to the same canonical root that verified the handle.
    #[cfg(windows)]
    pub fn open_evidence_read_resolved(
        &self,
        target: &Utf8Path,
    ) -> Result<(std::fs::File, String), GatewayError> {
        if !self.can_read_workspace {
            return Err(GatewayError::FsReadDenied);
        }
        let root = super::super::windows_evidence::Root::open(&self.workspace)?;
        // Do not re-canonicalize the resolved target or rebase it onto a
        // changed workspace root: either can silently change its identity.
        let relative = root
            .relative_target(target)
            .ok_or_else(|| GatewayError::PathDenied {
                path: target.to_path_buf(),
                workspace: self.workspace.clone(),
            })?;
        let file = root.open_file(relative)?;
        Ok((file, policy::portable_relative_path(relative)))
    }

    /// Private workspace diagnostic read. Only a missing descendant of a
    /// known source root can be classified as confirmed missing by the planner.
    /// This routes through the shared source-bound diagnostic path so the
    /// workspace root gets the same verification as a package root.
    pub(crate) fn open_diagnostic_read(&self, path: &str) -> Result<std::fs::File, GatewayError> {
        if !self.can_read_workspace {
            return Err(GatewayError::FsReadDenied);
        }
        Self::open_diagnostic_read_under_root(&self.workspace, path)
    }

    /// Opens a diagnostic input below a separately source-bound root (the
    /// workspace or a bound package root) with the same verification.
    /// Unix uses the no-follow handle walk; Windows accepts an explicitly
    /// configured root junction after canonicalizing it, then verifies that
    /// root and each descendant without following child reparse points,
    /// preserving `NotFound` only for a genuinely missing leaf. Remaining
    /// platforms retain the best-effort canonicalize-and-containment fallback
    /// (E13).
    pub(crate) fn open_diagnostic_read_under_root(
        root: &Utf8Path,
        path: &str,
    ) -> Result<std::fs::File, GatewayError> {
        #[cfg(unix)]
        {
            let root = dunce::canonicalize(root)
                .and_then(|root| {
                    if root.is_dir() {
                        Ok(root)
                    } else {
                        Err(std::io::Error::other("invalid source root"))
                    }
                })
                .map_err(|_| std::io::Error::other("source root unavailable"))?;
            let root = Utf8PathBuf::from_path_buf(root)
                .map_err(|_| std::io::Error::other("source root unavailable"))?;
            super::super::handle::open_diagnostic_read(&root, path).map_err(GatewayError::Io)
        }
        #[cfg(windows)]
        {
            let relative = Self::diagnostic_relative(root, path)?;
            let root = super::super::windows_evidence::Root::open(root)?;
            root.open_file(relative).map_err(GatewayError::Io)
        }
        #[cfg(not(any(unix, windows)))]
        {
            let target = Self::resolve_diagnostic_read(root, path)?;
            std::fs::File::open(target).map_err(GatewayError::Io)
        }
    }

    /// Best-effort diagnostic path resolution for remaining platforms without
    /// handle verification (E13). Path spelling is validated before
    /// resolution, the target is canonicalized and must stay below the
    /// canonical root, and a missing leaf remains a NotFound so callers can
    /// distinguish absence from an I/O failure. Unlike the Unix handle walk
    /// and the Windows verified reopening this cannot close the resolve/open
    /// race; callers verify content.
    #[cfg_attr(any(unix, windows), allow(dead_code))]
    pub(super) fn resolve_diagnostic_read(
        root: &Utf8Path,
        path: &str,
    ) -> Result<Utf8PathBuf, GatewayError> {
        let denied = || GatewayError::PathDenied {
            path: Utf8PathBuf::from(path),
            workspace: root.to_path_buf(),
        };
        let relative = Self::diagnostic_relative(root, path)?;
        let root = dunce::canonicalize(root).map_err(|_| denied())?;
        if !root.is_dir() {
            return Err(denied());
        }
        let root = Utf8PathBuf::from_path_buf(root).map_err(|_| denied())?;
        let target = dunce::canonicalize(root.join(relative)).map_err(|error| {
            if error.kind() == std::io::ErrorKind::NotFound {
                GatewayError::Io(error)
            } else {
                denied()
            }
        })?;
        let target = Utf8PathBuf::from_path_buf(target).map_err(|_| denied())?;
        if !target.starts_with(&root) {
            return Err(denied());
        }
        Ok(target)
    }

    fn diagnostic_relative<'a>(
        root: &Utf8Path,
        path: &'a str,
    ) -> Result<&'a Utf8Path, GatewayError> {
        let relative = Utf8Path::new(path);
        if path.contains('\0')
            || path.contains('\\')
            || relative.is_absolute()
            || path.split('/').any(|part| part.is_empty())
            || relative
                .components()
                .any(|component| !matches!(component, camino::Utf8Component::Normal(_)))
        {
            return Err(GatewayError::PathDenied {
                path: relative.to_path_buf(),
                workspace: root.to_path_buf(),
            });
        }
        Ok(relative)
    }

    pub fn resolve_read(&self, path: &str) -> Result<Utf8PathBuf, GatewayError> {
        if !self.can_read_workspace {
            return Err(GatewayError::FsReadDenied);
        }
        self.resolve_workspace_path(path, false)
    }

    /// Hash-anchored read over an already-resolved path.
    ///
    /// Mechanism only: containment and handle-relative open are enforced,
    /// but permission checks happened at `resolve_read` time. Returns the
    /// file base hash plus the requested window of anchored lines.
    pub fn read_anchored(
        &self,
        target: &Utf8Path,
        offset: usize,
        limit: usize,
        max_bytes: Option<usize>,
    ) -> Result<AnchoredRead, GatewayError> {
        use std::io::Read as _;
        let file = self.open_read_resolved(target)?;
        let cap = max_bytes.map_or(u64::MAX, |value| value.saturating_add(1) as u64);
        let mut bytes = Vec::new();
        file.take(cap).read_to_end(&mut bytes)?;
        if let Some(value) = max_bytes
            && bytes.len() > value
        {
            return Err(GatewayError::Io(std::io::Error::other(format!(
                "file `{target}` exceeds {value} bytes"
            ))));
        }
        let text = String::from_utf8(bytes).map_err(|_| GatewayError::PatchNotUtf8 {
            path: target.to_string(),
        })?;
        let total_lines = files::split_lines(&text).len();
        let (base_sha256, window) = files::read_window(&text, offset, limit);
        Ok(AnchoredRead {
            base_sha256,
            lines: window,
            total_lines,
        })
    }
}
