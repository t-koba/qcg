#[derive(Debug, thiserror::Error)]
pub enum ApiError {
    #[error("{detail}")]
    NotFound { detail: String },
    #[error("{reason}")]
    Invalid {
        field: Option<String>,
        reason: String,
    },
    #[error("payload is too large: {actual_bytes} > {limit_bytes} bytes")]
    TooLarge {
        limit_bytes: usize,
        actual_bytes: usize,
    },
    #[error("{detail}")]
    Conflict { detail: String },
    #[error("{detail}")]
    Unsupported { detail: String },
    #[error("{detail}")]
    Unavailable { detail: String },
    #[error("{detail}")]
    Internal { detail: String },
    #[error("{}", failure.safe_message())]
    Generator {
        path: String,
        failure: GeneratorFailure,
    },
}

#[derive(Debug)]
pub enum GeneratorFailure {
    Read(std::io::Error),
    Parse(Option<usize>),
    Manifest(contract::LoadRule),
    Graph(contract::LoadRule),
    DirectoryOpen(std::io::Error),
    DirectoryEntry(std::io::Error),
    DirectoryLimit(usize),
    DirectoryNonUtf8,
    CandidateMetadata(std::io::Error),
    ManifestLookup(std::io::Error),
    Identity(Box<IdentityFailure>),
    RootResolve(std::io::Error),
    AssetResolve(std::io::Error),
    AssetNonUtf8,
    AssetUnsafe,
    AssetMetadata(std::io::Error),
    AssetOpen(std::io::Error),
    AssetHandleMetadata(std::io::Error),
    AssetSizeOverflow,
    AssetAllocation,
    AssetRead(std::io::Error),
    AssetProbe(std::io::Error),
    AssetGrowth(u64),
}

impl GeneratorFailure {
    fn safe_message(&self) -> &'static str {
        match self {
            Self::Manifest(contract::LoadRule::SkillFile) => {
                "skill resource must contain a SKILL.md file"
            }
            Self::Manifest(contract::LoadRule::SkillFrontmatter) => {
                "invalid SKILL.md frontmatter: use --- delimiters and provide a name and description"
            }
            _ => "generator load failed",
        }
    }
}

#[derive(Debug)]
pub enum IdentityFailure {
    Io {
        operation: &'static str,
        error: std::io::Error,
    },
    Invalid {
        operation: &'static str,
        reason: &'static str,
    },
}

impl ApiError {
    /// A stable cause label without potentially sensitive detail.
    pub fn diagnostic_cause(&self) -> &'static str {
        match self {
            Self::NotFound { .. } => "not_found",
            Self::Invalid { .. } => "invalid",
            Self::TooLarge { .. } => "too_large",
            Self::Conflict { .. } => "conflict",
            Self::Unsupported { .. } => "unsupported",
            Self::Unavailable { .. } => "unavailable",
            Self::Internal { .. } | Self::Generator { .. } => "internal",
        }
    }

    pub fn invalid(reason: impl Into<String>) -> Self {
        Self::Invalid {
            field: None,
            reason: reason.into(),
        }
    }

    pub fn invalid_field(field: impl Into<String>, reason: impl Into<String>) -> Self {
        Self::Invalid {
            field: Some(field.into()),
            reason: reason.into(),
        }
    }

    pub fn not_found(detail: impl Into<String>) -> Self {
        Self::NotFound {
            detail: detail.into(),
        }
    }

    pub fn internal(detail: impl Into<String>) -> Self {
        Self::Internal {
            detail: detail.into(),
        }
    }

    pub fn unavailable(detail: impl Into<String>) -> Self {
        Self::Unavailable {
            detail: detail.into(),
        }
    }
}
