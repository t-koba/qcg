use policy::ContainerRuntime;

/// Resolved container backend: a concrete client binary. The LXD runtime
/// keeps the genuine upstream CLI name `lxc` (like `docker`/`podman` keep
/// theirs); it is a binary name, not a leftover variant (E-cleanup).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum Backend {
    Docker {
        binary: String,
        runtime_flag: Option<String>,
    },
    Incus {
        binary: String,
    },
}

impl Backend {
    fn declared_runtime(&self) -> Option<ContainerRuntime> {
        ContainerRuntime::ALL
            .into_iter()
            .find(|runtime| backend_for(runtime) == *self)
    }

    /// Only exact descriptors produced by `backend_for` may be reclaimed from a journal.
    pub fn is_declared(&self) -> bool {
        self.declared_runtime().is_some()
    }

    pub fn display_name(&self) -> &'static str {
        self.declared_runtime()
            .map_or("unknown", |runtime| runtime.display_name())
    }
}

/// Pure mapping from declared runtime to backend descriptor. No filesystem
/// or environment access, so unit tests cover every runtime.
pub fn backend_for(runtime: &ContainerRuntime) -> Backend {
    match runtime {
        ContainerRuntime::Docker => Backend::Docker {
            binary: "docker".into(),
            runtime_flag: None,
        },
        ContainerRuntime::Podman => Backend::Docker {
            binary: "podman".into(),
            runtime_flag: None,
        },
        ContainerRuntime::DockerRunsc => Backend::Docker {
            binary: "docker".into(),
            runtime_flag: Some("runsc".into()),
        },
        ContainerRuntime::Incus => Backend::Incus {
            binary: "incus".into(),
        },
        ContainerRuntime::Lxd => Backend::Incus {
            binary: "lxc".into(),
        },
    }
}

pub fn binary_available(binary: &str) -> bool {
    if binary.contains('/') || binary.contains('\\') {
        return std::path::Path::new(binary).is_file();
    }
    std::env::var_os("PATH")
        .is_some_and(|paths| std::env::split_paths(&paths).any(|dir| dir.join(binary).is_file()))
}

/// Resolves the declared runtime to a backend whose client exists.
/// Returns `None` when the client is missing so callers keep the
/// contract `on_missing` skip/error semantics. Never substitutes a
/// different technology silently.
pub fn resolve_backend(runtime: &ContainerRuntime) -> Option<Backend> {
    let backend = backend_for(runtime);
    let (Backend::Docker { binary, .. } | Backend::Incus { binary }) = &backend;
    binary_available(binary).then_some(backend)
}
