use camino::{Utf8Path, Utf8PathBuf};
use contract::{Manifest, RuntimeLimits, ValueBag};
use model::{OutputArtifact, OutputManifest};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::io::{self, Read};

use super::resolve::{resolve_artifact_path, validate_relative_artifact_path};

pub(crate) const MAX_ARTIFACT_GLOB_BYTES: usize = 4 * 1024;
const MAX_ARTIFACT_PATH_BYTES: usize = 4 * 1024;
const MAX_ARTIFACT_GLOB_STATES: usize = 4 * 1024 * 1024;

/// Default-policy convenience for tests. Production callers construct
/// `OutputLimits` from the active contract and operational limits.
#[cfg(any(test, feature = "test-support"))]
pub fn collect_outputs(
    workspace: &Utf8Path,
    manifest: &Manifest,
    vars: &ValueBag,
    templates: &crate::TemplateService,
) -> Result<OutputManifest, std::io::Error> {
    collect_outputs_with_limits(
        workspace,
        manifest,
        vars,
        templates,
        OutputLimits::from_runtime_with_limits(
            &manifest.runtime,
            &policy::OperationalLimits::default(),
        )?,
    )
}

pub fn collect_outputs_with_limits(
    workspace: &Utf8Path,
    manifest: &Manifest,
    vars: &ValueBag,
    templates: &crate::TemplateService,
    limits: OutputLimits,
) -> Result<OutputManifest, std::io::Error> {
    let mut collection = OutputCollection {
        limits,
        artifacts: BTreeMap::new(),
        total_bytes: 0,
    };
    for node in manifest.flow.iter().filter(|node| node.artifact.is_some()) {
        let declaration = node.artifact.as_ref().ok_or_else(|| {
            std::io::Error::other(format!("node `{}` lost its artifact declaration", node.id))
        })?;
        let template = node.artifact_path_template().ok_or_else(|| {
            std::io::Error::other(format!(
                "node `{}` artifact has no output_file, target, or destination",
                node.id
            ))
        })?;
        let path = templates
            .render_bag_scoped(
                contract::ReadOwner::Node(node.id.clone()),
                template,
                vars,
                &manifest.runtime,
            )
            .map_err(std::io::Error::other)?;
        let path = match resolve_artifact_path(workspace, &path) {
            Ok(path) => path,
            Err(error) if error.kind() == io::ErrorKind::NotFound && !declaration.required => {
                continue;
            }
            Err(error) => return Err(error),
        };
        collection.collect_file(
            workspace,
            &path,
            ArtifactMetadata {
                label: &declaration.label,
                required: declaration.required,
                mime: declaration.mime.as_deref(),
                description: &declaration.description,
                preview: declaration.preview,
            },
        )?;
    }
    for extra in &manifest.outputs.extras {
        let pattern = templates
            .render_bag_scoped(
                contract::ReadOwner::Node("@outputs".into()),
                &extra.glob,
                vars,
                &manifest.runtime,
            )
            .map_err(std::io::Error::other)?;
        let matches = matching_files(
            workspace,
            &pattern,
            limits.file_count,
            limits.artifact_count,
        )?;
        if matches.is_empty() && extra.required {
            return Err(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                format!("required output glob `{pattern}` matched no files"),
            ));
        }
        for path in matches {
            collection.collect_file(
                workspace,
                &path,
                ArtifactMetadata {
                    label: &extra.label,
                    required: extra.required,
                    mime: extra.mime.as_deref(),
                    description: &extra.description,
                    preview: extra.preview,
                },
            )?;
        }
    }
    let outputs = OutputManifest {
        artifacts: collection.artifacts.into_values().collect(),
    };
    super::validate_output_manifest_paths(&outputs)?;
    Ok(outputs)
}

// Explicit null records an uncapped dimension, distinct from a missing key.
fn output_limit<'de, D, T>(d: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: serde::Deserialize<'de> + Default + PartialEq,
{
    let n = <Option<T> as serde::Deserialize>::deserialize(d)?;
    if n == Some(T::default()) {
        return Err(serde::de::Error::custom("zero output limit"));
    }
    Ok(n)
}

#[derive(Debug, Clone, Copy, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OutputLimits {
    #[serde(skip)]
    file_count: Option<usize>,
    #[serde(deserialize_with = "output_limit")]
    pub(crate) file_bytes: Option<u64>,
    #[serde(deserialize_with = "output_limit")]
    pub(crate) total_bytes: Option<u64>,
    #[serde(deserialize_with = "output_limit")]
    pub(crate) artifact_count: Option<usize>,
}

impl OutputLimits {
    /// Only the file scan cap follows current deployment policy after admission.
    pub(crate) fn with_scan_limit(
        mut self,
        runtime: &RuntimeLimits,
        limits: &policy::OperationalLimits,
    ) -> io::Result<Self> {
        self.file_count = runtime
            .resolved_file_count_limit_with(limits)
            .map_err(io::Error::other)?;
        Ok(self)
    }

    pub fn from_runtime_with_limits(
        runtime: &RuntimeLimits,
        operational_limits: &policy::OperationalLimits,
    ) -> Result<Self, std::io::Error> {
        let limits = runtime
            .collection_limits_with(operational_limits)
            .map_err(io::Error::other)?;
        let to_u64 = |name, value: Option<usize>| {
            value
                .map(u64::try_from)
                .transpose()
                .map_err(|_| std::io::Error::other(format!("runtime.{name} does not fit in u64")))
        };
        Ok(Self {
            file_count: limits.file_count_limit,
            file_bytes: to_u64("output_file_limit_bytes", limits.output_file_limit_bytes)?,
            total_bytes: to_u64("output_total_limit_bytes", limits.output_total_limit_bytes)?,
            artifact_count: limits.output_artifact_limit,
        })
    }

    /// Default-policy convenience for tests. Production callers resolve bounds
    /// from the active contract's operational limits.
    #[cfg(test)]
    pub(crate) fn from_runtime(runtime: &RuntimeLimits) -> Result<Self, std::io::Error> {
        Self::from_runtime_with_limits(runtime, &policy::OperationalLimits::default())
    }

    fn check_candidate_bytes(&self, used_bytes: u64, bytes: u64) -> io::Result<u64> {
        if let Some(limit) = self.file_bytes
            && bytes > limit
        {
            return Err(io::Error::other(format!(
                "artifact file exceeds {limit} bytes"
            )));
        }
        let total = used_bytes
            .checked_add(bytes)
            .ok_or_else(|| io::Error::other("output byte accounting overflowed"))?;
        if let Some(limit) = self.total_bytes
            && total > limit
        {
            return Err(io::Error::other(format!("output bytes exceed {limit}")));
        }
        Ok(total)
    }
}

struct OutputCollection {
    limits: OutputLimits,
    artifacts: BTreeMap<String, OutputArtifact>,
    total_bytes: u64,
}

impl OutputCollection {
    fn collect_file(
        &mut self,
        workspace: &Utf8Path,
        path: &Utf8Path,
        metadata: ArtifactMetadata<'_>,
    ) -> io::Result<()> {
        let relative = path.strip_prefix(workspace).map_err(io::Error::other)?;
        let key = policy::portable_relative_path(relative);
        let previous = self.artifacts.get(&key);
        let used_bytes = self
            .total_bytes
            .checked_sub(previous.map_or(0, |old| old.bytes))
            .ok_or_else(|| io::Error::other("output byte accounting underflowed"))?;
        let next_count = self
            .artifacts
            .len()
            .checked_add(usize::from(previous.is_none()))
            .ok_or_else(|| io::Error::other("output artifact count overflowed"))?;
        if let Some(limit) = self.limits.artifact_count
            && next_count > limit
        {
            return Err(io::Error::other(format!(
                "output artifact count exceeds {limit}"
            )));
        }

        let file = std::fs::File::open(path)?;
        let known_bytes = file.metadata()?.len();
        let (bytes, sha256) = hash_candidate(file, known_bytes, self.limits, used_bytes)?;

        self.total_bytes = self.limits.check_candidate_bytes(used_bytes, bytes)?;
        self.artifacts.insert(
            key.clone(),
            OutputArtifact {
                path: key,
                sha256,
                bytes,
                label: metadata.label.to_string(),
                required: metadata.required,
                mime: metadata.mime.map(str::to_string),
                description: metadata.description.to_string(),
                preview: metadata.preview,
            },
        );
        Ok(())
    }
}

struct ArtifactMetadata<'a> {
    label: &'a str,
    required: bool,
    mime: Option<&'a str>,
    description: &'a str,
    preview: model::ArtifactPreview,
}

fn hash_candidate(
    mut reader: impl Read,
    known_bytes: u64,
    limits: OutputLimits,
    used_bytes: u64,
) -> io::Result<(u64, String)> {
    limits.check_candidate_bytes(used_bytes, known_bytes)?;
    let allowance = limits
        .total_bytes
        .unwrap_or(u64::MAX)
        .checked_sub(used_bytes)
        .ok_or_else(|| io::Error::other("output byte accounting underflowed"))?
        .min(limits.file_bytes.unwrap_or(u64::MAX));
    let mut digest = Sha256::new();
    let mut bytes = 0_u64;
    let mut buffer = [0_u8; 8192];
    loop {
        // One byte beyond the allowance distinguishes EOF from a file that grew.
        let read_size = (allowance - bytes)
            .saturating_add(1)
            .min(buffer.len() as u64) as usize;
        let n = match reader.read(&mut buffer[..read_size]) {
            Ok(0) => return Ok((bytes, hex::encode(digest.finalize()))),
            Ok(n) => n,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        };
        bytes = bytes
            .checked_add(n as u64)
            .ok_or_else(|| io::Error::other("artifact byte count overflowed"))?;
        limits.check_candidate_bytes(used_bytes, bytes)?;
        digest.update(&buffer[..n]);
    }
}

pub(crate) fn matching_files(
    workspace: &Utf8Path,
    pattern: &str,
    count_limit: Option<usize>,
    artifact_limit: Option<usize>,
) -> Result<Vec<Utf8PathBuf>, std::io::Error> {
    validate_relative_artifact_path(pattern, true)?;
    if pattern.len() > MAX_ARTIFACT_GLOB_BYTES {
        return Err(io::Error::other(format!(
            "artifact glob exceeds {MAX_ARTIFACT_GLOB_BYTES} bytes"
        )));
    }
    if !pattern.contains(['*', '?']) {
        return match resolve_artifact_path(workspace, pattern) {
            Ok(path) => Ok(vec![path]),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
            Err(error) => Err(error),
        };
    }
    let mut matches = Vec::new();
    let mut entries = 0_usize;
    for entry in files::WalkDir::new(workspace) {
        let entry = entry.map_err(std::io::Error::other)?;
        entries = entries
            .checked_add(1)
            .ok_or_else(|| std::io::Error::other("artifact entry count overflowed"))?;
        if let Some(limit) = count_limit
            && entries > limit
        {
            return Err(std::io::Error::other(format!(
                "artifact scan contains more than {limit} entries"
            )));
        }
        if !entry.file_type().is_file() {
            continue;
        }
        let path = entry.path().to_path_buf();
        let relative = path
            .strip_prefix(workspace)
            .map_err(std::io::Error::other)?;
        let portable = policy::portable_relative_path(relative);
        if portable.len() > MAX_ARTIFACT_PATH_BYTES {
            return Err(io::Error::other(format!(
                "artifact path exceeds {MAX_ARTIFACT_PATH_BYTES} bytes"
            )));
        }
        if glob_matches(pattern.as_bytes(), portable.as_bytes())? {
            if let Some(limit) = artifact_limit
                && matches.len() >= limit
            {
                return Err(std::io::Error::other(format!(
                    "artifact glob matches more than {limit} files"
                )));
            }
            matches.push(path);
        }
    }
    matches.sort();
    Ok(matches)
}

pub(crate) fn glob_matches(pattern: &[u8], path: &[u8]) -> Result<bool, io::Error> {
    let rows = pattern
        .len()
        .checked_add(1)
        .ok_or_else(|| io::Error::other("artifact glob state count overflowed"))?;
    let columns = path
        .len()
        .checked_add(1)
        .ok_or_else(|| io::Error::other("artifact glob state count overflowed"))?;
    let states = rows
        .checked_mul(columns)
        .ok_or_else(|| io::Error::other("artifact glob state count overflowed"))?;
    if states > MAX_ARTIFACT_GLOB_STATES {
        return Err(io::Error::other(format!(
            "artifact glob matching exceeds {MAX_ARTIFACT_GLOB_STATES} states"
        )));
    }
    let mut matches = vec![false; states];
    let index = |pattern_index: usize, path_index: usize| pattern_index * columns + path_index;
    matches[index(pattern.len(), path.len())] = true;
    for pattern_index in (0..pattern.len()).rev() {
        for path_index in (0..=path.len()).rev() {
            matches[index(pattern_index, path_index)] = if pattern[pattern_index] == b'*' {
                let recursive = pattern.get(pattern_index + 1) == Some(&b'*');
                let next_pattern = pattern_index + if recursive { 2 } else { 1 };
                matches[index(next_pattern, path_index)]
                    || path_index < path.len()
                        && (recursive || path[path_index] != b'/')
                        && matches[index(pattern_index, path_index + 1)]
            } else {
                path_index < path.len()
                    && (if pattern[pattern_index] == b'?' {
                        path[path_index] != b'/'
                    } else {
                        pattern[pattern_index] == path[path_index]
                    })
                    && matches[index(pattern_index + 1, path_index + 1)]
            };
        }
    }
    Ok(matches[index(0, 0)])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn artifact_count_refuses_new_paths_before_opening_them() {
        let root = camino::Utf8PathBuf::from("workspace");
        let existing = OutputArtifact {
            path: "existing.txt".into(),
            sha256: "0".repeat(64),
            bytes: 1,
            label: "existing".into(),
            required: true,
            mime: None,
            description: String::new(),
            preview: Default::default(),
        };
        let mut collection = OutputCollection {
            limits: OutputLimits {
                file_count: None,
                file_bytes: None,
                total_bytes: None,
                artifact_count: Some(1),
            },
            artifacts: BTreeMap::from([(existing.path.clone(), existing)]),
            total_bytes: 1,
        };
        let error = collection
            .collect_file(
                &root,
                &root.join("missing.txt"),
                ArtifactMetadata {
                    label: "new",
                    required: true,
                    mime: None,
                    description: "",
                    preview: Default::default(),
                },
            )
            .unwrap_err();
        assert_eq!(error.to_string(), "output artifact count exceeds 1");
    }

    #[test]
    fn candidate_hash_reads_only_through_the_first_over_budget_byte() {
        let mut limits = OutputLimits {
            file_count: None,
            file_bytes: Some(64),
            total_bytes: Some(10),
            artifact_count: None,
        };
        let data = [0; 64];
        for (known_bytes, consumed) in [(64, 0), (2, 3)] {
            // Eight bytes are already collected; two remain. The second case
            // models a file that grew after its length was sampled.
            let mut reader = io::Cursor::new(data);
            let error = hash_candidate(&mut reader, known_bytes, limits, 8).unwrap_err();
            assert_eq!(error.to_string(), "output bytes exceed 10");
            assert_eq!(reader.position(), consumed);
        }

        limits.file_bytes = Some(2);
        let mut reader = io::Cursor::new(data);
        let error = hash_candidate(&mut reader, 2, limits, 8).unwrap_err();
        assert_eq!(error.to_string(), "artifact file exceeds 2 bytes");
        assert_eq!(reader.position(), 3);

        limits.total_bytes = None;
        let mut reader = io::Cursor::new(data);
        let error = hash_candidate(&mut reader, 0, limits, u64::MAX).unwrap_err();
        assert_eq!(error.to_string(), "output byte accounting overflowed");
        assert_eq!(reader.position(), 1);
    }
}
