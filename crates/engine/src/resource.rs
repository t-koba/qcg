mod content;
mod file_loaders;
mod hash;
mod remote_exec;
mod run_ref;
mod skill;
mod snapshot;
mod types;

#[cfg(test)]
pub(crate) use content::*;
#[cfg(test)]
pub(crate) use hash::*;
pub use skill::{
    DiscoveredSkill, discover_skill_docs, discover_skill_docs_with_operational_limits,
};
#[cfg(test)]
pub(crate) use snapshot::*;
pub use types::*;

#[cfg(test)]
mod tests {
    use super::*;
    use camino::Utf8PathBuf;
    use contract::ResourceDef;
    use serde_json::json;
    use std::collections::BTreeMap;

    fn test_directory(name: &str) -> Utf8PathBuf {
        Utf8PathBuf::from_path_buf(
            std::env::temp_dir().join(format!("resource-{name}-{}", uuid::Uuid::now_v7())),
        )
        .expect("temporary path should be UTF-8")
    }

    #[test]
    fn directory_hash_is_streamed_sorted_and_bounded() {
        let root = test_directory("limits");
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(root.join("nested")).expect("directory should be created");
        std::fs::write(root.join("z.txt"), "z").expect("file should be written");
        std::fs::write(root.join("nested/a.txt"), "abc").expect("file should be written");

        let (_, files) = hash_resource_dir(
            &root,
            DirectoryLimits {
                max_files: Some(2),
                max_bytes: Some(4),
                ..DirectoryLimits::default()
            },
        )
        .expect("directory within limits should hash");
        assert_eq!(
            files
                .iter()
                .map(|file| file.path.as_str())
                .collect::<Vec<_>>(),
            vec!["nested/a.txt", "z.txt"]
        );

        let files_error = hash_resource_dir(
            &root,
            DirectoryLimits {
                max_files: Some(1),
                max_bytes: Some(4),
                ..DirectoryLimits::default()
            },
        )
        .expect_err("file limit should be enforced");
        assert!(files_error.to_string().contains("max_files"));
        let bytes_error = hash_resource_dir(
            &root,
            DirectoryLimits {
                max_files: Some(2),
                max_bytes: Some(3),
                ..DirectoryLimits::default()
            },
        )
        .expect_err("byte limit should be enforced");
        assert!(bytes_error.to_string().contains("max_bytes"));
        std::fs::remove_dir_all(root).expect("temporary directory should be removed");
    }

    #[test]
    fn resource_configuration_accepts_explicit_large_limits() {
        let directory: ResourceDef = serde_json::from_value(serde_json::json!({
            "type": "dir",
            "params": { "max_files": 2_000_000 }
        }))
        .expect("directory resource should deserialize");
        directory_limits("docs", &directory, &policy::OperationalLimits::default())
            .expect("explicit large limit must validate");

        let file: ResourceDef = serde_json::from_value(serde_json::json!({
            "type": "file",
            "params": { "max_bytes": 2_147_483_648u64 }
        }))
        .expect("file resource should deserialize");
        single_resource_limits("document", &file).expect("explicit large limit must validate");
    }

    #[test]
    fn directory_limits_count_empty_directories_and_bound_depth() {
        let root = test_directory("entry-depth");
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(root.join("nested/empty"))
            .expect("nested empty directory should be created");
        let entry_error = hash_resource_dir(
            &root,
            DirectoryLimits {
                max_entries: Some(1),
                ..DirectoryLimits::default()
            },
        )
        .expect_err("empty directories must count toward max_entries");
        assert!(entry_error.to_string().contains("max_entries"));
        let depth_error = hash_resource_dir(
            &root,
            DirectoryLimits {
                max_depth: Some(1),
                ..DirectoryLimits::default()
            },
        )
        .expect_err("nested directories must respect max_depth");
        assert!(depth_error.to_string().contains("max_depth"));
        std::fs::remove_dir_all(root).expect("temporary directory should be removed");
    }

    #[test]
    fn resource_file_selector_rejects_parent_traversal() {
        let root = test_directory("selector");
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).expect("directory should be created");
        let error = resolve_resource_file("docs", &root, "../secret.txt")
            .expect_err("parent traversal should be rejected");
        assert!(matches!(error, ResourceError::UnsafeFileSelector { .. }));
        std::fs::remove_dir_all(root).expect("temporary directory should be removed");
    }

    #[cfg(unix)]
    #[test]
    fn resource_selection_refuses_a_leaf_swapped_for_a_symlink() {
        // E13: the selector resolves a regular leaf, then the leaf is
        // swapped for a symlink to an outside file before the read. The
        // no-follow open must refuse instead of returning outside content.
        let root = test_directory("leaf-swap");
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).expect("directory should be created");
        let outside = test_directory("leaf-swap-outside");
        let _ = std::fs::remove_dir_all(&outside);
        std::fs::create_dir_all(&outside).expect("directory should be created");
        std::fs::write(outside.join("secret.txt"), "outside fixture")
            .expect("outside file should be written");
        let leaf = root.join("doc.txt");
        std::fs::write(&leaf, "inside content").expect("leaf should be written");
        let selected =
            resolve_resource_file("docs", &root, "doc.txt").expect("regular leaf should resolve");
        assert_eq!(
            read_to_string_bounded(&selected, Some(64)).expect("regular leaf should read"),
            "inside content"
        );
        std::fs::remove_file(&leaf).expect("leaf should be removed");
        std::os::unix::fs::symlink(outside.join("secret.txt"), &leaf)
            .expect("leaf should be swapped for a symlink");
        let error = read_to_string_bounded(&selected, Some(64))
            .expect_err("swapped leaf must be refused, never followed");
        assert!(
            matches!(
                error,
                ResourceError::Read { ref source, .. }
                if source.raw_os_error() == Some(libc::ELOOP)
            ),
            "swapped leaf must fail with ELOOP, got: {error}"
        );
        std::fs::remove_dir_all(root).expect("temporary directory should be removed");
        std::fs::remove_dir_all(outside).expect("temporary directory should be removed");
    }

    #[test]
    fn resource_text_reads_stop_at_the_configured_bound() {
        let root = test_directory("read-bound");
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).expect("directory should be created");
        let path = root.join("large.txt");
        std::fs::write(&path, "12345").expect("file should be written");
        let error = read_to_string_bounded(&path, Some(4)).expect_err("oversized read should fail");
        assert!(error.to_string().contains("max_bytes"));
        let hash_error = hash_resource_file(&path, Some(4))
            .expect_err("oversized files should stop hashing at the configured bound");
        assert!(hash_error.to_string().contains("max_bytes"));
        assert_eq!(
            read_to_string_bounded(&path, Some(5)).expect("bounded read should succeed"),
            "12345"
        );
        assert_eq!(
            hash_resource_file(&path, Some(5))
                .expect("bounded file hash should succeed")
                .1,
            5
        );
        std::fs::remove_dir_all(root).expect("temporary directory should be removed");
    }

    #[test]
    fn snapshot_name_aliases_are_refused_before_loading() {
        let resources: BTreeMap<String, ResourceDef> = serde_json::from_value(json!({
            "ref.docs": { "type": "openapi", "path": "a.json" },
            "ref_docs": { "type": "openapi", "path": "b.json" },
        }))
        .expect("aliasing resources should deserialize");
        let error = super::types::reject_snapshot_name_collisions(&resources)
            .expect_err("aliases must fail closed before any snapshot is written");
        let message = error.to_string();
        assert!(
            message.contains("ref.docs") && message.contains("ref_docs"),
            "the error must name both colliding resources: {message}"
        );
    }

    #[test]
    fn snapshot_name_preflight_allows_distinct_and_non_snapshot_resources() {
        let distinct: BTreeMap<String, ResourceDef> = serde_json::from_value(json!({
            "docs.v1": { "type": "openapi", "path": "a.json" },
            "docs_v2": { "type": "exec", "params": { "command": ["true"] } },
            "a.b": { "type": "file", "path": "a.txt" },
            "a_b": { "type": "dir", "path": "dir" },
        }))
        .expect("resources should deserialize");
        super::types::reject_snapshot_name_collisions(&distinct)
            .expect("distinct snapshot names and non-snapshot kinds must be allowed");

        let case_alias: BTreeMap<String, ResourceDef> = serde_json::from_value(json!({
            "RefDocs": { "type": "url", "url": "https://example.test/a" },
            "refdocs": { "type": "url", "url": "https://example.test/b" },
        }))
        .expect("resources should deserialize");
        super::types::reject_snapshot_name_collisions(&case_alias)
            .expect_err("case-insensitive filename aliases must be refused");
    }

    #[test]
    fn skill_library_limits_attach_the_deployment_ceiling() {
        let library: ResourceDef = serde_json::from_value(json!({
            "type": "skill_library",
            "params": {}
        }))
        .expect("skill library should deserialize");
        let defaults = policy::OperationalLimits::default();
        assert_eq!(
            directory_limits("lib", &library, &defaults)
                .expect("library limits should resolve")
                .max_entries_ceiling,
            Some(policy::DEFAULT_MAX_SKILL_LIBRARY_ENTRIES)
        );
        let explicit = policy::OperationalLimits {
            max_skill_library_entries: 7,
            ..defaults
        };
        assert_eq!(
            directory_limits("lib", &library, &explicit)
                .expect("explicit library ceiling should resolve")
                .max_entries_ceiling,
            Some(7)
        );

        let docs: ResourceDef = serde_json::from_value(json!({ "type": "dir" }))
            .expect("directory resource should deserialize");
        assert_eq!(
            directory_limits("docs", &docs, &defaults)
                .expect("directory limits should resolve")
                .max_entries_ceiling,
            None,
            "the skill library ceiling must not cap ordinary directories"
        );
    }

    #[test]
    fn skill_library_walk_enforces_the_ceiling_without_changing_explicit_bounds() {
        let root = test_directory("skill-ceiling");
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).expect("directory should be created");
        for name in ["a", "b", "c"] {
            std::fs::write(root.join(name), name).expect("file should be written");
        }

        hash_resource_dir(&root, DirectoryLimits::default())
            .expect("an unguarded walk keeps the unbounded contract default");
        let ceiling_error = hash_resource_dir(
            &root,
            DirectoryLimits {
                max_entries_ceiling: Some(2),
                ..DirectoryLimits::default()
            },
        )
        .expect_err("the deployment ceiling must stop the walk");
        assert!(
            ceiling_error.to_string().contains("ceiling of 2 entries"),
            "{ceiling_error}"
        );
        let bound_error = hash_resource_dir(
            &root,
            DirectoryLimits {
                max_entries: Some(2),
                ..DirectoryLimits::default()
            },
        )
        .expect_err("an explicit contract bound still applies");
        assert!(
            bound_error.to_string().contains("max_entries"),
            "{bound_error}"
        );
        std::fs::remove_dir_all(&root).expect("temporary directory should be removed");
    }
}
