use anyhow::Result;
use camino::Utf8Path;

/// Manual retention sweep behind `qcg runs gc`.
///
/// The sweep mechanism belongs to the service: this adapter resolves the
/// budget, serializes a destructive pass against the store maintenance
/// lock, and reports the runs the sweep selected.
pub(crate) fn gc_runs(
    runs_dir: &Utf8Path,
    policy: &policy::RetentionPolicy,
    keep: Option<usize>,
    keep_failed: Option<usize>,
    delete: bool,
) -> Result<()> {
    // An explicit count overrides the resolved policy; an unset count keeps
    // the value the deployment resolved.
    let policy = policy.with_counts(keep, keep_failed);
    // Cleanup never creates a store that is not there.
    if !runs_dir.exists() {
        return Ok(());
    }
    let selected = service::gc_run_directories(
        runs_dir,
        policy.keep,
        policy.keep_failed,
        delete,
        policy.max_scan_entries,
    )?;
    let action = if delete { "deleted" } else { "would_delete" };
    for path in selected {
        println!("{action} {path}");
    }
    Ok(())
}

/// Automatic retention sweep that precedes `qcg run`.
///
/// It stays silent on stdout because stdout carries the run's JSON output;
/// removals are summarized on stderr. A store another holder is already
/// maintaining is skipped; a sweep that fails fails the run, because the
/// store it could not inspect is the store the run would use.
pub(crate) fn auto_gc_runs(runs_dir: &Utf8Path, policy: &policy::RetentionPolicy) -> Result<()> {
    let enabled = policy::parse_bool_env("AUTO_GC", true)
        .map_err(|detail| anyhow::anyhow!("invalid GC configuration: {detail}"))?;
    if !enabled {
        return Ok(());
    }
    // Cleanup never creates a store that is not there.
    if !runs_dir.exists() {
        return Ok(());
    }
    // A busy store means another holder is already maintaining it, so the
    // automatic sweep skips rather than doing the same work twice.
    let maintenance = match service::try_lock_store_maintenance(runs_dir)? {
        Some(lock) => lock,
        None => return Ok(()),
    };
    let removed =
        maintenance.gc_run_directories(policy.keep, policy.keep_failed, policy.max_scan_entries)?;
    if !removed.is_empty() {
        eprintln!(
            "retention: removed {} run(s) from {runs_dir}",
            removed.len()
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use camino::Utf8PathBuf;
    use service::run_meta_dir;

    #[test]
    fn busy_maintenance_refuses_manual_and_skips_automatic_then_retries() {
        if env_process::isolated() {
            return;
        }
        // SAFETY: this test owns its isolated process environment.
        unsafe {
            std::env::set_var("AUTO_GC", "true");
        }
        let (root, runs) = temp_runs_dir("busy");
        write_run(&runs.join("terminal"), "success", &stamp(1), None);
        let lease = service::try_lock_store_maintenance(&runs).unwrap().unwrap();
        assert!(gc_runs(&runs, &policy(0, 0), None, None, true).is_err());
        gc_runs(&runs, &policy(0, 0), None, None, false).unwrap();
        auto_gc_runs(&runs, &policy(0, 0)).unwrap();
        assert!(runs.join("terminal").is_dir());
        drop(lease);
        auto_gc_runs(&runs, &policy(0, 0)).unwrap();
        assert!(!runs.join("terminal").exists());
        std::fs::remove_dir_all(root).unwrap();
    }

    fn write_run(run_dir: &Utf8Path, status: &str, started_at: &str, retention_days: Option<u32>) {
        std::fs::create_dir_all(run_meta_dir(run_dir)).expect("meta dir should be created");
        let trace = "ab".repeat(16);
        let run_id = run_dir.file_name().unwrap_or("run");
        let identity = crate::journal_fixture::write_identity(&run_meta_dir(run_dir));
        let mut started = serde_json::json!({
            "t": "run_started", "seq": 1, "ts": started_at, "run_id": run_id,
            "trace_id": trace, "span_id": "cd01", "generator": "llm-repair-fake@0.1.0",
            "generator_path": identity["generator_path"], "contract_sha256": identity["contract_sha256"],
            "inputs": {}, "resource_hashes": [], "step_budget_baseline":api::StepBudgetBaseline::INITIAL, "schema_version": api::JOURNAL_SCHEMA_VERSION, "elapsed_budget_mode":"wall_clock",
        });
        if let Some(days) = retention_days {
            started["retention_days"] = days.into();
        }
        // An interrupted run is a terminal event of its own, not a failure.
        let terminal = if status == "interrupted" {
            format!(
                "{{\"t\":\"run_interrupted\",\"seq\":2,\"ts\":\"{started_at}\",\"run_id\":\"{run_id}\",\"trace_id\":\"{trace}\",\"span_id\":\"cd02\",\"reason\":{{\"code\":\"interrupted\",\"message\":\"service shutdown\"}}}}"
            )
        } else {
            format!(
                "{{\"t\":\"run_finished\",\"seq\":2,\"ts\":\"{started_at}\",\"run_id\":\"{run_id}\",\"trace_id\":\"{trace}\",\"span_id\":\"cd02\",\"status\":\"{status}\",\"failures\":[],\"metrics\":{{}}}}"
            )
        };
        std::fs::write(
            run_meta_dir(run_dir).join("journal.jsonl"),
            format!("{started}\n{terminal}\n"),
        )
        .expect("journal should be written");
    }

    fn temp_runs_dir(label: &str) -> (std::path::PathBuf, Utf8PathBuf) {
        let root = std::env::temp_dir().join(format!("gc-{label}-{}", uuid::Uuid::now_v7()));
        let runs = Utf8PathBuf::from_path_buf(root.clone()).expect("path should be UTF-8");
        std::fs::create_dir_all(&runs).expect("runs dir should be created");
        (root, runs)
    }

    fn stamp(minutes: i64) -> String {
        (chrono::Utc::now() - chrono::Duration::minutes(minutes))
            .to_rfc3339()
            .replace("+00:00", "Z")
    }

    fn policy(keep: usize, keep_failed: usize) -> policy::RetentionPolicy {
        policy::RetentionPolicy {
            keep,
            keep_failed,
            max_scan_entries: 16,
        }
    }

    #[test]
    fn explicit_counts_override_the_resolved_policy() {
        let (root, runs) = temp_runs_dir("override");
        write_run(&runs.join("success-new"), "success", &stamp(1), None);
        write_run(&runs.join("success-old"), "success", &stamp(2), None);

        gc_runs(&runs, &policy(1, 0), Some(0), None, true).expect("the sweep should run");

        assert!(
            !runs.join("success-new").exists(),
            "an explicit keep of zero collects every run"
        );
        assert!(
            !runs.join("success-old").exists(),
            "an explicit keep of zero collects every run"
        );
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn resolved_policy_applies_when_no_count_is_given() {
        if env_process::isolated() {
            return;
        }
        // SAFETY: the isolated child process owns this environment.
        unsafe {
            std::env::set_var("GC_KEEP", "1");
            std::env::set_var("GC_KEEP_FAILED", "1");
        }
        let (root, runs) = temp_runs_dir("resolved");
        write_run(&runs.join("success-new"), "success", &stamp(1), None);
        write_run(&runs.join("success-old"), "success", &stamp(2), None);
        let resolved = policy::RetentionPolicy::from_env().expect("the policy should resolve");
        assert_eq!(resolved.keep, 1, "the environment resolves the keep budget");

        gc_runs(&runs, &resolved, None, None, true).expect("the sweep should run");

        assert!(
            runs.join("success-new").is_dir(),
            "the newest run stays inside the resolved keep budget"
        );
        assert!(
            !runs.join("success-old").exists(),
            "a run beyond the resolved budget is collected"
        );
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn a_refused_automatic_sweep_fails_the_run_it_precedes() {
        if env_process::isolated() {
            return;
        }
        // SAFETY: the isolated child process owns this environment.
        unsafe {
            std::env::set_var("AUTO_GC", "true");
        }
        let (root, runs) = temp_runs_dir("refused");
        // More entries than the scan bound allows: the sweep refuses instead
        // of scanning without bound, and the run it precedes fails with it.
        for index in 0..17 {
            std::fs::write(runs.join(format!("entry-{index}")), b"x")
                .expect("entry should be written");
        }

        let error = auto_gc_runs(&runs, &policy(1, 0)).expect_err("a refused sweep must fail");

        assert!(
            error.to_string().contains("more than 16 entries"),
            "the error must name the scan bound: {error}"
        );
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn automatic_sweep_removes_an_expired_run_and_keeps_a_fresh_one() {
        if env_process::isolated() {
            return;
        }
        // SAFETY: the isolated child process owns this environment.
        unsafe {
            std::env::set_var("AUTO_GC", "true");
        }
        let (root, runs) = temp_runs_dir("auto");
        write_run(&runs.join("expired"), "success", &stamp(1), Some(0));
        write_run(&runs.join("fresh"), "success", &stamp(2), Some(365));

        auto_gc_runs(&runs, &policy(1, 0)).expect("the automatic sweep should run");

        assert!(
            !runs.join("expired").exists(),
            "a run past its journal-recorded expiry is collected"
        );
        assert!(
            runs.join("fresh").is_dir(),
            "a fresh run inside the keep budget survives"
        );
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn manual_dry_run_leaves_run_directories_on_disk() {
        let (root, runs) = temp_runs_dir("dry-run");
        write_run(&runs.join("over-budget"), "success", &stamp(1), None);

        gc_runs(&runs, &policy(0, 0), None, None, false).expect("the dry run should succeed");

        assert!(
            runs.join("over-budget").is_dir(),
            "a dry run reports its candidates without removing them"
        );
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn interrupted_runs_consume_the_keep_budget() {
        let (root, runs) = temp_runs_dir("interrupted");
        write_run(
            &runs.join("interrupted-new"),
            "interrupted",
            &stamp(1),
            None,
        );
        write_run(&runs.join("success-old"), "success", &stamp(2), None);
        write_run(
            &runs.join("interrupted-expired"),
            "interrupted",
            &stamp(3),
            Some(0),
        );

        gc_runs(&runs, &policy(1, 0), None, None, true).expect("the sweep should run");

        assert!(
            runs.join("interrupted-new").is_dir(),
            "an interrupted run consumes the keep budget like any other terminal run"
        );
        assert!(
            !runs.join("success-old").exists(),
            "a run beyond the keep budget is collected"
        );
        assert!(
            !runs.join("interrupted-expired").exists(),
            "an expired run is collected regardless of the keep budget"
        );
        let _ = std::fs::remove_dir_all(root);
    }

    #[cfg(test)]
    mod env_process {
        include!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../scripts/test-support/environment.rs"
        ));
    }
}
