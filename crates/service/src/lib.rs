/// Provider runtime consumed by both direct service creation and server preflight.
pub use llm::LlmRuntime;
pub mod package;
mod run_package;
pub use package::{
    ArtifactZipLimits, DEFAULT_PACKAGE_MAX_ARCHIVE_BYTES, DEFAULT_PACKAGE_MAX_BYTES,
    DEFAULT_PACKAGE_MAX_ENTRIES, DEFAULT_PACKAGE_MAX_METADATA_BYTES, PackageLimits,
};

mod artifacts;
mod effects;
mod event_reader;
mod file_info;
pub use engine::metrics_index::Lease as MetricsIndexLease;
pub use engine::{select_series, with_selected_generator_counts};
pub use event_reader::{
    EVENT_BATCH_BYTES, EVENT_BATCH_COUNT, EventBatch, EventCursor, MetricsPendingRuns,
};
mod catalog;
mod idempotency_refs;
mod invalidation;
pub use idempotency_refs::MAX_IDEMPOTENCY_FILE_BYTES;
pub use invalidation::require_run_directory;
mod continuation;
#[doc(hidden)]
pub use continuation::ContinuationRefusal;
mod fork_commit;
mod fork_plan;
#[doc(hidden)]
pub use fork_plan::{ForkFileObservation, ForkPlanBinding, PreparedForkPlan};
mod lifecycle;
pub use lifecycle::PreparedMcpAuthorization;
mod queue;
mod read_store;
pub use read_store::with_acceptance_guard;
mod run_dirs;
mod run_refs;
mod runs_api;
mod summaries;
mod types;

pub use artifacts::*;
pub use run_dirs::*;
pub use summaries::*;
pub use types::*;

/// Verified direct identity for synthetic journals in service and consumer tests.
#[cfg(any(test, feature = "test-hooks", feature = "test-probe"))]
#[doc(hidden)]
pub static DIRECT_FIXTURE: std::sync::LazyLock<contract::Contract> =
    std::sync::LazyLock::new(|| {
        let path = camino::Utf8Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../fixtures/generators/hello-template");
        contract::Contract::load_with_operational_limits(
            &path,
            &policy::OperationalLimits::default(),
        )
        .expect("hello-template contract")
    });

/// Whole-store reads that production never makes (it reads bounded pages and
/// size-capped bodies); tests use them as oracles.
#[cfg(any(test, feature = "test-hooks"))]
#[doc(hidden)]
mod census {
    use crate::{LocalService, artifacts::api_internal, runs_api::artifacts::check_json_size};
    use api::{ApiError, RunListItem};

    impl LocalService {
        /// Every run, oldest first; each run is validated.
        pub async fn list_run_items(&self) -> Result<Vec<RunListItem>, ApiError> {
            let page = crate::summaries::RunPage {
                limit: usize::MAX,
                ..Default::default()
            };
            Ok(self.list_run_page(page).await?.items)
        }

        pub async fn artifacts_json(
            &self,
            id: String,
            limits: &crate::package::ArtifactZipLimits,
        ) -> Result<Vec<u8>, ApiError> {
            let (manifest, _) = self
                .artifact_manifest_with_limits(&id, Some(limits))
                .await?;
            bounded_json(&manifest, limits)
        }

        pub async fn snapshot_json(
            &self,
            id: String,
            limits: &crate::package::ArtifactZipLimits,
        ) -> Result<Vec<u8>, ApiError> {
            bounded_json(&self.snapshot_with_limits(id, limits).await?, limits)
        }
    }

    fn bounded_json(
        value: &impl serde::Serialize,
        limits: &crate::package::ArtifactZipLimits,
    ) -> Result<Vec<u8>, ApiError> {
        let limit = limits.effective().max_bytes.unwrap();
        let mut body = crate::artifacts::CountingWriter::new(Vec::new(), Some(limit));
        serde_json::to_writer(&mut body, value).map_err(api_internal)?;
        check_json_size(body.written, limit)?;
        Ok(body.inner)
    }
}

#[cfg(any(test, feature = "test-hooks"))]
#[doc(hidden)]
pub mod denial_settlement_test_hooks {
    use std::sync::Arc;

    tokio::task_local! {
        pub static BEFORE_SETTLE: Option<Arc<dyn Fn() + Send + Sync>>;
    }
}

#[cfg(test)]
pub(crate) mod retention_gc_test_hooks {
    use std::sync::atomic::{AtomicUsize, Ordering};

    pub(crate) static PASSES: AtomicUsize = AtomicUsize::new(0);
    pub(crate) static ATTEMPTS: AtomicUsize = AtomicUsize::new(0);
    pub(crate) static TEST_FAILURE: std::sync::Mutex<Option<String>> = std::sync::Mutex::new(None);
    pub(crate) static TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    pub(crate) fn forced_failure() -> Option<String> {
        TEST_FAILURE.lock().unwrap().clone()
    }

    pub(crate) fn record_attempt() {
        ATTEMPTS.fetch_add(1, Ordering::SeqCst);
    }

    pub(crate) fn record_pass() {
        PASSES.fetch_add(1, Ordering::SeqCst);
    }
}

#[cfg(test)]
#[path = "tests/mod.rs"]
mod tests;

pub use policy::{ElapsedBudgetMode, PreemptionMode, PreemptionQueuePosition};
