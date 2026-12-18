//! Elapsed-budget opening, extracted from `run_inner`.
//!
//! The family covers opening the elapsed episode for active execution (or
//! deriving the wall-clock deadline from the durable start) and computing the
//! run's deadline from the remaining budget.

use super::*;

impl Engine {
    /// Opens the elapsed episode and computes the run deadline for the
    /// current elapsed-budget mode. Active execution recovers the durable
    /// total and opens an episode; wall-clock execution derives the deadline
    /// from the durable start instead.
    pub(super) fn open_elapsed_budget(
        contract: &Contract,
        journal: &JournalWriter,
        replay: &JournalReplay,
        mode: policy::ElapsedBudgetMode,
        episode: &mut Option<crate::engine::elapsed::Episode>,
    ) -> Result<Option<crate::engine::ElapsedClock>, EngineError> {
        if mode == policy::ElapsedBudgetMode::ActiveExecution {
            let total = crate::engine::elapsed::recover(journal, chrono::Utc::now())?;
            let remaining = contract
                .manifest
                .budget
                .max_elapsed_seconds
                .map(|limit| crate::engine::elapsed::remaining(limit, total))
                .transpose()?;
            let opened = crate::engine::elapsed::Episode::open(journal, total)?;
            let deadline = remaining
                .map(|remaining| opened.deadline(remaining))
                .transpose();
            *episode = Some(opened);
            deadline
        } else {
            contract
                .manifest
                .budget
                .max_elapsed_seconds
                .map(|limit_secs| {
                    let (remaining, used) = wall_elapsed(
                        limit_secs,
                        replay.state.budget.started_at.as_deref(),
                        replay.state.execution_started,
                        chrono::Utc::now(),
                    )?;
                    let measured_at = tokio::time::Instant::now();
                    Ok::<_, EngineError>(crate::engine::ElapsedClock {
                        deadline: measured_at + remaining,
                        measured_at,
                        used,
                    })
                })
                .transpose()
        }
    }
}
