//! Process-lifetime run counters bumped at journal appends: metrics read
//! these instead of scanning run history.

use serde_json::Value;
use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap};
use std::sync::{Mutex, PoisonError};

type Counts<K> = BTreeMap<K, u64>;
static COUNTERS: Mutex<(Counts<String>, Counts<&'static str>)> =
    Mutex::new((BTreeMap::new(), BTreeMap::new()));

/// Counts one appended event: the first `run_queued` of a run is an
/// admission for its generator, a terminal event settles one run.
pub(crate) fn observe(kind: &str, event: &Value, first_queued: bool) {
    let mut counters = COUNTERS.lock().unwrap_or_else(PoisonError::into_inner);
    let generator = event.get("generator").and_then(Value::as_str);
    if let (true, Some(generator)) = (first_queued, generator) {
        *counters
            .0
            .entry(generator.split('@').next().unwrap_or("").into())
            .or_default() += 1;
    }
    let status = match (kind, event.get("status").and_then(Value::as_str)) {
        ("run_finished", Some("success")) => "success",
        ("run_finished" | "run_error", _) => "failed",
        ("run_canceled", _) => "canceled",
        ("run_interrupted", _) => "interrupted",
        _ => return,
    };
    *counters.1.entry(status).or_default() += 1;
}

/// Runs admitted per generator id and runs settled per terminal status by
/// this process since start.
pub fn run_counters() -> (Counts<String>, Counts<&'static str>) {
    COUNTERS
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone()
}

/// Selects the bounded generator series from borrowed counts without cloning
/// labels: pinned ids present in the inventory are emitted first in caller
/// order, then the remainder is filled top by count (descending, ties by id
/// ascending). The output never exceeds `limit`.
pub fn select_series<'a, C: Copy + Ord>(
    counts: &'a BTreeMap<String, C>,
    limit: usize,
    pinned: &[String],
) -> Vec<(&'a str, C)> {
    let mut selected = Vec::new();
    for pinned_id in pinned {
        if selected.len() >= limit {
            break;
        }
        if let Some((id, count)) = counts.get_key_value(pinned_id) {
            selected.push((id.as_str(), *count));
        }
    }
    let remaining = limit.saturating_sub(selected.len());
    if remaining == 0 {
        return selected;
    }

    // Keep only the best remaining candidates; the heap's minimum ranking is
    // the worst retained series (lowest count, then greatest id).
    let pinned_ids: BTreeSet<&str> = selected.iter().map(|(id, _)| *id).collect();
    let mut top = BinaryHeap::with_capacity(remaining);
    for (id, count) in counts {
        if pinned_ids.contains(id.as_str()) {
            continue;
        }
        let candidate = Reverse((*count, Reverse(id.as_str())));
        if top.len() < remaining {
            top.push(candidate);
        } else if top.peek().is_some_and(|worst| candidate < *worst) {
            top.pop();
            top.push(candidate);
        }
    }
    let mut rest: Vec<(&str, C)> = top
        .into_iter()
        .map(|Reverse((count, Reverse(id)))| (id, count))
        .collect();
    rest.sort_by(|left, right| right.1.cmp(&left.1).then_with(|| left.0.cmp(right.0)));
    selected.extend(rest);
    selected
}

/// Runs `f` with a bounded view of process counters while holding the counter
/// lock. The returned series borrow generator IDs from the counter map, so a
/// scrape can count/reserve its response and render without cloning label data.
pub fn with_selected_generator_counts<R>(
    limit: usize,
    pinned: &[String],
    f: impl for<'a> FnOnce(&'a [(&'a str, u64)], usize, &'a BTreeMap<&'static str, u64>) -> R,
) -> R {
    let counters = COUNTERS.lock().unwrap_or_else(PoisonError::into_inner);
    let total = counters.0.len();
    let selected = select_series(&counters.0, limit, pinned);
    f(&selected, total, &counters.1)
}
