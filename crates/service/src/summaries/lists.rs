use super::super::run_dirs::{is_regular_file, journal_is_empty};
use super::super::types::ServiceError;
use crate::read_store::{IndexScope, ReadStore, Revision, journal_stamp};
use camino::{Utf8Path, Utf8PathBuf};
use std::collections::BTreeSet;

use super::runs::run_summary_with_seq;
use super::summary::{RunSummary, run_meta_dir};

/// Summaries with their folded `last_seq`, oldest first. Each run reads
/// and folds its journal exactly once; callers project from these pairs
/// instead of re-folding per run.
pub fn list_run_summaries(
    runs_dir: &Utf8Path,
    max_scan_entries: usize,
) -> Result<Vec<(RunSummary, u64)>, ServiceError> {
    if !runs_dir.exists() {
        return Ok(Vec::new());
    }
    let mut summaries = Vec::new();
    let mut scanned = 0_usize;
    for entry in std::fs::read_dir(runs_dir)? {
        let entry = entry?;
        if crate::run_dirs::is_coordination_entry(&entry) {
            continue;
        }
        crate::run_dirs::bump_scan_count(&mut scanned, max_scan_entries)?;
        let path = Utf8PathBuf::from_path_buf(entry.path()).map_err(|path| {
            ServiceError::Invalid(format!("run path is not valid UTF-8: {}", path.display()))
        })?;
        let journal_path = run_meta_dir(&path).join("journal.jsonl");
        if !path.is_dir()
            || crate::run_dirs::fork_admission_pending(&path)?
            || !journal_path.exists()
            || journal_is_empty(&journal_path)?
        {
            continue;
        }
        summaries.push(run_summary_with_seq(&path)?);
    }
    // Chronological order across generators; run_id prefixes never sort
    // globally by time.
    summaries.sort_by(|left, right| {
        left.0
            .started_at
            .cmp(&right.0.started_at)
            .then_with(|| left.0.run_id.cmp(&right.0.run_id))
    });
    Ok(summaries)
}

/// Names of run-candidate directories, bounded by the scan cap. Names alone
/// are enumerated; no per-run file is touched.
fn run_dir_names(
    runs_dir: &Utf8Path,
    cap: usize,
    store: &ReadStore,
) -> Result<BTreeSet<String>, ServiceError> {
    let _ = store;
    let entries = match std::fs::read_dir(runs_dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(BTreeSet::new()),
        Err(error) => return Err(error.into()),
    };
    let (mut names, mut scanned) = (BTreeSet::new(), 0);
    for entry in entries {
        let entry = entry?;
        if crate::run_dirs::is_coordination_entry(&entry) {
            continue;
        }
        crate::run_dirs::bump_scan_count(&mut scanned, cap)?;
        #[cfg(test)]
        store
            .enumerated
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let name = entry
            .file_name()
            .into_string()
            .map_err(|_| ServiceError::Invalid("run path is not UTF-8".into()))?;
        if entry.file_type()?.is_dir() {
            names.insert(name);
        }
    }
    Ok(names)
}

/// Resolved run directory for a list read; `None` when it has no
/// non-empty regular-file journal (not a run yet).
fn listable_run_path(
    runs_dir: &Utf8Path,
    name: &str,
    store: &ReadStore,
) -> Result<Option<Utf8PathBuf>, ServiceError> {
    let path = runs_dir.join(name);
    let journal = run_meta_dir(&path).join("journal.jsonl");
    if crate::run_dirs::fork_admission_pending(&path)?
        || !is_regular_file(&journal)?
        || journal_is_empty(&journal)?
    {
        store.forget_view(&path);
        return Ok(None);
    }
    Ok(Some(path))
}

/// Fresh list view of one run directory; `None` when it has no non-empty
/// regular-file journal (not a run yet).
fn read_run(
    runs_dir: &Utf8Path,
    name: &str,
    store: &ReadStore,
) -> Result<Option<api::RunListItem>, ServiceError> {
    // Comparison-only callers (indexed fast paths) need no stamp; fact
    // publishers use `read_run_stamped` for a handle-bound stamp.
    match listable_run_path(runs_dir, name, store)? {
        Some(path) => store.list_item(&path).map(Some),
        None => Ok(None),
    }
}

/// Fresh list view stamped with the reading handle's [`Revision`]: `Some`
/// only when the revision carries a file identity, else `None` (always
/// stale). Ordering-fact publishers must use this stamp so an atomic
/// same-ID replacement between the read and publication cannot certify old
/// facts with the new file's stamp.
fn read_run_stamped(
    runs_dir: &Utf8Path,
    name: &str,
    store: &ReadStore,
) -> Result<Option<(api::RunListItem, Option<Revision>)>, ServiceError> {
    match listable_run_path(runs_dir, name, store)? {
        Some(path) => store.list_item_stamped(&path).map(Some),
        None => Ok(None),
    }
}

/// One page of run history. `cursor` is `(started_at, run_id)`.
#[derive(Default)]
pub struct RunPage {
    pub limit: usize,
    pub since: Option<chrono::DateTime<chrono::FixedOffset>>,
    pub cursor: Option<(String, String)>,
    pub state: Option<api::RunStatus>,
    pub generator_id: Option<String>,
    pub descending: bool,
}

impl RunPage {
    pub(crate) fn is_unfiltered(&self) -> bool {
        self.state.is_none() && self.generator_id.is_none() && self.since.is_none()
    }
}

/// Lists one page ordered by `(started_at, run_id)`. Names come from a
/// directory read; per-run ordering facts are remembered in `store`, so a
/// warm request re-reads only the runs it examines to fill the page (fresh
/// revision and invalidation checks), and fails if one of those is corrupt.
pub(crate) fn list_items_page(
    runs_dir: &Utf8Path,
    cap: usize,
    store: &ReadStore,
    page: &RunPage,
) -> Result<api::RunListResponse, ServiceError> {
    census_page(
        runs_dir,
        cap,
        store,
        page,
        Census::Exclusive { rebuild: false },
    )
}

/// Exclusive, unfiltered pages may use bounded membership, but every candidate
/// still passes the normal fresh read, including the lookahead row.
pub(crate) fn indexed_items_page(
    runs_dir: &Utf8Path,
    cap: usize,
    store: &ReadStore,
    page: &RunPage,
) -> Result<api::RunListResponse, ServiceError> {
    let lease = crate::run_dirs::try_lock_store_maintenance(runs_dir)?;
    if lease.is_none() {
        store.invalidate_index();
        return census_page(
            runs_dir,
            cap,
            store,
            page,
            Census::Exclusive { rebuild: false },
        );
    }
    indexed_or_census(runs_dir, cap, store, page, IndexScope::Exclusive)
}

pub(crate) fn shared_items_page(
    runs_dir: &Utf8Path,
    cap: usize,
    store: &ReadStore,
    page: &RunPage,
) -> Result<api::RunListResponse, ServiceError> {
    let Some((_lease, generation)) = crate::run_dirs::read_membership(runs_dir)? else {
        // No stable lock: neither reuse cached membership nor publish a census.
        return census_page(runs_dir, cap, store, page, Census::Shared(None));
    };
    let Some(generation) = generation else {
        // Keep the shared lease through this census, but do not trust or publish
        // an index until the durable generation is readable.
        return census_page(runs_dir, cap, store, page, Census::Shared(None));
    };
    let scope = IndexScope::Shared { generation, cap };
    // The shared lease covers both planning and all fresh row reads.
    if page.is_unfiltered() {
        indexed_or_census(runs_dir, cap, store, page, scope)
    } else if let Some(response) = indexed_filtered_page(runs_dir, store, page, scope)? {
        Ok(response)
    } else {
        census_page(runs_dir, cap, store, page, Census::Shared(Some(scope)))
    }
}

fn indexed_filtered_page(
    runs_dir: &Utf8Path,
    store: &ReadStore,
    page: &RunPage,
    scope: IndexScope,
) -> Result<Option<api::RunListResponse>, ServiceError> {
    // A replaced journal keeps its run ID, so serving candidates from the
    // generator bucket alone can miss a run whose stale fact names another
    // generator. Facts inside the queried generator are freshly validated
    // row by row below, which already discovers their replacements (and
    // state-only appends) without a census; replacements outside the queried
    // generator are detected by the background shared rescan, which
    // stamp-validates cached facts and invalidates the index when a stamp
    // moved. Until the next rescan, a shared filtered page may miss an
    // out-of-band same-ID replacement (same staleness bound as shared
    // membership between rescans). A replacement landing mid-walk follows
    // normal concurrent-change paging semantics (it may appear or be missed
    // until a fresh walk, census, or rescan). Per-request work stays
    // page-proportional: no per-request stamp sweep runs here.
    // Bound work under the mutex, even for sparse filters; start by planning
    // no more than one page and its lookahead.
    const BATCH_SIZE: usize = 64;
    let mut count = page.limit.saturating_add(1).min(BATCH_SIZE);
    let revision = store.index_revision();
    let mut cursor = page.cursor.clone();
    let mut items = Vec::new();
    'batches: loop {
        let Some(candidates) = store.filtered_candidates(page, scope, revision, &mut cursor, count)
        else {
            return Ok(None);
        };
        for ((started, name), generator) in candidates {
            if !matches_since(page, &started, &name)? {
                continue;
            }
            let Some(item) = read_run(runs_dir, &name, store)? else {
                return Ok(None);
            };
            if (item.started_at.as_str(), item.generator_id.as_str())
                != (started.as_str(), generator.as_str())
            {
                // Use the census repair path to reorder from fresh facts.
                return Ok(None);
            }
            if page.state.is_none_or(|state| item.state == state) {
                items.push(item);
                if items.len() > page.limit {
                    break 'batches;
                }
            }
        }
        if cursor.is_none() {
            break;
        }
        count = BATCH_SIZE;
    }
    // An empty first page under a generator filter can hide a same-ID
    // replacement whose stale fact names another generator (notably when the
    // secondary order was dropped to budget and the global scan skipped it).
    // Route to the census, which stamp-checks journals before concluding
    // empty; later pages keep the indexed fast path.
    if items.is_empty() && page.cursor.is_none() && page.generator_id.is_some() {
        return Ok(None);
    }
    Ok(store
        .index_is_current(scope, revision)
        .then(|| response(items, page.limit)))
}

fn indexed_or_census(
    runs_dir: &Utf8Path,
    cap: usize,
    store: &ReadStore,
    page: &RunPage,
    scope: IndexScope,
) -> Result<api::RunListResponse, ServiceError> {
    if let Some(keys) = store.candidates(page, scope) {
        let mut items = Vec::new();
        let mut valid = true;
        for (started, name) in keys {
            match read_run(runs_dir, &name, store) {
                Ok(Some(item))
                    if (item.started_at.as_str(), item.run_id.as_str())
                        == (started.as_str(), name.as_str()) =>
                {
                    items.push(item)
                }
                Ok(_) => {
                    valid = false;
                    break;
                }
                Err(ServiceError::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {
                    valid = false;
                    break;
                }
                Err(error) => return Err(error),
            }
        }
        if valid {
            return Ok(response(items, page.limit));
        }
        store.invalidate_index();
        // Replacements must not supply stale ordering facts to the rebuild.
    }
    let census = match scope {
        IndexScope::Exclusive => Census::Exclusive { rebuild: true },
        scope => Census::Shared(Some(scope)),
    };
    census_page(runs_dir, cap, store, page, census)
}

fn response(mut items: Vec<api::RunListItem>, limit: usize) -> api::RunListResponse {
    let next_cursor = (items.len() > limit && limit > 0).then(|| {
        let last = &items[limit - 1];
        format!("{}|{}", last.started_at, last.run_id)
    });
    items.truncate(limit);
    api::RunListResponse { items, next_cursor }
}

enum Census {
    Exclusive { rebuild: bool },
    Shared(Option<IndexScope>),
}

fn matches_since(page: &RunPage, started: &str, name: &str) -> Result<bool, ServiceError> {
    let Some(since) = page.since else {
        return Ok(true);
    };
    let started_at = chrono::DateTime::parse_from_rfc3339(started).map_err(|error| {
        ServiceError::Invalid(format!("run `{name}` has invalid started_at: {error}"))
    })?;
    Ok(started_at >= since)
}

/// Drop facts whose journal revision moved (or was never known) so the
/// caller re-reads them: a replaced journal keeps its run ID but changes
/// file identity, length, or modification time. Metadata only; unchanged
/// runs cost no journal reads.
fn drop_stale_facts(runs_dir: &Utf8Path, facts: &mut crate::read_store::RunFacts) {
    let stale: Vec<String> = facts
        .iter()
        .filter_map(|(name, (_, _, stamp))| match stamp {
            None => Some(name.clone()),
            Some(old) => {
                let current =
                    journal_stamp(&run_meta_dir(&runs_dir.join(name)).join("journal.jsonl"));
                (current.as_ref() != Some(old)).then(|| name.clone())
            }
        })
        .collect();
    for name in stale {
        facts.remove(&name);
    }
}

fn census_page(
    runs_dir: &Utf8Path,
    cap: usize,
    store: &ReadStore,
    page: &RunPage,
    census: Census,
) -> Result<api::RunListResponse, ServiceError> {
    let mut revision = store.index_revision();
    let (names, mut facts, mut rebuild_shared) = match census {
        Census::Shared(Some(scope)) => match store.complete_facts(scope) {
            // The caller holds this generation's shared lease, so a complete
            // index is authoritative without another directory enumeration.
            Some((index_revision, facts)) => {
                revision = index_revision;
                (None, facts, false)
            }
            None => {
                let names = run_dir_names(runs_dir, cap, store)?;
                store.prune(runs_dir, &names.iter().map(String::as_str).collect());
                let facts = store.known_facts(Some(scope));
                (Some(names), facts, true)
            }
        },
        Census::Exclusive { .. } => {
            let names = run_dir_names(runs_dir, cap, store)?;
            store.prune(runs_dir, &names.iter().map(String::as_str).collect());
            (Some(names), store.known_facts(None), false)
        }
        Census::Shared(None) => {
            let names = run_dir_names(runs_dir, cap, store)?;
            store.prune(runs_dir, &names.iter().map(String::as_str).collect());
            (Some(names), Default::default(), false)
        }
    };
    if let Some(names) = names {
        facts.retain(|name, _| names.contains(name));
        drop_stale_facts(runs_dir, &mut facts);
        for name in &names {
            if !facts.contains_key(name)
                && let Some((item, stamp)) = read_run_stamped(runs_dir, name, store)?
            {
                facts.insert(item.run_id, (item.started_at, item.generator_id, stamp));
            }
        }
    } else if let Some(want) = page.generator_id.as_deref() {
        // Complete-index fast path: a same-ID replacement may have moved a
        // run into (or out of) this generator while its stale fact still
        // matches (or hides it), so the cached facts cannot prove the
        // filtered set. Refresh from metadata before trusting them:
        // stamp-sweep, enumerate, prune, and refill missing facts exactly
        // like the directory path above. Unchanged runs cost only stats,
        // never journal reads.
        let live = run_dir_names(runs_dir, cap, store)?;
        store.prune(runs_dir, &live.iter().map(String::as_str).collect());
        facts.retain(|name, _| live.contains(name));
        let before = facts.len();
        drop_stale_facts(runs_dir, &mut facts);
        let mut changed = facts.len() != before;
        for name in &live {
            if !facts.contains_key(name)
                && let Some((item, stamp)) = read_run_stamped(runs_dir, name, store)?
            {
                facts.insert(item.run_id, (item.started_at, item.generator_id, stamp));
                changed = true;
            }
        }
        if changed {
            rebuild_shared = true;
        }
        let any_match = facts.iter().any(|(name, (started, generator, _))| {
            generator == want
                && page.cursor.as_ref().is_none_or(|(at, id)| {
                    let key = (started.as_str(), name.as_str());
                    let cursor = (at.as_str(), id.as_str());
                    if page.descending {
                        key < cursor
                    } else {
                        key > cursor
                    }
                })
        });
        if !any_match {
            // Still no match after the refresh: the ordered scan below
            // concludes empty, as today.
        }
    }
    'order: loop {
        let mut ordered: Vec<_> = facts
            .iter()
            .filter(|(name, (started, generator, _))| {
                page.generator_id
                    .as_deref()
                    .is_none_or(|want| want == generator)
                    && page.cursor.as_ref().is_none_or(|(at, id)| {
                        let key = (started.as_str(), name.as_str());
                        let cursor = (at.as_str(), id.as_str());
                        if page.descending {
                            key < cursor
                        } else {
                            key > cursor
                        }
                    })
            })
            .map(|(name, (started, generator, _))| {
                (started.clone(), name.clone(), generator.clone())
            })
            .collect();
        ordered.sort();
        if page.descending {
            ordered.reverse();
        }
        let mut items = Vec::new();
        for (started, name, generator) in &ordered {
            if !matches_since(page, started, name)? {
                continue;
            }
            let Some((item, stamp)) = read_run_stamped(runs_dir, name, store)? else {
                facts.remove(name);
                rebuild_shared = true;
                continue;
            };
            if (&item.started_at, &item.generator_id) != (started, generator) {
                // The journal was replaced: order again from what was read,
                // stamped with the handle that read it.
                facts.insert(item.run_id, (item.started_at, item.generator_id, stamp));
                rebuild_shared = true;
                continue 'order;
            }
            if page.state.is_none_or(|state| item.state == state) {
                items.push(item);
                if items.len() > page.limit {
                    break;
                }
            }
        }
        match census {
            Census::Exclusive { rebuild } => store.rebuild_index(
                facts,
                revision,
                (rebuild || store.has_complete_index(IndexScope::Exclusive))
                    .then_some(IndexScope::Exclusive),
            ),
            Census::Shared(Some(scope)) if rebuild_shared => {
                store.rebuild_index(facts, revision, Some(scope));
            }
            Census::Shared(Some(scope)) if !store.has_complete_index(scope) => {
                // Another local reader invalidated the cached facts while this
                // page was being assembled; recensus under the held lease.
                return census_page(runs_dir, cap, store, page, Census::Shared(Some(scope)));
            }
            Census::Shared(Some(_)) | Census::Shared(None) => {}
        }
        return Ok(response(items, page.limit));
    }
}
