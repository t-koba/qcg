//! Rebuildable read views. Execution, approvals and integrity checks read originals.
tokio::task_local! {
    static ACCEPTANCE_GUARD: std::sync::Arc<dyn Send + Sync>;
}
/// Retain a caller-owned acceptance guard through service work, including
/// blocking writers that keep running after cancellation of the calling future.
pub async fn with_acceptance_guard<T>(
    guard: std::sync::Arc<dyn Send + Sync>,
    work: impl std::future::Future<Output = T>,
) -> T {
    ACCEPTANCE_GUARD.scope(guard, work).await
}

use crate::file_info::FileIdentity;
#[cfg(not(windows))]
use crate::file_info::file_identity;
use crate::run_dirs::JournalIdentity;
use crate::summaries::{run_identity_event, status_from_journal, status_name_from_state};
use crate::{LocalService, ServiceError, run_meta_dir};
use api::{ApiError, RunEvent};
use camino::{Utf8Path, Utf8PathBuf};
use engine::RunState;
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::File,
    io::{BufRead, BufReader, Read, Seek},
    sync::{Arc, Mutex},
    time::{Instant, SystemTime},
};

const READ_CONCURRENCY: usize = 8;
pub(crate) type RunFacts = BTreeMap<String, (String, String, Option<Revision>)>;
type RunKey = (String, String);

/// Best-effort revision stamp of the journal at `path`, using the same
/// file-identity mechanism as the read cache (length, modification time,
/// and file identity) so a same-length/same-mtime atomic replacement is
/// still detected. Any failure yields `None` so the caller re-reads
/// instead of trusting a cached fact.
pub(crate) fn journal_stamp(path: &Utf8Path) -> Option<Revision> {
    let file = std::fs::File::open(path.as_std_path()).ok()?;
    Revision::of(&file).ok()
}

/// Test-only hook fired inside the stamped read after the journal has been
/// read from its open handle but before the handle-derived [`Revision`] is
/// handed out for fact publication. It lets a regression test atomically
/// replace the journal in the window where a reopen-based stamp would have
/// certified the old facts with the new file's stamp. Never set outside
/// tests; the hook must not call back into the [`ReadStore`].
#[cfg(test)]
pub(crate) type StampRaceHook = Box<dyn Fn(&Utf8Path) + Send + Sync>;

#[cfg(test)]
pub(crate) static STAMP_RACE_HOOK: std::sync::Mutex<Option<StampRaceHook>> =
    std::sync::Mutex::new(None);

#[cfg(test)]
pub(crate) fn set_stamp_race_hook(hook: Option<StampRaceHook>) {
    *STAMP_RACE_HOOK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = hook;
}

#[cfg(test)]
fn fire_stamp_race_hook(directory: &Utf8Path) {
    let hook = STAMP_RACE_HOOK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if let Some(hook) = hook.as_ref() {
        hook(directory);
    }
}

/// Test-only hook fired in the rescan path between the stamp snapshot
/// ([`ReadStore::begin_stamp_validation`]) and its fenced completion
/// ([`ReadStore::finish_stamp_validation`]). It lets a regression test
/// admit or drop a membership writer inside the window a racy gate/action
/// pair would miss. The hook runs with no cache lock held, so admitting or
/// dropping a writer from it is safe; it must not start another rescan.
#[cfg(test)]
pub(crate) struct RescanRaceHook(Box<dyn Fn() + Send + Sync>);

#[cfg(test)]
impl RescanRaceHook {
    pub(crate) fn new(hook: impl Fn() + Send + Sync + 'static) -> Self {
        Self(Box::new(hook))
    }

    fn fire(&self) {
        (self.0)();
    }
}

#[cfg(test)]
impl std::fmt::Debug for RescanRaceHook {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("RescanRaceHook(..)")
    }
}

// Upper-bound accounting includes collection storage and string capacities,
// rather than assuming a fixed multiple of the serialized JSON length.
fn value_memory(value: &Value) -> usize {
    let children = match value {
        Value::String(value) => value.capacity(),
        Value::Array(values) => {
            values
                .capacity()
                .saturating_mul(std::mem::size_of::<Value>())
                + values.iter().map(value_memory).sum::<usize>()
        }
        Value::Object(values) => values
            .iter()
            .map(|(key, value)| {
                key.capacity()
                    + value_memory(value)
                    + 2 * (std::mem::size_of::<String>()
                        + std::mem::size_of::<Value>()
                        + 8 * std::mem::size_of::<usize>())
            })
            .sum(),
        _ => 0,
    };
    std::mem::size_of::<Value>().saturating_add(children)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Revision {
    len: u64,
    modified: SystemTime,
    identity: Option<FileIdentity>,
}
impl Revision {
    /// Stamp for published ordering facts: `Some` only when the revision
    /// carries a file identity. Identity-less revisions cannot distinguish
    /// an atomic replacement, so callers must treat the facts as always
    /// stale (`None`, the safe existing semantics).
    fn into_stamp(self) -> Option<Revision> {
        self.identity.is_some().then_some(self)
    }
    fn of(file: &File) -> std::io::Result<Self> {
        #[cfg(windows)]
        {
            let (identity, len, modified) = crate::file_info::windows_file_revision(file)?;
            Ok(Self {
                len,
                modified,
                identity,
            })
        }
        #[cfg(not(windows))]
        {
            let meta = file.metadata()?;
            let identity = file_identity(file, &meta)?;
            Ok(Self {
                len: meta.len(),
                modified: meta.modified()?,
                identity,
            })
        }
    }
}

#[derive(Debug, Clone, Default)]
pub(crate) struct RunReadView {
    pub runtime: contract::RuntimeLimits,
    count: usize,
    pub last_started: Option<u64>,
    pub last_queued: Option<u64>,
    pub events: Vec<RunEvent>,
    pub state: RunState,
    offset: u64,
}
#[derive(Debug, Clone)]
enum CachedView {
    Full(Arc<RunReadView>),
    List(api::RunListItem),
}
impl CachedView {
    fn list(&self, directory: &Utf8Path) -> Result<api::RunListItem, ServiceError> {
        let view = match self {
            Self::Full(view) => view,
            Self::List(item) => return Ok(item.clone()),
        };
        let (identity, started) = run_identity_event(directory, &view.events)?;
        let generator = started.generator.split_once('@').map(|(id, _)| id);
        Ok(api::RunListItem {
            invalidation: None,
            run_id: directory.file_name().unwrap().to_owned(),
            state: status_from_journal(status_name_from_state(&view.state))?,
            generator_id: generator.unwrap_or(&started.generator).to_owned(),
            started_at: identity.ts.clone(),
            seq: view.state.last_seq,
        })
    }
}
#[derive(Debug)]
struct Entry {
    revision: Revision,
    /// Fingerprint of the single sidecar read the cached fold resolved its
    /// limits from. A hit requires a present current fingerprint equal to
    /// the stored one; an absent or unreadable sidecar has no fingerprint,
    /// so it never hits and the miss path re-resolves (and refuses by name)
    /// from those same bytes.
    identity: [u8; 32],
    prefix_digest: Option<[u8; 32]>,
    view: CachedView,
    bytes: usize,
    used: Instant,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum IndexScope {
    Exclusive,
    Shared { generation: uuid::Uuid, cap: usize },
}

#[derive(Debug, Default)]
struct Cache {
    views: BTreeMap<Utf8PathBuf, Entry>,
    recency: BTreeMap<(Instant, Utf8PathBuf), ()>,
    bytes: usize,
    full_count: usize,
    facts: RunFacts,
    order: BTreeSet<RunKey>,
    // Only built with a complete shared census; exclusive pages never use it.
    // Dropped alone when only the combined charge exceeds the budget so the
    // complete global order stays warm.
    order_by_generator: Option<BTreeMap<String, BTreeSet<RunKey>>>,
    /// Base global index charge (`facts` + `order`).
    index_bytes: usize,
    /// Secondary per-generator order charge, included in budget accounting.
    gen_index_bytes: usize,
    complete: Option<IndexScope>,
    disabled: bool,
    writers: usize,
    revision: u64,
}
impl Cache {
    fn clear_index(&mut self) {
        self.complete = None;
        self.facts.clear();
        self.order.clear();
        self.order_by_generator = None;
        self.index_bytes = 0;
        self.gen_index_bytes = 0;
    }

    fn clear_generator_order(&mut self) {
        self.order_by_generator = None;
        self.gen_index_bytes = 0;
    }

    fn total_index_bytes(&self) -> usize {
        self.index_bytes.saturating_add(self.gen_index_bytes)
    }

    fn ordered_keys<'a>(
        order: &'a BTreeSet<RunKey>,
        cursor: Option<&RunKey>,
        descending: bool,
    ) -> impl Iterator<Item = &'a RunKey> {
        use std::ops::Bound::{Excluded, Unbounded};
        let bound = cursor.map_or(Unbounded, Excluded);
        let mut range = order.range(if descending {
            (Unbounded, bound)
        } else {
            (bound, Unbounded)
        });
        std::iter::from_fn(move || {
            if descending {
                range.next_back()
            } else {
                range.next()
            }
        })
    }

    fn index_is_current(&self, scope: IndexScope, revision: u64) -> bool {
        self.complete == Some(scope) && self.writers == 0 && self.revision == revision
    }

    fn remove(&mut self, path: &Utf8Path) -> Option<Entry> {
        let entry = self.views.remove(path)?;
        self.recency.remove(&(entry.used, path.to_owned()));
        self.bytes -= entry.bytes;
        self.full_count -= usize::from(matches!(entry.view, CachedView::Full(_)));
        Some(entry)
    }
}
#[derive(Debug)]
pub(crate) struct ReadStore {
    entries: Mutex<Cache>,
    shards: [Mutex<()>; 64],
    max_entries: usize,
    max_bytes: usize,
    pub permits: Arc<tokio::sync::Semaphore>,
    #[cfg(test)]
    pub bytes_read: std::sync::atomic::AtomicU64,
    #[cfg(test)]
    pub applied: std::sync::atomic::AtomicU64,
    #[cfg(test)]
    pub enumerated: std::sync::atomic::AtomicU64,
    #[cfg(test)]
    pub list_reads: std::sync::atomic::AtomicU64,
    #[cfg(test)]
    pub filtered_keys_scanned: std::sync::atomic::AtomicU64,
    /// Test-only rescan seam fired between the stamp snapshot and its
    /// fenced completion. Per instance so parallel tests cannot trip over
    /// each other's hooks. Consumed on fire: at most one rescan observes it.
    #[cfg(test)]
    rescan_hook: std::sync::Mutex<Option<RescanRaceHook>>,
}

/// Outcome of [`ReadStore::begin_stamp_validation`]: the rescan either has
/// nothing to validate, already fenced the index, or must finish the
/// fenced check.
pub(crate) enum StampValidation {
    /// No complete index: the rescan skips validation with no
    /// blocking-work hop and no revision churn.
    NoIndex,
    /// Writers were active at the snapshot, so the complete index was
    /// dropped under the same lock that observed them: no validation
    /// to finish.
    Dropped,
    /// No writers at the snapshot: validate `facts` off-lock, then
    /// complete exactly one fence in
    /// [`ReadStore::finish_stamp_validation`].
    Pending { facts: RunFacts, revision: u64 },
}

impl ReadStore {
    fn lock(&self) -> std::sync::MutexGuard<'_, Cache> {
        self.entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
    pub fn new(max_entries: usize, max_bytes: usize) -> Self {
        Self {
            entries: Mutex::new(Cache::default()),
            shards: std::array::from_fn(|_| Mutex::new(())),
            max_entries,
            max_bytes,
            permits: Arc::new(tokio::sync::Semaphore::new(READ_CONCURRENCY)),
            #[cfg(test)]
            bytes_read: std::sync::atomic::AtomicU64::new(0),
            #[cfg(test)]
            applied: std::sync::atomic::AtomicU64::new(0),
            #[cfg(test)]
            enumerated: std::sync::atomic::AtomicU64::new(0),
            #[cfg(test)]
            list_reads: std::sync::atomic::AtomicU64::new(0),
            #[cfg(test)]
            filtered_keys_scanned: std::sync::atomic::AtomicU64::new(0),
            #[cfg(test)]
            rescan_hook: std::sync::Mutex::new(None),
        }
    }
    pub fn read(&self, directory: &Utf8Path) -> Result<Arc<RunReadView>, ServiceError> {
        match self.read_cached(directory, false)? {
            CachedView::Full(view) => Ok(view),
            CachedView::List(_) => unreachable!(),
        }
    }
    pub fn list_item(&self, directory: &Utf8Path) -> Result<api::RunListItem, ServiceError> {
        Ok(self.list_item_stamped(directory)?.0)
    }
    /// List view stamped with the reading handle's [`Revision`]: `Some`
    /// only when the revision carries a file identity, else `None` (always
    /// stale). Fact publishers must use this stamp so an atomic same-ID
    /// replacement between the read and publication cannot certify old
    /// facts with the new file's stamp.
    pub fn list_item_stamped(
        &self,
        directory: &Utf8Path,
    ) -> Result<(api::RunListItem, Option<Revision>), ServiceError> {
        #[cfg(test)]
        self.list_reads
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let (view, stamp) = self.read_cached_stamped(directory, true)?;
        let mut item = view.list(directory)?;
        item.invalidation = crate::invalidation::read_invalidation(directory)?;
        Ok((item, stamp))
    }
    pub fn invalidate_index(&self) {
        let mut cache = self.lock();
        cache.clear_index();
        cache.revision = cache.revision.wrapping_add(1);
    }
    /// Snapshot the fenced stamp validation under one cache lock. A missing
    /// complete index stays cheap (`NoIndex`); active writers drop the index
    /// under the same lock that observed them (`Dropped`), closing the
    /// gate/action race where a writer admitted and dropped between the gate
    /// and a separate invalidating lock. Otherwise the caller validates the
    /// cloned facts off-lock and finishes the fence in
    /// [`Self::finish_stamp_validation`].
    pub(crate) fn begin_stamp_validation(&self) -> StampValidation {
        let mut cache = self.lock();
        if cache.complete.is_none() {
            return StampValidation::NoIndex;
        }
        if cache.writers != 0 {
            cache.clear_index();
            cache.revision = cache.revision.wrapping_add(1);
            return StampValidation::Dropped;
        }
        StampValidation::Pending {
            facts: cache.facts.clone(),
            revision: cache.revision,
        }
    }

    /// Complete the fenced stamp validation under one cache lock. Stats run
    /// on the snapshot before the lock is taken, so unchanged runs still
    /// cost no journal reads. The index is dropped when a stamp moved (or
    /// was never known), when a writer is active, or when the cache revision
    /// moved since the snapshot: every membership writer brackets its
    /// admission with a revision bump on begin and on drop, so any writer
    /// that overlapped the stats window changes the completion decision even
    /// when it already admitted and dropped. A begin without a later admit
    /// changes no index facts but still invalidates conservatively. No-op
    /// without a complete index, so a concurrent invalidation is never
    /// resurrected and idle rescans stay revision-stable.
    pub(crate) fn finish_stamp_validation(
        &self,
        snapshot: RunFacts,
        revision: u64,
        runs_dir: &Utf8Path,
    ) -> bool {
        let stale = snapshot.iter().any(|(name, (_, _, stamp))| match stamp {
            None => true,
            Some(old) => {
                journal_stamp(&run_meta_dir(&runs_dir.join(name)).join("journal.jsonl")).as_ref()
                    != Some(old)
            }
        });
        let mut cache = self.lock();
        if cache.complete.is_none() {
            return false;
        }
        if stale || cache.writers != 0 || cache.revision != revision {
            cache.clear_index();
            cache.revision = cache.revision.wrapping_add(1);
            true
        } else {
            false
        }
    }

    /// Arm the rescan race seam for the next fenced validation only.
    /// Consumed (cleared) when the rescan fires it, so a set hook cannot
    /// leak into a later rescan even if the test forgets to clear it.
    #[cfg(test)]
    pub(crate) fn set_rescan_race_hook(&self, hook: Option<RescanRaceHook>) {
        *self
            .rescan_hook
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = hook;
    }

    /// Fire the armed rescan hook, if any, with no cache lock held.
    /// Called between [`Self::begin_stamp_validation`] and
    /// [`Self::finish_stamp_validation`].
    #[cfg(test)]
    pub(crate) fn fire_rescan_race_hook(&self) {
        let hook = self
            .rescan_hook
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        if let Some(hook) = hook.as_ref() {
            hook.fire();
        }
    }

    /// Whether any complete index is currently cached, regardless of scope.
    #[cfg(test)]
    pub(crate) fn has_any_complete_index(&self) -> bool {
        self.lock().complete.is_some()
    }
    /// Untracked writers may outlive their caller; only a restart re-enables
    /// membership after rebuilding from authoritative journals.
    pub fn disable_index(&self) {
        let mut cache = self.lock();
        cache.clear_index();
        cache.disabled = true;
        cache.revision = cache.revision.wrapping_add(1);
    }
    pub fn membership_write(self: &Arc<Self>) -> MembershipWrite {
        let mut cache = self.lock();
        cache.writers += 1;
        cache.revision = cache.revision.wrapping_add(1);
        MembershipWrite(self.clone(), false)
    }
    #[cfg(test)]
    pub fn retained_bytes(&self) -> usize {
        let cache = self.lock();
        cache.bytes.saturating_add(cache.total_index_bytes())
    }

    #[cfg(test)]
    pub fn has_generator_order(&self) -> bool {
        self.lock().order_by_generator.is_some()
    }
    pub fn index_revision(&self) -> u64 {
        self.lock().revision
    }
    pub fn known_facts(&self, scope: Option<IndexScope>) -> RunFacts {
        let cache = self.lock();
        if scope.is_none() || cache.complete == scope {
            cache.facts.clone()
        } else {
            BTreeMap::new()
        }
    }
    /// Snapshot facts only when the requested membership generation is complete.
    pub fn complete_facts(&self, scope: IndexScope) -> Option<(u64, RunFacts)> {
        let cache = self.lock();
        (cache.complete == Some(scope) && cache.writers == 0)
            .then(|| (cache.revision, cache.facts.clone()))
    }
    pub fn has_complete_index(&self, scope: IndexScope) -> bool {
        self.lock().complete == Some(scope)
    }
    pub fn index_is_current(&self, scope: IndexScope, revision: u64) -> bool {
        self.lock().index_is_current(scope, revision)
    }
    /// Clone only limit+1 keys using a tree range, never a history scan.
    pub fn candidates(
        &self,
        page: &crate::summaries::RunPage,
        scope: IndexScope,
    ) -> Option<Vec<RunKey>> {
        let cache = self.entries.try_lock().ok()?;
        if cache.complete != Some(scope) || cache.writers != 0 {
            return None;
        }
        Some(
            Cache::ordered_keys(&cache.order, page.cursor.as_ref(), page.descending)
                .take(page.limit.saturating_add(1))
                .cloned()
                .collect(),
        )
    }
    /// Copy a bounded batch without holding the cache mutex during fresh reads.
    /// Resume after the last visited key in the selected order.
    pub fn filtered_candidates(
        &self,
        page: &crate::summaries::RunPage,
        scope: IndexScope,
        revision: u64,
        cursor: &mut Option<RunKey>,
        count: usize,
    ) -> Option<Vec<(RunKey, String)>> {
        let cache = self.lock();
        if !cache.index_is_current(scope, revision) {
            return None;
        }
        if let Some(want) = &page.generator_id {
            if let Some(by_generator) = cache.order_by_generator.as_ref() {
                let Some(order) = by_generator.get(want) else {
                    // No bucket for this generator: fall back to the census
                    // path, which stamp-checks cached facts before concluding
                    // the page is empty. An authoritative empty answer here
                    // would miss a journal replaced at the same run ID.
                    return None;
                };
                let candidates: Vec<_> =
                    Cache::ordered_keys(order, cursor.as_ref(), page.descending)
                        .take(count)
                        .map(|key| (key.clone(), want.clone()))
                        .collect();
                #[cfg(test)]
                self.filtered_keys_scanned.fetch_add(
                    candidates.len() as u64,
                    std::sync::atomic::Ordering::Relaxed,
                );
                *cursor = candidates
                    .last()
                    .filter(|_| candidates.len() == count)
                    .map(|(key, _)| key.clone());
                return Some(candidates);
            }
            // The secondary order was dropped to keep the complete global
            // index within budget: scan and filter the global order instead
            // of re-censusing the directory.
            #[cfg(test)]
            let mut examined = 0usize;
            let mut next = None;
            let mut candidates = Vec::new();
            for (index, key) in
                Cache::ordered_keys(&cache.order, cursor.as_ref(), page.descending).enumerate()
            {
                if index >= count {
                    break;
                }
                #[cfg(test)]
                {
                    examined = index + 1;
                }
                if index + 1 == count {
                    next = Some(key.clone());
                }
                let generator = &cache.facts[&key.1].1;
                if generator == want {
                    candidates.push((key.clone(), generator.clone()));
                }
            }
            #[cfg(test)]
            self.filtered_keys_scanned
                .fetch_add(examined as u64, std::sync::atomic::Ordering::Relaxed);
            *cursor = next;
            return Some(candidates);
        }
        let candidates: Vec<_> =
            Cache::ordered_keys(&cache.order, cursor.as_ref(), page.descending)
                .take(count)
                .map(|key| {
                    let generator = &cache.facts[&key.1].1;
                    (key.clone(), generator.clone())
                })
                .collect();
        #[cfg(test)]
        self.filtered_keys_scanned.fetch_add(
            candidates.len() as u64,
            std::sync::atomic::Ordering::Relaxed,
        );
        *cursor = candidates
            .last()
            .filter(|_| candidates.len() == count)
            .map(|(key, _)| key.clone());
        Some(candidates)
    }
    fn retain_fact(
        &self,
        cache: &mut Cache,
        name: String,
        fact: (String, String, Option<Revision>),
    ) -> bool {
        let tracks_generators = cache.order_by_generator.is_some();
        if let Some((old_name, (started, generator, _))) = cache.facts.remove_entry(&name) {
            cache.index_bytes = cache
                .index_bytes
                .saturating_sub(Self::base_bytes(&old_name, &started, &generator));
            if tracks_generators {
                cache.gen_index_bytes = cache
                    .gen_index_bytes
                    .saturating_sub(Self::gen_bytes(&old_name, &started, &generator));
            }
            let key = (started, old_name);
            cache.order.remove(&key);
            if let Some(order) = &mut cache.order_by_generator
                && let Some(keys) = order.get_mut(&generator)
            {
                keys.remove(&key);
                if keys.is_empty() {
                    order.remove(&generator);
                }
            }
        }
        let base = Self::base_bytes(&name, &fact.0, &fact.1);
        // The base global index must fit on its own; only then is the global
        // order worth keeping. Clearing both indexes stays reserved for this
        // case and for explicit invalidation.
        if cache.index_bytes.saturating_add(base) > self.max_bytes {
            cache.clear_index();
            return false;
        }
        if tracks_generators {
            let secondary = Self::gen_bytes(&name, &fact.0, &fact.1);
            if cache
                .bytes
                .saturating_add(cache.total_index_bytes())
                .saturating_add(base)
                .saturating_add(secondary)
                > self.max_bytes
            {
                // Only the combined charge overflows: drop the secondary
                // order and keep the complete global facts/order warm.
                cache.clear_generator_order();
            }
        }
        let tracks_generators = cache.order_by_generator.is_some();
        let bytes = base.saturating_add(if tracks_generators {
            Self::gen_bytes(&name, &fact.0, &fact.1)
        } else {
            0
        });
        while cache
            .bytes
            .saturating_add(cache.total_index_bytes())
            .saturating_add(bytes)
            > self.max_bytes
        {
            let ((_, oldest), _) = cache.recency.pop_first().unwrap();
            cache.remove(&oldest);
        }
        cache.index_bytes = cache.index_bytes.saturating_add(base);
        let key = (fact.0.clone(), name.clone());
        if let Some(order) = &mut cache.order_by_generator {
            let secondary = Self::gen_bytes(&name, &fact.0, &fact.1);
            order.entry(fact.1.clone()).or_default().insert(key.clone());
            cache.gen_index_bytes = cache.gen_index_bytes.saturating_add(secondary);
        }
        cache.order.insert(key);
        cache.facts.insert(name, fact);
        true
    }
    fn base_bytes(name: &String, started: &String, generator: &String) -> usize {
        // Cloned strings plus a conservative allowance for both tree nodes,
        // including sparsely occupied roots and allocation overhead.
        let key_bytes = name.len() + started.len();
        name.capacity() + started.capacity() + generator.capacity() + key_bytes + 2048
    }
    fn gen_bytes(name: &str, started: &str, generator: &str) -> usize {
        // Charge each generator key for a full bucket even when it shares one.
        name.len() + started.len() + generator.len() + 2048
    }
    pub fn rebuild_index(&self, facts: RunFacts, revision: u64, complete: Option<IndexScope>) {
        let Ok(mut cache) = self.entries.try_lock() else {
            return;
        };
        if cache.revision != revision || cache.writers != 0 {
            return;
        }
        // An in-flight scan must not splice batches from before and after a rebuild.
        cache.revision = cache.revision.wrapping_add(1);
        cache.clear_index();
        if !cache.disabled && matches!(complete, Some(IndexScope::Shared { .. })) {
            cache.order_by_generator = Some(BTreeMap::new());
        }
        for (name, fact) in facts {
            if !self.retain_fact(&mut cache, name, fact) {
                return;
            }
        }
        if !cache.disabled {
            cache.complete = complete;
        }
    }
    pub fn forget_view(&self, directory: &Utf8Path) {
        self.lock()
            .remove(&run_meta_dir(directory).join("journal.jsonl"));
    }
    // Prune only after a complete successful enumeration.
    pub fn prune(&self, root: &Utf8Path, live: &BTreeSet<&str>) {
        let mut entries = self.lock();
        let dead: Vec<_> = entries
            .views
            .keys()
            .filter(|path| {
                let dir = path.parent().unwrap().parent().unwrap();
                dir.parent() == Some(root) && !live.contains(dir.file_name().unwrap())
            })
            .cloned()
            .collect();
        for path in dead {
            entries.remove(&path);
        }
    }
    fn read_cached(&self, directory: &Utf8Path, list: bool) -> Result<CachedView, ServiceError> {
        Ok(self.read_cached_stamped(directory, list)?.0)
    }
    /// Read the journal through one open handle and stamp the view with
    /// that handle's [`Revision`], so published ordering facts stay
    /// associated with the file that was actually read.
    fn read_cached_stamped(
        &self,
        directory: &Utf8Path,
        list: bool,
    ) -> Result<(CachedView, Option<Revision>), ServiceError> {
        let (view, revision) = self.read_cached_inner(directory, list)?;
        #[cfg(test)]
        fire_stamp_race_hook(directory);
        Ok((view, revision.into_stamp()))
    }
    /// Resolve the runtime limits from the sidecar record. Old form:
    /// `journal.jsonl` only, with the identity only inside the first identity
    /// event. New form: `journal-identity.json` beside `journal.jsonl`,
    /// written atomically by the engine writer before the first append;
    /// operations add the record to existing runs from the first identity
    /// event before installing this build. A run without a valid record is
    /// the pre-sidecar form and is refused by name. A valid record whose
    /// pinned package or recorded contract no longer verifies is refused as
    /// well: reads never fall back to default limits.
    /// One bounded nofollow read of the sidecar per cached read feeds both
    /// the cache fingerprint and limit resolution, so the two can never
    /// observe different sidecar states. The read uses the same 1MiB bound
    /// as the writer; a missing, unreadable, or oversized record yields no
    /// bytes, which has no fingerprint and refuses by name on the miss path.
    fn read_identity_bytes(run_dir: &Utf8Path) -> Option<Vec<u8>> {
        files::read_nofollow_bounded(
            &run_meta_dir(run_dir).join(engine::JOURNAL_IDENTITY_FILE),
            Some(engine::JOURNAL_IDENTITY_MAX_BYTES),
        )
        .ok()
    }
    fn identity_fingerprint(bytes: &[u8]) -> [u8; 32] {
        use sha2::Digest as _;
        sha2::Sha256::digest(bytes).into()
    }
    fn resolve_runtime_from_bytes(
        run_dir: &Utf8Path,
        bytes: Option<&[u8]>,
    ) -> Result<contract::RuntimeLimits, ServiceError> {
        let Some(bytes) = bytes else {
            return Err(ServiceError::Invalid(
                crate::run_dirs::JOURNAL_IDENTITY_REFUSAL.into(),
            ));
        };
        let identity = JournalIdentity::parse(bytes)?;
        let contract = match identity.package_sha256.as_deref() {
            Some(package) => crate::run_package::load_identity(
                run_dir,
                Some(package),
                Some(identity.contract_sha256.as_str()),
            )?,
            None => {
                let generator_path = Utf8Path::new(&identity.generator_path);
                if !generator_path.is_absolute() {
                    return Err(ServiceError::Invalid(
                        "recorded direct generator contract path is not absolute; refusing read under default limits".into(),
                    ));
                }
                let contract = contract::Contract::load(generator_path).map_err(|error| {
                    ServiceError::Invalid(format!(
                        "recorded generator contract is missing or invalid: {error}"
                    ))
                })?;
                if contract.sha256 != identity.contract_sha256 {
                    return Err(ServiceError::Invalid(
                        "recorded generator contract changed: digest mismatch; refusing read under default limits".into(),
                    ));
                }
                contract
            }
        };
        Ok(contract.manifest.runtime)
    }
    pub(crate) fn resolve_runtime(
        run_dir: &Utf8Path,
    ) -> Result<contract::RuntimeLimits, ServiceError> {
        let bytes = Self::read_identity_bytes(run_dir);
        Self::resolve_runtime_from_bytes(run_dir, bytes.as_deref())
    }
    pub(crate) fn resolve_journal_limits(
        run_dir: &Utf8Path,
    ) -> Result<engine::JournalLimits, ServiceError> {
        Ok(engine::JournalLimits::from(&Self::resolve_runtime(
            run_dir,
        )?))
    }
    fn read_cached_inner(
        &self,
        directory: &Utf8Path,
        list: bool,
    ) -> Result<(CachedView, Revision), ServiceError> {
        use std::hash::{Hash, Hasher};
        let path = run_meta_dir(directory).join("journal.jsonl");
        let mut hash = std::collections::hash_map::DefaultHasher::new();
        path.hash(&mut hash);
        let _flight = self.shards[hash.finish() as usize % self.shards.len()]
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut file = File::open(&path)?;
        let revision = Revision::of(&file)?;
        // The single sidecar read for this cached read: the same bytes feed
        // the cache fingerprint and, on a miss, limit resolution.
        let sidecar = Self::read_identity_bytes(directory);
        let identity_fp: Option<[u8; 32]> = sidecar
            .as_ref()
            .map(|bytes| Self::identity_fingerprint(bytes));
        let prior = {
            let mut entries = self.lock();
            if let Some(entry) = entries.views.get(&path)
                && revision.identity.is_some()
                && entry.revision == revision
                && Some(entry.identity) == identity_fp
                && (list || matches!(entry.view, CachedView::Full(_)))
            {
                if list && matches!(entry.view, CachedView::Full(_)) {
                    let old_bytes = entry.bytes;
                    let item = entry.view.list(directory)?;
                    let bytes = item.run_id.capacity()
                        + item.generator_id.capacity()
                        + item.started_at.capacity()
                        + 2 * path.as_str().len()
                        + std::mem::size_of::<Entry>()
                        + 256;
                    entries.bytes = entries.bytes - old_bytes + bytes;
                    entries.full_count -= 1;
                    let entry = entries.views.get_mut(&path).unwrap();
                    entry.bytes = bytes;
                    entry.prefix_digest = None;
                    entry.view = CachedView::List(item);
                }
                let entry = entries.views.get_mut(&path).unwrap();
                let old = entry.used;
                let used = Instant::now();
                entry.used = used;
                let view = entry.view.clone();
                entries.recency.remove(&(old, path.clone()));
                entries.recency.insert((used, path.clone()), ());
                return Ok((view, revision));
            }
            entries.remove(&path)
        };
        let runtime = Self::resolve_runtime_from_bytes(directory, sidecar.as_deref())?;
        let limits = engine::JournalLimits::from(&runtime);
        // Limit resolution succeeded, so the single sidecar read above hit:
        // a stored entry always carries a fingerprint, and only `Some`
        // equals `Some` on the hit path above.
        let stored_fp =
            identity_fp.expect("successful limit resolution implies a readable sidecar read");
        if revision.len > limits.max_total_bytes.unwrap_or(usize::MAX) as u64 {
            return Err(ServiceError::Invalid(
                "run journal exceeds byte limit".into(),
            ));
        }
        // Unix identity makes growth a candidate append.
        // Other platforms rebuild rather than guess replacement semantics.
        use sha2::Digest as _;
        let mut view = RunReadView::default();
        let mut prefix_hash = sha2::Sha256::new();
        if let Some(entry) = prior
            && let CachedView::Full(prior_view) = entry.view
            && cfg!(unix)
            && entry.revision.identity == revision.identity
            && Some(entry.identity) == identity_fp
            && revision.len > entry.revision.len
            && let Some(expected_digest) = entry.prefix_digest.as_ref()
        {
            // Inode and growth do not prove the prefix; verify it before resuming the fold.
            file.seek(std::io::SeekFrom::Start(0))?;
            let mut actual_hash = sha2::Sha256::new();
            let mut remaining = entry.revision.len;
            let mut buffer = [0u8; 8192];
            while remaining > 0 {
                let limit = remaining.min(buffer.len() as u64) as usize;
                let count = file.read(&mut buffer[..limit])?;
                if count == 0 {
                    break;
                }
                actual_hash.update(&buffer[..count]);
                #[cfg(test)]
                self.bytes_read
                    .fetch_add(count as u64, std::sync::atomic::Ordering::Relaxed);
                remaining -= count as u64;
            }
            if remaining == 0 && actual_hash.clone().finalize()[..] == expected_digest[..] {
                view = Arc::unwrap_or_clone(prior_view);
                prefix_hash = actual_hash;
            }
        }
        view.runtime = runtime;
        file.seek(std::io::SeekFrom::Start(view.offset))?;
        let mut reader = BufReader::new(file.take(revision.len - view.offset));
        let mut terminated = true;
        loop {
            let mut line = Vec::new();
            let count = (&mut reader)
                .take(
                    limits
                        .max_event_bytes
                        .unwrap_or(usize::MAX)
                        .saturating_add(2) as u64,
                )
                .read_until(b'\n', &mut line)?;
            #[cfg(test)]
            self.bytes_read
                .fetch_add(count as u64, std::sync::atomic::Ordering::Relaxed);
            if count == 0 {
                break;
            }
            prefix_hash.update(&line);
            let has_newline = line.last() == Some(&b'\n');
            let body_len = line.len() - usize::from(has_newline);
            if body_len > limits.max_event_bytes.unwrap_or(usize::MAX) {
                return Err(ServiceError::Invalid(
                    "run journal event exceeds byte limit".into(),
                ));
            }
            // Even a complete JSON value or whitespace tail can change meaning
            // after an append. Only LF-terminated views are safe to cache.
            terminated = has_newline;
            let body = &line[..body_len];
            if body.iter().all(u8::is_ascii_whitespace) {
                view.offset += count as u64;
                continue;
            }
            if view.count >= limits.max_event_count.unwrap_or(usize::MAX) {
                return Err(ServiceError::Invalid(
                    "run journal exceeds event count limit".into(),
                ));
            }
            let value: Value = match serde_json::from_slice(body) {
                Ok(value) => value,
                Err(error) if !has_newline && error.is_eof() && reader.fill_buf()?.is_empty() => {
                    break;
                }
                Err(error) => return Err(error.into()),
            };
            let event = RunEvent::from_flat(&value).map_err(ServiceError::Invalid)?;
            view.state.apply(&value).map_err(ServiceError::invalid)?;
            #[cfg(test)]
            self.applied
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            view.offset += count as u64;
            view.count += 1;
            match event.kind.as_str() {
                "run_started" => view.last_started = Some(event.seq),
                "run_queued" => view.last_queued = Some(event.seq),
                _ => {}
            }
            if matches!(
                event.kind.as_str(),
                "run_started" | "run_queued" | "run_resumed"
            ) || api::is_terminal_event_kind(&event.kind)
            {
                view.events
                    .retain(|prior| !api::is_terminal_event_kind(&prior.kind));
            }
            let identity = matches!(event.kind.as_str(), "run_started" | "run_queued");
            if identity
                && view
                    .events
                    .iter()
                    .any(|prior| matches!(prior.kind.as_str(), "run_started" | "run_queued"))
            {
                continue;
            }
            // Retained for pricing coverage: billed-but-zero charges
            // (unknown, never free) and conservatively settled cache-split
            // estimates (exact-or-higher, never exact). One representative
            // per provider/model bounds retention; any single retained
            // estimate degrades `run_cost_metrics.priced`, and any billed
            // call the contract cannot price degrades it through
            // `pricing_covered`.
            let coverage_relevant = match &event.data {
                api::RunEventData::LlmCall(call)
                    if (call.tokens.input.saturating_add(call.tokens.output) > 0
                        && call.cost_microusd == 0)
                        || call.cost_estimated =>
                {
                    !view.events.iter().any(|prior| {
                        matches!(&prior.data,
                        api::RunEventData::LlmCall(old) if old.provider == call.provider && old.model == call.model)
                    })
                }
                api::RunEventData::LlmRouteFailed(failed)
                    if failed.cost_estimated && failed.cost_microusd.is_some() =>
                {
                    !view.events.iter().any(|prior| {
                        matches!(&prior.data,
                        api::RunEventData::LlmRouteFailed(old) if old.provider == failed.provider && old.model == failed.model)
                    })
                }
                _ => false,
            };
            if identity || api::is_terminal_event_kind(&event.kind) || coverage_relevant {
                view.events.push(event);
            }
        }
        // Large views are returned without retention; parser buffers and
        // original journal sizes have separate bounds.
        let state_bytes = serde_json::to_vec(&view.state)?.len();
        if state_bytes > policy::DEFAULT_MAX_STATE_BYTES {
            return Err(ServiceError::Invalid("run state exceeds byte limit".into()));
        }
        let complete = terminated && view.offset == revision.len;
        let view = CachedView::Full(Arc::new(view));
        let (view, payload_bytes) = if list {
            let item = view.list(directory)?;
            let bytes =
                item.run_id.capacity() + item.generator_id.capacity() + item.started_at.capacity();
            (CachedView::List(item), bytes)
        } else {
            let CachedView::Full(full) = &view else {
                unreachable!()
            };
            let bytes = value_memory(&serde_json::to_value(&full.state)?)
                + value_memory(&serde_json::to_value(&full.events)?)
                + std::mem::size_of::<RunReadView>();
            (view, bytes)
        };
        // Both variants share this charge and LRU. Compact entry count is
        // bounded by the byte budget, not the active-run tracking limit.
        let bytes = payload_bytes + 2 * path.as_str().len() + std::mem::size_of::<Entry>() + 256;
        if complete && bytes <= self.max_bytes && (list || self.max_entries > 0) {
            let mut entries = self.lock();
            while !entries.views.is_empty()
                && ((!list && entries.full_count >= self.max_entries)
                    || entries
                        .bytes
                        .saturating_add(entries.total_index_bytes())
                        .saturating_add(bytes)
                        > self.max_bytes)
            {
                let ((_, oldest), _) = entries.recency.pop_first().unwrap();
                entries.remove(&oldest);
            }
            if entries
                .bytes
                .saturating_add(entries.total_index_bytes())
                .saturating_add(bytes)
                > self.max_bytes
            {
                return Ok((view, revision));
            }
            let used = Instant::now();
            entries.bytes += bytes;
            entries.full_count += usize::from(!list);
            entries.recency.insert((used, path.clone()), ());
            entries.views.insert(
                path,
                Entry {
                    revision: revision.clone(),
                    identity: stored_fp,
                    prefix_digest: (!list).then(|| prefix_hash.finalize().into()),
                    view: view.clone(),
                    bytes,
                    used,
                },
            );
        }
        Ok((view, revision))
    }
}

/// Admission membership barrier spanning async preparation and cancellation.
/// Dropping an unfinished writer invalidates any previous complete index.
pub(crate) struct MembershipWrite(Arc<ReadStore>, bool);
impl MembershipWrite {
    pub fn admitted(&mut self, directory: &Utf8Path) {
        match self.0.list_item_stamped(directory) {
            Ok((item, stamp)) => {
                let mut cache = self.0.lock();
                self.0.retain_fact(
                    &mut cache,
                    item.run_id,
                    (item.started_at, item.generator_id, stamp),
                );
                self.1 = true;
            }
            Err(_) => self.0.invalidate_index(),
        }
    }
}
impl Drop for MembershipWrite {
    fn drop(&mut self) {
        let mut cache = self.0.lock();
        cache.writers -= 1;
        if !self.1 {
            cache.complete = None;
        }
        cache.revision = cache.revision.wrapping_add(1);
    }
}

impl LocalService {
    /// Safety decisions verify originals, with the same blocking-work bound
    /// as observation reads. Callers retain their execution/journal authority.
    pub(crate) async fn authoritative_state(
        &self,
        directory: &Utf8Path,
    ) -> Result<RunState, ServiceError> {
        #[cfg(test)]
        crate::tests::cancel_observation::fail_observation(directory, "fold")?;
        let directory = directory.to_owned();
        self.blocking_work(move || {
            crate::summaries::fold_run_journal(&directory).map_err(ServiceError::journal)
        })
        .await
    }

    /// Fold an existing run and retain the same budget for its settlement writer.
    pub(crate) async fn settlement_state(
        &self,
        directory: &Utf8Path,
    ) -> Result<(RunState, engine::JournalLimits), ServiceError> {
        #[cfg(test)]
        crate::tests::cancel_observation::fail_observation(directory, "fold")?;
        let directory = directory.to_owned();
        self.blocking_work(move || {
            let path = run_meta_dir(&directory).join("journal.jsonl");
            let limits = match ReadStore::resolve_journal_limits(&directory) {
                Ok(limits) => limits,
                Err(error) => {
                    // A vanished or not-yet-admitted directory is not a pre-sidecar run.
                    if crate::run_dirs::journal_is_empty(&path)? {
                        return Err(std::io::Error::from(std::io::ErrorKind::NotFound).into());
                    }
                    // Discovery can only warn and skip unreadable orphans. Name the
                    // refusal without logging journal-controlled error text.
                    tracing::warn!(
                        diagnostic_code = "journal_identity_refused",
                        operation = "resolve_journal_limits",
                        object = %policy::sanitize_diagnostic_value(path.as_str()),
                        "{}", crate::run_dirs::JOURNAL_IDENTITY_REFUSAL
                    );
                    return Err(error);
                }
            };
            let state =
                RunState::fold_journal_with_limits(&path, limits).map_err(ServiceError::journal)?;
            Ok((state, limits))
        })
        .await
    }

    pub(crate) async fn blocking_work<T: Send + 'static>(
        &self,
        read: impl FnOnce() -> Result<T, ServiceError> + Send + 'static,
    ) -> Result<T, ServiceError> {
        let permit = self
            .inner
            .read_store
            .permits
            .clone()
            .acquire_owned()
            .await
            .map_err(ServiceError::invalid)?;
        let guard = ACCEPTANCE_GUARD.try_with(Clone::clone).ok();
        tokio::task::spawn_blocking(move || {
            let _guard = guard;
            let _permit = permit;
            read()
        })
        .await
        .map_err(ServiceError::invalid)?
    }

    pub(crate) async fn blocking_read<T: Send + 'static>(
        &self,
        read: impl FnOnce() -> Result<T, ServiceError> + Send + 'static,
    ) -> Result<T, ApiError> {
        self.blocking_work(read).await.map_err(ApiError::from)
    }
    pub(crate) async fn read_view(
        &self,
        directory: Utf8PathBuf,
    ) -> Result<Arc<RunReadView>, ApiError> {
        let store = self.inner.read_store.clone();
        self.blocking_read(move || store.read(&directory)).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::Ordering;
    #[tokio::test]
    async fn cancelled_acceptance_retains_guard_until_blocking_writer_exits() {
        struct Guard(Option<tokio::sync::oneshot::Sender<()>>);
        impl Drop for Guard {
            fn drop(&mut self) {
                let _ = self.0.take().unwrap().send(());
            }
        }
        let root = crate::tests::support::TempGuard(crate::tests::support::temp_run_dir(
            "acceptance-guard",
        ));
        let service = crate::tests::support::test_service(vec![], root.0.clone());
        let (dropped, mut observed_drop) = tokio::sync::oneshot::channel();
        let (entered, observed_entry) = tokio::sync::oneshot::channel();
        let (release, blocked) = std::sync::mpsc::channel();
        let task = tokio::spawn(with_acceptance_guard(
            Arc::new(Guard(Some(dropped))),
            async move {
                service
                    .blocking_work(move || {
                        entered.send(()).unwrap();
                        blocked.recv().unwrap();
                        Ok(())
                    })
                    .await
            },
        ));
        observed_entry.await.unwrap();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert!(matches!(
            observed_drop.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        ));
        release.send(()).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), observed_drop)
            .await
            .unwrap()
            .unwrap();
    }

    fn journal() -> (Utf8PathBuf, engine::JournalWriter) {
        let directory = Utf8PathBuf::from_path_buf(std::env::temp_dir())
            .unwrap()
            .join(format!("qcg-read-{}", uuid::Uuid::now_v7()));
        journal_at(directory)
    }
    /// Direct-identity fixture: the sidecar records a real generator package
    /// with a matching digest, so limit resolution loads that contract. The
    /// package lives inside the run directory and is cleaned with it.
    fn direct_fixture_generator(run_dir: &Utf8Path) -> (Utf8PathBuf, String) {
        let dir = run_dir.join("direct-generator");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join(contract::MANIFEST_FILE),
            r#"
[generator]
id = "test"
name = "test"
version = "0.1.0"

[[inputs.stages]]
id = "basic"

[[inputs.stages.fields]]
id = "name"
required = true
type = "string"

[permissions]
fs_read = []
fs_write = []
network = []
commands = []
side_effects = "none"
side_effects_scope = "invocation"

[permissions.containers]
enabled = false"#,
        )
        .unwrap();
        let contract = contract::Contract::load(&dir).expect("fixture package must load");
        let sha256 = contract.sha256.clone();
        (dir, sha256)
    }
    fn journal_at(directory: Utf8PathBuf) -> (Utf8PathBuf, engine::JournalWriter) {
        std::fs::create_dir_all(run_meta_dir(&directory)).unwrap();
        let (generator_path, contract_sha256) = direct_fixture_generator(&directory);
        let writer = engine::JournalWriter::create(
            &run_meta_dir(&directory).join("journal.jsonl"),
            "test",
            false,
            None,
        )
        .unwrap();
        writer
            .event("run_started", serde_json::json!({"generator":"test","generator_path":generator_path.as_str(),"contract_sha256":contract_sha256,"inputs":{},"resource_hashes":[],"step_budget_baseline":api::StepBudgetBaseline::INITIAL, "schema_version":1}))
            .unwrap();
        (directory, writer)
    }
    /// Admission stamps facts with the handle that read them: an atomic
    /// same-ID replacement landing after the read but before publication
    /// must not certify the old facts with the new file's stamp. The
    /// [`STAMP_RACE_HOOK`] replaces the journal inside the stamped read,
    /// deterministically hitting the window a reopen-based stamp would miss.
    #[test]
    fn admitted_stamp_tracks_read_handle_across_atomic_replacement() {
        let root =
            crate::tests::support::TempGuard(crate::tests::support::temp_run_dir("admitted-stamp"));
        let root = root.0.as_path();
        let (run, writer) = journal_at(root.join("victim"));
        drop(writer);
        let journal_path = run_meta_dir(&run).join("journal.jsonl");
        // A replacement journal with a different generator identity.
        let staging_guard = crate::tests::support::TempGuard(crate::tests::support::temp_run_dir(
            "admitted-stamp-staging",
        ));
        let staging = staging_guard.0.join("victim");
        std::fs::create_dir_all(run_meta_dir(&staging)).unwrap();
        let staging_writer = engine::JournalWriter::create(
            &run_meta_dir(&staging).join("journal.jsonl"),
            "replaced",
            false,
            None,
        )
        .unwrap();
        staging_writer
            .event(
                "run_started",
                serde_json::json!({"generator":"replaced","generator_path":"replaced","contract_sha256":"abc","inputs":{},"resource_hashes":[],"step_budget_baseline":api::StepBudgetBaseline::INITIAL,"schema_version":1}),
            )
            .unwrap();
        drop(staging_writer);
        let replacement = std::fs::read(run_meta_dir(&staging).join("journal.jsonl")).unwrap();
        let target = run.clone();
        set_stamp_race_hook(Some(Box::new(move |directory: &Utf8Path| {
            if directory.as_str() == target.as_str() {
                let pending = run_meta_dir(&target).join("journal.jsonl.replacement");
                std::fs::write(&pending, &replacement).unwrap();
                std::fs::rename(&pending, run_meta_dir(&target).join("journal.jsonl")).unwrap();
            }
        })));
        // Cleared explicitly below; dropped on panic so no later test can
        // trip over a stale hook.
        struct HookGuard;
        impl Drop for HookGuard {
            fn drop(&mut self) {
                set_stamp_race_hook(None);
            }
        }
        let guard = HookGuard;
        let store = Arc::new(ReadStore::new(1, policy::DEFAULT_READ_CACHE_BYTES));
        let mut admission = store.membership_write();
        admission.admitted(&run);
        drop(admission);
        drop(guard);
        // The published facts come from the pre-replacement read ...
        let (_, generator, stamp) = store
            .known_facts(None)
            .get("victim")
            .cloned()
            .expect("admitted run publishes facts");
        assert_eq!(generator, "test");
        // ... and the stamp still names the file that was read, so the next
        // probe sees the mismatch and re-reads instead of trusting them.
        let current = journal_stamp(&journal_path).expect("replacement journal is stampable");
        assert!(
            stamp.is_some(),
            "identity-bearing journals must publish an associated stamp"
        );
        assert_ne!(
            stamp,
            Some(current),
            "admitted facts must not carry the replacement file's stamp"
        );
        // A later probe re-reads through the stale stamp and serves the
        // replacement instead of the admitted facts.
        let items = census(root, &store);
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].generator_id, "replaced");
    }
    fn page(limit: usize) -> crate::RunPage {
        crate::RunPage {
            limit,
            ..Default::default()
        }
    }
    fn try_page(
        root: &Utf8Path,
        cap: usize,
        store: &ReadStore,
        page: crate::RunPage,
    ) -> Result<Vec<api::RunListItem>, ServiceError> {
        Ok(crate::summaries::list_items_page(root, cap, store, &page)?.items)
    }
    fn census(root: &Utf8Path, store: &ReadStore) -> Vec<api::RunListItem> {
        try_page(root, 100, store, page(usize::MAX)).unwrap()
    }
    #[test]
    fn compact_census_coalesces_beyond_full_count_limit_and_refreshes_sidecars() {
        let root =
            crate::tests::support::TempGuard(crate::tests::support::temp_run_dir("list-cache"));
        let root = root.0.as_path();
        let (run, writer) = journal_at(root.join("first"));
        journal_at(root.join("second"));
        let store = ReadStore::new(1, policy::DEFAULT_READ_CACHE_BYTES);
        std::thread::scope(|scope| {
            for _ in 0..16 {
                scope.spawn(|| assert_eq!(census(root, &store).len(), 2));
            }
        });
        assert_eq!(store.applied.load(Ordering::Relaxed), 2);
        let bytes = store.bytes_read.load(Ordering::Relaxed);
        let before = serde_json::to_value(census(root, &store)).unwrap();
        assert_eq!(store.bytes_read.load(Ordering::Relaxed), bytes);
        assert_eq!(store.entries.lock().unwrap().views.len(), 2);
        let record = serde_json::json!({"run_id":"first", "reason":"obsolete", "actor_label":"test", "invalidated_at":"2026-01-01T00:00:00Z"});
        let sidecar = run_meta_dir(&run).join("invalidation.json");
        std::fs::write(&sidecar, serde_json::to_vec(&record).unwrap()).unwrap();
        let after = serde_json::to_value(census(root, &store)).unwrap();
        assert_ne!(before, after);
        assert_eq!(store.applied.load(Ordering::Relaxed), 2);
        std::fs::write(&sidecar, b"broken").unwrap();
        assert!(try_page(root, 100, &store, page(usize::MAX)).is_err());
        std::fs::remove_file(&sidecar).unwrap();
        // A compact hit must not substitute for a full detail read.
        assert_eq!(store.read(&run).unwrap().state.last_seq, 1);
        assert_eq!(store.applied.load(Ordering::Relaxed), 3);
        drop(writer);
    }
    #[test]
    fn compact_revisions_rebuild_and_corruption_never_falls_back() {
        let root =
            crate::tests::support::TempGuard(crate::tests::support::temp_run_dir("list-cache"));
        let root = root.0.as_path();
        let (run, writer) = journal_at(root.join("first"));
        journal_at(root.join("off-page"));
        let store = ReadStore::new(1, policy::DEFAULT_READ_CACHE_BYTES);
        census(root, &store);
        let path = run_meta_dir(&run).join("journal.jsonl");
        let original = std::fs::read(&path).unwrap();
        writer
            .event("run_finished", serde_json::json!({"status":"success"}))
            .unwrap();
        assert_eq!(store.list_item(&run).unwrap().seq, 2);
        assert_eq!(
            store.list_item(&run).unwrap().state,
            api::RunStatus::Succeeded
        );
        drop(writer);
        // Replacement uses a new inode; truncation uses the existing inode.
        let replacement = path.with_extension("replacement");
        std::fs::write(&replacement, &original).unwrap();
        std::fs::rename(&replacement, &path).unwrap();
        assert_eq!(store.list_item(&run).unwrap().seq, 1);
        std::fs::write(&path, b"not json\n").unwrap();
        assert!(store.list_item(&run).is_err());
        std::fs::write(&path, &original).unwrap();
        assert_eq!(store.list_item(&run).unwrap().seq, 1);
        let off_page = root.join("off-page/meta/journal.jsonl");
        use std::io::Write;
        std::fs::OpenOptions::new()
            .append(true)
            .open(&off_page)
            .unwrap()
            .write_all(b"broken\n")
            .unwrap();
        // A run the request examines is validated; a corrupt one fails it.
        assert!(try_page(root, 100, &store, page(usize::MAX)).is_err());
        std::fs::write(&path, []).unwrap();
        // Empty/missing journals are excluded and their entries dropped.
        std::fs::remove_file(off_page).unwrap();
        assert!(census(root, &store).is_empty());
        assert!(store.entries.lock().unwrap().views.is_empty());
    }
    #[test]
    fn compact_pruning_waits_for_successful_scan_and_covers_gc() {
        let root =
            crate::tests::support::TempGuard(crate::tests::support::temp_run_dir("list-cache"));
        let root = root.0.as_path();
        let (gone, writer) = journal_at(root.join("gone"));
        writer
            .event("run_finished", serde_json::json!({"status":"success"}))
            .unwrap();
        drop(writer);
        let store = ReadStore::new(1, policy::DEFAULT_READ_CACHE_BYTES);
        census(root, &store);
        assert_eq!(
            crate::gc_run_directories(root, 0, 0, true, 100).unwrap(),
            vec![gone.clone()]
        );
        journal_at(root.join("remaining"));
        assert!(try_page(root, 0, &store, page(usize::MAX)).is_err());
        assert!(
            store
                .entries
                .lock()
                .unwrap()
                .views
                .contains_key(&run_meta_dir(&gone).join("journal.jsonl"))
        );
        assert_eq!(census(root, &store).len(), 1);
        assert!(
            !store
                .entries
                .lock()
                .unwrap()
                .views
                .contains_key(&run_meta_dir(&gone).join("journal.jsonl"))
        );
        std::fs::remove_dir_all(root).unwrap();
        assert!(census(root, &store).is_empty());
        assert!(store.entries.lock().unwrap().views.is_empty());
    }
    #[test]
    fn compact_and_full_views_share_byte_eviction_and_accounting() {
        let root =
            crate::tests::support::TempGuard(crate::tests::support::temp_run_dir("list-cache"));
        let root = root.0.as_path();
        let (a, _) = journal_at(root.join("a"));
        let (b, _) = journal_at(root.join("b"));
        // Timestamp precision changes String charges even for equal-length paths.
        for (run, ts) in [
            (&a, "2026-01-01T00:00:00.123+00:00"),
            (&b, "2026-01-01T00:00:00.123456789+00:00"),
        ] {
            let path = run_meta_dir(run).join("journal.jsonl");
            let mut event: serde_json::Value =
                serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
            event["ts"] = serde_json::json!(ts);
            std::fs::write(path, format!("{event}\n")).unwrap();
        }
        let probe = ReadStore::new(1, policy::DEFAULT_READ_CACHE_BYTES);
        probe.list_item(&a).unwrap();
        let compact_a = probe.entries.lock().unwrap().bytes;
        probe.read(&a).unwrap();
        let full_a = probe.entries.lock().unwrap().bytes;
        probe.list_item(&b).unwrap();
        let compact_b =
            probe.entries.lock().unwrap().views[&run_meta_dir(&b).join("journal.jsonl")].bytes;
        probe.read(&b).unwrap();
        let full_b = probe.entries.lock().unwrap().bytes;
        let full = full_a.max(full_b);
        assert!(compact_a.max(compact_b) < full_a.min(full_b) / 4);
        // Admit either entry individually, but never both together. Otherwise an
        // oversized b is returned uncached and the final a is still a cache hit.
        let capacity = compact_a.max(compact_b);
        assert!(capacity < compact_a + compact_b);
        assert!(full < full_a + compact_b);
        let store = ReadStore::new(1, capacity);
        for (run, bytes) in [(&a, compact_a), (&b, compact_b), (&a, compact_a)] {
            store.list_item(run).unwrap();
            let cache = store.entries.lock().unwrap();
            let key = run_meta_dir(run).join("journal.jsonl");
            assert_eq!(cache.views.len(), 1);
            assert_eq!(cache.bytes, bytes);
            assert_eq!(cache.views[&key].bytes, bytes);
            assert_eq!(cache.recency.len(), 1);
            assert_eq!(cache.recency.first_key_value().unwrap().0.1, key);
        }
        assert_eq!(store.applied.load(Ordering::Relaxed), 3);
        let store = ReadStore::new(1, full);
        store.read(&a).unwrap();
        store.list_item(&b).unwrap();
        assert!(
            !store
                .entries
                .lock()
                .unwrap()
                .views
                .contains_key(&run_meta_dir(&a).join("journal.jsonl"))
        );
        store.read(&a).unwrap();
        let cache = store.entries.lock().unwrap();
        assert_eq!(cache.full_count, 1);
        assert_eq!(
            cache.bytes,
            cache.views.values().map(|entry| entry.bytes).sum::<usize>()
        );
        assert!(cache.bytes <= full);
        assert_eq!(cache.views.len(), cache.recency.len());
        drop(cache);
        std::thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| {
                    for _ in 0..8 {
                        store.list_item(&a).unwrap();
                        store.read(&b).unwrap();
                    }
                });
            }
        });
        let cache = store.entries.lock().unwrap();
        assert!(cache.bytes <= full);
        assert_eq!(cache.full_count, 1);
        assert_eq!(
            cache.bytes,
            cache.views.values().map(|entry| entry.bytes).sum::<usize>()
        );
        assert_eq!(cache.views.len(), cache.recency.len());
        let disabled = ReadStore::new(1, compact_a - 1);
        disabled.list_item(&a).unwrap();
        assert!(disabled.entries.lock().unwrap().views.is_empty());
    }
    #[test]
    fn full_read_compacts_on_list_hit_and_stays_warm() {
        let root =
            crate::tests::support::TempGuard(crate::tests::support::temp_run_dir("list-cache"));
        let root = root.0.as_path();
        let (run, _writer) = journal_at(root.join("a"));
        let store = ReadStore::new(8, policy::DEFAULT_READ_CACHE_BYTES);
        store.read(&run).unwrap();
        let full = store.entries.lock().unwrap().bytes;
        assert_eq!(store.entries.lock().unwrap().full_count, 1);
        let applied = store.applied.load(Ordering::Relaxed);
        let read = store.bytes_read.load(Ordering::Relaxed);
        let item = store.list_item(&run).unwrap();
        assert_eq!(item.seq, 1);
        {
            let cache = store.entries.lock().unwrap();
            assert_eq!(cache.full_count, 0);
            assert!(cache.bytes < full / 4);
            let entry = cache
                .views
                .get(&run_meta_dir(&run).join("journal.jsonl"))
                .unwrap();
            assert!(matches!(entry.view, CachedView::List(_)));
            assert!(entry.prefix_digest.is_none());
            assert_eq!(cache.bytes, entry.bytes);
            assert_eq!(cache.views.len(), cache.recency.len());
        }
        assert_eq!(store.applied.load(Ordering::Relaxed), applied);
        assert_eq!(store.bytes_read.load(Ordering::Relaxed), read);
        assert_eq!(census(root, &store).len(), 1);
        assert_eq!(store.applied.load(Ordering::Relaxed), applied);
        assert_eq!(store.bytes_read.load(Ordering::Relaxed), read);
        store.read(&run).unwrap();
        assert_eq!(store.entries.lock().unwrap().full_count, 1);
    }
    #[test]
    fn concurrent_reads_coalesce_and_append_applies_only_new_events() {
        let (directory, writer) = journal();
        let store = Arc::new(ReadStore::new(8, policy::DEFAULT_READ_CACHE_BYTES));
        std::thread::scope(|scope| {
            for _ in 0..64 {
                let store = store.clone();
                let directory = directory.clone();
                scope.spawn(move || assert_eq!(store.read(&directory).unwrap().state.last_seq, 1));
            }
        });
        assert_eq!(store.applied.load(Ordering::Relaxed), 1);
        let read = store.bytes_read.load(Ordering::Relaxed);
        store.read(&directory).unwrap();
        assert_eq!(store.bytes_read.load(Ordering::Relaxed), read);
        writer
            .event("run_started", serde_json::json!({"generator":"test","generator_path":"test","contract_sha256":"abc","inputs":{},"resource_hashes":[],"step_budget_baseline":api::StepBudgetBaseline::INITIAL, "schema_version":1}))
            .unwrap();
        assert_eq!(store.read(&directory).unwrap().state.last_seq, 2);
        // Non-Unix rebuilds the view on any change instead of guessing
        // appends (see `ReadStore::read`): the first read applied 1 event
        // and this rebuild applies 2, while Unix reuses the view and
        // applies only the 1 new event.
        #[cfg(unix)]
        assert_eq!(store.applied.load(Ordering::Relaxed), 2);
        #[cfg(not(unix))]
        assert_eq!(store.applied.load(Ordering::Relaxed), 3);
        std::fs::remove_dir_all(directory).unwrap();
    }
    #[test]
    fn append_reuse_does_not_hide_prefix_corruption() {
        use std::io::Write;
        let (directory, writer) = journal();
        drop(writer);
        let path = run_meta_dir(&directory).join("journal.jsonl");
        {
            let mut file = std::fs::OpenOptions::new()
                .append(true)
                .open(&path)
                .unwrap();
            file.write_all(&vec![b' '; 8192]).unwrap();
            file.write_all(b"\n").unwrap();
        }
        let read_store = ReadStore::new(8, policy::DEFAULT_READ_CACHE_BYTES);
        let list_store = ReadStore::new(8, policy::DEFAULT_READ_CACHE_BYTES);
        assert_eq!(read_store.read(&directory).unwrap().state.last_seq, 1);
        assert_eq!(list_store.read(&directory).unwrap().state.last_seq, 1);
        assert!(std::fs::metadata(&path).unwrap().len() > 4096);

        {
            use std::io::{Seek, SeekFrom};
            let mut file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
            file.seek(SeekFrom::Start(0)).unwrap();
            file.write_all(b"!").unwrap();
        }
        {
            let mut file = std::fs::OpenOptions::new()
                .append(true)
                .open(&path)
                .unwrap();
            file.write_all(b" \n").unwrap();
        }
        assert!(engine::read_journal_values(&path, engine::JournalLimits::default()).is_err());
        assert!(engine::RunState::fold_journal(&path).is_err());
        assert!(read_store.read(&directory).is_err());
        assert!(
            list_store.list_item(&directory).is_err(),
            "warm append reuse must not hide corruption before the unchanged tail"
        );
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn replacement_truncation_corruption_and_entry_eviction() {
        let (directory, writer) = journal();
        let store = ReadStore::new(1, policy::DEFAULT_READ_CACHE_BYTES);
        store.read(&directory).unwrap();
        let path = run_meta_dir(&directory).join("journal.jsonl");
        let original = std::fs::read(&path).unwrap();
        writer
            .event("run_started", serde_json::json!({"generator":"test","generator_path":"test","contract_sha256":"abc","inputs":{},"resource_hashes":[],"step_budget_baseline":api::StepBudgetBaseline::INITIAL, "schema_version":1}))
            .unwrap();
        store.read(&directory).unwrap();
        std::fs::write(&path, &original).unwrap();
        assert_eq!(store.read(&directory).unwrap().state.last_seq, 1);
        let replacement = path.with_extension("replacement");
        std::fs::write(&replacement, &original).unwrap();
        std::fs::rename(replacement, &path).unwrap();
        assert_eq!(store.read(&directory).unwrap().state.last_seq, 1);
        std::fs::write(&path, b"not json\n").unwrap();
        assert!(store.read(&directory).is_err());
        let (other, _) = journal();
        store.read(&other).unwrap();
        assert!(store.entries.lock().unwrap().views.len() <= 1);
        assert!(
            store
                .entries
                .lock()
                .unwrap()
                .views
                .values()
                .map(|e| e.bytes)
                .sum::<usize>()
                <= store.max_bytes
        );
        std::fs::remove_dir_all(directory).unwrap();
        std::fs::remove_dir_all(other).unwrap();
    }
    #[tokio::test]
    async fn disk_only_manifest_obeys_stored_contract() {
        let root = crate::tests::support::temp_run_dir("disk-output-limit");
        let package = contract_package(&root, "bounded", None);
        let path = package.join(contract::MANIFEST_FILE);
        let mut text = std::fs::read_to_string(&path).unwrap();
        text.push_str("\n[runtime]\noutput_file_limit_bytes = 1024\n");
        std::fs::write(path, text).unwrap();
        let runs = root.join("runs");
        let service = crate::tests::support::test_service(vec![], runs.clone());
        let directory = big_journal(&runs, "stored", &package, 0, false);
        let mut manifest = br#"{"artifacts":[]}"#.to_vec();
        manifest.resize(128 * 1024, b' ');
        std::fs::write(run_meta_dir(&directory).join("outputs.json"), manifest).unwrap();
        for error in [
            service
                .snapshot("stored".into())
                .await
                .unwrap_err()
                .to_string(),
            crate::summaries::run_summary(&directory)
                .err()
                .unwrap()
                .to_string(),
            service
                .artifacts("stored".into())
                .await
                .unwrap_err()
                .to_string(),
        ] {
            assert!(error.contains("outputs.json exceeds 1024 bytes"), "{error}");
        }
        // Direct run: the same stored-contract bound applies through the
        // recorded generator path, with no pinned package to verify.
        let direct_package = contract_package(&root, "direct-bounded", None);
        let direct_manifest = direct_package.join(contract::MANIFEST_FILE);
        let mut direct_text = std::fs::read_to_string(&direct_manifest).unwrap();
        direct_text.push_str("\n[runtime]\noutput_file_limit_bytes = 1024\n");
        std::fs::write(&direct_manifest, direct_text).unwrap();
        let direct_contract = contract::Contract::load(&direct_package).unwrap();
        let direct_dir = runs.join("direct");
        std::fs::create_dir_all(run_meta_dir(&direct_dir)).unwrap();
        let direct_writer = engine::JournalWriter::create(
            &run_meta_dir(&direct_dir).join("journal.jsonl"),
            "direct",
            false,
            None,
        )
        .unwrap();
        direct_writer
            .event(
                "run_started",
                serde_json::json!({"generator":"test","generator_path":direct_package.as_str(),"contract_sha256":direct_contract.sha256,"inputs":{},"resource_hashes":[],"step_budget_baseline":api::StepBudgetBaseline::INITIAL,"schema_version":1}),
            )
            .unwrap();
        drop(direct_writer);
        let mut direct_bytes = br#"{"artifacts":[]}"#.to_vec();
        direct_bytes.resize(128 * 1024, b' ');
        std::fs::write(run_meta_dir(&direct_dir).join("outputs.json"), direct_bytes).unwrap();
        for error in [
            service
                .snapshot("direct".into())
                .await
                .unwrap_err()
                .to_string(),
            crate::summaries::run_summary(&direct_dir)
                .err()
                .unwrap()
                .to_string(),
            service
                .artifacts("direct".into())
                .await
                .unwrap_err()
                .to_string(),
        ] {
            assert!(error.contains("outputs.json exceeds 1024 bytes"), "{error}");
        }
        // After the recorded generator contract is changed, reads must refuse
        // through the same single owner instead of falling back to default
        // limits and accepting the oversized manifest.
        let recorded = std::fs::read_to_string(&direct_manifest).unwrap();
        std::fs::write(&direct_manifest, format!("{recorded}\n# changed\n")).unwrap();
        // Fresh journal reader: the cached view from the valid-source check
        // above still carries the old runtime, so re-read through a new
        // store that must re-resolve instead of serving the warm view.
        // Summary and artifact reads resolve through the single owner on
        // every call, so they refuse through the same service.
        let fresh_store = ReadStore::new(8, policy::DEFAULT_READ_CACHE_BYTES);
        for error in [
            crate::summaries::run_summary(&direct_dir)
                .err()
                .unwrap()
                .to_string(),
            service
                .artifacts("direct".into())
                .await
                .unwrap_err()
                .to_string(),
            fresh_store.read(&direct_dir).unwrap_err().to_string(),
        ] {
            assert!(
                error.contains("recorded generator contract"),
                "changed direct contract must refuse, got: {error}"
            );
            assert!(
                !error.contains("outputs.json exceeds"),
                "changed direct contract must not fall back to a limit check, got: {error}"
            );
        }
        // A lost contract refuses the same way.
        std::fs::remove_file(&direct_manifest).unwrap();
        let lost_store = ReadStore::new(8, policy::DEFAULT_READ_CACHE_BYTES);
        for error in [
            crate::summaries::run_summary(&direct_dir)
                .err()
                .unwrap()
                .to_string(),
            service
                .artifacts("direct".into())
                .await
                .unwrap_err()
                .to_string(),
            lost_store.read(&direct_dir).unwrap_err().to_string(),
        ] {
            assert!(
                error.contains("recorded generator contract"),
                "missing direct contract must refuse, got: {error}"
            );
            assert!(
                !error.contains("outputs.json exceeds"),
                "missing direct contract must not fall back to a limit check, got: {error}"
            );
        }
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn stored_folds_and_tail_checks_obey_contract_bounds() {
        use std::io::Write;
        let root = crate::tests::support::temp_run_dir("stored-tail-limits");
        let package = contract_package(&root, "bounded", Some(4096));
        File::options()
            .append(true)
            .open(package.join(contract::MANIFEST_FILE))
            .unwrap()
            .write_all(b"journal_scan_window_bytes = 4096\nstate_limit_bytes = 4096\n")
            .unwrap();
        let runs = root.join("runs");
        let directory = big_journal(&runs, "stored", &package, 0, false);
        let meta = run_meta_dir(&directory);
        // A state floor outside the budget cannot authorize private cleanup.
        let staging = meta.join("mcp-url/staged");
        std::fs::create_dir(staging.parent().unwrap()).unwrap();
        std::fs::write(&staging, b"").unwrap();
        let state = meta.join("state.json");
        let original = std::fs::read(&state).unwrap();
        File::options()
            .append(true)
            .open(&state)
            .unwrap()
            .write_all(&[b' '; 4096])
            .unwrap();
        crate::summaries::rehydrate_runs(&runs, 8, 100, 16).unwrap();
        assert!(staging.exists());
        std::fs::write(state, original).unwrap();
        crate::summaries::rehydrate_runs(&runs, 8, 100, 16).unwrap();
        assert!(!staging.exists());

        let path = meta.join("journal.jsonl");
        let mut file = File::options().append(true).open(&path).unwrap();
        file.write_all(&[b' '; 4096]).unwrap();
        let error = crate::summaries::fold_run_state(&directory)
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("total journal exceeds 4096 bytes"),
            "{error}"
        );
        // A torn fragment beyond sixteen scan windows must not be cut blindly.
        file.write_all(&[b'x'; 65536]).unwrap();
        let limits = ReadStore::resolve_journal_limits(&directory).unwrap();
        let _lock = engine::acquire_journal_read_lock(&path).unwrap();
        let error = crate::summaries::truncate_canceled_tail_locked(&path, limits)
            .unwrap_err()
            .to_string();
        assert!(error.contains("tail exceeds 65536 bytes"), "{error}");
        drop(_lock);
        drop(file);
        std::fs::remove_dir_all(root).unwrap();
    }
    /// The padded identity event exceeds both default budgets. Uncached reads,
    /// recovery settlement and the subsequent stored view must all honor the
    /// raised contract without parsing that event to resolve limits.
    #[tokio::test]
    async fn read_and_settlement_honor_raised_contract_journal_limits() {
        // Minimum over the total threshold plus framing slack; the same
        // bytes also cross the event threshold inside the identity line.
        const PAD_BYTES: usize = 64 * 1024 * 1024 + 256 * 1024;
        const RAISED_BYTES: usize = 80 * 1024 * 1024;
        let root = crate::tests::support::temp_run_dir("read-raised-journal-limits");
        let package = contract_package(&root, "raised", Some(RAISED_BYTES));
        let runs = root.join("runs");
        let service = crate::tests::support::test_service(vec![], runs.clone());
        let directory = big_journal(&runs, "big", &package, PAD_BYTES, true);
        let path = run_meta_dir(&directory).join("journal.jsonl");
        let bytes = std::fs::read(&path).unwrap();
        let first_len = bytes.iter().position(|byte| *byte == b'\n').unwrap();
        assert!(
            first_len > policy::DEFAULT_MAX_JOURNAL_EVENT_BYTES,
            "identity event must cross the default event budget, got {first_len}"
        );
        assert!(
            bytes.len() > policy::DEFAULT_MAX_JOURNAL_TOTAL_BYTES,
            "fixture must cross the default total, got {}",
            bytes.len()
        );
        drop(bytes);
        let events = crate::summaries::read_events_from_meta(&run_meta_dir(&directory))
            .expect("uncached reads must honor the same raised journal limits");
        assert_eq!(events.len(), 2);
        drop(events);
        assert_eq!(
            service
                .authoritative_state(&directory)
                .await
                .unwrap()
                .last_seq,
            2
        );
        let resolved = ReadStore::resolve_journal_limits(&directory)
            .expect("recorded run must resolve limits");
        assert_eq!(resolved.max_total_bytes, Some(RAISED_BYTES));
        assert_eq!(resolved.max_event_bytes, Some(RAISED_BYTES));
        use futures_util::StreamExt as _;
        // Disk-only: the third event must come through the shared poller,
        // not the initial replay or an in-memory writer broadcast.
        let mut stream = service.subscribe("big".into()).await.unwrap();
        assert_eq!(stream.next().await.unwrap().kind, "run_started");
        assert_eq!(stream.next().await.unwrap().kind, "audit_degraded");
        engine::JournalWriter::append_single_event(
            &path,
            "big",
            "audit_degraded",
            serde_json::json!({"reason":"limit","record":"live"}),
            resolved,
            None,
        )
        .unwrap();
        let live = tokio::time::timeout(std::time::Duration::from_secs(10), stream.next())
            .await
            .unwrap()
            .unwrap();
        assert_eq!((live.seq, live.kind.as_str()), (3, "audit_degraded"));
        drop(stream);
        service.shutdown_active_runs().await.unwrap();
        crate::run_dirs::settle_unresolved_effect(&directory)
            .expect("settlement must fold with the same raised journal limits");
        let store = ReadStore::new(8, policy::DEFAULT_READ_CACHE_BYTES);
        let view = store
            .read(&directory)
            .expect("raised-limit journal must stay readable");
        assert!(matches!(
            view.state.terminal,
            Some(engine::TerminalState::Interrupted)
        ));
        assert!(view.state.has_unresolved_effect_diagnostic());
        assert_eq!(view.state.last_seq, 5);
        std::fs::remove_dir_all(root).unwrap();
    }
    /// Without a raised limit for the run, a journal past the default total
    /// is still refused, exactly as before. Refusal happens on the recorded
    /// size before any fold, so the fixture only needs a genuine small
    /// journal (default identity record) sparsely extended past the
    /// threshold instead of tens of megabytes of real events.
    #[test]
    fn read_keeps_default_journal_total_limit_without_raised_contract() {
        let root = crate::tests::support::temp_run_dir("read-default-journal-limit");
        let package = contract_package(&root, "default", None);
        let directory = big_journal(&root, "big", &package, 0, false);
        let path = run_meta_dir(&directory).join("journal.jsonl");
        File::options()
            .write(true)
            .open(&path)
            .unwrap()
            .set_len(policy::DEFAULT_MAX_JOURNAL_TOTAL_BYTES as u64 + 1)
            .unwrap();
        let size = std::fs::metadata(&path).unwrap().len();
        assert!(
            size > policy::DEFAULT_MAX_JOURNAL_TOTAL_BYTES as u64,
            "fixture must cross the default total, got {size}"
        );
        let resolved = ReadStore::resolve_journal_limits(&directory)
            .expect("recorded run must resolve limits");
        assert_eq!(
            resolved,
            engine::JournalLimits::default(),
            "no raised limit must resolve to the default"
        );
        let store = ReadStore::new(8, policy::DEFAULT_READ_CACHE_BYTES);
        assert!(
            store.read(&directory).is_err(),
            "default-limit journal past the default total must stay refused"
        );
        std::fs::remove_dir_all(root).unwrap();
    }
    /// Direct records need an absolute source path and a matching contract;
    /// a missing, changed, or invalid contract never falls back to defaults.
    #[test]
    fn resolve_journal_limits_refuses_invalid_direct_contract_identity() {
        let (directory, writer) = journal();
        drop(writer);
        assert_eq!(
            ReadStore::resolve_journal_limits(&directory)
                .expect("valid direct record must resolve"),
            engine::JournalLimits::default()
        );
        let record = run_meta_dir(&directory).join("journal-identity.json");
        let original_identity = std::fs::read(&record).unwrap();
        let mut relative_identity: serde_json::Value =
            serde_json::from_slice(&original_identity).unwrap();
        relative_identity["generator_path"] = serde_json::Value::String("generator".into());
        std::fs::write(&record, serde_json::to_vec(&relative_identity).unwrap()).unwrap();
        let error = ReadStore::resolve_journal_limits(&directory)
            .expect_err("relative direct paths depend on the reader working directory");
        assert!(
            matches!(&error, ServiceError::Invalid(message) if message.contains("path is not absolute")),
            "relative identity path must be refused, got: {error:?}"
        );
        std::fs::write(&record, &original_identity).unwrap();
        let identity: serde_json::Value = serde_json::from_slice(&original_identity).unwrap();
        let generator_path =
            Utf8PathBuf::from(identity["generator_path"].as_str().unwrap().to_owned());
        let manifest = generator_path.join(contract::MANIFEST_FILE);
        assert!(manifest.is_file());
        // Changed contract: any byte change alters the digest, so the stale
        // record no longer matches and limit resolution must refuse.
        let original = std::fs::read_to_string(&manifest).unwrap();
        std::fs::write(&manifest, format!("{original}\n# changed\n")).unwrap();
        for error in [
            ReadStore::resolve_journal_limits(&directory).unwrap_err(),
            ReadStore::resolve_runtime(&directory).unwrap_err(),
        ] {
            let message = match &error {
                ServiceError::Invalid(message) => message,
                other => panic!("expected direct-contract refusal, got {other:?}"),
            };
            assert!(
                message.contains("recorded generator contract"),
                "changed contract must name the recorded contract, got: {message}"
            );
        }
        let store = ReadStore::new(1, policy::DEFAULT_READ_CACHE_BYTES);
        let error = store
            .read(&directory)
            .expect_err("changed direct contract must refuse reads");
        let message = match &error {
            ServiceError::Invalid(message) => message,
            other => panic!("expected direct-contract refusal, got {other:?}"),
        };
        assert!(
            message.contains("recorded generator contract"),
            "changed contract must refuse reads by name, got: {message}"
        );
        // Lost contract: removing the manifest (and then the package dir)
        // must refuse the same way, not read under default limits.
        std::fs::remove_file(&manifest).unwrap();
        let error = ReadStore::resolve_journal_limits(&directory)
            .expect_err("missing direct contract must refuse");
        let message = match &error {
            ServiceError::Invalid(message) => message,
            other => panic!("expected direct-contract refusal, got {other:?}"),
        };
        assert!(
            message.contains("recorded generator contract"),
            "missing contract must name the recorded contract, got: {message}"
        );
        std::fs::remove_dir_all(&generator_path).unwrap();
        assert!(
            matches!(
                ReadStore::resolve_journal_limits(&directory),
                Err(ServiceError::Invalid(_))
            ),
            "removed direct package must still refuse"
        );
        std::fs::remove_dir_all(directory).unwrap();
    }
    /// A pinned record whose package no longer verifies propagates the
    /// verification failure instead of falling back to default limits.
    #[test]
    fn resolve_journal_limits_refuses_when_pinned_package_mismatch() {
        let root = crate::tests::support::temp_run_dir("pinned-mismatch");
        let package = contract_package(&root, "pinned", None);
        let contract = contract::Contract::load(&package).unwrap();
        let directory = big_journal(&root, "run", &package, 0, false);
        // Corrupt one pinned byte in place: the recorded package digest no
        // longer matches, so limit resolution must propagate the mismatch.
        std::fs::write(
            crate::run_package::package_dir(&directory).join(contract::MANIFEST_FILE),
            "invalid toml [[",
        )
        .unwrap();
        let error = ReadStore::resolve_journal_limits(&directory)
            .expect_err("pinned mismatch must refuse, not fall back to defaults");
        let message = match &error {
            ServiceError::Invalid(message) => message,
            other => panic!("expected pinned refusal, got {other:?}"),
        };
        assert!(
            message.contains("pinned generator"),
            "pinned failure must name the pinned package, got: {message}"
        );
        let _ = contract;
        std::fs::remove_dir_all(root).unwrap();
    }
    /// Refusal detail for a run without a usable sidecar record. One stable
    /// string; assert the `journal-identity.json` and `pre-sidecar` markers.
    fn assert_presidecar_refusal(error: &ServiceError) {
        let message = match error {
            ServiceError::Invalid(message) => message,
            other => panic!("expected pre-sidecar refusal, got {other:?}"),
        };
        assert!(
            message.contains("journal-identity.json"),
            "refusal must name the sidecar record, got: {message}"
        );
        assert!(
            message.contains("pre-sidecar"),
            "refusal must name the pre-sidecar form, got: {message}"
        );
    }
    /// Without a sidecar record the read is refused by name, even for a small
    /// journal that previously folded under the default limits.
    #[test]
    fn read_refuses_missing_identity_by_name() {
        let (directory, writer) = journal();
        drop(writer);
        let record = run_meta_dir(&directory).join("journal-identity.json");
        assert!(record.exists(), "engine writer must record the identity");
        std::fs::remove_file(&record).unwrap();
        let store = ReadStore::new(1, policy::DEFAULT_READ_CACHE_BYTES);
        let error = store
            .read(&directory)
            .expect_err("journal without a record must be refused by name");
        assert_presidecar_refusal(&error);
        assert_presidecar_refusal(&crate::summaries::fold_run_state(&directory).unwrap_err());
        assert_presidecar_refusal(
            &crate::summaries::read_events_from_meta(&run_meta_dir(&directory))
                .expect_err("uncached reads without a record must refuse"),
        );
        std::fs::remove_dir_all(directory).unwrap();
    }
    /// A journal past the default total without a record is refused for the
    /// missing record rather than the size: the fixture only needs a genuine
    /// small journal sparsely extended past the threshold.
    #[test]
    fn read_refuses_oversized_journal_without_identity_by_name() {
        let (directory, writer) = journal();
        drop(writer);
        std::fs::remove_file(run_meta_dir(&directory).join("journal-identity.json")).unwrap();
        let path = run_meta_dir(&directory).join("journal.jsonl");
        File::options()
            .write(true)
            .open(&path)
            .unwrap()
            .set_len(policy::DEFAULT_MAX_JOURNAL_TOTAL_BYTES as u64 + 1)
            .unwrap();
        assert!(
            std::fs::metadata(&path).unwrap().len()
                > policy::DEFAULT_MAX_JOURNAL_TOTAL_BYTES as u64
        );
        let store = ReadStore::new(1, policy::DEFAULT_READ_CACHE_BYTES);
        let error = store
            .read(&directory)
            .expect_err("oversized journal without a record must be refused by name");
        assert_presidecar_refusal(&error);
        std::fs::remove_dir_all(directory).unwrap();
    }
    /// A corrupt sidecar record is the pre-sidecar form and is refused by
    /// name: unparseable bytes, valid JSON of the wrong shape, and an empty
    /// identity all refuse.
    #[test]
    fn read_refuses_corrupt_identity_by_name() {
        let (directory, writer) = journal();
        drop(writer);
        let record = run_meta_dir(&directory).join("journal-identity.json");
        let store = ReadStore::new(1, policy::DEFAULT_READ_CACHE_BYTES);
        for contents in [
            b"{".to_vec(),
            b"{}".to_vec(),
            b"null".to_vec(),
            serde_json::json!({"generator_path": "", "contract_sha256": ""})
                .to_string()
                .into_bytes(),
        ] {
            std::fs::write(&record, &contents).unwrap();
            let error = store
                .read(&directory)
                .expect_err("corrupt record must be refused by name");
            assert_presidecar_refusal(&error);
        }
        std::fs::remove_dir_all(directory).unwrap();
    }
    /// An oversized sidecar record is refused by name through the bounded
    /// read: valid JSON padding is rejected by the 1MiB record bound, not by
    /// parsing the journal. Sparse extension proves the bound.
    #[test]
    fn read_refuses_oversized_identity_by_name() {
        let (directory, writer) = journal();
        drop(writer);
        let record = run_meta_dir(&directory).join("journal-identity.json");
        File::options()
            .write(true)
            .open(&record)
            .unwrap()
            .set_len(engine::JOURNAL_IDENTITY_MAX_BYTES as u64 + 1)
            .unwrap();
        assert!(
            std::fs::metadata(&record).unwrap().len() > engine::JOURNAL_IDENTITY_MAX_BYTES as u64
        );
        let store = ReadStore::new(1, policy::DEFAULT_READ_CACHE_BYTES);
        let error = store
            .read(&directory)
            .expect_err("oversized record must be refused by name");
        assert_presidecar_refusal(&error);
        assert_presidecar_refusal(
            &ReadStore::resolve_journal_limits(&directory)
                .expect_err("oversized record must refuse limit resolution"),
        );
        std::fs::remove_dir_all(directory).unwrap();
    }
    /// A sidecar removed after a warm read must refuse by name on the next
    /// read instead of serving the cached view: the entry is only valid
    /// while the sidecar fingerprint matches.
    #[test]
    fn read_cache_refuses_when_identity_removed_after_hit() {
        let (directory, writer) = journal();
        drop(writer);
        let store = ReadStore::new(1, policy::DEFAULT_READ_CACHE_BYTES);
        store.read(&directory).expect("valid run must read");
        // Unchanged sidecar: the repeat read is still a cache hit.
        let applied = store.applied.load(Ordering::Relaxed);
        let bytes = store.bytes_read.load(Ordering::Relaxed);
        store
            .read(&directory)
            .expect("unchanged sidecar must stay cached");
        assert_eq!(store.applied.load(Ordering::Relaxed), applied);
        assert_eq!(store.bytes_read.load(Ordering::Relaxed), bytes);
        std::fs::remove_file(run_meta_dir(&directory).join("journal-identity.json")).unwrap();
        let error = store
            .read(&directory)
            .expect_err("removed record must refuse, not serve the warm view");
        assert_presidecar_refusal(&error);
        std::fs::remove_dir_all(directory).unwrap();
    }
    /// A sidecar corrupted in place after a warm read must refuse by name on
    /// the next read: the journal is unchanged, so only the fingerprint
    /// mismatch forces the miss that re-runs limit resolution.
    #[test]
    fn read_cache_refuses_when_identity_corrupted_after_hit() {
        let (directory, writer) = journal();
        drop(writer);
        let record = run_meta_dir(&directory).join("journal-identity.json");
        let store = ReadStore::new(1, policy::DEFAULT_READ_CACHE_BYTES);
        store.read(&directory).expect("valid run must read");
        std::fs::write(&record, b"{").unwrap();
        let error = store
            .read(&directory)
            .expect_err("corrupt record must refuse, not serve the warm view");
        assert_presidecar_refusal(&error);
        std::fs::remove_dir_all(directory).unwrap();
    }
    /// A replaced sidecar re-resolves limits instead of serving the stale
    /// cached view: a journal readable only under its raised contract
    /// refuses once the record points at a default-limits contract.
    #[test]
    fn read_cache_re_resolves_when_identity_replaced_after_hit() {
        let root = crate::tests::support::temp_run_dir("read-cache-identity-replaced");
        let package = contract_package(&root, "raised", Some(80 * 1024 * 1024));
        let contract = contract::Contract::load(&package).unwrap();
        let directory = root.join("big");
        let path = run_meta_dir(&directory).join("journal.jsonl");
        let raised = engine::JournalLimits::from(&contract.manifest.runtime);
        let writer =
            engine::JournalWriter::create_with_limits(&path, "big", false, None, raised).unwrap();
        // Over the default event budget but under its total: one padded
        // identity event proves over-event readability through the raised
        // record without a 64MiB total fixture.
        writer
            .event(
                "run_started",
                serde_json::json!({
                    "generator": "test", "generator_path": package,
                    "contract_sha256": contract.sha256,
                    "inputs": {}, "resource_hashes": [], "step_budget_baseline":api::StepBudgetBaseline::INITIAL, "schema_version": 1,
                    "effective_policy_origin": "v".repeat(8 * 1024 * 1024 + 64 * 1024)
                }),
            )
            .unwrap();
        drop(writer);
        let store = ReadStore::new(8, policy::DEFAULT_READ_CACHE_BYTES);
        assert_eq!(store.read(&directory).unwrap().state.last_seq, 1);
        // Unchanged sidecar: the repeat read is still a cache hit.
        let applied = store.applied.load(Ordering::Relaxed);
        let bytes = store.bytes_read.load(Ordering::Relaxed);
        assert_eq!(store.read(&directory).unwrap().state.last_seq, 1);
        assert_eq!(store.applied.load(Ordering::Relaxed), applied);
        assert_eq!(store.bytes_read.load(Ordering::Relaxed), bytes);
        // Swap in a valid direct record resolving to the default limits.
        let (other, other_writer) = journal();
        drop(other_writer);
        std::fs::copy(
            run_meta_dir(&other).join("journal-identity.json"),
            run_meta_dir(&directory).join("journal-identity.json"),
        )
        .unwrap();
        let error = store
            .read(&directory)
            .expect_err("replaced record must re-resolve, not serve the warm view");
        let message = match &error {
            ServiceError::Invalid(message) => message,
            other => panic!("expected limit refusal, got {other:?}"),
        };
        assert!(
            message.contains("exceeds byte limit"),
            "replaced record must refuse the over-default event, got: {message}"
        );
        std::fs::remove_dir_all(other).unwrap();
        std::fs::remove_dir_all(root).unwrap();
    }
    /// Fingerprint and limit resolution share one sidecar read: the pair is
    /// consistent for the same bytes, absent bytes have no fingerprint and
    /// refuse by name, and `None` never equals a stored fingerprint (the
    /// `Option` equality that made a torn fingerprint/identity pair validate
    /// a stale fold can no longer occur: there is only one read).
    #[test]
    fn identity_single_read_feeds_fingerprint_and_limits_together() {
        let (directory, writer) = journal();
        drop(writer);
        let bytes = ReadStore::read_identity_bytes(&directory).expect("record must read");
        let fingerprint = ReadStore::identity_fingerprint(&bytes);
        let identity = JournalIdentity::parse(&bytes).expect("record bytes must parse");
        assert!(!identity.generator_path.is_empty());
        assert_eq!(
            engine::JournalLimits::from(
                &ReadStore::resolve_runtime_from_bytes(&directory, Some(bytes.as_slice()))
                    .expect("same bytes must resolve")
            ),
            ReadStore::resolve_journal_limits(&directory).expect("single-read wrapper must agree"),
        );
        assert_eq!(ReadStore::identity_fingerprint(&bytes), fingerprint);
        let corrupt: &[u8] = b"{";
        assert_ne!(
            ReadStore::identity_fingerprint(corrupt),
            fingerprint,
            "corrupt bytes must fingerprint differently"
        );
        assert_presidecar_refusal(
            &ReadStore::resolve_runtime_from_bytes(&directory, Some(corrupt))
                .expect_err("corrupt bytes must refuse"),
        );
        let absent: Option<Vec<u8>> = None;
        let absent_fp: Option<[u8; 32]> = absent
            .as_ref()
            .map(|present| ReadStore::identity_fingerprint(present));
        assert_eq!(absent_fp, None);
        assert_ne!(
            absent_fp,
            Some(fingerprint),
            "an absent sidecar must never equal a stored fingerprint"
        );
        assert_presidecar_refusal(
            &ReadStore::resolve_runtime_from_bytes(&directory, None)
                .expect_err("absent bytes must refuse"),
        );
        std::fs::remove_dir_all(directory).unwrap();
    }
    /// The engine-record path (generator path without a pinned package)
    /// resolves raised limits below the default total with a real fold, and
    /// above it by record without touching the journal: full-fold
    /// readability past the total is proven by the raised-contract sibling
    /// fold, which runs the same fold code once limits resolve.
    #[test]
    fn engine_only_identity_resolves_limits_below_and_above_default_total() {
        let root = crate::tests::support::temp_run_dir("engine-only");
        let package = contract_package(&root, "raised", Some(80 * 1024 * 1024));
        let contract = contract::Contract::load(&package).unwrap();
        let directory = root.join("run");
        let path = run_meta_dir(&directory).join("journal.jsonl");
        let raised = engine::JournalLimits::from(&contract.manifest.runtime);
        let writer =
            engine::JournalWriter::create_with_limits(&path, "run", false, None, raised).unwrap();
        // Just over the default event budget: one identity event proves
        // over-event readability through the engine record below the total.
        writer.event("run_started", serde_json::json!({
            "generator":"test", "generator_path": package, "contract_sha256": contract.sha256,
            "inputs":{}, "resource_hashes":[], "step_budget_baseline":api::StepBudgetBaseline::INITIAL,"schema_version":1,
            "effective_policy_origin": "v".repeat(8 * 1024 * 1024 + 64 * 1024)
        })).unwrap();
        drop(writer);
        let store = ReadStore::new(1, policy::DEFAULT_READ_CACHE_BYTES);
        let view = store.read(&directory).unwrap();
        assert_eq!(view.state.last_seq, 1);
        assert_eq!(view.offset, std::fs::metadata(&path).unwrap().len());
        let initial = view.offset as usize;
        assert!(
            initial > policy::DEFAULT_MAX_JOURNAL_EVENT_BYTES
                && initial < policy::DEFAULT_MAX_JOURNAL_TOTAL_BYTES
        );
        // Past the default total the same engine record still resolves the
        // raised limits for a grown journal without scanning it.
        assert_eq!(
            ReadStore::resolve_journal_limits(&directory).expect("engine record must resolve"),
            raised
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    /// Fixture generator package with an optional raised journal budget.
    /// Mirrors `crate::tests::support::write_generator_package` plus the
    /// `[runtime]` table the regression journals raise.
    fn contract_package(root: &Utf8Path, id: &str, raised_bytes: Option<usize>) -> Utf8PathBuf {
        let dir = root.join(id);
        std::fs::create_dir_all(&dir).unwrap();
        let runtime = raised_bytes.map_or(String::new(), |bytes| {
            format!(
                "\n[runtime]\njournal_total_limit_bytes = {bytes}\njournal_event_limit_bytes = {bytes}\n"
            )
        });
        std::fs::write(
            dir.join(contract::MANIFEST_FILE),
            format!(
                r#"
[generator]
id = "{id}"
name = "{id}"
version = "0.1.0"

[[inputs.stages]]
id = "basic"

[[inputs.stages.fields]]
id = "name"
required = true
type = "string"

[permissions]
fs_read = []
fs_write = []
network = []
commands = []
side_effects = "none"
side_effects_scope = "invocation"

[permissions.containers]
enabled = false{runtime}"#
            ),
        )
        .unwrap();
        contract::Contract::load(&dir).expect("fixture package must load");
        dir
    }
    /// Run directory with one padded state-free event, written under raised
    /// writer limits (the mechanical minimum to produce the bytes); the read
    /// path resolves its limits from the fixture package alone. A zero pad
    /// yields a small but genuine journal for size-refusal fixtures the
    /// caller extends sparsely past the threshold.
    fn big_journal(
        root: &Utf8Path,
        name: &str,
        package: &Utf8Path,
        pad_bytes: usize,
        pad_identity: bool,
    ) -> Utf8PathBuf {
        let directory = root.join(name);
        let contract = contract::Contract::load(package).expect("fixture package must load");
        let package_sha256 = crate::package::package_identity_sha256(
            package,
            &crate::package::PackageLimits::default(),
        )
        .expect("fixture package identity must hash");
        std::fs::create_dir_all(run_meta_dir(&directory)).unwrap();
        // Pin the generator package into the run exactly as admission does;
        // the read path verifies these bytes before trusting their limits.
        crate::run_package::copy(package, &directory, &package_sha256)
            .expect("fixture package must pin");
        // Raised writer ceiling: the regression journals the read path must
        // admit could only ever be produced under a raised contract budget.
        let writer_limits = engine::JournalLimits {
            max_event_bytes: Some(pad_bytes + 1024 * 1024),
            max_total_bytes: Some(pad_bytes + 1024 * 1024),
            ..engine::JournalLimits::default()
        };
        let writer = engine::JournalWriter::create_with_limits(
            &run_meta_dir(&directory).join("journal.jsonl"),
            name,
            false,
            None,
            writer_limits,
        )
        .unwrap();
        // Padding inside the identity event reproduces admission journals
        // whose inputs/answers/confirmations push `run_queued`/`run_started`
        // past the default event budget under a raised contract. The pad
        // rides in the state-free `effective_policy_origin` string:
        // `run_started` rejects unknown top-level fields, and padding
        // `inputs`/`answers`/`confirmations` would land in run state and trip
        // the state budget instead.
        let identity_origin = if pad_identity {
            "v".repeat(pad_bytes)
        } else {
            String::new()
        };
        let payload = serde_json::json!({"generator":"test","generator_path":package.as_str(),"package_sha256":package_sha256,"contract_sha256":contract.sha256,"inputs":{},"resource_hashes":[],"step_budget_baseline":api::StepBudgetBaseline::INITIAL,"schema_version":1,"effective_policy_origin":identity_origin});
        writer.event("run_started", payload).unwrap();
        let tail = if pad_identity {
            serde_json::json!({"reason":"limit","record":"regression"})
        } else {
            serde_json::json!({"reason":"limit","record":"regression","pad":"v".repeat(pad_bytes)})
        };
        writer.event("audit_degraded", tail).unwrap();
        drop(writer);
        directory
    }
    #[test]
    fn replacement_with_same_length_and_mtime_refreshes_cached_list() {
        let (directory, writer) = journal();
        drop(writer);
        let path = run_meta_dir(&directory).join("journal.jsonl");
        let store = ReadStore::new(1, policy::DEFAULT_READ_CACHE_BYTES);
        assert_eq!(store.list_item(&directory).unwrap().generator_id, "test");
        let metadata = std::fs::metadata(&path).unwrap();
        let modified = metadata.modified().unwrap();
        let original = std::fs::read_to_string(&path).unwrap();
        let replacement_bytes = original.replace("\"test\"", "\"demo\"");
        assert_eq!(replacement_bytes.len(), original.len());
        let replacement = path.with_extension("replacement");
        std::fs::write(&replacement, replacement_bytes).unwrap();
        std::fs::File::options()
            .write(true)
            .open(&replacement)
            .unwrap()
            .set_times(std::fs::FileTimes::new().set_modified(modified))
            .unwrap();
        let replacement_metadata = std::fs::metadata(&replacement).unwrap();
        assert_eq!(replacement_metadata.len(), metadata.len());
        assert_eq!(replacement_metadata.modified().unwrap(), modified);
        std::fs::rename(replacement, &path).unwrap();
        assert_eq!(store.list_item(&directory).unwrap().generator_id, "demo");
        std::fs::remove_dir_all(directory).unwrap();
    }
    #[test]
    fn read_includes_complete_final_value_without_trailing_lf() {
        let (directory, writer) = journal();
        writer
            .event("run_started", serde_json::json!({"generator":"test","generator_path":"test","contract_sha256":"abc","inputs":{},"resource_hashes":[],"step_budget_baseline":api::StepBudgetBaseline::INITIAL, "schema_version":1}))
            .unwrap();
        drop(writer);
        let path = run_meta_dir(&directory).join("journal.jsonl");
        let bytes = std::fs::read(&path).unwrap();
        assert!(
            bytes.ends_with(b"\n"),
            "journal helper must LF-terminate events"
        );
        std::fs::write(&path, &bytes[..bytes.len() - 1]).unwrap();
        let scan = engine::read_journal_values(&path, engine::JournalLimits::default()).unwrap();
        assert_eq!(
            scan.events.len(),
            2,
            "authoritative reader keeps final value without LF"
        );
        let authoritative = engine::RunState::fold_journal(&path).unwrap();
        assert_eq!(authoritative.last_seq, 2);
        let store = ReadStore::new(8, policy::DEFAULT_READ_CACHE_BYTES);
        let view = store.read(&directory).unwrap();
        assert_eq!(
            view.state.last_seq, authoritative.last_seq,
            "ReadStore must include a complete final JSON value without trailing LF"
        );
        std::fs::remove_dir_all(directory).unwrap();
    }
    #[test]
    fn read_ignores_incomplete_tail_then_includes_completed_value() {
        let (directory, writer) = journal();
        writer
            .event("run_started", serde_json::json!({"generator":"test","generator_path":"test","contract_sha256":"abc","inputs":{},"resource_hashes":[],"step_budget_baseline":api::StepBudgetBaseline::INITIAL, "schema_version":1}))
            .unwrap();
        drop(writer);
        let path = run_meta_dir(&directory).join("journal.jsonl");
        let full = std::fs::read(&path).unwrap();
        let first_end = full.iter().position(|byte| *byte == b'\n').unwrap() + 1;
        let (first_line, second_line) = full.split_at(first_end);
        assert!(
            second_line.ends_with(b"\n"),
            "journal helper must LF-terminate events"
        );
        let body = &second_line[..second_line.len() - 1];
        let cut = body.len() / 2;
        assert!(cut > 0 && cut < body.len());
        let (prefix, remainder) = body.split_at(cut);
        let mut fragment = Vec::with_capacity(first_line.len() + prefix.len());
        fragment.extend_from_slice(first_line);
        fragment.extend_from_slice(prefix);
        std::fs::write(&path, &fragment).unwrap();
        let scan = engine::read_journal_values(&path, engine::JournalLimits::default()).unwrap();
        assert_eq!(
            scan.events.len(),
            1,
            "authoritative reader ignores an incomplete tail"
        );
        let store = ReadStore::new(8, policy::DEFAULT_READ_CACHE_BYTES);
        assert_eq!(
            store.read(&directory).unwrap().state.last_seq,
            1,
            "both readers ignore an incomplete final JSON fragment"
        );
        // Complete the fragment without adding a trailing LF: the result is a
        // complete final JSON value at EOF, which the authoritative reader
        // includes.
        {
            use std::io::Write;
            let mut file = std::fs::OpenOptions::new()
                .append(true)
                .open(&path)
                .unwrap();
            file.write_all(remainder).unwrap();
        }
        let scan = engine::read_journal_values(&path, engine::JournalLimits::default()).unwrap();
        assert_eq!(
            scan.events.len(),
            2,
            "authoritative reader keeps the completed final value"
        );
        let authoritative = engine::RunState::fold_journal(&path).unwrap();
        assert_eq!(authoritative.last_seq, 2);
        let store = ReadStore::new(8, policy::DEFAULT_READ_CACHE_BYTES);
        let view = store.read(&directory).unwrap();
        assert_eq!(
            view.state.last_seq, authoritative.last_seq,
            "ReadStore must include the completed final value without trailing LF"
        );
        std::fs::remove_dir_all(directory).unwrap();
    }
    #[test]
    fn unterminated_lines_are_not_cached_and_appends_are_reparsed() {
        use std::io::Write;
        let (directory, writer) = journal();
        drop(writer);
        let path = run_meta_dir(&directory).join("journal.jsonl");
        let original = std::fs::read(&path).unwrap();
        let mut whitespace_tail = original.clone();
        whitespace_tail.extend_from_slice(b" \t\r\x0c");
        let mut incomplete_tail = original.clone();
        incomplete_tail.extend_from_slice(b"{");
        for bytes in [
            original[..original.len() - 1].to_vec(),
            whitespace_tail,
            incomplete_tail,
        ] {
            std::fs::write(&path, &bytes).unwrap();
            let store = ReadStore::new(8, policy::DEFAULT_READ_CACHE_BYTES);
            let view = store.read(&directory).unwrap();
            assert_eq!(view.state.last_seq, 1);
            let expected_offset = if bytes.ends_with(b"{") {
                original.len()
            } else {
                bytes.len()
            };
            assert_eq!(view.offset, expected_offset as u64);
            assert_eq!(store.list_item(&directory).unwrap().seq, 1);
            assert!(store.entries.lock().unwrap().views.is_empty());
            let mut file = std::fs::OpenOptions::new()
                .append(true)
                .open(&path)
                .unwrap();
            file.write_all(b"x\n").unwrap();
            assert!(engine::read_journal_values(&path, engine::JournalLimits::default()).is_err());
            assert!(store.read(&directory).is_err());
        }
        std::fs::remove_dir_all(directory).unwrap();
    }
    #[test]
    fn malformed_tails_and_lf_terminated_incomplete_json_are_errors() {
        let (directory, writer) = journal();
        drop(writer);
        let path = run_meta_dir(&directory).join("journal.jsonl");
        let original = std::fs::read(&path).unwrap();
        for tail in [b"{\"bad\":!}".as_slice(), b"{\n", b"\x0b", b"\xc2\xa0"] {
            let mut bytes = original.clone();
            bytes.extend_from_slice(tail);
            std::fs::write(&path, bytes).unwrap();
            assert!(engine::read_journal_values(&path, engine::JournalLimits::default()).is_err());
            let store = ReadStore::new(8, policy::DEFAULT_READ_CACHE_BYTES);
            assert!(store.read(&directory).is_err());
            assert!(store.entries.lock().unwrap().views.is_empty());
        }
        std::fs::remove_dir_all(directory).unwrap();
    }
    #[test]
    fn event_byte_limit_excludes_only_lf() {
        let (directory, writer) = journal();
        drop(writer);
        let path = run_meta_dir(&directory).join("journal.jsonl");
        let original = std::fs::read(&path).unwrap();
        let limit = engine::JournalLimits::default().max_event_bytes.unwrap();
        // Check both JSON and whitespace: size limits apply before blank-line
        // skipping, and an unterminated body gets no extra byte allowance.
        for whitespace in [false, true] {
            for extra in 0..=2 {
                for has_newline in [false, true] {
                    let mut bytes = if whitespace {
                        Vec::new()
                    } else {
                        original[..original.len() - 1].to_vec()
                    };
                    bytes.resize(limit + extra, b' ');
                    if has_newline {
                        bytes.push(b'\n');
                    }
                    std::fs::write(&path, &bytes).unwrap();
                    let scan = engine::read_journal_values(&path, engine::JournalLimits::default());
                    let store = ReadStore::new(8, policy::DEFAULT_READ_CACHE_BYTES);
                    let view = store.read(&directory);
                    assert_eq!(scan.is_ok(), extra == 0);
                    assert_eq!(view.is_ok(), scan.is_ok());
                    if let Ok(view) = view {
                        assert_eq!(view.count, usize::from(!whitespace));
                        assert_eq!(view.offset, bytes.len() as u64);
                        assert_eq!(
                            store.entries.lock().unwrap().views.len(),
                            usize::from(has_newline)
                        );
                    }
                }
            }
        }
        std::fs::remove_dir_all(directory).unwrap();
    }
    #[test]
    fn read_skips_blank_and_whitespace_only_lines() {
        let (directory, writer) = journal();
        writer
            .event("run_started", serde_json::json!({"generator":"test","generator_path":"test","contract_sha256":"abc","inputs":{},"resource_hashes":[],"step_budget_baseline":api::StepBudgetBaseline::INITIAL, "schema_version":1}))
            .unwrap();
        drop(writer);
        let path = run_meta_dir(&directory).join("journal.jsonl");
        let original = std::fs::read(&path).unwrap();
        let first_end = original.iter().position(|byte| *byte == b'\n').unwrap() + 1;
        let (first_line, rest) = original.split_at(first_end);
        let mut with_blanks = Vec::new();
        with_blanks.extend_from_slice(first_line);
        with_blanks.extend_from_slice(b"\n");
        with_blanks.extend_from_slice(b"   \n");
        with_blanks.extend_from_slice(rest);
        with_blanks.extend_from_slice(b"\t \t\n");
        std::fs::write(&path, &with_blanks).unwrap();
        let scan = engine::read_journal_values(&path, engine::JournalLimits::default()).unwrap();
        assert_eq!(
            scan.events.len(),
            2,
            "authoritative reader skips whitespace-only lines"
        );
        let authoritative = engine::RunState::fold_journal(&path).unwrap();
        assert_eq!(authoritative.last_seq, 2);
        let store = ReadStore::new(8, policy::DEFAULT_READ_CACHE_BYTES);
        let view = store
            .read(&directory)
            .expect("ReadStore must accept blank and ASCII-whitespace-only lines");
        assert_eq!(
            view.state.last_seq, authoritative.last_seq,
            "ReadStore must skip blank and whitespace-only lines like the engine reader"
        );
        assert_eq!(view.offset, with_blanks.len() as u64);
        assert_eq!(store.entries.lock().unwrap().views.len(), 1);
        let read = store.bytes_read.load(Ordering::Relaxed);
        store.read(&directory).unwrap();
        assert_eq!(store.bytes_read.load(Ordering::Relaxed), read);
        std::fs::remove_dir_all(directory).unwrap();
    }
}

#[cfg(test)]
mod benchmarks {
    use super::*;
    use std::sync::atomic::Ordering;
    fn percentile(mut values: Vec<f64>, percentile: f64) -> f64 {
        values.sort_by(f64::total_cmp);
        values[((values.len() - 1) as f64 * percentile).ceil() as usize]
    }
    #[test]
    #[ignore = "performance matrix; run explicitly with --ignored --exact"]
    fn read_view_performance_matrix() {
        let root = Utf8PathBuf::from_path_buf(std::env::temp_dir())
            .unwrap()
            .join(format!("qcg-benchmark-{}", uuid::Uuid::now_v7()));
        std::fs::create_dir_all(&root).unwrap();
        let mut rows = Vec::new();
        for runs in [100, 1000, 10000] {
            let directories = (0..runs)
                .map(|index| root.join(format!("run-{index}")))
                .collect::<Vec<_>>();
            for directory in &directories {
                std::fs::create_dir_all(run_meta_dir(directory)).unwrap();
                let writer = engine::JournalWriter::create(
                    &run_meta_dir(directory).join("journal.jsonl"),
                    "test",
                    false,
                    None,
                )
                .unwrap();
                writer.event("run_started",serde_json::json!({"generator":"test","generator_path":crate::DIRECT_FIXTURE.root,"contract_sha256":crate::DIRECT_FIXTURE.sha256,"inputs":{},"resource_hashes":[],"step_budget_baseline":api::StepBudgetBaseline::INITIAL, "schema_version":1})).unwrap();
            }
            for journal_mib in [1, 16, 64] {
                let path = run_meta_dir(&directories[0]).join("journal.jsonl");
                let identity = std::fs::read(&path).unwrap();
                // Keep the first identity; repeated runs of this case reset the
                // large target rather than accumulating prior measurements.
                let first = identity
                    .split_inclusive(|byte| *byte == b'\n')
                    .next()
                    .unwrap();
                let mut contents = first.to_vec();
                let mut seq = 2;
                let padding = "x".repeat(512 * 1024);
                loop {
                    let line = format!(
                        "{}\n",
                        serde_json::json!({"t":"budget_charged","seq":seq,"ts":"2026-10-02T00:00:00Z","run_id":"test","trace_id":api::trace_id_for_run("test"),"span_id":api::span_id_for_seq(seq),"amount":0,"node":"bench","padding":padding})
                    );
                    let remaining = journal_mib * 1024 * 1024 - contents.len();
                    if line.len() > remaining {
                        let overhead = line.len() - padding.len();
                        if remaining >= overhead {
                            let mut value: Value = serde_json::from_str(line.trim_end()).unwrap();
                            value["padding"] = Value::String("x".repeat(remaining - overhead));
                            let last = format!("{}\n", value);
                            assert_eq!(last.len(), remaining);
                            contents.extend_from_slice(last.as_bytes());
                            seq += 1;
                        }
                        break;
                    }
                    contents.extend_from_slice(line.as_bytes());
                    seq += 1;
                }

                std::fs::write(&path, &contents).unwrap();
                drop(contents);
                drop(identity);
                for readers in [1, 8, 64] {
                    let store = Arc::new(ReadStore::new(10000, 256 * 1024 * 1024));
                    let census = Instant::now();
                    for directory in directories.iter().skip(1) {
                        store.read(directory).unwrap();
                    }
                    let census_ms = census.elapsed().as_secs_f64() * 1000.0;
                    let baseline_bytes = store.bytes_read.load(Ordering::Relaxed);
                    let baseline_folds = store.applied.load(Ordering::Relaxed);
                    let repeated_census = Instant::now();
                    for directory in directories.iter().skip(1) {
                        store.read(directory).unwrap();
                    }
                    let warm_census_ms = repeated_census.elapsed().as_secs_f64() * 1000.0;
                    assert_eq!(
                        store.bytes_read.load(Ordering::Relaxed),
                        baseline_bytes,
                        "a fitting unchanged census must not reread journals"
                    );
                    assert_eq!(
                        store.applied.load(Ordering::Relaxed),
                        baseline_folds,
                        "a fitting unchanged census must not refold journals"
                    );
                    let mut cold = Vec::new();
                    let mut warm = Vec::new();
                    for iteration in 0..21 {
                        let barrier = Arc::new(std::sync::Barrier::new(readers));
                        let measurements = std::thread::scope(|scope| {
                            let handles = (0..readers)
                                .map(|_| {
                                    let store = store.clone();
                                    let directory = directories[0].clone();
                                    let barrier = barrier.clone();
                                    scope.spawn(move || {
                                        barrier.wait();
                                        let start = Instant::now();
                                        store.read(&directory).unwrap();
                                        start.elapsed().as_secs_f64() * 1000.0
                                    })
                                })
                                .collect::<Vec<_>>();
                            handles
                                .into_iter()
                                .map(|handle| handle.join().unwrap())
                                .collect::<Vec<_>>()
                        });
                        if iteration == 0 {
                            cold.extend(measurements);
                        } else {
                            warm.extend(measurements);
                        }
                    }
                    let after_bytes = store.bytes_read.load(Ordering::Relaxed);
                    let after_folds = store.applied.load(Ordering::Relaxed);
                    assert_eq!(
                        after_folds - baseline_folds,
                        seq - 1,
                        "single-flight must fold each target event only once"
                    );
                    let entries = store.entries.lock().unwrap();
                    let charged = entries
                        .views
                        .values()
                        .map(|entry| entry.bytes)
                        .sum::<usize>();
                    assert_eq!(charged, entries.bytes);
                    assert_eq!(entries.views.len(), entries.recency.len());
                    assert!(charged <= store.max_bytes);
                    assert!(entries.views.len() <= 10000);
                    #[cfg(unix)]
                    let usage = {
                        let mut usage = std::mem::MaybeUninit::<libc::rusage>::zeroed();
                        unsafe {
                            libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr());
                            usage.assume_init()
                        }
                    };
                    #[cfg(unix)]
                    let (rss, user, system) = (
                        usage.ru_maxrss,
                        usage.ru_utime.tv_sec as f64 + usage.ru_utime.tv_usec as f64 / 1e6,
                        usage.ru_stime.tv_sec as f64 + usage.ru_stime.tv_usec as f64 / 1e6,
                    );
                    #[cfg(not(unix))]
                    let (rss, user, system) = (0, 0.0, 0.0);
                    rows.push(serde_json::json!({"runs":runs,"readers":readers,"journal_mib":journal_mib,"journal_bytes":std::fs::metadata(&path).unwrap().len(),"census_ms":census_ms,"warm_census_ms":warm_census_ms,"cache_limit_bytes":store.max_bytes,"cold_p50_ms":percentile(cold.clone(),0.5),"cold_p95_ms":percentile(cold,0.95),"warm_p50_ms":percentile(warm.clone(),0.5),"warm_p95_ms":percentile(warm,0.95),"read_bytes":after_bytes-baseline_bytes,"fold_events":after_folds-baseline_folds,"retained_bytes_charged":charged,
                        "process_max_rss_native":rss,"process_user_cpu_seconds":user,"process_system_cpu_seconds":system
                    }));
                }
            }
            std::fs::remove_dir_all(&root).unwrap();
            std::fs::create_dir_all(&root).unwrap();
        }
        let path = std::env::var("QCG_BENCHMARK_REPORT")
            .unwrap_or_else(|_| "/tmp/qcg-read-benchmark.json".into());
        let path = if std::path::Path::new(&path).is_absolute() {
            std::path::PathBuf::from(path)
        } else {
            std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                .join("../..")
                .join(path)
        };
        std::fs::write(path, serde_json::to_vec_pretty(&rows).unwrap()).unwrap();
        std::fs::remove_dir_all(root).unwrap();
    }
}
