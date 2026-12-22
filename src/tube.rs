use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::mem::size_of;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use crate::heap::IndexHeap;
use crate::id_hash::IdMap;
use crate::histogram::Histogram;
use crate::job::{Job, JobState};
use crate::memory;

/// Ready heap key: (priority, job_id). Lower priority = higher urgency.
pub type ReadyKey = (u32, u64);

/// Delay heap key: (deadline_at, job_id). Instants are Copy + Ord.
pub type DelayKey = (Instant, u64);

#[derive(Debug, Default, Clone)]
pub struct TubeStats {
    pub urgent_ct: u64,
    pub buried_ct: u64,
    /// `aft:` jobs their group holds: on its waiting list, in no queue.
    pub held_ct: u64,
    pub reserved_ct: u64,
    pub pause_ct: u64,
    pub total_delete_ct: u64,
    pub total_jobs_ct: u64,

    // Throughput counters
    pub total_reserve_ct: u64,
    pub total_timeout_ct: u64,
    pub total_disconnect_ct: u64,
    pub total_loss_bury_ct: u64,
    pub total_bury_ct: u64,

    // Processing time stats
    pub processing_time_ewma: f64,
    pub processing_time_min: Option<f64>,
    pub processing_time_max: Option<f64>,
    pub processing_time_samples: u64,

    // Dual EWMA: fast (<100ms) vs slow (>=100ms)
    pub processing_time_ewma_fast: f64,
    pub processing_time_samples_fast: u64,
    pub processing_time_ewma_slow: f64,
    pub processing_time_samples_slow: u64,

    /// The last `RING_CAPACITY` processing times.
    pub processing_time_ring: VecDeque<f64>,

    // Queue time (put-to-reserve)
    pub queue_time_ewma: f64,
    pub queue_time_min: Option<f64>,
    pub queue_time_max: Option<f64>,
    pub queue_time_samples: u64,

    /// How long jobs were ready before a worker reserved them.
    pub time_ready: Histogram,
    /// How long workers held jobs, however that ended: a delete, a release, a
    /// bury, a timeout or a disconnect. `record_held` adds to it.
    pub time_reserved: Histogram,
    /// The moving average of those: what a reserve from the tube costs in
    /// worker time just now, which `weighted-fair` goes by. The histogram's
    /// recent mean is of too many jobs for that. A tube that slowed would go
    /// on being picked as often, and once it was quick again, hardly be picked
    /// to show it.
    pub time_reserved_ewma: f64,
    /// How long the jobs that workers finished took, put to delete.
    pub time_total: Histogram,
    /// How long the tube has had a job that a worker could take, and no worker
    /// free to: see `ServerState::count_short_of_workers`.
    pub time_short_of_workers: Duration,

    pub idp_dedups: IdpDedups,
}

/// `idp:` dedups, by the state of the job the put matched. Hits on a buried
/// job are the ones to alert on: the put kicked it, but it had failed.
#[derive(Debug, Default, Clone, Copy)]
pub struct IdpDedups {
    pub ready: u64,
    pub reserved: u64,
    pub delayed: u64,
    pub buried: u64,
    /// Hits on a cooldown tombstone, whose job is already deleted.
    pub deleted: u64,
}

impl IdpDedups {
    /// Count one dedup against a job in `state`; `None` for a tombstone.
    pub fn count(&mut self, state: Option<JobState>) {
        let ct = match state {
            Some(JobState::Ready) => &mut self.ready,
            Some(JobState::Reserved) => &mut self.reserved,
            Some(JobState::Delayed) => &mut self.delayed,
            Some(JobState::Buried) => &mut self.buried,
            None => &mut self.deleted,
        };
        *ct += 1;
    }

    pub fn total(&self) -> u64 {
        self.ready + self.reserved + self.delayed + self.buried + self.deleted
    }
}

const RING_CAPACITY: usize = 1000;

/// EWMA smoothing factor for all timing stats: what the newest sample counts
/// for.
pub const EWMA_ALPHA: f64 = 0.1;

impl TubeStats {

    pub fn update_ewma(ewma: &mut f64, samples: &mut u64, value: f64, alpha: f64) {
        *samples += 1;
        if *samples == 1 {
            *ewma = value;
        } else {
            *ewma = alpha * value + (1.0 - alpha) * *ewma;
        }
    }

    /// A worker has let go of a job it held for `held`, however that ended.
    pub fn record_held(&mut self, held: Duration, now: Instant) {
        let mut samples = self.time_reserved.samples();
        let secs = held.as_secs_f64();
        Self::update_ewma(&mut self.time_reserved_ewma, &mut samples, secs, EWMA_ALPHA);
        self.time_reserved.record(held, now);
    }

    pub fn record_timing(
        ewma: &mut f64, samples: &mut u64,
        min: &mut Option<f64>, max: &mut Option<f64>,
        value: f64, alpha: f64,
    ) {
        Self::update_ewma(ewma, samples, value, alpha);
        *min = Some(min.map_or(value, |m| m.min(value)));
        *max = Some(max.map_or(value, |m| m.max(value)));
    }

    pub fn record_sample(&mut self, secs: f64) {
        if self.processing_time_ring.len() >= RING_CAPACITY {
            self.processing_time_ring.pop_front();
        }
        self.processing_time_ring.push_back(secs);
    }

    pub fn bury_rate(&self) -> f64 {
        if self.total_reserve_ct > 0 {
            self.total_bury_ct as f64 / self.total_reserve_ct as f64
        } else {
            0.0
        }
    }

    /// Compute p50/p95/p99 over the last `RING_CAPACITY` samples, in one ring:
    /// one each for fast and slow samples made the slow ones half of what this
    /// looked at once both were full, however few of the jobs were slow.
    pub fn percentiles(&self) -> (f64, f64, f64) {
        if self.processing_time_ring.is_empty() {
            return (0.0, 0.0, 0.0);
        }
        let mut sorted: Vec<f64> = self.processing_time_ring.iter().copied().collect();
        sorted.sort_unstable_by(f64::total_cmp);
        let len = sorted.len();
        let p = |pct: f64| -> f64 {
            let idx = ((pct / 100.0) * (len - 1) as f64).round() as usize;
            sorted[idx.min(len - 1)]
        };
        (p(50.0), p(95.0), p(99.0))
    }
}

/// A ready job's keys: its `rate:` key, and its `con:` key.
type KeyPair = (Option<Arc<str>>, Option<Arc<str>>);

/// What a job with either key takes in a [`ReadyQueue`]: its places in
/// `keyed` and `entry_of`.
pub(crate) const KEYED: u64 = memory::in_btree(size_of::<(KeyPair, ReadyKey)>())
    + memory::in_table(size_of::<(u64, (KeyPair, ReadyKey))>());

/// What a key takes in a [`ReadyQueue`] beside its jobs: its best job, as one
/// of the pair of keys' heads, and for a `rate:` key as its own head too.
pub(crate) const CON_HEAD: u64 = memory::in_btree(size_of::<(Option<Arc<str>>, ReadyKey)>());
pub(crate) const RATE_HEADS: u64 = 2 * CON_HEAD;

/// A tube's ready jobs, filed so a reserve can step past a blocked `con:` or
/// `rate:` key in one move instead of one job at a time.
///
/// Jobs with neither key sit in `free`. The rest sit in `keyed`, grouped by
/// `rate:` key and within that by `con:` key, jobs with no `rate:` key being
/// one more group. Each pair of keys' best job also sits in `con_heads`, and
/// each group's in `rate_heads`.
///
/// Whether a key is blocked depends only on the key (a `con:` key's
/// reservations against its limit, and either's interval), so when its best
/// job is blocked, every job behind it is too. A reserve walks the heads
/// rather than jobs: it passes one entry per blocked `rate:` key, whatever
/// `con:` keys its jobs have, and one per blocked `con:` key in each group
/// that isn't blocked, however deep any backlog grows.
///
/// Not the other way round, `con:` first, nor by the pair alone: there may be
/// a `con:` key per order, so a blocked `rate:` key would be met once per
/// order, and a key with an interval is blocked most of the time.
///
/// A `con:` key is blocked while it holds as many reservations as its limit
/// allows, which is bounded by the jobs in flight, except for a key paused
/// with `limit=0`, or while it waits out an interval (`con-set`). Those, and
/// `rate:` keys waiting out theirs, are blocked with nothing running, and
/// bounded by the keys with settings (`con::MAX_SETTINGS`).
///
/// The heads include blocked keys' as well as unblocked ones'. A key is
/// shared by every tube, so holding only unblocked heads would mean updating
/// each tube with that key's jobs whenever it blocked or freed; checking at
/// reserve time keeps the queue self-contained.
#[derive(Debug, Default)]
pub struct ReadyQueue {
    /// Ready jobs with neither key.
    free: IndexHeap<ReadyKey>,
    /// Ready jobs with a key, ordered by their keys and then ready key, so
    /// each pair of keys' jobs are one range with its best job first. A
    /// pair's jobs share one allocation of each key's name.
    keyed: BTreeSet<(KeyPair, ReadyKey)>,
    /// Each keyed job's entry in `keyed`, so a job can be removed by id.
    entry_of: IdMap<u64, (KeyPair, ReadyKey)>,
    /// The best job of each pair of keys, ordered by its `rate:` key, or none,
    /// and then ready key.
    con_heads: BTreeSet<(Option<Arc<str>>, ReadyKey)>,
    /// The best job of each `rate:` key, and of the jobs without one, with the
    /// key: a reserve checks it for every blocked one it passes.
    rate_heads: BTreeMap<ReadyKey, Option<Arc<str>>>,
}

impl ReadyQueue {
    pub fn len(&self) -> usize {
        self.free.len() + self.entry_of.len()
    }

    pub fn is_empty(&self) -> bool {
        self.free.is_empty() && self.entry_of.is_empty()
    }

    /// Give back the room a burst left behind ([`crate::shrink`]). The sets
    /// free theirs as they empty.
    pub fn shrink_if_sparse(&mut self) {
        self.free.shrink_if_sparse();
        crate::shrink::shrink_if_sparse(&mut self.entry_of);
    }

    /// Entries the queue's largest part has room for without growing.
    #[cfg(test)]
    pub fn capacity(&self) -> usize {
        self.free.capacity().max(self.entry_of.capacity())
    }

    /// Every job in the queue, in no particular order.
    pub fn ids(&self) -> Vec<u64> {
        let mut ids = self.free.ids();
        ids.extend(self.entry_of.keys());
        ids
    }

    /// The best ready job, blocked or not: what `peek-ready` shows.
    pub fn peek(&self) -> Option<(ReadyKey, u64)> {
        let keyed = self.rate_heads.keys().next().map(|&rk| (rk, rk.1));
        self.free.peek().copied().into_iter().chain(keyed).min()
    }

    /// Queue `job` under its ready key, filed by its `con:` and `rate:` keys
    /// if it has any. A job already queued is left where it is.
    pub fn insert(&mut self, job: &Job) {
        let (rk, id) = (job.ready_key(), job.id);
        let con = job.concurrency_key().map(|(key, _)| key.as_str());
        let rate = job.rate_key();
        if self.entry_of.contains_key(&id) {
            return;
        }
        if con.is_none() && rate.is_none() {
            self.free.insert(rk, id);
            return;
        }
        if self.free.contains(id) {
            return;
        }
        let pair: KeyPair = (rate.map(Arc::from), con.map(Arc::from));
        let (pair, head) = match self.head_of(&pair) {
            Some((shared, head)) => (shared.clone(), Some(*head)),
            None => (pair, None),
        };
        if head.is_none_or(|head| rk < head) {
            self.move_head(&pair.0, head, Some(rk));
        }
        self.keyed.insert((pair.clone(), rk));
        self.entry_of.insert(id, (pair, rk));
    }

    pub fn remove_by_id(&mut self, id: u64) -> Option<(ReadyKey, u64)> {
        if let Some(entry) = self.free.remove_by_id(id) {
            return Some(entry);
        }
        let entry = self.entry_of.remove(&id)?;
        self.keyed.remove(&entry);
        let (pair, rk) = entry;
        if self.con_heads.contains(&(pair.0.clone(), rk)) {
            let next = self.head_of(&pair).map(|&(_, rk)| rk);
            self.move_head(&pair.0, Some(rk), next);
        }
        Some((rk, id))
    }

    pub fn clear(&mut self) {
        *self = Self::default();
    }

    /// The best job that neither of its keys blocks. `con_blocked` is asked
    /// about the `con:` key of the job given and `rate_blocked` about the
    /// `rate:` key given, and only for the heads ahead of the best job found
    /// so far.
    pub fn best_unblocked(
        &self,
        con_blocked: impl Fn(u64) -> bool,
        rate_blocked: impl Fn(&str) -> bool,
    ) -> Option<(ReadyKey, u64)> {
        let mut best = self.free.peek().map(|&(rk, _)| rk);
        let ahead = |rk: ReadyKey, best: Option<ReadyKey>| best.is_none_or(|b| rk < b);
        for (&head, rate) in &self.rate_heads {
            if !ahead(head, best) {
                break;
            }
            if rate.as_deref().is_some_and(&rate_blocked) {
                continue;
            }
            // The group's pairs of keys, the one with the best job first.
            let unblocked = self
                .con_heads
                .range((rate.clone(), head)..)
                .take_while(|(r, rk)| r == rate && ahead(*rk, best))
                .find(|(_, rk)| !con_blocked(rk.1));
            if let Some(&(_, rk)) = unblocked {
                best = Some(rk);
            }
        }
        best.map(|rk| (rk, rk.1))
    }

    /// The entry in `keyed` of the best job with `pair`'s keys.
    fn head_of(&self, pair: &KeyPair) -> Option<&(KeyPair, ReadyKey)> {
        self.keyed
            .range((pair.clone(), (0, 0))..)
            .next()
            .filter(|(p, _)| p == pair)
    }

    /// The best job with `rate:` key `rate`, or without one.
    fn rate_head(&self, rate: &Option<Arc<str>>) -> Option<ReadyKey> {
        self.con_heads
            .range((rate.clone(), (0, 0))..)
            .next()
            .filter(|(r, _)| r == rate)
            .map(|&(_, rk)| rk)
    }

    /// The best job of one of the pairs of keys with `rate:` key `rate` was
    /// `old`, and is now `new`.
    fn move_head(&mut self, rate: &Option<Arc<str>>, old: Option<ReadyKey>, new: Option<ReadyKey>) {
        let was = self.rate_head(rate);
        if let Some(old) = old {
            self.con_heads.remove(&(rate.clone(), old));
        }
        if let Some(new) = new {
            self.con_heads.insert((rate.clone(), new));
        }
        let is = self.rate_head(rate);
        if is != was {
            if let Some(was) = was {
                self.rate_heads.remove(&was);
            }
            if let Some(is) = is {
                self.rate_heads.insert(is, rate.clone());
            }
        }
    }

    /// Panic unless the indexes agree: `entry_of` and `keyed` hold the same
    /// jobs, none of them in `free`, and the heads are exactly the best jobs.
    #[cfg(test)]
    pub fn assert_consistent(&self) {
        let mut entries: Vec<_> = self.entry_of.values().cloned().collect();
        entries.sort();
        let keyed: Vec<_> = self.keyed.iter().cloned().collect();
        assert_eq!(entries, keyed, "entry_of and keyed disagree");
        assert!(self.entry_of.iter().all(|(&id, (_, rk))| rk.1 == id));
        let free = self.free.ids();
        assert!(free.iter().all(|id| !self.entry_of.contains_key(id)));

        let mut pairs: HashMap<&KeyPair, ReadyKey> = HashMap::new();
        let mut rates: HashMap<&Option<Arc<str>>, ReadyKey> = HashMap::new();
        for (pair, rk) in &self.keyed {
            pairs.entry(pair).or_insert(*rk);
            let best = rates.entry(&pair.0).or_insert(*rk);
            *best = (*best).min(*rk);
        }
        let want: BTreeSet<_> = pairs.iter().map(|(p, rk)| (p.0.clone(), *rk)).collect();
        assert_eq!(self.con_heads, want, "con_heads are not each pair's best");
        let want: BTreeMap<_, _> = rates.iter().map(|(&r, &rk)| (rk, r.clone())).collect();
        assert_eq!(self.rate_heads, want, "rate_heads are not each key's best");
    }
}

/// An `idp:` key's cooldown after its job was deleted: a put with the key
/// is answered with `job_id` until `expires_at`.
#[derive(Debug, Clone, Copy)]
pub struct Cooldown {
    pub job_id: u64,
    pub expires_at: SystemTime,
    /// Its WAL tombstone record, which holds a reference on its segment
    /// until the cooldown ends. `None` without persistence.
    pub record: Option<crate::wal::RecordRef>,
}

#[derive(Debug)]
pub struct Tube {
    /// Shared with every job in the tube via `Job.tube_name` — the
    /// single allocation behind all those `Arc<str>` clones.
    pub name: Arc<str>,
    pub ready: ReadyQueue,
    pub delay: IndexHeap<DelayKey>,
    pub buried: VecDeque<u64>,
    pub stat: TubeStats,
    /// The newest job that holds each `idp:` key, which is the one a put with
    /// the key finds unless it's buried (`ServerState::job_for_idp_key`). Kept
    /// by `hold_idp_key` and `drop_idp_key`.
    pub idempotency_keys: HashMap<String, u64>,
    /// The older jobs also waiting with a key, where `idempotency_keys` has the
    /// newest. Only `until-reserved` jobs: one lets go of its key when it's
    /// reserved, a put queues another, and the first is then released, say.
    pub idempotency_behind: HashMap<String, BTreeSet<u64>>,
    /// Keyed by the same `Arc` as the key's entry in `ServerState::cooldown_expiry`.
    pub idempotency_cooldowns: HashMap<Arc<str>, Cooldown>,
    pub using_ct: u32,
    pub watching_ct: u32,
    pub pause: Duration,
    pub unpause_at: Option<Instant>,
    /// The parked reserves watching this tube, by arrival (`seq`), so the
    /// first is the one a job here should go to.
    pub waiters: BTreeSet<u64>,
}

impl Tube {
    pub fn new(name: &str) -> Self {
        Tube {
            name: Arc::from(name),
            ready: ReadyQueue::default(),
            delay: IndexHeap::new(),
            buried: VecDeque::new(),
            idempotency_keys: HashMap::new(),
            idempotency_behind: HashMap::new(),
            idempotency_cooldowns: HashMap::new(),
            stat: TubeStats::default(),
            using_ct: 0,
            watching_ct: 0,
            pause: Duration::ZERO,
            unpause_at: None,
            waiters: BTreeSet::new(),
        }
    }

    pub fn is_paused(&self) -> bool {
        if let Some(unpause_at) = self.unpause_at {
            Instant::now() < unpause_at
        } else {
            false
        }
    }

    pub fn has_ready(&self) -> bool {
        !self.ready.is_empty()
    }

    pub fn has_delayed(&self) -> bool {
        !self.delay.is_empty()
    }

    pub fn has_buried(&self) -> bool {
        !self.buried.is_empty()
    }

    /// Take `id` off the buried list. The search stops at the job and the
    /// removal shifts whichever side of the gap is shorter, so a cleanup loop
    /// (`peek-buried`, then a command on the id), which takes jobs from the
    /// front, costs the same each step however many are buried.
    pub fn remove_buried(&mut self, id: u64) {
        if let Some(i) = self.buried.iter().position(|&jid| jid == id) {
            self.buried.remove(i);
        }
    }

    /// Job `id` holds `key` ([`Job::held_idp_key`]): name it, or the newest if
    /// others hold it too. Nothing changes if it was held already. Going by
    /// the newest, a restart names the same one, whatever order it finds the
    /// jobs in.
    ///
    /// [`Job::held_idp_key`]: crate::job::Job::held_idp_key
    pub fn hold_idp_key(&mut self, key: &str, id: u64) {
        let Some(named) = self.idempotency_keys.get_mut(key) else {
            self.idempotency_keys.insert(key.to_owned(), id);
            return;
        };
        if *named == id {
            return;
        }
        let older = id.min(*named);
        *named = id.max(*named);
        self.idempotency_behind
            .entry(key.to_owned())
            .or_default()
            .insert(older);
    }

    /// Job `id` holds `key` no longer, if it did. The next newest that does
    /// is named instead.
    pub fn drop_idp_key(&mut self, key: &str, id: u64) {
        let Some(named) = self.idempotency_keys.get_mut(key) else {
            return;
        };
        let Some(behind) = self.idempotency_behind.get_mut(key) else {
            if *named == id {
                self.idempotency_keys.remove(key);
            }
            return;
        };
        if *named != id {
            behind.remove(&id);
        } else if let Some(next) = behind.pop_last() {
            *named = next;
        }
        if behind.is_empty() {
            self.idempotency_behind.remove(key);
        }
    }

    /// Give back the room a burst of jobs left behind ([`crate::shrink`]).
    pub fn shrink_if_sparse(&mut self) {
        self.ready.shrink_if_sparse();
        self.delay.shrink_if_sparse();
        crate::shrink::shrink_if_sparse(&mut self.buried);
        crate::shrink::shrink_if_sparse(&mut self.idempotency_keys);
        crate::shrink::shrink_if_sparse(&mut self.idempotency_behind);
        crate::shrink::shrink_if_sparse(&mut self.idempotency_cooldowns);
    }

    /// Returns true if the tube is completely empty and unused.
    ///
    /// Reserved jobs live in `conn.reserved_jobs`, not in any tube
    /// structure, so `reserved_ct` is the only thing keeping a tube with
    /// in-flight jobs alive — without it, idle GC would delete the tube
    /// and release/bury/TTR-expiry would re-enqueue into a void. Held
    /// `aft:` jobs are the same: they live on their group's waiting list,
    /// and `held_ct` keeps the tube for group completion to promote into.
    ///
    /// An unexpired pause also holds the tube open. Memory holds the pause
    /// nowhere but in this struct, so reaping a drained-but-paused tube
    /// silently discards it: the operator's "stop this tube while we
    /// investigate" survives only as long as the last job does, and work
    /// arriving afterwards is reservable immediately. Keeping it costs
    /// nothing unbounded — `unpause_at` expires on its own, and the next
    /// tick reaps the tube then. Deliberate divergence from beanstalkd,
    /// which frees the tube on its refcount without consulting the pause.
    /// One that has run out counts until the tick sweeps it, which lets its
    /// WAL record go.
    pub fn is_idle(&self) -> bool {
        self.ready.is_empty()
            && self.delay.is_empty()
            && self.buried.is_empty()
            && self.waiters.is_empty()
            && self.stat.reserved_ct == 0
            && self.stat.held_ct == 0
            && self.idempotency_keys.is_empty()
            && self.idempotency_cooldowns.is_empty()
            && self.using_ct == 0
            && self.watching_ct == 0
            && self.unpause_at.is_none()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::job::JobExt;

    #[test]
    fn test_tube_new() {
        let t = Tube::new("default");
        assert_eq!(t.name.as_ref(), "default");
        assert!(t.ready.is_empty());
        assert!(t.delay.is_empty());
        assert!(t.buried.is_empty());
        assert!(t.waiters.is_empty());
        assert!(!t.is_paused());
        assert!(t.is_idle());
    }

    /// A few slow jobs among many fast ones mustn't pass for half of them,
    /// even once there have been a thousand.
    #[test]
    fn test_percentiles_of_mostly_fast_jobs_are_fast() {
        let mut s = TubeStats::default();
        for i in 0..100_000 {
            s.record_sample(if i % 50 == 0 { 0.200 } else { 0.010 });
        }
        assert_eq!(s.percentiles(), (0.010, 0.010, 0.200));
    }

    #[test]
    fn test_percentiles_empty_is_zero() {
        let s = TubeStats::default();
        assert_eq!(s.percentiles(), (0.0, 0.0, 0.0));
    }

    // Adapted from cttest_ms_append -- tests watch set add
    #[test]
    fn test_watch_set_add() {
        let watch: Vec<String> = vec!["tube1".into(), "tube2".into()];
        assert_eq!(watch.len(), 2);
        assert!(watch.contains(&"tube1".to_string()));
        assert!(watch.contains(&"tube2".to_string()));
    }

    // Adapted from cttest_ms_remove
    #[test]
    fn test_watch_set_remove() {
        let mut watch: Vec<String> = Vec::new();
        watch.push("tube1".into());
        watch.push("tube2".into());
        watch.push("tube3".into());

        watch.retain(|t| t != "tube2");
        assert_eq!(watch.len(), 2);
        assert!(!watch.contains(&"tube2".to_string()));
    }

    // Adapted from cttest_ms_contains
    #[test]
    fn test_watch_set_contains() {
        let watch: Vec<String> = vec!["tube1".into()];
        assert!(watch.contains(&"tube1".to_string()));
        assert!(!watch.contains(&"tube2".to_string()));
    }

    // Adapted from cttest_ms_clear_empty
    #[test]
    fn test_watch_set_clear() {
        let mut watch: Vec<String> = Vec::new();
        watch.clear(); // clearing empty is fine
        assert_eq!(watch.len(), 0);

        watch.push("tube1".into());
        watch.clear();
        assert_eq!(watch.len(), 0);
    }

    // Adapted from cttest_ms_take
    #[test]
    fn test_watch_set_take() {
        let mut watch: VecDeque<String> = VecDeque::new();
        watch.push_back("tube1".into());
        watch.push_back("tube2".into());

        let taken = watch.pop_front();
        assert_eq!(taken.as_deref(), Some("tube1"));
        assert_eq!(watch.len(), 1);
    }

    // Adapted from cttest_ms_take_sequence
    #[test]
    fn test_watch_set_take_sequence() {
        let mut watch: VecDeque<String> = VecDeque::new();
        watch.push_back("a".into());
        watch.push_back("b".into());
        watch.push_back("c".into());

        assert_eq!(watch.pop_front().as_deref(), Some("a"));
        assert_eq!(watch.pop_front().as_deref(), Some("b"));
        assert_eq!(watch.pop_front().as_deref(), Some("c"));
        assert!(watch.is_empty());
    }

    #[test]
    fn test_tube_stats_defaults() {
        let stats = TubeStats::default();
        assert_eq!(stats.total_reserve_ct, 0);
        assert_eq!(stats.total_timeout_ct, 0);
        assert_eq!(stats.total_bury_ct, 0);
        assert_eq!(stats.processing_time_samples, 0);
        assert_eq!(stats.processing_time_ewma, 0.0);
        assert!(stats.processing_time_min.is_none());
        assert!(stats.processing_time_max.is_none());
    }

    fn job(id: u64, pri: u32, con: Option<&str>) -> Job {
        keyed_job(id, pri, con, None)
    }

    fn keyed_job(id: u64, pri: u32, con: Option<&str>, rate: Option<&str>) -> Job {
        let mut job = Job::new(
            id,
            pri,
            Duration::ZERO,
            Duration::from_secs(60),
            Vec::new(),
            "test",
        );
        job.set_ext(JobExt {
            concurrency_key: con.map(|key| (key.to_string(), 1)),
            rate_key: rate.map(Into::into),
            ..Default::default()
        });
        job
    }

    #[test]
    fn test_tube_ready_heap() {
        let mut t = Tube::new("test");
        // Insert jobs with different priorities
        t.ready.insert(&job(1, 5, None));
        t.ready.insert(&job(2, 1, None));
        t.ready.insert(&job(3, 3, None));

        assert!(t.has_ready());
        assert_eq!(t.ready.len(), 3);

        // Priority 1 comes first (job id 2)
        assert_eq!(t.ready.peek(), Some(((1, 2), 2)));
    }

    #[test]
    fn test_ready_queue_heads_follow_inserts_and_removals() {
        let mut q = ReadyQueue::default();
        q.insert(&job(1, 5, Some("a")));
        q.insert(&job(2, 3, Some("a"))); // better than job 1: becomes a's head
        q.insert(&job(3, 9, Some("a")));
        q.insert(&job(4, 4, None));
        q.assert_consistent();
        assert_eq!(q.len(), 4);
        assert_eq!(q.peek(), Some(((3, 2), 2)));

        // Removing the head promotes the key's next best job.
        assert_eq!(q.remove_by_id(2), Some(((3, 2), 2)));
        q.assert_consistent();
        assert_eq!(q.peek(), Some(((4, 4), 4)));
        assert_eq!(q.best_unblocked(|_| false, |_| false), Some(((4, 4), 4)));

        // Removing a job behind the head leaves the head alone.
        assert_eq!(q.remove_by_id(3), Some(((9, 3), 3)));
        q.assert_consistent();
        assert_eq!(q.remove_by_id(3), None);

        // The key's last job frees the key.
        q.remove_by_id(1);
        q.assert_consistent();
        assert!(q.rate_heads.is_empty());
        assert_eq!(q.ids(), vec![4]);

        // A job already queued is not queued twice.
        q.insert(&job(4, 0, None));
        assert_eq!(q.len(), 1);
        assert_eq!(q.peek(), Some(((4, 4), 4)));

        q.clear();
        assert!(q.is_empty());
        assert_eq!(q.peek(), None);
    }

    #[test]
    fn test_best_unblocked_skips_a_blocked_key_in_one_step() {
        let mut q = ReadyQueue::default();
        for id in 1..=1000 {
            q.insert(&job(id, 0, Some("a")));
        }
        q.insert(&job(1001, 0, Some("b")));
        q.insert(&job(1002, 0, None));
        q.assert_consistent();

        let asked = std::cell::Cell::new(0);
        let blocked = |id: u64| {
            asked.set(asked.get() + 1);
            id <= 1000
        };
        let free = |_: &str| false;
        assert_eq!(q.best_unblocked(blocked, free), Some(((0, 1001), 1001)));
        assert_eq!(asked.get(), 2, "a's head, then b's head: not a's backlog");

        // peek-ready still shows the blocked job at the top.
        assert_eq!(q.peek(), Some(((0, 1), 1)));
        // With every key blocked, the untagged job is next.
        let both = |id| id <= 1001;
        assert_eq!(q.best_unblocked(both, free), Some(((0, 1002), 1002)));
        // And with nothing unblocked at all, there is nothing to reserve.
        q.remove_by_id(1002);
        assert_eq!(q.best_unblocked(|_| true, free), None);
    }

    /// A blocked `rate:` key is passed in one step, though each of its jobs
    /// has a `con:` key of its own, and a blocked `con:` key in one step for
    /// each group it's in.
    #[test]
    fn test_best_unblocked_skips_a_blocked_rate_key_in_one_step() {
        let mut q = ReadyQueue::default();
        for id in 1..=1000 {
            let order = format!("order-{id}");
            q.insert(&keyed_job(id, 0, Some(&order), Some("shopify")));
        }
        q.insert(&keyed_job(1001, 1, Some("busy"), Some("stripe")));
        q.insert(&keyed_job(1002, 1, Some("busy"), None));
        q.insert(&keyed_job(1003, 2, Some("order-1"), Some("stripe")));
        q.insert(&keyed_job(1004, 2, None, Some("stripe")));
        q.assert_consistent();

        let asked = std::cell::RefCell::new(Vec::new());
        let con_blocked = |id: u64| {
            asked.borrow_mut().push(id.to_string());
            [1001, 1002].contains(&id)
        };
        let rate_blocked = |key: &str| {
            asked.borrow_mut().push(key.to_string());
            key == "shopify"
        };
        let best = q.best_unblocked(con_blocked, rate_blocked);
        assert_eq!(best, Some(((2, 1003), 1003)));
        // shopify; stripe, then its con: keys' heads; and the head of the jobs
        // with no rate: key.
        assert_eq!(asked.take(), ["shopify", "stripe", "1001", "1003", "1002"]);

        // The groups' heads follow their best job as it comes and goes.
        assert_eq!(q.peek(), Some(((0, 1), 1)));
        for id in (1..=1000).chain([1001, 1003]) {
            q.remove_by_id(id);
            q.assert_consistent();
        }
        assert_eq!(q.peek(), Some(((1, 1002), 1002)));
        assert_eq!(
            q.best_unblocked(|_| true, |_| false),
            None,
            "asked of a job with no con: key too: the caller says it's free"
        );
        assert_eq!(
            q.best_unblocked(|id| id == 1002, |_| false),
            Some(((2, 1004), 1004))
        );
    }

    #[test]
    fn test_best_unblocked_prefers_a_better_untagged_job() {
        let mut q = ReadyQueue::default();
        q.insert(&job(1, 5, Some("a")));
        q.insert(&job(2, 1, None));
        // The untagged job wins without consulting the key at all.
        assert_eq!(
            q.best_unblocked(|_| panic!("no key needed"), |_| panic!("no key needed")),
            Some(((1, 2), 2))
        );
    }

    #[test]
    fn test_tube_with_reserved_jobs_not_idle() {
        let mut t = Tube::new("test");
        assert!(t.is_idle());
        t.stat.reserved_ct = 1;
        assert!(!t.is_idle());
        t.stat.reserved_ct = 0;
        assert!(t.is_idle());
    }

    #[test]
    fn test_tube_pause() {
        let mut t = Tube::new("test");
        assert!(!t.is_paused());

        t.pause = Duration::from_secs(60);
        t.unpause_at = Some(Instant::now() + Duration::from_secs(60));
        assert!(t.is_paused());
    }

    /// The idle reaper is the only caller of `is_idle`, so a drained but
    /// still-paused tube must report non-idle — otherwise the pause is
    /// collected along with the tube and work arriving next is reservable
    /// at once.
    #[test]
    fn test_drained_but_paused_tube_is_not_idle() {
        let mut t = Tube::new("test");
        assert!(t.is_idle(), "empty unpaused tube is idle");

        t.pause = Duration::from_secs(60);
        t.unpause_at = Some(Instant::now() + Duration::from_secs(60));
        assert!(!t.is_idle(), "a live pause holds a drained tube open");

        // One that's over holds it only until the tick sweeps it.
        t.unpause_at = Some(Instant::now() - Duration::from_secs(1));
        assert!(!t.is_paused());
        assert!(!t.is_idle());
        t.unpause_at = None;
        assert!(
            t.is_idle(),
            "an ended pause releases the tube to the reaper"
        );
    }
}
