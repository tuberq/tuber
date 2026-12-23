//! `con:` keys: what each key has running, the limits its jobs declare, and
//! the settings `con-set` gives it, held in one entry per key so a reserve
//! asks one table whether a key is blocked.
//!
//! A key's settings live in the server, not on its jobs (#12): a `limit`
//! overriding every job's `:N`, and an `interval`, the least time between
//! starts of the key's jobs, measured from the last. With `-b` the limit is
//! in the WAL too (`wal::StoredSetting`), so it outlasts a restart; the
//! interval is held in memory only.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap, HashMap};
use std::mem::size_of;
use std::time::{Duration, Instant};

use crate::job::Job;
use crate::memory;

/// Most keys with settings. Bounds the table `list-cons` walks.
pub const MAX_SETTINGS: usize = 10_000;

/// Longest interval, a day. Anything slower is a schedule's job, and the cap
/// catches a mistake in units.
pub const MAX_INTERVAL: Duration = Duration::from_millis(86_400_000);

/// One setting in a `con-set`: left as it is, cleared (`-`), or set.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Setting<T> {
    #[default]
    Keep,
    Clear,
    Set(T),
}

/// What a `con-set`'s `if-` check expects of a setting: none set (`-`), or
/// this value in force.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Expect<T> {
    Unset,
    Is(T),
}

impl<T> From<Option<T>> for Expect<T> {
    fn from(v: Option<T>) -> Self {
        v.map_or(Expect::Unset, Expect::Is)
    }
}

/// A parsed `con-set`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConSet {
    pub key: String,
    pub limit: Setting<u32>,
    pub interval: Setting<Duration>,
    pub if_limit: Option<Expect<u32>>,
    pub if_interval: Option<Expect<Duration>>,
}

/// How a `con-set` went, with the key's limit and interval in force after it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SetOutcome {
    /// Applied.
    Set { limit: u32, interval: Duration },
    /// An `if-` check failed, so nothing changed.
    Changed { limit: u32, interval: Duration },
    /// The key would be one more with settings than `MAX_SETTINGS`.
    Full,
}

/// One `con:` key's state.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct ConKey {
    /// Jobs with the key, whatever their state. The key has its entry, and is
    /// charged for, as long as there's one: a delayed or buried job's key is
    /// going to need it, when there may be no room left.
    pub jobs: u32,
    /// Reservations held by the key's jobs.
    pub running: u32,
    /// The limits declared by the key's ready and reserved jobs, as limit →
    /// jobs declaring it. Without a limit setting the key's limit is the
    /// smallest, so a job asking for one at a time never runs beside another,
    /// whichever was reserved first. Counted while a setting overrides them,
    /// so clearing it falls back at once.
    pub declared: BTreeMap<u32, u32>,
    /// `con-set`'s limit, overriding `declared` both ways. 0 pauses the key.
    pub limit: Option<u32>,
    /// `con-set`'s interval: at least this long between starts.
    pub interval: Option<Duration>,
    /// When the key's last job was reserved, kept while it has an interval.
    pub last_start: Option<Instant>,
}

impl ConKey {
    /// Whether there's nothing to say of the key: no settings, and no ready
    /// or reserved jobs.
    pub fn is_idle(&self) -> bool {
        self.running == 0 && self.declared.is_empty() && !self.has_settings()
    }

    pub fn has_settings(&self) -> bool {
        self.limit.is_some() || self.interval.is_some()
    }

    /// The key's limit in force: its setting, or else the strictest its ready
    /// and reserved jobs declare, 1 if none do.
    pub fn limit(&self) -> u32 {
        self.limit
            .unwrap_or_else(|| self.declared.keys().next().copied().unwrap_or(1))
    }

    /// The limit in force for a job declaring `own`: as [`ConKey::limit`],
    /// but taking `own` among the declared. A ready job's own limit is
    /// already among them; a buried or delayed one (`reserve-job`) isn't
    /// counted yet, so it's taken too.
    pub fn limit_for(&self, own: u32) -> u32 {
        self.limit.unwrap_or_else(|| {
            self.declared
                .keys()
                .next()
                .map_or(own, |&strictest| strictest.min(own))
        })
    }

    /// How long until the key's interval lets another job start: zero if it
    /// can now. Subtracts rather than adds to an `Instant`, so it can't
    /// overflow.
    pub fn interval_left(&self, now: Instant) -> Duration {
        match (self.interval, self.last_start) {
            (Some(interval), Some(last)) => {
                interval.saturating_sub(now.saturating_duration_since(last))
            }
            _ => Duration::ZERO,
        }
    }

    /// When the key's interval lets another job start, if it's waiting.
    pub fn next_start(&self) -> Option<Instant> {
        self.last_start?.checked_add(self.interval?)
    }

    fn add_job(&mut self, declared: Option<u32>) {
        self.jobs += 1;
        if let Some(limit) = declared {
            self.declare(limit);
        }
    }

    fn declare(&mut self, limit: u32) {
        *self.declared.entry(limit).or_insert(0) += 1;
    }

    fn undeclare(&mut self, limit: u32) {
        if let Some(n) = self.declared.get_mut(&limit) {
            *n -= 1;
            if *n == 0 {
                self.declared.remove(&limit);
            }
        }
    }

    /// Ready jobs with the key: those declaring a limit, less the running.
    pub fn ready(&self) -> u32 {
        let counted: u32 = self.declared.values().sum();
        counted.saturating_sub(self.running)
    }
}

/// What a key's entry takes, less its names: its place in the table, its
/// `declared` with one limit, and its head in a tube's queue, which has a
/// copy of a short `rate:` key's name for each `con:` key it's used with.
const ENTRY: u64 = memory::in_table(size_of::<(String, ConKey)>())
    + memory::alloc(11 * size_of::<(u32, u32)>() + 16)
    + crate::tube::CON_HEAD
    + memory::shared_str(32);

/// What a key and its entry take in memory. The name is in the table, and
/// shared by the entries of its jobs in a tube's queue; a job's own copy is
/// charged to the job.
pub(crate) fn key_memory(key: &str) -> u64 {
    ENTRY + memory::alloc(key.len()) + memory::shared_str(key.len())
}

/// Every `con:` key with a job or a setting, by key.
#[derive(Debug, Default)]
pub struct ConKeys {
    keys: HashMap<String, ConKey>,
    /// What the keys take in memory: [`key_memory`] of each.
    memory: u64,
    /// Keys with `running > 0`: `current-concurrency-keys` in `stats`.
    running_keys: usize,
    /// Keys with a setting, held to `MAX_SETTINGS`.
    with_settings: usize,
    /// When keys' intervals end, soonest first, for the engine's timer
    /// (`next_wake`). Every key waiting out an interval has an entry at its
    /// next start. A later change can leave an entry with no key waiting on
    /// it, which costs one needless pass over the parked reserves when it
    /// comes due; `push_wake` rebuilds the heap before those pile up.
    wakes: BinaryHeap<Reverse<Instant>>,
}

impl ConKeys {
    pub fn get(&self, key: &str) -> Option<&ConKey> {
        self.keys.get(key)
    }

    /// Entries in the table.
    pub fn len(&self) -> usize {
        self.keys.len()
    }

    pub fn is_empty(&self) -> bool {
        self.keys.is_empty()
    }

    /// Room in the table, for the shrink tests.
    pub fn capacity(&self) -> usize {
        self.keys.capacity()
    }

    /// What the keys take in memory.
    pub fn memory(&self) -> u64 {
        self.memory
    }

    /// Keys with a reservation held.
    pub fn running_keys(&self) -> usize {
        self.running_keys
    }

    /// Keys with a setting.
    pub fn with_settings(&self) -> usize {
        self.with_settings
    }

    /// Every entry, in no particular order.
    pub fn iter(&self) -> impl Iterator<Item = (&String, &ConKey)> {
        self.keys.iter()
    }

    /// Give back the room a burst left behind ([`crate::shrink`]).
    pub fn shrink_if_sparse(&mut self) {
        crate::shrink::shrink_if_sparse(&mut self.keys);
    }

    /// Whether a job with `key`, declaring `own`, has to wait at `now`: the
    /// key has as many reservations as its limit allows, or it's waiting out
    /// its interval. For a ready job the answer depends only on the key, never
    /// on the job: `ReadyQueue` relies on that to pass over all of a blocked
    /// key's jobs at once.
    pub fn blocked(&self, key: &str, own: u32, now: Instant) -> bool {
        // With no entry nothing is running or set, and every :N is at least 1.
        self.keys
            .get(key)
            .is_some_and(|k| k.running >= k.limit_for(own) || !k.interval_left(now).is_zero())
    }

    /// Count `job` as one of its key's (`add`), or stop counting it, and with
    /// it the limit it declares if that counts now (`declares`).
    pub fn count_job(&mut self, job: &Job, declares: bool, add: bool) {
        let Some((key, limit)) = job.concurrency_key() else {
            return;
        };
        let declared = declares.then_some(*limit);
        // Look the key up before cloning it: it's usually there already.
        match self.keys.get_mut(key.as_str()) {
            Some(k) if add => k.add_job(declared),
            Some(k) => {
                k.jobs = k.jobs.saturating_sub(1);
                if let Some(limit) = declared {
                    k.undeclare(limit);
                }
                self.remove_if_idle(key);
            }
            None if add => self.entry(key).add_job(declared),
            None => {}
        }
    }

    /// Count the limit `job` declares toward its key (`add`), or stop
    /// counting it, as its state changes. The job itself is counted already.
    pub fn count_declared(&mut self, job: &Job, add: bool) {
        if let Some((key, limit)) = job.concurrency_key()
            && let Some(k) = self.keys.get_mut(key.as_str())
        {
            match add {
                true => k.declare(*limit),
                false => k.undeclare(*limit),
            }
        }
    }

    /// A job with `key` was reserved at `now`. Its interval, if it has one,
    /// runs from here.
    pub fn acquire(&mut self, key: &str, now: Instant) {
        if let Some(k) = self.keys.get_mut(key) {
            k.running += 1;
            if k.running == 1 {
                self.running_keys += 1;
            }
            if k.interval.is_some() {
                k.last_start = Some(now);
                if let Some(at) = k.next_start() {
                    self.push_wake(at);
                }
            }
        } else {
            self.entry(key).running = 1;
            self.running_keys += 1;
        }
    }

    /// A reservation of a job with `key` ended.
    pub fn release(&mut self, key: &str) {
        let Some(k) = self.keys.get_mut(key) else {
            return;
        };
        if k.running == 0 {
            return;
        }
        k.running -= 1;
        if k.running == 0 {
            self.running_keys -= 1;
            self.remove_if_idle(key);
        }
    }

    /// Apply a `con-set`. Its `if-` checks are made against the values in
    /// force, all before anything changes, so a failed one changes nothing.
    pub fn set(&mut self, cs: &ConSet) -> SetOutcome {
        let blank = ConKey::default();
        let current = self.keys.get(cs.key.as_str()).unwrap_or(&blank);
        let in_force = |k: &ConKey| (k.limit(), k.interval.unwrap_or_default());
        let limit_ok = match cs.if_limit {
            None => true,
            Some(Expect::Unset) => current.limit.is_none(),
            Some(Expect::Is(n)) => current.limit() == n,
        };
        let interval_ok = match cs.if_interval {
            None => true,
            Some(Expect::Unset) => current.interval.is_none(),
            Some(Expect::Is(d)) => current.interval == Some(d),
        };
        if !(limit_ok && interval_ok) {
            let (limit, interval) = in_force(current);
            return SetOutcome::Changed { limit, interval };
        }

        let had_settings = current.has_settings();
        let limit = match cs.limit {
            Setting::Keep => current.limit,
            Setting::Clear => None,
            Setting::Set(n) => Some(n),
        };
        let interval = match cs.interval {
            Setting::Keep => current.interval,
            Setting::Clear => None,
            Setting::Set(d) => Some(d),
        };
        let has_settings = limit.is_some() || interval.is_some();
        if has_settings && !had_settings && self.with_settings >= MAX_SETTINGS {
            return SetOutcome::Full;
        }

        let k = self.entry(&cs.key);
        k.limit = limit;
        k.interval = interval;
        if interval.is_none() {
            k.last_start = None;
        }
        let (limit, interval) = in_force(k);
        // A changed interval moves the key's next start, earlier or later.
        if let Some(at) = k.next_start() {
            self.push_wake(at);
        }
        match (had_settings, has_settings) {
            (false, true) => self.with_settings += 1,
            (true, false) => self.with_settings -= 1,
            _ => {}
        }
        self.remove_if_idle(&cs.key);
        SetOutcome::Set { limit, interval }
    }

    /// Set `key`'s limit to one the WAL held at startup.
    pub fn restore_limit(&mut self, key: String, limit: u32) {
        let k = self.entry(&key);
        let had_settings = k.has_settings();
        k.limit = Some(limit);
        self.with_settings += !had_settings as usize;
    }

    /// When the soonest interval ends, if any key is waiting one out.
    pub fn next_wake(&self) -> Option<Instant> {
        self.wakes.peek().map(|&Reverse(at)| at)
    }

    /// Drop the wakes due by `now`: whether there were any, so that a parked
    /// reserve may now start.
    pub fn take_due(&mut self, now: Instant) -> bool {
        let mut due = false;
        while self.wakes.peek().is_some_and(|&Reverse(at)| at <= now) {
            self.wakes.pop();
            due = true;
        }
        due
    }

    /// Wake the engine at `at`. Once stale entries outnumber the keys that
    /// could be waiting, as a run of `con-set`s on one key would leave, the
    /// heap is rebuilt from the keys' next starts, so it never holds more
    /// than about twice the keys with settings.
    fn push_wake(&mut self, at: Instant) {
        self.wakes.push(Reverse(at));
        if self.wakes.len() > 2 * self.with_settings + 64 {
            self.wakes = self
                .keys
                .values()
                .filter_map(ConKey::next_start)
                .map(Reverse)
                .collect();
        }
    }

    /// `key`'s entry, a new one if it has none. The only place that adds one.
    fn entry(&mut self, key: &str) -> &mut ConKey {
        self.keys.entry(key.to_owned()).or_insert_with(|| {
            self.memory += key_memory(key);
            ConKey::default()
        })
    }

    /// Drop `key`'s entry if it holds nothing and has no jobs. The only place
    /// that drops one.
    fn remove_if_idle(&mut self, key: &str) {
        let unused = |k: &ConKey| k.jobs == 0 && k.is_idle();
        if self.keys.get(key).is_some_and(unused) {
            self.keys.remove(key);
            self.memory -= key_memory(key);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn set(key: &str, limit: Setting<u32>, interval: Setting<Duration>) -> ConSet {
        ConSet {
            key: key.into(),
            limit,
            interval,
            if_limit: None,
            if_interval: None,
        }
    }

    #[test]
    fn interval_runs_from_the_last_start() {
        let mut cons = ConKeys::default();
        let interval = Duration::from_millis(500);
        cons.set(&set("k", Setting::Set(2), Setting::Set(interval)));
        let t0 = Instant::now();
        assert!(!cons.blocked("k", 1, t0));
        assert_eq!(cons.next_wake(), None);
        cons.acquire("k", t0);
        assert_eq!(cons.next_wake(), Some(t0 + interval), "the next start");
        assert!(cons.blocked("k", 1, t0 + Duration::from_millis(499)));
        assert!(!cons.blocked("k", 1, t0 + interval));

        // A shorter interval counts from the same start, at once.
        cons.set(&set(
            "k",
            Setting::Keep,
            Setting::Set(Duration::from_millis(100)),
        ));
        assert!(!cons.blocked("k", 1, t0 + Duration::from_millis(100)));
        assert_eq!(
            cons.get("k").unwrap().next_start(),
            Some(t0 + Duration::from_millis(100))
        );
        assert_eq!(cons.next_wake(), Some(t0 + Duration::from_millis(100)));
        assert!(!cons.take_due(t0 + Duration::from_millis(99)));
        assert!(cons.take_due(t0 + Duration::from_millis(100)));
        assert_eq!(cons.next_wake(), Some(t0 + interval), "the stale one");
        assert!(cons.take_due(t0 + interval));
        assert_eq!(cons.next_wake(), None);

        // Cleared, the start is forgotten.
        cons.set(&set("k", Setting::Keep, Setting::Clear));
        assert_eq!(cons.get("k").unwrap().last_start, None);
        assert!(!cons.blocked("k", 1, t0));
    }

    /// A clock earlier than the last start (another thread's `Instant`) reads
    /// as no time passed, not a panic.
    #[test]
    fn interval_check_never_panics_on_time() {
        let mut cons = ConKeys::default();
        cons.set(&set("k", Setting::Set(5), Setting::Set(MAX_INTERVAL)));
        let t0 = Instant::now();
        cons.acquire("k", t0);
        assert!(cons.blocked("k", 1, t0 - Duration::from_secs(1)));
        assert_eq!(cons.get("k").unwrap().interval_left(t0), MAX_INTERVAL);
    }

    /// A run of `con-set`s on one key leaves stale wakes behind; the heap is
    /// rebuilt before they pile up.
    #[test]
    fn wakes_stay_bounded() {
        let mut cons = ConKeys::default();
        cons.set(&set("k", Setting::Set(1), Setting::Set(MAX_INTERVAL)));
        let t0 = Instant::now();
        cons.acquire("k", t0);
        for i in 1..10_000u64 {
            let interval = Setting::Set(Duration::from_millis(1000 + i));
            cons.set(&set("k", Setting::Keep, interval));
        }
        assert!(cons.wakes.len() <= 2 + 64, "{} wakes", cons.wakes.len());
        // Stale entries may come first; the key's own is still there.
        let next = cons.get("k").unwrap().next_start().unwrap();
        assert!(cons.wakes.iter().any(|&Reverse(at)| at == next));
        assert!(cons.next_wake().unwrap() <= next);
    }

    #[test]
    fn settings_are_capped() {
        let mut cons = ConKeys::default();
        for i in 0..MAX_SETTINGS {
            let r = cons.set(&set(&format!("k{i}"), Setting::Set(1), Setting::Keep));
            assert!(matches!(r, SetOutcome::Set { .. }), "{r:?}");
        }
        let full = set("one-more", Setting::Set(1), Setting::Keep);
        assert_eq!(cons.set(&full), SetOutcome::Full);
        assert!(cons.get("one-more").is_none());
        // A key already set can still change, and clearing makes room.
        let r = cons.set(&set("k0", Setting::Keep, Setting::Set(MAX_INTERVAL)));
        assert!(matches!(r, SetOutcome::Set { .. }), "{r:?}");
        cons.set(&set("k1", Setting::Clear, Setting::Keep));
        assert_eq!(cons.with_settings(), MAX_SETTINGS - 1);
        assert!(cons.get("k1").is_none(), "an idle entry goes");
        assert!(matches!(cons.set(&full), SetOutcome::Set { .. }));
    }

    #[test]
    fn a_failed_check_changes_nothing() {
        let mut cons = ConKeys::default();
        let mut cs = set("k", Setting::Set(3), Setting::Set(Duration::from_secs(2)));
        cs.if_limit = Some(Expect::Is(1));
        cs.if_interval = Some(Expect::Is(Duration::from_secs(9)));
        assert_eq!(
            cons.set(&cs),
            SetOutcome::Changed {
                limit: 1,
                interval: Duration::ZERO
            }
        );
        assert!(cons.is_empty(), "nothing was made for the key");
    }
}
