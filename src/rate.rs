//! `rate:` keys: how often each key's jobs start.
//!
//! A job's `rate:` key says which rate limit it's under, and the server what
//! that is: `rate-set` gives the key an `interval`, the least time between
//! starts of its jobs, measured from the last. A key without one holds
//! nothing back. How many of its jobs run at once is a `con:` key's business
//! ([`crate::con`]), and a job can have one of each.
//!
//! With `-b` the interval is in the WAL too (`wal::StoredSetting`), so it
//! outlasts a restart. The last start isn't, so a key's first job after one
//! can start at once.

use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap};
use std::mem::size_of;
use std::time::{Duration, Instant};

use crate::con::{Expect, MAX_SETTINGS};
use crate::job::Job;
use crate::memory;

/// A parsed `rate-set`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RateSet {
    pub key: String,
    /// `None` clears it.
    pub interval: Option<Duration>,
    pub if_interval: Option<Expect<Duration>>,
}

/// How a `rate-set` went, with the key's interval after it, zero for none.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SetOutcome {
    /// Applied.
    Set(Duration),
    /// The `if-interval` check failed, so nothing changed.
    Changed(Duration),
    /// The key would be one more with an interval than `MAX_SETTINGS`.
    Full,
}

/// One `rate:` key's state.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct RateKey {
    /// Jobs with the key, whatever their state: as in [`crate::con::ConKey`],
    /// it has its entry, and is charged for, as long as there's one.
    pub jobs: u32,
    /// Ready jobs with the key.
    pub ready: u32,
    /// At least this long between starts.
    pub interval: Option<Duration>,
    /// When the key's last job was reserved, kept while it has an interval.
    last_start: Option<Instant>,
}

impl RateKey {
    /// Whether there's nothing to say of the key: no interval, and no ready
    /// jobs.
    pub fn is_idle(&self) -> bool {
        self.ready == 0 && self.interval.is_none()
    }

    /// How long until another job can start: zero if one can now. Subtracts
    /// rather than adds to an `Instant`, so it can't overflow.
    pub fn interval_left(&self, now: Instant) -> Duration {
        match (self.interval, self.last_start) {
            (Some(interval), Some(last)) => {
                interval.saturating_sub(now.saturating_duration_since(last))
            }
            _ => Duration::ZERO,
        }
    }

    /// When another job can start, if the key is waiting out its interval.
    fn next_start(&self) -> Option<Instant> {
        self.last_start?.checked_add(self.interval?)
    }
}

/// What a key's entry takes, less its names: its place in the table, and
/// its heads in a tube's queue.
const ENTRY: u64 = memory::in_table(size_of::<(String, RateKey)>()) + crate::tube::RATE_HEADS;

/// What a key and its entry take in memory. The name is in the table, and
/// shared by the entries of its jobs in a tube's queue; a job's own copy is
/// charged to the job.
pub(crate) fn key_memory(key: &str) -> u64 {
    ENTRY + memory::alloc(key.len()) + memory::shared_str(key.len())
}

/// Every `rate:` key with a job or an interval, by key.
#[derive(Debug, Default)]
pub struct RateKeys {
    keys: HashMap<String, RateKey>,
    /// What the keys take in memory: [`key_memory`] of each.
    memory: u64,
    /// Keys with an interval, held to `MAX_SETTINGS`.
    with_interval: usize,
    /// When keys' intervals end, soonest first, for the engine's timer
    /// (`next_wake`). Every key waiting one out has an entry at its next
    /// start. A later change can leave an entry with no key waiting on it,
    /// which costs one needless pass over the parked reserves when it comes
    /// due; `push_wake` rebuilds the heap before those pile up.
    wakes: BinaryHeap<Reverse<Instant>>,
}

impl RateKeys {
    pub fn get(&self, key: &str) -> Option<&RateKey> {
        self.keys.get(key)
    }

    /// `key`'s interval, if it has one.
    pub fn interval(&self, key: &str) -> Option<Duration> {
        self.keys.get(key)?.interval
    }

    /// Every entry, in no particular order.
    pub fn iter(&self) -> impl Iterator<Item = (&String, &RateKey)> {
        self.keys.iter()
    }

    /// What the keys take in memory.
    pub fn memory(&self) -> u64 {
        self.memory
    }

    /// Entries in the table, and how many it has room for.
    #[cfg(test)]
    pub fn size(&self) -> (usize, usize) {
        (self.keys.len(), self.keys.capacity())
    }

    /// Give back the room a burst left behind ([`crate::shrink`]).
    pub fn shrink_if_sparse(&mut self) {
        crate::shrink::shrink_if_sparse(&mut self.keys);
    }

    /// Whether a job with `key` has to wait at `now`. The answer depends only
    /// on the key, never on the job: `ReadyQueue` relies on that to pass over
    /// all of a blocked key's jobs at once.
    pub fn blocked(&self, key: &str, now: Instant) -> bool {
        self.keys
            .get(key)
            .is_some_and(|k| !k.interval_left(now).is_zero())
    }

    /// Count `job` as one of its key's (`add`), or stop counting it, and
    /// among the ready ones if it's `ready`.
    pub fn count_job(&mut self, job: &Job, ready: bool, add: bool) {
        let Some(key) = job.rate_key() else {
            return;
        };
        match self.keys.get_mut(key) {
            Some(k) if add => {
                k.jobs += 1;
                k.ready += ready as u32;
            }
            Some(k) => {
                k.jobs = k.jobs.saturating_sub(1);
                k.ready = k.ready.saturating_sub(ready as u32);
                self.remove_if_idle(key);
            }
            None if add => {
                let k = self.entry(key);
                k.jobs = 1;
                k.ready = ready as u32;
            }
            None => {}
        }
    }

    /// Count `job` as ready (`add`), or stop counting it, as its state
    /// changes. The job itself is counted already.
    pub fn count_ready(&mut self, job: &Job, add: bool) {
        if let Some(k) = job.rate_key().and_then(|key| self.keys.get_mut(key)) {
            k.ready = match add {
                true => k.ready + 1,
                false => k.ready.saturating_sub(1),
            };
        }
    }

    /// A job with `key` was reserved at `now`. Its interval, if it has one,
    /// runs from here.
    pub fn start(&mut self, key: &str, now: Instant) {
        if let Some(k) = self.keys.get_mut(key)
            && k.interval.is_some()
        {
            k.last_start = Some(now);
            if let Some(at) = k.next_start() {
                self.push_wake(at);
            }
        }
    }

    /// Apply a `rate-set`.
    pub fn set(&mut self, rs: &RateSet) -> SetOutcome {
        let current = self.interval(&rs.key);
        if rs.if_interval.is_some_and(|want| want != current.into()) {
            return SetOutcome::Changed(current.unwrap_or_default());
        }
        if current.is_none() && rs.interval.is_some() && self.with_interval >= MAX_SETTINGS {
            return SetOutcome::Full;
        }
        self.set_interval(rs.key.clone(), rs.interval);
        SetOutcome::Set(rs.interval.unwrap_or_default())
    }

    /// Set `key`'s interval to one the WAL held at startup.
    pub fn restore(&mut self, key: String, interval: Duration) {
        self.set_interval(key, Some(interval));
    }

    fn set_interval(&mut self, key: String, interval: Option<Duration>) {
        let k = self.entry(&key);
        let had_interval = k.interval.is_some();
        k.interval = interval;
        if interval.is_none() {
            k.last_start = None;
        }
        let next_start = k.next_start();
        match (had_interval, interval.is_some()) {
            (false, true) => self.with_interval += 1,
            (true, false) => self.with_interval -= 1,
            _ => {}
        }
        // A changed interval moves the key's next start, earlier or later.
        if let Some(at) = next_start {
            self.push_wake(at);
        }
        self.remove_if_idle(&key);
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
    /// could be waiting, as a run of `rate-set`s on one key would leave, the
    /// heap is rebuilt from the keys' next starts, so it never holds more
    /// than about twice the keys with intervals.
    fn push_wake(&mut self, at: Instant) {
        self.wakes.push(Reverse(at));
        if self.wakes.len() > 2 * self.with_interval + 64 {
            self.wakes = self
                .keys
                .values()
                .filter_map(RateKey::next_start)
                .map(Reverse)
                .collect();
        }
    }

    /// `key`'s entry, a new one if it has none. The only place that adds one.
    fn entry(&mut self, key: &str) -> &mut RateKey {
        self.keys.entry(key.to_owned()).or_insert_with(|| {
            self.memory += key_memory(key);
            RateKey::default()
        })
    }

    /// Drop `key`'s entry if it holds nothing and has no jobs. The only place
    /// that drops one.
    fn remove_if_idle(&mut self, key: &str) {
        let unused = |k: &RateKey| k.jobs == 0 && k.is_idle();
        if self.keys.get(key).is_some_and(unused) {
            self.keys.remove(key);
            self.memory -= key_memory(key);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::con::MAX_INTERVAL;

    fn set(key: &str, interval: Option<Duration>) -> RateSet {
        RateSet {
            key: key.into(),
            interval,
            if_interval: None,
        }
    }

    #[test]
    fn the_interval_runs_from_the_last_start() {
        let mut rates = RateKeys::default();
        let ms = Duration::from_millis;
        rates.set(&set("k", Some(ms(500))));
        let t0 = Instant::now();
        assert!(!rates.blocked("k", t0));
        assert_eq!(rates.next_wake(), None);
        rates.start("k", t0);
        assert_eq!(rates.next_wake(), Some(t0 + ms(500)), "the next start");
        assert!(rates.blocked("k", t0 + ms(499)));
        assert!(!rates.blocked("k", t0 + ms(500)));

        // A shorter interval counts from the same start, at once.
        rates.set(&set("k", Some(ms(100))));
        assert!(!rates.blocked("k", t0 + ms(100)));
        assert_eq!(rates.next_wake(), Some(t0 + ms(100)));
        assert!(!rates.take_due(t0 + ms(99)));
        assert!(rates.take_due(t0 + ms(100)));
        assert_eq!(rates.next_wake(), Some(t0 + ms(500)), "the stale one");

        // Cleared, the start is forgotten, and an idle entry goes.
        rates.set(&set("k", None));
        assert!(!rates.blocked("k", t0));
        assert_eq!(rates.size().0, 0);
    }

    /// A clock earlier than the last start (another thread's `Instant`) reads
    /// as no time passed, not a panic.
    #[test]
    fn the_interval_check_never_panics_on_time() {
        let mut rates = RateKeys::default();
        rates.set(&set("k", Some(MAX_INTERVAL)));
        let t0 = Instant::now();
        rates.start("k", t0);
        assert!(rates.blocked("k", t0 - Duration::from_secs(1)));
        assert_eq!(rates.get("k").unwrap().interval_left(t0), MAX_INTERVAL);
    }

    /// A run of `rate-set`s on one key leaves stale wakes behind; the heap is
    /// rebuilt before they pile up.
    #[test]
    fn wakes_stay_bounded() {
        let mut rates = RateKeys::default();
        rates.set(&set("k", Some(MAX_INTERVAL)));
        rates.start("k", Instant::now());
        for i in 1..10_000u64 {
            rates.set(&set("k", Some(Duration::from_millis(1000 + i))));
        }
        assert!(rates.wakes.len() <= 2 + 64, "{} wakes", rates.wakes.len());
        // Stale entries may come first; the key's own is still there.
        let next = rates.get("k").unwrap().next_start().unwrap();
        assert!(rates.wakes.iter().any(|&Reverse(at)| at == next));
    }

    #[test]
    fn keys_with_an_interval_are_capped() {
        let mut rates = RateKeys::default();
        for i in 0..MAX_SETTINGS {
            let r = rates.set(&set(&format!("k{i}"), Some(MAX_INTERVAL)));
            assert_eq!(r, SetOutcome::Set(MAX_INTERVAL));
        }
        let full = set("one-more", Some(MAX_INTERVAL));
        assert_eq!(rates.set(&full), SetOutcome::Full);
        assert!(rates.get("one-more").is_none());
        // A key already set can still change, and clearing one makes room.
        let sec = Duration::from_secs(1);
        assert_eq!(rates.set(&set("k0", Some(sec))), SetOutcome::Set(sec));
        rates.set(&set("k1", None));
        assert_eq!(rates.set(&full), SetOutcome::Set(MAX_INTERVAL));
    }
}
