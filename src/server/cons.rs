//! `con-set`, `stats-con` and `list-cons`: a `con:` key's settings (#12).

use super::*;
use crate::con::{ConSet, SetOutcome};

impl ServerState {
    pub(super) fn cmd_con_set(&mut self, cs: &ConSet) -> Response {
        // Noted first: clearing a key's last setting can drop its entry.
        let (old_limit, old_record) = match self.cons.get(&cs.key) {
            Some(k) => (k.limit, k.limit_record),
            None => (None, None),
        };
        match self.cons.set(cs) {
            SetOutcome::Set { limit, interval } => {
                if self.cons.get(&cs.key).and_then(|k| k.limit) != old_limit {
                    self.record_con_limit("con-set write", &cs.key, old_record);
                }
                // A raised limit, or a shorter or cleared interval, can let a
                // parked reserve start now.
                self.process_queue();
                Response::ConSet {
                    changed: false,
                    limit,
                    interval,
                }
            }
            SetOutcome::Changed { limit, interval } => Response::ConSet {
                changed: true,
                limit,
                interval,
            },
            SetOutcome::Full => Response::OutOfMemory,
        }
    }

    /// Persist `key`'s limit setting as it now stands, releasing `old`, the
    /// record it supersedes. `op` names the write if it fails.
    pub(super) fn record_con_limit(&mut self, op: &str, key: &str, old: Option<RecordRef>) {
        let setting = StoredSetting::ConLimit {
            key: key.to_owned(),
            limit: self.cons.get(key).and_then(|k| k.limit),
        };
        let record = self.record_setting(op, &setting);
        self.cons.set_limit_record(key, record);
        self.release_wal_record(old);
    }

    pub(super) fn cmd_stats_con(&self, key: &str) -> Response {
        let Some(k) = self.cons.get(key) else {
            return Response::NotFound;
        };
        let yaml = format!(
            "---\n\
             key: {}\n\
             limit: {}\n\
             limit-set: {}\n\
             interval: {}\n\
             interval-left: {}\n\
             running: {}\n\
             ready: {}\n",
            Quoted(key),
            k.limit(),
            k.limit.is_some(),
            k.interval.unwrap_or_default().as_millis(),
            k.interval_left(Instant::now()).as_millis(),
            k.running,
            k.ready(),
        );
        Response::Ok(yaml.into_bytes())
    }

    /// The keys with settings. Bare, as `list-tubes` and `list-schedules`
    /// are, for the readers of those (`client::parse_yaml_list`); a key holds
    /// only the characters a tube name may.
    pub(super) fn cmd_list_cons(&self) -> Response {
        let mut yaml = "---\n".to_string();
        for (key, _) in self.cons.iter().filter(|(_, k)| k.has_settings()) {
            yaml.push_str(&format!("- {key}\n"));
        }
        Response::Ok(yaml.into_bytes())
    }

    /// When the engine should wake to start a parked reserve whose job's key,
    /// `con:` or `rate:`, is waiting out an interval: the soonest interval
    /// end, while a reserve is parked. Between ticks nothing else would wake
    /// it, so without this a 500 ms interval would run up to 100 ms long.
    pub(crate) fn next_key_wake(&self) -> Option<Instant> {
        if self.waiters.is_empty() {
            return None;
        }
        let wakes = [self.cons.next_wake(), self.rates.next_wake()];
        wakes.into_iter().flatten().min()
    }

    /// The engine's timer fired: serve parked reserves if an interval ended.
    pub(crate) fn key_wake(&mut self) {
        let now = Instant::now();
        let con_due = self.cons.take_due(now);
        let rate_due = self.rates.take_due(now);
        if con_due || rate_due {
            self.process_queue();
        }
    }

    /// A job's `con:` limit and interval in force, for `stats-job` and
    /// `reserve-meta`: (0, 0) for a job without a key.
    pub(super) fn con_in_force(&self, job: &Job) -> (u32, Duration) {
        let Some((key, own)) = job.concurrency_key() else {
            return (0, Duration::ZERO);
        };
        match self.cons.get(key) {
            Some(k) => (k.limit_for(*own), k.interval.unwrap_or_default()),
            None => (*own, Duration::ZERO),
        }
    }
}
