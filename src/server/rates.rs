//! `rate-set`, `stats-rate` and `list-rates`: how often a `rate:` key's jobs
//! start (#13).

use super::*;
use crate::rate::{RateSet, SetOutcome};

impl ServerState {
    pub(super) fn cmd_rate_set(&mut self, rs: &RateSet) -> Response {
        // Noted first: clearing a key's interval can drop its entry.
        let (old_interval, old_record) = match self.rates.get(&rs.key) {
            Some(k) => (k.interval, k.record),
            None => (None, None),
        };
        match self.rates.set(rs) {
            SetOutcome::Set(interval) => {
                if rs.interval != old_interval {
                    self.record_rate_interval("rate-set write", &rs.key, old_record);
                }
                // A shorter or cleared interval can let a parked reserve
                // start now.
                self.process_queue();
                Response::RateSet {
                    changed: false,
                    interval,
                }
            }
            SetOutcome::Changed(interval) => Response::RateSet {
                changed: true,
                interval,
            },
            SetOutcome::Full => Response::OutOfMemory,
        }
    }

    /// Persist `key`'s interval as it now stands, releasing `old`, the record
    /// it supersedes. `op` names the write if it fails.
    pub(super) fn record_rate_interval(&mut self, op: &str, key: &str, old: Option<RecordRef>) {
        let setting = StoredSetting::RateInterval {
            key: key.to_owned(),
            interval: self.rates.interval(key),
        };
        let record = self.record_setting(op, &setting);
        self.rates.set_record(key, record);
        self.release_wal_record(old);
    }

    pub(super) fn cmd_stats_rate(&self, key: &str) -> Response {
        let Some(k) = self.rates.get(key) else {
            return Response::NotFound;
        };
        let yaml = format!(
            "---\n\
             key: {}\n\
             interval: {}\n\
             interval-left: {}\n\
             ready: {}\n",
            Quoted(key),
            k.interval.unwrap_or_default().as_millis(),
            k.interval_left(Instant::now()).as_millis(),
            k.ready,
        );
        Response::Ok(yaml.into_bytes())
    }

    /// The keys with an interval. Bare, as `list-cons`'s are.
    pub(super) fn cmd_list_rates(&self) -> Response {
        let mut yaml = "---\n".to_string();
        for (key, _) in self.rates.iter().filter(|(_, k)| k.interval.is_some()) {
            yaml.push_str(&format!("- {key}\n"));
        }
        Response::Ok(yaml.into_bytes())
    }

    /// The interval in force for a job's `rate:` key, for `stats-job` and
    /// `reserve-meta`: zero without a key, or an interval.
    pub(super) fn rate_in_force(&self, job: &Job) -> Duration {
        job.rate_key()
            .and_then(|key| self.rates.interval(key))
            .unwrap_or_default()
    }
}
