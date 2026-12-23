//! `rate-set`, `stats-rate` and `list-rates`: how often a `rate:` key's jobs
//! start (#13).

use super::*;
use crate::rate::{RateSet, SetOutcome};

impl ServerState {
    pub(super) fn cmd_rate_set(&mut self, rs: &RateSet) -> Response {
        match self.rates.set(rs) {
            SetOutcome::Set(interval) => {
                self.record_setting(&StoredSetting::RateInterval {
                    key: rs.key.clone(),
                    interval: rs.interval,
                });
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

    pub(super) fn cmd_stats_rate(&self, key: &str) -> Response {
        let Some(k) = self.rates.get(key).filter(|k| !k.is_idle()) else {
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
