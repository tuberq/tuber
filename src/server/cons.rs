//! `con-set`, `stats-con` and `list-cons`: a `con:` key's settings (#12).

use super::*;
use crate::con::{ConSet, SetOutcome};

impl ServerState {
    pub(super) fn cmd_con_set(&mut self, cs: &ConSet) -> Response {
        match self.cons.set(cs) {
            SetOutcome::Set { limit, interval } => {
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

    /// The keys with settings.
    pub(super) fn cmd_list_cons(&self) -> Response {
        let mut yaml = "---\n".to_string();
        for (key, _) in self.cons.iter().filter(|(_, k)| k.has_settings()) {
            yaml.push_str(&format!("- {}\n", Quoted(key)));
        }
        Response::Ok(yaml.into_bytes())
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
