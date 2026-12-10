//! How long each tube's longest-ready and longest-reserved jobs have been so.
//!
//! The ready queue is ordered by priority, so its front says nothing of the
//! jobs behind it: an urgent one just put hides one that's waited an hour.
//! This counts each tube's ready jobs by the second they became ready, so the
//! first second with any is the longest wait. A backlog costs an entry per
//! second in which its jobs became ready, not one per job. Likewise reserved
//! jobs, where the longest held may be one whose worker is stuck.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::job::{Job, JobState};

/// Each tube's jobs in a state, by the second they entered it.
type Seconds = HashMap<Arc<str>, BTreeMap<i64, u64>>;

#[derive(Debug)]
pub struct StateTimes {
    /// What the seconds count from. Jobs replayed from the WAL can have become
    /// ready before it, so a second can be negative.
    base: Instant,
    ready: Seconds,
    reserved: Seconds,
}

impl Default for StateTimes {
    fn default() -> Self {
        StateTimes {
            base: Instant::now(),
            ready: HashMap::new(),
            reserved: HashMap::new(),
        }
    }
}

impl StateTimes {
    fn second(&self, at: Instant) -> i64 {
        match at.checked_duration_since(self.base) {
            Some(after) => after.as_secs() as i64,
            // Down, as the other is, so that -0.5 s isn't second 0.
            None => -(self.base.duration_since(at).as_secs_f64().ceil() as i64),
        }
    }

    /// Count `job`, if it's ready or reserved, as so since `state_since`
    /// (`add`), or stop counting it, before either changes.
    pub fn count(&mut self, job: &Job, add: bool) {
        let second = self.second(job.state_since);
        let tubes = match job.state {
            JobState::Ready => &mut self.ready,
            JobState::Reserved => &mut self.reserved,
            JobState::Delayed | JobState::Buried => return,
        };
        if add {
            if let Some(seconds) = tubes.get_mut(&*job.tube_name) {
                *seconds.entry(second).or_default() += 1;
            } else {
                let seconds = BTreeMap::from([(second, 1)]);
                tubes.insert(Arc::clone(&job.tube_name), seconds);
            }
        } else if let Some(seconds) = tubes.get_mut(&*job.tube_name)
            && let Some(ct) = seconds.get_mut(&second)
        {
            *ct -= 1;
            if *ct == 0 {
                seconds.remove(&second);
            }
        } else {
            debug_assert!(false, "job {} wasn't counted as {:?}", job.id, job.state);
        }
    }

    /// How long the job in `tube` that's been ready longest has been, to the
    /// second. Zero if none is ready.
    pub fn longest_ready(&self, tube: &str, now: Instant) -> Duration {
        self.longest(&self.ready, tube, now)
    }

    /// `longest_ready`, of the reserved jobs.
    pub fn longest_reserved(&self, tube: &str, now: Instant) -> Duration {
        self.longest(&self.reserved, tube, now)
    }

    fn longest(&self, tubes: &Seconds, tube: &str, now: Instant) -> Duration {
        let Some((&first, _)) = tubes.get(tube).and_then(|s| s.first_key_value()) else {
            return Duration::ZERO;
        };
        Duration::from_secs(u64::try_from(self.second(now) - first).unwrap_or(0))
    }

    /// Drop the tubes with no jobs counted, kept until now so that a tube whose
    /// queue keeps emptying doesn't allocate for each put.
    pub fn shrink_if_sparse(&mut self) {
        for tubes in [&mut self.ready, &mut self.reserved] {
            tubes.retain(|_, seconds| !seconds.is_empty());
            crate::shrink::shrink_if_sparse(tubes);
        }
    }

    /// The jobs in `tube` counted as ready, and as reserved.
    #[cfg(test)]
    pub fn counts(&self, tube: &str) -> (u64, u64) {
        let count = |tubes: &Seconds| tubes.get(tube).map_or(0, |s| s.values().sum());
        (count(&self.ready), count(&self.reserved))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn job(id: u64, since: Instant) -> Job {
        let mut job = Job::new(id, 0, Duration::ZERO, Duration::from_secs(60), vec![], "t");
        job.state_since = since;
        job
    }

    #[test]
    fn the_longest_wait_is_the_earliest_job_s() {
        let mut times = StateTimes::default();
        let t0 = times.base;
        let secs = Duration::from_secs;
        assert_eq!(times.longest_ready("t", t0), Duration::ZERO);

        let (old, new) = (job(2, t0 + secs(5)), job(1, t0 + secs(9)));
        times.count(&new, true);
        times.count(&old, true);
        assert_eq!(times.longest_ready("t", t0 + secs(10)), secs(5));
        assert_eq!(times.longest_ready("other", t0 + secs(10)), Duration::ZERO);

        times.count(&old, false);
        assert_eq!(times.longest_ready("t", t0 + secs(10)), secs(1));
        times.count(&new, false);
        assert_eq!(times.longest_ready("t", t0 + secs(10)), Duration::ZERO);
        times.shrink_if_sparse();
        assert!(times.ready.is_empty());
    }

    /// Two jobs of one second are one entry, which goes with the last of them.
    #[test]
    fn jobs_ready_in_one_second_share_an_entry() {
        let mut times = StateTimes::default();
        let (a, b) = (job(1, times.base), job(2, times.base));
        times.count(&a, true);
        times.count(&b, true);
        assert_eq!((times.counts("t").0, times.ready["t"].len()), (2, 1));
        times.count(&a, false);
        assert_eq!(times.counts("t").0, 1);
        assert_eq!(
            times.longest_ready("t", times.base + Duration::from_secs(3)),
            Duration::from_secs(3)
        );
    }

    /// A job replayed from the WAL was ready before this process began.
    #[test]
    fn a_job_ready_before_the_base_counts_from_then() {
        let mut times = StateTimes {
            base: Instant::now() + Duration::from_secs(100),
            ..Default::default()
        };
        let now = times.base;
        times.count(&job(1, now - Duration::from_millis(7_500)), true);
        assert_eq!(times.longest_ready("t", now), Duration::from_secs(8));
        times.count(&job(1, now - Duration::from_millis(7_500)), false);
        assert_eq!(times.longest_ready("t", now), Duration::ZERO);
    }
}
