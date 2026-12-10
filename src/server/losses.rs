//! Lost jobs (#2): a job whose TTR runs out, or whose worker's connection
//! closes, goes back to its queue. One lost several times in a row waits
//! longer each time and is then buried, so a job that hangs or crashes its
//! worker doesn't do it to every worker in turn.

use super::*;

pub const DEFAULT_MAX_LOSSES: u32 = 5;
pub const DEFAULT_LOSS_DELAY_SECS: u64 = 30;
/// The longest wait, before [`LossPolicy::delay_after`] varies it.
pub const MAX_LOSS_DELAY_SECS: u64 = 300;

/// What happens to a job that's lost several times in a row.
#[derive(Debug, Clone, Copy)]
pub struct LossPolicy {
    /// The loss in a row that buries a job; 0 for none.
    pub max_losses: u32,
    /// How long a job waits after the second, doubling with each after that.
    pub delay: Duration,
}

impl Default for LossPolicy {
    fn default() -> Self {
        LossPolicy {
            max_losses: DEFAULT_MAX_LOSSES,
            delay: Duration::from_secs(DEFAULT_LOSS_DELAY_SECS),
        }
    }
}

impl LossPolicy {
    /// How long a job waits after its `losses`th loss in a row, or `None` if
    /// that buries it. It doesn't wait after the first, so a deploy that kills
    /// workers mid-job delays nothing. `random` varies the wait by up to 20%
    /// either way: jobs lost together, as one worker's batch is, come back
    /// apart, so the one that crashed it doesn't take the rest down again.
    pub(super) fn delay_after(&self, losses: u32, random: u64) -> Option<Duration> {
        if self.max_losses != 0 && losses >= self.max_losses {
            return None;
        }
        if losses < 2 {
            return Some(Duration::ZERO);
        }
        let doublings = 1u32.checked_shl(losses - 2).unwrap_or(u32::MAX);
        let delay = self
            .delay
            .saturating_mul(doublings)
            .min(Duration::from_secs(MAX_LOSS_DELAY_SECS));
        Some(delay * (800 + (random % 401) as u32) / 1000)
    }
}

impl ServerState {
    /// Put back a job whose reservation was lost for `reason`, a `Timeout` or a
    /// `Disconnect`. The caller has taken it off its connection.
    pub(super) fn lose_job(&mut self, job_id: u64, reason: StateChangeReason) {
        self.release_concurrency_key(job_id);
        let random = self.next_rng();
        let timed_out = reason == StateChangeReason::Timeout;
        let Some(job) = self.jobs.get_mut(&job_id) else {
            return;
        };
        job.loss_streak = job.loss_streak.saturating_add(1);
        if timed_out {
            job.timeout_ct += 1;
        } else {
            job.disconnect_ct += 1;
        }
        job.reserver_id = None;
        job.reserved_at = None;
        job.deadline_at = None;
        let (tube_name, pri, losses) = (job.tube_name.clone(), job.priority, job.loss_streak);
        let delay = self.loss_policy.delay_after(losses, random);

        // See cmd_release: never let a missing tube strand the job.
        self.ensure_tube(&tube_name);
        let (Some(job), Some(tube)) = (self.jobs.get_mut(&job_id), self.tubes.get_mut(&*tube_name))
        else {
            return;
        };
        self.stats.reserved_ct = self.stats.reserved_ct.saturating_sub(1);
        tube.stat.reserved_ct = tube.stat.reserved_ct.saturating_sub(1);
        if timed_out {
            self.stats.timeout_ct += 1;
            tube.stat.total_timeout_ct += 1;
        } else {
            self.stats.disconnect_ct += 1;
            tube.stat.total_disconnect_ct += 1;
        }

        let Some(delay) = delay else {
            self.stats.loss_bury_ct += 1;
            tube.stat.total_loss_bury_ct += 1;
            tracing::warn!(
                "job {job_id} in tube '{tube_name}' was lost {losses} times in a row; burying it"
            );
            self.bury_job(job_id, reason);
            return;
        };

        let state = if delay.is_zero() {
            Self::set_job_state(&mut self.cons, &mut self.rates, job, JobState::Ready);
            tube.ready.insert(job);
            self.ready_ct += 1;
            if pri < URGENT_THRESHOLD {
                self.stats.urgent_ct += 1;
                tube.stat.urgent_ct += 1;
            }
            JobState::Ready
        } else {
            let due = Instant::now() + delay;
            Self::set_job_state(&mut self.cons, &mut self.rates, job, JobState::Delayed);
            job.delay = delay;
            job.deadline_at = Some(due);
            tube.delay.insert((due, job_id), job_id);
            JobState::Delayed
        };
        self.wal_write_state_change(job_id, Some(state), pri, delay, 0, reason);
    }
}
