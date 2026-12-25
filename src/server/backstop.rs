//! Refusing puts by what tuber's whole process has allocated, and not only by
//! what jobs are charged (`--max-jobs-size`): connections, replies being
//! written, tubes and large batches take memory too, and in a container the
//! kernel kills a server that goes over its limit ([`crate::container`], #111).

use super::*;

/// How much of the container's memory can be allocated before puts are
/// refused, in percent. The rest is for what can't be refused (reserves, their
/// replies, state changes) and what the allocator holds beside what it gave.
const CEILING_PERCENT: u64 = 85;

/// The least time between warnings that puts are being refused.
const WARN_INTERVAL: Duration = Duration::from_secs(60);

pub(super) struct Backstop {
    /// The container's memory limit.
    pub(super) limit: u64,
    /// What was allocated at the last look, one a tick.
    pub(super) allocated: u64,
    /// [`ServerState::memory_in_use`] then.
    charged: u64,
    warned_at: Option<Instant>,
}

impl Backstop {
    /// The most that can be allocated before puts are refused.
    fn ceiling(&self) -> u64 {
        // In this order, as a limit can be near the top of a u64.
        self.limit / 100 * CEILING_PERCENT
    }

    /// What to take as allocated, jobs and schedules being charged `charged`
    /// now. It's what was at the last look, and what's been charged since, so
    /// that a burst of puts within a tick can't go past the ceiling. What's
    /// been freed since isn't taken off until the next look, as the charge can
    /// be more than a job took.
    ///
    /// And it's no less than the charge, which has room in it for the tables
    /// to double. Until they do, what's allocated is less, and then it jumps:
    /// going by that alone, a server in a 300 MiB container still took puts at
    /// 251 MiB, and was killed as its tables grew for the 229,377th job.
    fn in_use(&self, charged: u64) -> u64 {
        self.allocated
            .saturating_add(charged.saturating_sub(self.charged))
            .max(charged)
    }

    /// As [`status::percent`]: at 100, puts are refused.
    pub(super) fn percent(&self, charged: u64) -> f64 {
        status::percent(self.in_use(charged), self.ceiling())
    }

    /// How much more can be allocated.
    pub(super) fn room(&self, charged: u64) -> u64 {
        self.ceiling().saturating_sub(self.in_use(charged))
    }
}

/// Live bytes by jemalloc's count. Advancing the epoch refreshes its cached
/// counters; without it every read returns the values from the last advance.
/// 0 if it can't say.
pub(super) fn allocated_bytes() -> u64 {
    let _ = tikv_jemalloc_ctl::epoch::advance();
    tikv_jemalloc_ctl::stats::allocated::read().unwrap_or(0) as u64
}

impl ServerState {
    /// From now on, keep to a container's memory limit of `limit` bytes.
    pub(super) fn keep_within(&mut self, limit: u64) {
        self.backstop = Some(Backstop {
            limit,
            allocated: 0,
            charged: 0,
            warned_at: None,
        });
        if let Some(max) = self.max_job_bytes
            && max > limit
        {
            tracing::warn!(
                "--max-jobs-size is {max} bytes, more than the {limit} of memory this container \
                 may use. Puts are refused with OUT_OF_MEMORY once tuber has \
                 filled {CEILING_PERCENT}% of that. Set --max-jobs-size to 80% of the container's memory, \
                 or less"
            );
        }
        self.look_at_memory();
    }

    /// See what's allocated now, for puts to go by until the next tick.
    pub(super) fn look_at_memory(&mut self) {
        let charged = self.memory_in_use();
        if let Some(backstop) = &mut self.backstop {
            backstop.allocated = allocated_bytes();
            backstop.charged = charged;
        }
    }

    /// Count a job refused with `OUT_OF_MEMORY`. If it's the container that's
    /// full and not `--max-jobs-size`, log it now and then: `stats` can show
    /// plenty of room for jobs.
    pub(super) fn refused_for_memory(&mut self) {
        self.stats.refused_memory_ct += 1;
        self.recent_refusals.add(self.uptime_minutes());

        let charged = self.memory_in_use();
        let budget = self.max_job_bytes.map(|max| max.saturating_sub(charged));
        let Some(backstop) = &mut self.backstop else {
            return;
        };
        if budget.is_some_and(|room| room < backstop.room(charged))
            || (backstop.warned_at).is_some_and(|at| at.elapsed() < WARN_INTERVAL)
        {
            return;
        }
        backstop.warned_at = Some(Instant::now());
        tracing::warn!(
            "refusing puts with OUT_OF_MEMORY until there's room: this container has {} bytes \
             of memory, and puts may fill {CEILING_PERCENT}% of it. At the last look tuber had \
             allocated {}, and jobs and schedules are charged {charged}",
            backstop.limit,
            backstop.allocated,
        );
    }
}
