//! How busy the server's threads (`--threads`) and its engine have been, for
//! `stats` to say whether another thread would help.
//!
//! A thread is busy while it runs tasks: the engine, and the connections'
//! reads and writes. One thread costs the least CPU a job, as no job wakes a
//! second; more let a busy server use more cores. The engine is one task, so
//! it runs on one thread at a time whatever their number, and once it's busy
//! most of the time another thread can't help.

use std::collections::VecDeque;

use super::*;

/// How far back the percentages look.
const RECENT: Duration = Duration::from_secs(60);

/// How often the tick takes a sample.
const SAMPLE_EVERY: Duration = Duration::from_secs(1);

/// One command's wake of the engine in this many is timed, and counted this
/// many times. Timing them all costs two reads of the clock a command, 2% of
/// tuber's own instructions for a job; over a minute's thousands the
/// estimate is within a percent or two. Picked at random, so a client's
/// commands repeating in a cycle can't line up with it.
const ENGINE_ONE_IN: u32 = 8;

/// The engine's busy time, and a sample a second of it and of the threads',
/// for the last minute.
pub(super) struct Busy {
    /// Time the engine has spent on messages and ticks, rather than waiting
    /// for them. The engine loop adds to it, by [`Busy::timing`] for
    /// commands and [`Busy::add`] for the rest.
    pub(super) engine: Duration,
    samples: VecDeque<Sample>,
    /// xorshift64's state, which picks the commands timed.
    pick: u64,
}

impl Default for Busy {
    fn default() -> Self {
        Busy {
            engine: Duration::ZERO,
            samples: VecDeque::new(),
            pick: 0x9e37_79b9_7f4a_7c15,
        }
    }
}

#[derive(Clone, Copy)]
struct Sample {
    at: Instant,
    threads: Duration,
    engine: Duration,
}

/// The runtime's threads, and the time they've spent busy, summed over them.
/// Tokio counts a thread busy while it runs tasks, so a WAL fsync the engine
/// waits on counts. None outside a runtime.
pub(super) fn threads() -> (usize, Duration) {
    let Ok(runtime) = tokio::runtime::Handle::try_current() else {
        return (0, Duration::ZERO);
    };
    let metrics = runtime.metrics();
    let n = metrics.num_workers();
    let busy = (0..n).map(|w| metrics.worker_total_busy_duration(w)).sum();
    (n, busy)
}

impl Busy {
    /// When this command's wake of the engine began, if it's one to time:
    /// one in [`ENGINE_ONE_IN`]. Hand it to [`Busy::add_timed`] when done.
    pub(super) fn timing(&mut self) -> Option<Instant> {
        self.pick ^= self.pick << 13;
        self.pick ^= self.pick >> 7;
        self.pick ^= self.pick << 17;
        self.pick
            .is_multiple_of(u64::from(ENGINE_ONE_IN))
            .then(Instant::now)
    }

    /// Count a timed command's wake, for itself and those not timed.
    pub(super) fn add_timed(&mut self, woke: Option<Instant>) {
        if let Some(woke) = woke {
            self.engine += woke.elapsed() * ENGINE_ONE_IN;
        }
    }

    /// Count a wake that isn't a command's, such as the tick, which are few.
    pub(super) fn add(&mut self, woke: Instant) {
        self.engine += woke.elapsed();
    }

    /// Keep a sample, if a second has passed since the last. The tick calls it.
    pub(super) fn sample(&mut self, now: Instant) {
        self.sample_with(now, threads().1);
    }

    fn sample_with(&mut self, now: Instant, threads: Duration) {
        if self
            .samples
            .back()
            .is_some_and(|last| now.saturating_duration_since(last.at) < SAMPLE_EVERY)
        {
            return;
        }
        self.samples.push_back(Sample {
            at: now,
            threads,
            engine: self.engine,
        });
        while self
            .samples
            .front()
            .is_some_and(|first| now.saturating_duration_since(first.at) > RECENT)
        {
            self.samples.pop_front();
        }
    }

    /// How busy the threads and the engine have been over the last minute,
    /// in percent, given the threads' busy time now: the threads' averaged
    /// over all `workers` of them, the engine's of one thread. Over less
    /// time just after the start, and 0 before the first sample.
    pub(super) fn recent_percent(
        &self,
        now: Instant,
        workers: usize,
        threads: Duration,
    ) -> (u64, u64) {
        let Some(first) = self.samples.front() else {
            return (0, 0);
        };
        let span = now.saturating_duration_since(first.at).as_secs_f64();
        if span == 0.0 || workers == 0 {
            return (0, 0);
        }
        let percent = |busy: Duration, of: f64| {
            (busy.as_secs_f64() / (span * of) * 100.0)
                .round()
                .min(100.0) as u64
        };
        (
            percent(threads.saturating_sub(first.threads), workers as f64),
            percent(self.engine.saturating_sub(first.engine), 1.0),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const S: Duration = Duration::from_secs(1);

    #[test]
    fn busy_is_a_share_of_the_last_minute() {
        let start = Instant::now();
        let mut busy = Busy::default();
        assert_eq!(
            busy.recent_percent(start, 2, Duration::ZERO),
            (0, 0),
            "no sample yet"
        );

        // Two threads, each busy half the time, and the engine a quarter.
        for second in 0..=120u32 {
            busy.engine = S * second / 4;
            busy.sample_with(start + S * second, S * second);
        }
        let now = start + S * 120;
        assert_eq!(busy.recent_percent(now, 2, S * 120), (50, 25));

        // Then idle for half a minute: the minute's percentages halve.
        let later = now + S * 30;
        for second in 121..=150u32 {
            busy.sample_with(start + S * second, S * 120);
        }
        assert_eq!(busy.recent_percent(later, 2, S * 120), (25, 13));
        assert!(busy.samples.len() <= 62, "a minute of samples, not more");
    }

    #[test]
    fn one_command_in_eight_is_timed() {
        let mut busy = Busy::default();
        let timed = (0..80_000).filter(|_| busy.timing().is_some()).count();
        assert!((9_500..10_500).contains(&timed), "{timed}");
    }

    #[test]
    fn a_sample_a_second() {
        let start = Instant::now();
        let mut busy = Busy::default();
        for tick in 0..30u32 {
            busy.sample_with(start + Duration::from_millis(100) * tick, Duration::ZERO);
        }
        assert_eq!(busy.samples.len(), 3, "at 0, 1 and 2 seconds");
    }
}
