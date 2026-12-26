use std::collections::{BTreeSet, BinaryHeap, HashMap, HashSet};
use std::io::{self, IoSlice};
use std::mem::size_of;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot, watch};

pub use self::losses::{
    DEFAULT_LOSS_DELAY_SECS, DEFAULT_MAX_LOSSES, LossPolicy, MAX_LOSS_DELAY_SECS,
};
use self::status::{Health, RecentCount};
pub use self::status::{Report, Status};
use crate::body_store::BodyStore;
use crate::con::ConKeys;
use crate::id_hash::IdMap;
use crate::conn::{ConnState, ReserveMode, WatchedTube};
use crate::job::{BodyId, BodyRef, Bury, HeldUntil, Job, JobExt, JobState, URGENT_THRESHOLD};
use crate::memory;
use crate::net::{self, Conn, Listener};
use crate::protocol::{
    self, BatchJob, Command, MAX_DELETE_BATCH, MAX_LIST_JOBS, ReservedJob, Response,
};
use crate::rate::RateKeys;
use crate::state_times::StateTimes;
use crate::tube::{Cooldown, EWMA_ALPHA, Tube, TubeStats};
use crate::wal::{
    IdpTombstone, RecordRef, StateChange, StateChangeReason, StoredPause, StoredSetting, Wal,
};

/// Threshold separating "fast" from "slow" jobs for dual EWMA tracking (seconds).
const FAST_THRESHOLD: f64 = 0.1;

/// Minimum mean time (seconds) used in weighted-fair mode to prevent tubes with
/// very fast jobs from dominating selection.
const FAIR_TIME_FLOOR: f64 = 0.01;

/// The most groups a job can be in. Each duplicate put can add one
/// (`ServerState::join_group`), and a job that never finishes never leaves
/// any, so something has to stop it.
const MAX_JOB_GROUPS: usize = 1000;

/// The most buried members `stats-group` names in `buried-jobs`. A group
/// with more has a bigger problem than finding them, and `buried` counts
/// them all.
const MAX_GROUP_BURIED_IDS: usize = 50;

/// The state a put's reply gives a job it found buried by its `idp:` key, and
/// kicked (`ServerState::retry_buried`).
const KICKED: &str = "KICKED";

/// Why tuber buries a job whose body it can't read.
const UNREADABLE_BODY: &str = "unreadable-body";

/// Minimum number of times a tube's jobs have been held before weighted-fair
/// goes by how long.
/// Below this threshold, raw weights are used.
const FAIR_MIN_SAMPLES: u64 = 10;

/// Interval at which the background TOAST compactor scans for sealed
/// segments below the live-ratio threshold. Brisk enough to absorb
/// realistic delete bursts without burning cycles on idle queues.
const TOAST_COMPACTION_INTERVAL: Duration = Duration::from_secs(5);

/// How often the tick looks for collections a burst of jobs left mostly
/// empty ([`crate::shrink`]).
const SHRINK_CHECK_INTERVAL: Duration = Duration::from_secs(1);

/// How often the tick looks for tubes short of workers.
const SHORT_OF_WORKERS_INTERVAL: Duration = Duration::from_secs(1);

/// Pause after an `accept()` that failed with EMFILE/ENFILE. The pending
/// connection leaves the listener readable, so retrying immediately would spin
/// on the CPU until a descriptor frees up. Short enough that recovery is
/// prompt once one does.
const ACCEPT_BACKOFF: Duration = Duration::from_millis(50);

/// Minimum gap between accept-failure warnings, so a sustained outage logs
/// periodically rather than at the retry rate.
const ACCEPT_WARN_INTERVAL: Duration = Duration::from_secs(5);

/// Descriptors held back from the connection cap for everything that is
/// neither a client socket nor a storage file: the listener, the metrics
/// listener and its in-flight scrapes, tokio's kqueue/epoll fd, stdio, and
/// the extra segment compaction holds open while rewriting. Deliberately
/// generous — the cost of over-reserving is a few refused connections, the
/// cost of under-reserving is the EMFILE cliff this exists to avoid.
const FD_SLACK: usize = 64;

/// Shared file-descriptor accounting between the accept loop and the engine.
///
/// The point is priority: connections yield to storage, not the other way
/// round. A refused connection is a client retry; a TOAST segment that cannot
/// be opened is failed puts and unreadable job bodies. So the connection
/// ceiling is *derived* from what storage is currently using and shrinks as the
/// body store grows, rather than being a fixed number chosen at startup that
/// silently stops leaving enough room.
#[derive(Debug)]
pub struct FdBudget {
    /// `RLIMIT_NOFILE` soft limit read once at startup. `None` when
    /// `getrlimit` failed, which disables the derived cap.
    soft_limit: Option<usize>,
    /// Operator override. `Some(0)` means explicitly unlimited.
    configured_max: Option<usize>,
    /// Live client connections.
    connections: AtomicUsize,
    /// Descriptors held by TOAST segments plus WAL files. Republished by the
    /// engine tick, since both grow while the server runs.
    storage: AtomicUsize,
    /// Connections refused because the cap was reached.
    refused: AtomicU64,
    /// How long a connection may sit without completing a command before it is
    /// eligible for pruning. `None` disables pruning entirely (the default) —
    /// see [`handle_connection`] for why the timer lives in the connection task
    /// rather than in the engine tick.
    idle_timeout: Option<Duration>,
    /// Connections closed by idle pruning.
    pruned: AtomicU64,
    /// Idle time before TCP keepalive probes start on an accepted socket, or
    /// `None` for no keepalive. See [`set_tcp_keepalive`].
    tcp_keepalive: Option<Duration>,
}

/// Default for `--tcp-keepalive`, in seconds. Under the idle timeouts of the
/// common cloud load balancers (AWS NLB 350 s, Azure 240 s), so the probes also
/// keep a parked worker's flow from being silently dropped.
pub const DEFAULT_TCP_KEEPALIVE_SECS: u64 = 60;

/// Largest `--tcp-keepalive` accepted. Linux caps `TCP_KEEPIDLE` at 32767 s;
/// past it every accepted socket would fail to configure.
pub const MAX_TCP_KEEPALIVE_SECS: u64 = 32767;

/// Unanswered probes before the kernel declares the peer dead. Probes go out
/// every `idle / TCP_KEEPALIVE_PROBES`, so a dead peer is detected within
/// about twice the idle time.
const TCP_KEEPALIVE_PROBES: u32 = 6;

/// Turn on TCP keepalive for an accepted socket: after `idle` with nothing
/// received, probe every `idle / 6` (at least 1 s) and fail the socket after
/// 6 unanswered probes.
///
/// This catches a peer that vanishes without a FIN or RST — host crash,
/// partition, a NAT or load balancer dropping the flow — which nothing else
/// can: a parked worker on such a peer is never sent anything, so nothing
/// ever fails. The probes are answered by the peer's kernel, not the client,
/// so a worker busy on a long job is never mistaken for a dead one. The
/// failure surfaces as a read error, which ends a parked reserve
/// ([`await_parked_reply`]) or any other read as a disconnect.
fn set_tcp_keepalive(socket: &tokio::net::TcpStream, idle: Duration) -> io::Result<()> {
    let interval = (idle / TCP_KEEPALIVE_PROBES).max(Duration::from_secs(1));
    let params = socket2::TcpKeepalive::new()
        .with_time(idle)
        .with_interval(interval)
        .with_retries(TCP_KEEPALIVE_PROBES);
    socket2::SockRef::from(socket).set_tcp_keepalive(&params)
}

impl FdBudget {
    pub fn new(configured_max: Option<usize>) -> Self {
        FdBudget {
            soft_limit: crate::body_store::fd_soft_limit().map(|l| l as usize),
            configured_max,
            connections: AtomicUsize::new(0),
            storage: AtomicUsize::new(0),
            refused: AtomicU64::new(0),
            idle_timeout: None,
            pruned: AtomicU64::new(0),
            tcp_keepalive: Some(Duration::from_secs(DEFAULT_TCP_KEEPALIVE_SECS)),
        }
    }

    /// Set the TCP keepalive idle time. `None` or zero turns keepalive off.
    pub fn with_tcp_keepalive(mut self, idle: Option<Duration>) -> Self {
        self.tcp_keepalive = idle.filter(|d| !d.is_zero());
        self
    }

    /// TCP keepalive idle time, or `None` when keepalive is off.
    pub fn tcp_keepalive(&self) -> Option<Duration> {
        self.tcp_keepalive
    }

    /// Enable idle pruning. `None` or a zero duration leaves it off.
    pub fn with_idle_timeout(mut self, timeout: Option<Duration>) -> Self {
        self.idle_timeout = timeout.filter(|d| !d.is_zero());
        self
    }

    /// Current connection ceiling, or `None` for unlimited (no override, and
    /// `getrlimit` unavailable — better to serve than to guess a cap).
    pub fn max_connections(&self) -> Option<usize> {
        match self.configured_max {
            Some(0) => None,
            Some(n) => Some(n),
            None => {
                let limit = self.soft_limit?;
                // Saturating: if storage plus slack already exceeds the limit
                // the ceiling is 0 and we refuse everything, which is the
                // correct call — storage is already in trouble.
                Some(limit.saturating_sub(self.storage.load(Ordering::Relaxed) + FD_SLACK))
            }
        }
    }

    /// Publish current storage descriptor usage. Called from the engine tick.
    pub fn set_storage_fds(&self, n: usize) {
        self.storage.store(n, Ordering::Relaxed);
    }

    /// Reserve a slot for a new connection, or refuse. On refusal the caller
    /// must drop the socket.
    fn try_acquire(&self) -> bool {
        let Some(max) = self.max_connections() else {
            self.connections.fetch_add(1, Ordering::Relaxed);
            return true;
        };
        // Compare-exchange rather than fetch_add-then-check: the latter would
        // let a burst of concurrent accepts each overshoot before backing out.
        let mut cur = self.connections.load(Ordering::Relaxed);
        loop {
            if cur >= max {
                self.refused.fetch_add(1, Ordering::Relaxed);
                return false;
            }
            match self.connections.compare_exchange_weak(
                cur,
                cur + 1,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return true,
                Err(actual) => cur = actual,
            }
        }
    }

    fn release(&self) {
        self.connections.fetch_sub(1, Ordering::Relaxed);
    }

    pub fn connections(&self) -> usize {
        self.connections.load(Ordering::Relaxed)
    }

    pub fn storage_fds(&self) -> usize {
        self.storage.load(Ordering::Relaxed)
    }

    pub fn refused(&self) -> u64 {
        self.refused.load(Ordering::Relaxed)
    }

    pub fn soft_limit(&self) -> Option<usize> {
        self.soft_limit
    }

    /// Idle-pruning period, or `None` when pruning is disabled.
    pub fn idle_timeout(&self) -> Option<Duration> {
        self.idle_timeout
    }

    pub fn pruned(&self) -> u64 {
        self.pruned.load(Ordering::Relaxed)
    }

    /// Count one idle-pruned connection. Called by the engine, which is the
    /// only place that decides a connection is prunable — the slot itself is
    /// returned by the usual `release` when the connection task ends.
    fn note_pruned(&self) {
        self.pruned.fetch_add(1, Ordering::Relaxed);
    }
}

/// Wall-clock budget for compaction work per tick. Each tick drains as
/// many eligible segments as it can within this budget, then yields
/// until the next interval — a 4% duty cycle (200 ms / 5 s) that
/// bounds runtime impact while letting trivial (all-dead) segments
/// unlink in bulk after a big delete burst (which used to take ~5 s ×
/// N segments to clear, one per tick).
const TOAST_COMPACTION_TICK_BUDGET: Duration = Duration::from_millis(200);

// Op index constants matching beanstalkd (see tmp/prot.c)
const OP_PUT: usize = 1;
const OP_PEEKJOB: usize = 2;
const OP_RESERVE: usize = 3;
const OP_DELETE: usize = 4;
const OP_RELEASE: usize = 5;
const OP_BURY: usize = 6;
const OP_KICK: usize = 7;
const OP_STATS: usize = 8;
const OP_STATSJOB: usize = 9;
const OP_PEEK_BURIED: usize = 10;
const OP_USE: usize = 11;
const OP_WATCH: usize = 12;
const OP_IGNORE: usize = 13;
const OP_LIST_TUBES: usize = 14;
const OP_LIST_TUBE_USED: usize = 15;
const OP_LIST_TUBES_WATCHED: usize = 16;
const OP_STATS_TUBE: usize = 17;
const OP_PEEK_READY: usize = 18;
const OP_PEEK_DELAYED: usize = 19;
const OP_RESERVE_TIMEOUT: usize = 20;
const OP_TOUCH: usize = 21;
const OP_PAUSE_TUBE: usize = 23;
const OP_RESERVE_MODE: usize = 26;
const OP_PEEK_RESERVED: usize = 27;
const OP_TOUCH_ALL: usize = 28;
// Tuber's batch commands, one each however many jobs they carry. Their jobs
// also count as the single command's: see docs/statistics.md.
const OP_PUT_BATCH: usize = 29;
const OP_RESERVE_BATCH: usize = 30;
const OP_DELETE_BATCH: usize = 31;
const OP_RESERVE_META: usize = 32;
const OP_LIST_JOBS: usize = 33;
const OP_LIST_RESERVED: usize = 34;
const OP_KICK_BURIED: usize = 35;
const OP_SESSION: usize = 36;
const OP_STATS_GROUP: usize = 37;
const OP_LIST_GROUPS: usize = 38;
const OP_STATS_IDP: usize = 39;
const OP_CON_SET: usize = 40;
const OP_STATS_CON: usize = 41;
const OP_LIST_CONS: usize = 42;
const OP_RATE_SET: usize = 43;
const OP_STATS_RATE: usize = 44;
const OP_LIST_RATES: usize = 45;
const OP_FLUSH_TUBE: usize = 46;
const OP_FLUSH_BURIED: usize = 47;
const OP_SCHEDULE_BEGIN: usize = 48;
const OP_SCHEDULE_PUT: usize = 49;
const OP_SCHEDULE_COMMIT: usize = 50;
const OP_SCHEDULE_ABORT: usize = 51;
const OP_LIST_SCHEDULES: usize = 52;
const OP_STATS_SCHEDULE: usize = 53;
const OP_DRAIN: usize = 54;
const OP_UNDRAIN: usize = 55;
const OP_CANCEL: usize = 56;
/// One more than the last of them.
const OP_CT: usize = 57;

/// What `stats` calls each counter, in the order it lists them. `/metrics` has
/// the same ones, as `tuber_cmd_total`.
pub(crate) const CMD_COUNTERS: [(&str, usize); 53] = [
    ("cmd-put", OP_PUT),
    ("cmd-put-batch", OP_PUT_BATCH),
    ("cmd-peek", OP_PEEKJOB),
    ("cmd-peek-ready", OP_PEEK_READY),
    ("cmd-peek-delayed", OP_PEEK_DELAYED),
    ("cmd-peek-buried", OP_PEEK_BURIED),
    ("cmd-peek-reserved", OP_PEEK_RESERVED),
    ("cmd-reserve", OP_RESERVE),
    ("cmd-reserve-with-timeout", OP_RESERVE_TIMEOUT),
    ("cmd-reserve-batch", OP_RESERVE_BATCH),
    ("cmd-delete", OP_DELETE),
    ("cmd-delete-batch", OP_DELETE_BATCH),
    ("cmd-cancel", OP_CANCEL),
    ("cmd-release", OP_RELEASE),
    ("cmd-use", OP_USE),
    ("cmd-watch", OP_WATCH),
    ("cmd-ignore", OP_IGNORE),
    ("cmd-bury", OP_BURY),
    ("cmd-kick", OP_KICK),
    ("cmd-touch", OP_TOUCH),
    ("cmd-touch-all", OP_TOUCH_ALL),
    ("cmd-stats", OP_STATS),
    ("cmd-stats-job", OP_STATSJOB),
    ("cmd-stats-tube", OP_STATS_TUBE),
    ("cmd-list-tubes", OP_LIST_TUBES),
    ("cmd-list-tube-used", OP_LIST_TUBE_USED),
    ("cmd-list-tubes-watched", OP_LIST_TUBES_WATCHED),
    ("cmd-pause-tube", OP_PAUSE_TUBE),
    ("cmd-reserve-mode", OP_RESERVE_MODE),
    ("cmd-reserve-meta", OP_RESERVE_META),
    ("cmd-list-jobs", OP_LIST_JOBS),
    ("cmd-list-reserved", OP_LIST_RESERVED),
    ("cmd-kick-buried", OP_KICK_BURIED),
    ("cmd-session", OP_SESSION),
    ("cmd-stats-group", OP_STATS_GROUP),
    ("cmd-list-groups", OP_LIST_GROUPS),
    ("cmd-stats-idp", OP_STATS_IDP),
    ("cmd-con-set", OP_CON_SET),
    ("cmd-stats-con", OP_STATS_CON),
    ("cmd-list-cons", OP_LIST_CONS),
    ("cmd-rate-set", OP_RATE_SET),
    ("cmd-stats-rate", OP_STATS_RATE),
    ("cmd-list-rates", OP_LIST_RATES),
    ("cmd-flush-tube", OP_FLUSH_TUBE),
    ("cmd-flush-buried", OP_FLUSH_BURIED),
    ("cmd-schedule-begin", OP_SCHEDULE_BEGIN),
    ("cmd-schedule-put", OP_SCHEDULE_PUT),
    ("cmd-schedule-commit", OP_SCHEDULE_COMMIT),
    ("cmd-schedule-abort", OP_SCHEDULE_ABORT),
    ("cmd-list-schedules", OP_LIST_SCHEDULES),
    ("cmd-stats-schedule", OP_STATS_SCHEDULE),
    ("cmd-drain", OP_DRAIN),
    ("cmd-undrain", OP_UNDRAIN),
];

/// Commands received, indexed by the `OP_*` constants: `stats`' `cmd-*`.
/// A wrapper only because an array longer than 32 has no `Default`.
#[derive(Debug)]
struct OpCounts([u64; OP_CT]);

impl Default for OpCounts {
    fn default() -> Self {
        OpCounts([0; OP_CT])
    }
}

impl std::ops::Deref for OpCounts {
    type Target = [u64];
    fn deref(&self) -> &[u64] {
        &self.0
    }
}

impl std::ops::DerefMut for OpCounts {
    fn deref_mut(&mut self) -> &mut [u64] {
        &mut self.0
    }
}

/// Message from a connection task to the engine.
struct EngineMsg {
    conn_id: u64,
    payload: EnginePayload,
}

enum EnginePayload {
    Command {
        cmd: Command,
        body: Option<Vec<u8>>,
        reply_tx: oneshot::Sender<Response>,
    },
    /// "This connection has gone quiet past the idle timeout — is it holding
    /// anything?" Answered `true` when it is safe to close. The connection task
    /// owns the timer (see [`handle_connection`]); only the engine knows what
    /// the connection holds, so the decision is split across the two.
    IdleCheck {
        reply_tx: oneshot::Sender<bool>,
    },
    /// How is the engine? From no connection: `GET /status` asks. See
    /// [`Status`].
    Health {
        reply_tx: oneshot::Sender<Health>,
    },
    /// The client hung up, or half-closed, while a reserve was parked
    /// awaiting its reply. See [`await_parked_reply`] and
    /// [`ServerState::end_wait`].
    Hangup,
    /// The connection has closed. `quit`: because its client said so, which
    /// ends its session.
    Disconnect { quit: bool },
    Shutdown,
}

/// Waiting reservation request, stored when no job is immediately available.
struct WaitingReserve {
    /// Arrival order: `waiters` is sorted by it, and each watched tube's
    /// `waiters` set holds it.
    seq: u64,
    conn_id: u64,
    reply_tx: oneshot::Sender<Response>,
    deadline: Option<Instant>,
    /// `None` for a single `reserve`/`reserve-with-timeout`; `Some(n)` for a
    /// blocking `reserve-batch` wanting up to `n` jobs. Determines both how the
    /// waiter is fulfilled (single job vs. drained batch) and what it receives
    /// on timeout (TIMED_OUT/DEADLINE_SOON vs. an empty RESERVED_BATCH).
    batch_count: Option<u32>,
}

#[derive(Debug, Default)]
struct GlobalStats {
    urgent_ct: u64,
    buried_ct: u64,
    reserved_ct: u64,
    waiting_ct: u64,
    total_jobs_ct: u64,
    total_delete_ct: u64,
    timeout_ct: u64,
    /// Jobs put back because the connection holding them closed.
    disconnect_ct: u64,
    /// Jobs buried for being lost too many times in a row.
    loss_bury_ct: u64,
    /// Jobs refused with `OUT_OF_MEMORY`, and with `OUT_OF_STORAGE`: puts,
    /// and schedules' fires.
    refused_memory_ct: u64,
    refused_storage_ct: u64,
    op_ct: OpCounts,
    total_connections: u64,
    /// Number of times the tick-time drift detector observed a non-zero
    /// `total_job_bytes` while the live set (jobs + tombstones) was empty.
    /// Every increment is a tuber bug; alert on it.
    accounting_drift_events: u64,
    /// Jobs whose WAL FullJob referenced a missing TOAST body. Alert on
    /// rate>0 — every increment is lost data.
    recovered_missing_bodies: u64,
    /// Bodies whose WAL delete didn't land before crash. Routine; alert
    /// on a sustained upward trend across clean restarts (runtime delete
    /// leak).
    reclaimed_orphan_bodies: u64,
    /// Bodies with no WAL reference at all — the put wrote TOAST but the
    /// WAL write failed. Alert on rate>0 across clean restarts.
    reclaimed_stranded_bodies: u64,
}

/// What [`ServerState::detach_job`] took out of the queues, for the rest
/// of a delete or an `unput`.
struct Detached {
    state: JobState,
    tube_name: Arc<str>,
    state_since: Instant,
    created_at: Instant,
    idempotency_key: Option<(String, HeldUntil)>,
    has_concurrency_key: bool,
}

/// State for a job group (grp:/aft: feature).
#[derive(Debug)]
struct GroupState {
    /// Number of jobs with `grp:<id>` that haven't been deleted yet.
    pending: u64,
    /// Number of jobs with `grp:<id>` that are currently buried.
    buried: u64,
    /// Job IDs with `aft:<id>` that are held waiting for group completion.
    waiting_jobs: Vec<u64>,
    /// This group's own `aft:` jobs, by the group each waits on: what a put
    /// checks for a cycle (`ServerState::closes_cycle`). Its keys are kept in
    /// step with `ServerState::group_waiters`.
    waits_on: HashMap<String, GroupWaits>,
    /// Size at which `ServerState::add_group_wait` next drops the stale
    /// `waits_on` entries, as `GroupWaits::prune_at` does for one entry.
    waits_prune_at: usize,
}

impl GroupState {
    /// What a group takes in memory, less its name and what its jobs are
    /// charged ([`memory::job_cost`]).
    const MEMORY: u64 = memory::in_table(size_of::<(String, GroupState)>());

    fn new() -> Self {
        GroupState {
            pending: 0,
            buried: 0,
            waiting_jobs: Vec::new(),
            waits_on: HashMap::new(),
            waits_prune_at: 0,
        }
    }

    /// Group is complete when all members are deleted and none are buried.
    fn is_complete(&self) -> bool {
        self.pending == 0 && self.buried == 0
    }

    /// Group can be cleaned up when complete and no after-jobs waiting.
    fn is_idle(&self) -> bool {
        self.is_complete() && self.waiting_jobs.is_empty()
    }

    /// A member is buried and `aft:` jobs wait on the group: they'll wait
    /// until it's kicked or deleted.
    fn is_stuck(&self) -> bool {
        self.buried > 0 && !self.waiting_jobs.is_empty()
    }

    /// Take `id` off the waiting list; whether it was on it.
    fn remove_waiting_job(&mut self, id: u64) -> bool {
        let before = self.waiting_jobs.len();
        self.waiting_jobs.retain(|&jid| jid != id);
        self.waiting_jobs.len() < before
    }
}

/// One group's jobs that wait on another group and may still be held by it.
/// A job stops waiting when it leaves the delay heap for good, and that
/// happens in many places (a release by its group, a kick, `reserve-job`,
/// a delete, a flush, ...), so ids aren't taken off there. They are checked
/// when read instead, and the stale ones dropped.
#[derive(Debug, Default)]
struct GroupWaits {
    ids: Vec<u64>,
    /// Length at which `push` next drops the stale ids, so a long-lived
    /// group's list grows with its waiting jobs, not with every one it had.
    prune_at: usize,
}

impl GroupWaits {
    /// What one group's wait on another takes, less their names.
    const MEMORY: u64 = memory::group_wait(size_of::<GroupWaits>());

    fn push(&mut self, id: u64, jobs: &IdMap<u64, Box<Job>>) {
        if self.ids.len() >= self.prune_at {
            self.ids.retain(|&id| still_waits(jobs, id));
            crate::shrink::shrink_if_sparse(&mut self.ids);
            self.prune_at = (self.ids.len() * 2).max(16);
        }
        self.ids.push(id);
    }

    /// Whether any of the jobs still waits, dropping stale ids until one is
    /// found. The newest are checked first: the likeliest to still wait.
    fn any(&mut self, jobs: &IdMap<u64, Box<Job>>) -> bool {
        while let Some(&id) = self.ids.last() {
            if still_waits(jobs, id) {
                return true;
            }
            self.ids.pop();
        }
        false
    }
}

/// Whether `aft:` job `id` may still be held by its group: it hasn't been
/// released (`ServerState::held_by_group`, less the group's own state). One
/// that has left that state never returns to it.
fn still_waits(jobs: &IdMap<u64, Box<Job>>, id: u64) -> bool {
    jobs.get(&id).is_some_and(|j| j.never_ready())
}

// How many times a tube was searched for a ready job, so tests can tell
// work proportional to the tubes involved from work proportional to all.
#[cfg(test)]
thread_local! {
    static TUBES_LOOKED_AT: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

// How many waits between groups a put's cycle check looked at, so tests can
// tell work proportional to the smaller side of the search from work
// proportional to everything reachable from the `aft:` group.
#[cfg(test)]
thread_local! {
    static WAITS_LOOKED_AT: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

// How many `idp:` cooldowns the tick checked for expiry, so tests can tell
// work proportional to the expired ones from work proportional to all.
#[cfg(test)]
thread_local! {
    static COOLDOWNS_LOOKED_AT: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// All server state, owned by the engine task.
struct ServerState {
    // Box<Job> keeps table slots at 16 bytes: empty-slot slack and the
    // rehash-growth spike (old + new table live simultaneously) scale
    // with slot size, and at millions of jobs a by-value Job (208 B)
    // made both material. Cost: one deref per lookup, one alloc per put.
    jobs: IdMap<u64, Box<Job>>,
    tubes: HashMap<String, Tube>,
    /// The connections that have sent a command, and what's left of those that
    /// closed with their session's jobs in hand (`ConnState::detached`).
    conns: IdMap<u64, ConnState>,
    /// Every session, and the entry in `conns` that has it.
    sessions: HashMap<Arc<crate::session::SessionId>, u64>,
    next_job_id: u64,
    max_job_size: u32,
    /// Optional cap on total in-memory job bytes (bodies + overhead + tombstones).
    /// `None` disables the check.
    max_job_bytes: Option<u64>,
    /// Optional combined disk budget for the WAL + body store (bytes). When
    /// set, `cmd_put` returns `OUT_OF_STORAGE` once accepting a body would
    /// push the projected footprint (live disk + a one-WAL-segment reserve
    /// for future state-change records) past the budget. State changes
    /// (delete, release, bury, kick, touch) bypass this cap so an operator
    /// can always drain a wedged queue. `None` disables the check.
    max_storage_bytes: Option<u64>,
    /// Running sum of `job_memory_cost` for all jobs plus `memory::cooldown`
    /// for every live idempotency-cooldown entry. Maintained via the
    /// `insert_job` / `take_job` / `delete_job` / `insert_tombstone` / `remove_tombstone`
    /// helpers — the raw HashMap must not be mutated directly.
    total_job_bytes: u64,
    drain_mode: bool,
    /// What `GET /status` answers from.
    status: Arc<Status>,
    ready_ct: u64,
    started_at: Instant,
    rng_state: u64,
    stats: GlobalStats,
    /// Both of `stats`' refusals, lately.
    recent_refusals: RecentCount,
    /// Connections waiting for a job via reserve, in arrival order.
    waiters: Vec<WaitingReserve>,
    next_waiter_seq: u64,
    /// Tubes some parked reserve watches: those whose `waiters` isn't empty.
    waited_tubes: HashSet<Arc<str>>,
    /// Optional write-ahead log for persistence.
    wal: Option<Wal>,
    /// Set when a WAL write or fsync failed and the WAL was dropped. Puts
    /// are refused from then on — there is nowhere left to persist them —
    /// until a restart. Distinguishes "persistence lost" from "never
    /// configured", which `wal == None` alone can't. A server exits instead
    /// (`exit_on_wal_failure`), so only a state that serves no one
    /// (`tuber check`, tests) carries on with it.
    wal_failed: bool,
    /// What a WAL failure ends with in a server ([`run`]): the process exits
    /// ([`exit_after_wal_failure`]), as PostgreSQL panics, and the restart
    /// recovers from what's on disk. `None` where nothing serves.
    exit_on_wal_failure: Option<fn() -> !>,
    /// External body store ("TOAST"). Present iff `wal` is — bodies live
    /// here when persistence is enabled, addressed by `BodyId` in the WAL's
    /// `FullJob` records (v5+).
    body_store: Option<Arc<BodyStore>>,
    /// Where a standby's sender gets the manifests ([`crate::mirror`]).
    /// `None` without one.
    mirror: Option<Arc<crate::mirror::Hub>>,
    /// Bodies of jobs deleted since the last WAL sync, kept in TOAST until
    /// the sync makes their deletes durable ([`ServerState::free_body`]).
    bodies_to_free: Vec<BodyId>,
    /// Hex-encoded random instance ID (16 chars).
    instance_id: String,
    /// Optional user-assigned instance name.
    name: Option<String>,
    /// Cached system info from uname.
    hostname: String,
    os: String,
    platform: String,
    /// Every `idp:` cooldown as (expires_at, tube, key), soonest first, so
    /// the tick ends the expired ones without looking at the rest. Kept in
    /// step with the tubes' `idempotency_cooldowns` by the tombstone helpers.
    cooldown_expiry: BTreeSet<(SystemTime, Arc<str>, Arc<str>)>,
    /// Job group tracking for grp:/aft: features.
    groups: HashMap<String, GroupState>,
    /// The groups with an entry for a group in their `GroupState::waits_on`,
    /// by that group: the other direction, for the cycle check. Kept in step
    /// by `add_group_wait`, `unlink_group_wait` and `check_group_completion`.
    group_waiters: HashMap<String, HashSet<String>>,
    /// How many waits of one group on another `group_waiters` holds, for what
    /// they take in memory.
    group_links: usize,
    /// Each `con:` key's reservations and the limits its ready and reserved
    /// jobs declare. The limits are kept by `insert_job`/`take_job` and
    /// `set_job_state`, the reservations by `do_reserve_inner` and
    /// `release_concurrency_key`.
    cons: ConKeys,
    /// Each `rate:` key's ready jobs, counted as `cons`'s limits are, and its
    /// interval.
    rates: RateKeys,
    /// When each tube's ready and reserved jobs became so, counted as `cons`'s
    /// limits are.
    state_times: StateTimes,
    loss_policy: LossPolicy,
    /// The last job buried's `Bury::at`.
    last_buried_at: u64,
    /// Waiter replies that `process_queue` produced during the current engine
    /// step but must not be sent yet. In strict durability mode a `RESERVED`
    /// ack for a parked consumer has to wait for the same fsync as the write
    /// that woke it, otherwise a crash could leave the consumer holding a job
    /// that never made it to the WAL. The engine loop drains this after
    /// `sync_wal`. Always empty in relaxed mode (process_queue sends directly).
    deferred_replies: Vec<(oneshot::Sender<Response>, Response)>,
    /// Shared fd accounting. The engine republishes storage usage into it each
    /// tick; the accept loop reads the derived ceiling. Also the source for the
    /// `fd-*` and `current-connections`-adjacent stats fields.
    fd_budget: Arc<FdBudget>,
    /// Recurring schedule entries; see `crate::schedule`.
    schedules: crate::schedule::Schedules,
    /// Memory held by schedule syncs not yet committed, across every
    /// connection. Counted against `--max-jobs-size` like committed entries.
    staged_schedule_bytes: u64,
    /// The WAL records persisting `schedules`. Empty without a binlog
    /// directory: schedules live in memory, and the next app to boot syncs
    /// them back.
    schedule_refs: crate::schedule::store::ScheduleRefs,
    /// When the tick next looks for collections to shrink.
    shrink_check_at: Instant,
    /// When the tick last looked for tubes short of workers. `None` before the
    /// first time, so that a long WAL replay isn't counted.
    short_of_workers_at: Option<Instant>,
    /// How busy the engine and the threads have been, for `stats`.
    busy: busy::Busy,
}

impl ServerState {
    fn new(
        max_job_size: u32,
        max_job_bytes: Option<u64>,
        max_storage_bytes: Option<u64>,
        name: Option<String>,
        fd_budget: Arc<FdBudget>,
    ) -> Self {
        let mut tubes = HashMap::new();
        tubes.insert("default".to_string(), Tube::new("default"));

        // Generate instance_id from /dev/urandom (fallback: pid + timestamp)
        let instance_id = {
            let mut bytes = [0u8; 8];
            let got_random = std::fs::File::open("/dev/urandom")
                .and_then(|mut f| std::io::Read::read_exact(&mut f, &mut bytes))
                .is_ok();
            if !got_random {
                let pid = std::process::id() as u64;
                let ts = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_nanos() as u64;
                bytes[..8].copy_from_slice(&(pid ^ ts).to_le_bytes());
            }
            let mut hex = String::with_capacity(16);
            for b in &bytes {
                use std::fmt::Write;
                let _ = write!(hex, "{:02x}", b);
            }
            hex
        };

        // Seed PRNG from the same random bytes used for instance_id
        let rng_seed = {
            let mut seed_bytes = [0u8; 8];
            let got_random = std::fs::File::open("/dev/urandom")
                .and_then(|mut f| std::io::Read::read_exact(&mut f, &mut seed_bytes))
                .is_ok();
            if !got_random {
                let pid = std::process::id() as u64;
                let ts = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_nanos() as u64;
                seed_bytes = (pid ^ ts).to_le_bytes();
            }
            u64::from_le_bytes(seed_bytes)
        };

        // Cache system info from uname
        let (hostname, os, platform) = {
            let mut utsname: libc::utsname = unsafe { std::mem::zeroed() };
            let ret = unsafe { libc::uname(&mut utsname) };
            if ret == 0 {
                let to_string = |arr: &[libc::c_char]| {
                    unsafe { std::ffi::CStr::from_ptr(arr.as_ptr()) }
                        .to_string_lossy()
                        .into_owned()
                };
                (
                    to_string(&utsname.nodename),
                    format!(
                        "{} {}",
                        to_string(&utsname.sysname),
                        to_string(&utsname.release)
                    ),
                    to_string(&utsname.machine),
                )
            } else {
                (
                    "unknown".to_string(),
                    "unknown".to_string(),
                    "unknown".to_string(),
                )
            }
        };

        ServerState {
            jobs: IdMap::default(),
            tubes,
            conns: IdMap::default(),
            sessions: HashMap::new(),
            next_job_id: 1,

            max_job_size,
            max_job_bytes,
            max_storage_bytes,
            total_job_bytes: 0,
            drain_mode: false,
            status: Arc::default(),
            ready_ct: 0,
            started_at: Instant::now(),
            rng_state: rng_seed,
            stats: GlobalStats::default(),
            recent_refusals: RecentCount::default(),
            waiters: Vec::new(),
            next_waiter_seq: 0,
            waited_tubes: HashSet::new(),
            wal: None,
            body_store: None,
            mirror: None,
            bodies_to_free: Vec::new(),
            instance_id,
            name,
            hostname,
            os,
            platform,
            cooldown_expiry: BTreeSet::new(),
            groups: HashMap::new(),
            group_waiters: HashMap::new(),
            group_links: 0,
            cons: ConKeys::default(),
            rates: RateKeys::default(),
            state_times: StateTimes::default(),
            loss_policy: LossPolicy::default(),
            last_buried_at: 0,
            deferred_replies: Vec::new(),
            wal_failed: false,
            exit_on_wal_failure: None,
            fd_budget,
            schedules: crate::schedule::Schedules::default(),
            staged_schedule_bytes: 0,
            schedule_refs: Default::default(),
            shrink_check_at: Instant::now(),
            short_of_workers_at: None,
            busy: Default::default(),
        }
    }

    /// Materialise a job's body bytes for the wire. Inline bodies are
    /// copied directly; external bodies are read from the body store.
    /// Returns `None` if the body is external but the store is missing
    /// or the read fails — call sites surface this as
    /// `Response::InternalError`.
    fn fetch_body(&self, job: &Job) -> Option<Vec<u8>> {
        if let Some(bytes) = job.body.as_inline_bytes() {
            return Some(bytes.to_vec());
        }
        let BodyRef::External(id, crc) = &job.body else {
            unreachable!("as_inline_bytes returned None ⇒ External");
        };
        let bs = self.body_store.as_ref()?;
        match bs.read_body_checked(*id, *crc) {
            Ok(bytes) => Some(bytes),
            Err(e) => {
                tracing::error!(
                    job_id = job.id,
                    body_id = id.0,
                    tube = %job.tube_name,
                    state = job.state.as_str(),
                    error = %e,
                    "TOAST read failed",
                );
                None
            }
        }
    }

    /// How long a job's body is, without reading it. 0 for one the body store
    /// doesn't have, which can't be read either.
    fn body_len(&self, job: &Job) -> u64 {
        match &job.body {
            BodyRef::External(id, _) => self
                .body_store
                .as_ref()
                .and_then(|bs| bs.body_len(*id))
                .map_or(0, u64::from),
            inline => inline.len() as u64,
        }
    }

    /// Wrap a `peek*` lookup in a `Response`. Returns `Found` when the
    /// body materialises, `InternalError` when an external body cannot be
    /// read.
    fn found_or_error(&self, job: &Job) -> Response {
        let id = job.id;
        match self.fetch_body(job) {
            Some(body) => Response::Found { id, body },
            None => Response::InternalError,
        }
    }

    // --- Memory accounting ---
    //
    // What each thing costs is in `crate::memory`.
    //
    // All mutations of `self.jobs` and `tube.idempotency_cooldowns` MUST go
    // through these helpers. A missed call site here causes slow drift of
    // `total_job_bytes` away from reality, which manifests as `OUT_OF_MEMORY`
    // responses on near-empty queues. Grep for `self.jobs.insert`,
    // `self.jobs.remove`, and `idempotency_cooldowns` to audit.

    fn job_memory_cost(job: &Job) -> u64 {
        memory::job_cost(memory::body(&job.body), job.ext())
    }

    /// What the `con:` and `rate:` keys and the groups take in memory, beside
    /// their jobs. Counted once however many jobs share one, so not in
    /// `job_memory_cost`.
    fn keys_memory(&self) -> u64 {
        self.cons.memory()
            + self.rates.memory()
            + self.groups.len() as u64 * GroupState::MEMORY
            + self.group_links as u64 * GroupWaits::MEMORY
    }

    /// The most that the keys and groups of a job put with `ext` can add to
    /// [`ServerState::keys_memory`], none of them being there yet. Whether
    /// they are isn't looked up: it would cost each put more than it's worth,
    /// to fit one more job in at the limit.
    fn new_keys_memory(ext: &JobExt) -> u64 {
        let con = ext.concurrency_key.as_ref();
        let groups = ext.group.iter().count() + ext.after_group.iter().count();
        con.map_or(0, |(key, _)| crate::con::key_memory(key))
            + (ext.rate_key.as_deref()).map_or(0, crate::rate::key_memory)
            + groups as u64 * GroupState::MEMORY
            + if groups == 2 { GroupWaits::MEMORY } else { 0 }
    }

    /// What `stats` gives as `current-jobs-size`: jobs, cooldowns, and the
    /// keys and groups they share.
    fn jobs_memory(&self) -> u64 {
        self.total_job_bytes.saturating_add(self.keys_memory())
    }

    /// Give back the room a burst left in the collections that grow with
    /// jobs, tubes, groups and keys ([`crate::shrink`]): the job, tube and
    /// group tables, the `con:` and `rate:` key tables, the set of tubes
    /// reserves are parked on, each tube's queues and indexes, and the TOAST
    /// index.
    fn shrink_sparse_collections(&mut self) {
        use crate::shrink::shrink_if_sparse;
        shrink_if_sparse(&mut self.jobs);
        shrink_if_sparse(&mut self.tubes);
        shrink_if_sparse(&mut self.groups);
        shrink_if_sparse(&mut self.group_waiters);
        self.cons.shrink_if_sparse();
        self.rates.shrink_if_sparse();
        self.state_times.shrink_if_sparse();
        shrink_if_sparse(&mut self.waited_tubes);
        shrink_if_sparse(&mut self.sessions);
        for tube in self.tubes.values_mut() {
            tube.shrink_if_sparse();
        }
        if let Some(bs) = &self.body_store {
            bs.shrink_index_if_sparse();
        }
    }

    /// Everything counted against `--max-jobs-size`: jobs with their keys and
    /// groups, and schedule entries committed and staged. Schedule bytes are
    /// kept apart from `total_job_bytes` so its drift detector stays about jobs
    /// alone.
    fn memory_in_use(&self) -> u64 {
        self.jobs_memory()
            .saturating_add(self.schedules.bytes())
            .saturating_add(self.staged_schedule_bytes)
    }

    /// True iff adding `additional` bytes would exceed the configured budget.
    /// Returns false (allow) when `max_job_bytes` is `None`.
    fn memory_limit_exceeded(&self, additional: u64) -> bool {
        self.max_job_bytes
            .is_some_and(|limit| self.memory_in_use().saturating_add(additional) > limit)
    }

    /// The bytes WAL and TOAST use on disk, and the most a put may take them
    /// to: `max_storage_bytes`, less a one-segment WAL reserve. `None` when
    /// there's no limit, or no `-b`.
    fn storage_in_use(&self) -> Option<(u64, u64)> {
        let limit = self.max_storage_bytes?;
        // Key the cap off the body store, not the WAL. A WAL I/O error drops
        // the WAL (`fail_wal`) but leaves TOAST attached. Puts are refused
        // after that anyway; when the WAL is gone its byte count and reserve
        // are simply zero.
        let toast_bytes = self.body_store.as_ref()?.total_bytes();
        // Reserve one WAL segment's worth of headroom for state-change
        // churn, matching the design doc ("WAL gets a small reserved
        // minimum, one segment's worth"). For the default 10 MiB segment
        // this is 10 MiB — same as before. The absolute floor protects
        // pathological configs (max_file_size in the kilobyte range)
        // without imposing the default segment size on operators who
        // deliberately picked a smaller one. ~1600 state-change records
        // fit in 64 KiB, well above any realistic per-tick burst. With the WAL
        // disabled there is nothing to reserve for and no WAL bytes on disk.
        // The zeros a strict-mode WAL writes ahead (`Wal::unused_bytes`) are
        // within that segment, so the reserve has them covered.
        const MIN_WAL_RESERVE: u64 = 64 * 1024;
        let (wal_bytes, wal_reserve) = match self.wal.as_ref() {
            Some(wal) => (
                wal.total_disk_bytes(),
                (wal.max_file_size() as u64).max(MIN_WAL_RESERVE),
            ),
            None => (0, 0),
        };
        Some((
            wal_bytes.saturating_add(toast_bytes),
            limit.saturating_sub(wal_reserve),
        ))
    }

    /// True iff a put of `body_len` bytes would push WAL + TOAST disk usage
    /// past what [`ServerState::storage_in_use`] allows. Body-store overhead
    /// is approximated as a constant; this is a soft fence, not a tight
    /// ceiling.
    fn storage_limit_exceeded(&self, body_len: u64) -> bool {
        // Per-body TOAST overhead: record header + worst-case file-header
        // amortisation when every put forces a fresh segment, plus padding
        // so this stays a generous over-estimate as the layout evolves.
        const BODY_OVERHEAD: u64 =
            (crate::body_store::BODY_HEADER_SIZE + crate::body_store::FILE_HEADER_SIZE) as u64 + 28;
        self.storage_in_use().is_some_and(|(used, limit)| {
            used.saturating_add(body_len).saturating_add(BODY_OVERHEAD) > limit
        })
    }

    fn health(&self) -> Health {
        Health {
            draining: self.drain_mode,
            memory_percent: self
                .max_job_bytes
                .map(|limit| status::percent(self.memory_in_use(), limit)),
            storage_percent: self
                .storage_in_use()
                .map(|(used, limit)| status::percent(used, limit)),
            refused: self.recent_refusals.total(self.uptime_minutes()),
            generation: self.wal.as_ref().map(|wal| wal.generation()),
        }
    }

    fn uptime_minutes(&self) -> u64 {
        self.started_at.elapsed().as_secs() / 60
    }

    fn insert_job(&mut self, id: u64, job: Box<Job>) {
        self.total_job_bytes = self
            .total_job_bytes
            .saturating_add(Self::job_memory_cost(&job));
        self.count_job(&job, true);
        self.jobs.insert(id, job);
    }

    /// Take a job out of the map for short-lived bookkeeping (the caller
    /// re-inserts it before yielding control). Does NOT drop the external
    /// body — see `delete_job` for permanent removal.
    fn take_job(&mut self, id: u64) -> Option<Box<Job>> {
        let job = self.jobs.remove(&id)?;
        self.total_job_bytes = self
            .total_job_bytes
            .saturating_sub(Self::job_memory_cost(&job));
        self.count_job(&job, false);
        Some(job)
    }

    /// Whether a job in `state` counts toward its key's `con:` limit: only
    /// work that can run now or is running. A delayed or `aft:`-held job
    /// tightens the limit once it's due, and a buried one once it's kicked.
    fn counts_con_limit(state: JobState) -> bool {
        matches!(state, JobState::Ready | JobState::Reserved)
    }

    /// Count what a job in its state counts toward (`add`), or stop counting
    /// it: its `con:` and `rate:` keys' jobs in any state, its `con:` key's
    /// limit and its tube's times while it's ready or reserved, and its
    /// `rate:` key's ready jobs while it's ready.
    fn count_job(&mut self, job: &Job, add: bool) {
        self.cons
            .count_job(job, Self::counts_con_limit(job.state), add);
        self.rates.count_job(job, job.state == JobState::Ready, add);
        self.state_times.count(job, add);
    }

    /// Move a job in the map to `state`, keeping `state_since` and what it
    /// counts toward. Every state change of a job in the map goes through
    /// here. A field-level helper, so callers holding a job borrow can use it.
    fn set_job_state(
        cons: &mut ConKeys,
        rates: &mut RateKeys,
        state_times: &mut StateTimes,
        job: &mut Job,
        state: JobState,
    ) {
        if job.state == state {
            return;
        }
        let (counted, was_ready) = (
            Self::counts_con_limit(job.state),
            job.state == JobState::Ready,
        );
        state_times.count(job, false);
        job.state = state;
        job.state_since = Instant::now();
        state_times.count(job, true);
        if state != JobState::Buried {
            job.bury = None;
        }
        if Self::counts_con_limit(state) != counted {
            cons.count_declared(job, !counted);
        }
        if was_ready || state == JobState::Ready {
            rates.count_ready(job, !was_ready);
        }
    }

    /// Adopt a whole replayed job table at once (WAL replay). The wholesale
    /// assignment avoids re-inserting millions of jobs into a second table
    /// at startup; routing it through this helper keeps the
    /// `total_job_bytes` bookkeeping next to `insert_job`/`take_job` so a
    /// future change to `job_memory_cost` can't miss the restore path.
    /// Sums the cost in the same single pass that collects the ids the
    /// caller needs for index rebuilding; returns those ids (map order).
    fn adopt_jobs(&mut self, jobs: IdMap<u64, Box<Job>>) -> Vec<u64> {
        debug_assert!(
            self.jobs.is_empty(),
            "adopt_jobs replaces the whole table; adopting over live jobs would corrupt accounting"
        );
        let mut ids = Vec::with_capacity(jobs.len());
        for (id, job) in &jobs {
            ids.push(*id);
            self.total_job_bytes = self
                .total_job_bytes
                .saturating_add(Self::job_memory_cost(job));
            self.count_job(job, true);
        }
        self.jobs = jobs;
        ids
    }

    /// Permanently remove a job and reclaim its external body if any.
    /// The single correct entry point for delete/flush/expiry paths.
    fn delete_job(&mut self, id: u64) -> Option<Box<Job>> {
        let job = self.take_job(id)?;
        if let BodyRef::External(body_id, _) = job.body {
            self.free_body(body_id);
        }
        Some(job)
    }

    /// Give a deleted job's body back to TOAST, once the WAL sync that makes
    /// its delete durable has completed (`sync_wal`). TOAST compaction runs
    /// beside the engine and drops what's freed: a body freed earlier could
    /// be gone when a crash brings its job back, the delete not yet on disk.
    /// After the WAL fails, freed bodies are kept until a restart, since a
    /// job whose record reached the disk may come back. Without a WAL there
    /// is no delete to wait for.
    fn free_body(&mut self, body_id: BodyId) {
        if self.wal.is_some() || self.wal_failed {
            self.bodies_to_free.push(body_id);
        } else if let Some(bs) = &self.body_store {
            bs.delete(body_id);
        }
    }

    /// Put a cooldown in memory. `cooldown.record` is its WAL record, if it
    /// has one; see [`ServerState::record_tombstone`] to write one.
    fn insert_tombstone(&mut self, tube_name: &str, key: Arc<str>, cooldown: Cooldown) {
        let Some(tube) = self.tubes.get_mut(tube_name) else {
            return;
        };
        let cost = memory::cooldown(&key);
        self.total_job_bytes = self.total_job_bytes.saturating_add(cost);
        let replaced = tube.idempotency_cooldowns.insert(key.clone(), cooldown);
        let tube_name = tube.name.clone();
        // Replacing an existing tombstone is net-zero on memory; its record
        // is superseded by the new one.
        if let Some(old) = replaced {
            self.total_job_bytes = self.total_job_bytes.saturating_sub(cost);
            self.cooldown_expiry
                .remove(&(old.expires_at, tube_name.clone(), key.clone()));
            self.release_wal_record(old.record);
        }
        self.cooldown_expiry
            .insert((cooldown.expires_at, tube_name, key));
    }

    /// Start a cooldown for `key` and persist it as a WAL tombstone record,
    /// which carries the key itself: the job's put record may be collected
    /// long before the cooldown ends. `op` names the write if it fails.
    fn record_tombstone(
        &mut self,
        op: &str,
        tube_name: &str,
        key: Arc<str>,
        job_id: u64,
        expires_at: SystemTime,
    ) {
        let expires_epoch_secs = expires_at
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs()
            .max(1);
        let mut record = None;
        if let Some(wal) = self.wal.as_mut() {
            match wal.write_tombstone(tube_name, &key, job_id, expires_epoch_secs) {
                Ok(r) => record = r,
                Err(e) => self.fail_wal(op, e),
            }
        }
        self.insert_tombstone(
            tube_name,
            key,
            Cooldown {
                job_id,
                expires_at,
                record,
            },
        );
    }

    /// Persist `setting`, if there's a WAL. If the write fails the setting
    /// stands in memory only, as a state change to a job does once the WAL has
    /// failed.
    fn record_setting(&mut self, setting: &StoredSetting) {
        if let Some(wal) = self.wal.as_mut()
            && let Err(e) = wal.write_setting(setting)
        {
            self.fail_wal("setting write", e);
        }
    }

    /// Release the reference a cooldown's WAL record holds on its segment.
    fn release_wal_record(&mut self, record: Option<RecordRef>) {
        if let (Some(record), Some(wal)) = (record, self.wal.as_mut()) {
            wal.release_record(record);
        }
    }

    /// End a cooldown that has expired. Its WAL record needs no successor:
    /// replay ignores an expired tombstone.
    fn remove_tombstone(&mut self, tube_name: &str, key: &str) {
        let Some(tube) = self.tubes.get_mut(tube_name) else {
            return;
        };
        if let Some((key, cooldown)) = tube.idempotency_cooldowns.remove_entry(key) {
            let cost = memory::cooldown(&key);
            self.total_job_bytes = self.total_job_bytes.saturating_sub(cost);
            self.cooldown_expiry
                .remove(&(cooldown.expires_at, tube.name.clone(), key));
            self.release_wal_record(cooldown.record);
        }
    }

    /// Clear every cooldown in a tube before it expires (`flush-tube`),
    /// updating accounting. Each one gets a WAL record clearing it, or
    /// replay would bring it back from the record that started it.
    fn drain_tombstones_in_tube(&mut self, tube_name: &str) {
        let Some(tube) = self.tubes.get_mut(tube_name) else {
            return;
        };
        let tube_arc = tube.name.clone();
        let drained: Vec<(Arc<str>, Cooldown)> = tube.idempotency_cooldowns.drain().collect();
        for (key, cooldown) in drained {
            let cost = memory::cooldown(&key);
            self.total_job_bytes = self.total_job_bytes.saturating_sub(cost);
            self.cooldown_expiry
                .remove(&(cooldown.expires_at, tube_arc.clone(), key.clone()));
            if let Some(wal) = self.wal.as_mut()
                && let Err(e) = wal.write_tombstone(tube_name, &key, cooldown.job_id, 0)
            {
                self.fail_wal("write_tombstone", e);
            }
            self.release_wal_record(cooldown.record);
        }
    }

    /// Give every cooldown replayed from a pre-v8 delete record a tombstone
    /// record of its own, and sync it. Until then it depends on the old
    /// segment holding its job's put record, which GC may collect at once.
    fn persist_legacy_cooldowns(&mut self) {
        let legacy: Vec<(String, Arc<str>, Cooldown)> = self
            .tubes
            .iter()
            .flat_map(|(tube_name, tube)| {
                tube.idempotency_cooldowns
                    .iter()
                    .filter(|(_, c)| c.record.is_none())
                    .map(|(key, c)| (tube_name.clone(), key.clone(), *c))
            })
            .collect();
        if legacy.is_empty() || self.wal.is_none() {
            return;
        }
        for (tube_name, key, cooldown) in legacy {
            let op = "write_tombstone";
            self.record_tombstone(op, &tube_name, key, cooldown.job_id, cooldown.expires_at);
        }
        if !self.sync_wal() {
            tracing::error!("WAL: failed to persist cooldowns replayed from a pre-v8 WAL");
        }
    }

    /// Is it safe to close this connection for being idle?
    ///
    /// The connection task has already established that no bytes have arrived
    /// for a full idle period and that it is not parked awaiting a reserve
    /// reply. What it cannot see is the engine's view: a worker that reserved
    /// jobs and is now busy running them sends nothing for as long as the work
    /// takes, and closing it would release those jobs back to the queue and
    /// present as a random worker death.
    ///
    /// `None` — no `ConnState` at all — means the connection has never sent a
    /// command, so `handle_command` never auto-registered it. That is the
    /// cheapest way to hold a slot hostage (connect, send nothing) and is
    /// exactly what pruning is for, so it prunes.
    ///
    /// The waiter scan is belt and braces: a connection parked in `reserve` is
    /// blocked awaiting its reply rather than reading, so its timer cannot fire
    /// in the first place. It is `waiters` and not `ConnState::is_waiting()`
    /// because `CONN_TYPE_WAITING` is never actually set anywhere — that
    /// predicate would silently always be false.
    fn conn_is_prunable(&self, conn_id: u64) -> bool {
        if self.waiters.iter().any(|w| w.conn_id == conn_id) {
            return false;
        }
        match self.conns.get(&conn_id) {
            None => true,
            Some(conn) => conn.reserved_jobs.is_empty(),
        }
    }

    fn unregister_conn(&mut self, conn_id: u64) {
        // Remove from waiting lists first: remove_waiter_at reads conn.watched
        // to unlist the reserve from each tube, so the conn must still be in
        // self.conns when it runs.
        self.remove_waiter(conn_id);
        // A sync in progress is abandoned with the connection.
        self.take_staging(conn_id);
        if let Some(conn) = self.conns.remove(&conn_id) {
            // Decrement tube counters
            if let Some(t) = self.tubes.get_mut(&conn.use_tube) {
                t.using_ct = t.using_ct.saturating_sub(1);
            }
            for w in conn.watched() {
                if let Some(t) = self.tubes.get_mut(&w.name) {
                    t.watching_ct = t.watching_ct.saturating_sub(1);
                }
            }

            let Some(conn) = self.detach_session(conn) else {
                return;
            };
            for job_id in conn.reserved_jobs {
                self.lose_job(job_id, StateChangeReason::Disconnect);
            }

            self.process_queue();
        }
    }

    fn ensure_tube(&mut self, name: &str) -> bool {
        if !self.tubes.contains_key(name) {
            self.tubes.insert(name.to_string(), Tube::new(name));
        }
        true
    }

    /// True for an `aft:` job its group hasn't released, while the group
    /// still has members outstanding. Such a job must not become ready: the
    /// tick holds it when its delay runs out, and `reserve-job`, `kick` and
    /// `kick-job` pass it over.
    ///
    /// The group is checked once. A job is released when it first becomes
    /// ready, and members that join the group later don't hold it again,
    /// across a restart too (`wal_write_group_release`). So only a job that
    /// has never been ready can be unreleased.
    fn held_by_group(&self, job: &Job) -> bool {
        job.never_ready()
            && job
                .after_group()
                .and_then(|ag| self.groups.get(ag))
                .is_some_and(|gs| !gs.is_complete())
    }

    /// Whether a job in `group` that waits on `after` would close a cycle:
    /// whether `after` already waits on `group`, directly or through other
    /// groups. Each group on such a cycle has a job held until the next one
    /// completes, so none of them ever would.
    ///
    /// Searches from both ends, forward from `after` over the groups it
    /// waits on and back from `group` over the groups waiting on it, a
    /// cycle being where they meet; once either side runs out there is
    /// none. Each step takes the side that would have looked at fewer waits
    /// by its end, so the cost is bounded by the cheaper side. Building a
    /// chain or a fan-in adds waits from or to a group nothing else touches
    /// yet, so it costs a step or two however large the graph is.
    fn closes_cycle(&mut self, group: &str, after: &str) -> bool {
        if group == after {
            return true;
        }
        let mut ahead: HashSet<String> = HashSet::from([after.to_owned()]);
        let mut behind: HashSet<String> = HashSet::from([group.to_owned()]);
        let mut ahead_next = vec![after.to_owned()];
        let mut behind_next = vec![group.to_owned()];
        let (mut ahead_cost, mut behind_cost) = (0, 0);
        loop {
            let (Some(a), Some(b)) = (ahead_next.last(), behind_next.last()) else {
                return false;
            };
            // Stale waits are counted too: an upper bound is enough here.
            let a_cost = ahead_cost + self.groups.get(a).map_or(0, |gs| gs.waits_on.len());
            let b_cost = behind_cost + self.group_waiters.get(b).map_or(0, |w| w.len());
            if a_cost <= b_cost {
                ahead_cost = a_cost;
                let name = ahead_next.pop().unwrap_or_default();
                for target in self.groups_waited_on(&name) {
                    if behind.contains(&target) {
                        return true;
                    }
                    if ahead.insert(target.clone()) {
                        ahead_next.push(target);
                    }
                }
            } else {
                behind_cost = b_cost;
                let name = behind_next.pop().unwrap_or_default();
                for waiter in self.groups_waiting_on(&name) {
                    if ahead.contains(&waiter) {
                        return true;
                    }
                    if behind.insert(waiter.clone()) {
                        behind_next.push(waiter);
                    }
                }
            }
        }
    }

    /// Note that `aft:` job `id` in `group` may be held until `after`
    /// completes, for the cycle check.
    fn add_group_wait(&mut self, group: &str, after: &str, id: u64) {
        let Some(gs) = self.groups.get_mut(group) else {
            return;
        };
        if let Some(waits) = gs.waits_on.get_mut(after) {
            waits.push(id, &self.jobs);
            return;
        }
        // A new entry. A group that never completes may wait on a new group
        // with each job, so its stale entries are dropped as they mount up.
        let prune = gs.waits_on.len() >= gs.waits_prune_at;
        if prune {
            self.groups_waited_on(group);
        }
        let Some(gs) = self.groups.get_mut(group) else {
            return;
        };
        if prune {
            crate::shrink::shrink_if_sparse(&mut gs.waits_on);
            gs.waits_prune_at = (gs.waits_on.len() * 2).max(16);
        }
        let mut waits = GroupWaits::default();
        waits.push(id, &self.jobs);
        gs.waits_on.insert(after.to_owned(), waits);
        let new = self
            .group_waiters
            .entry(after.to_owned())
            .or_default()
            .insert(group.to_owned());
        self.group_links += new as usize;
    }

    /// Forget that `group` waits on `after`, both ways.
    fn unlink_group_wait(&mut self, group: &str, after: &str) {
        if let Some(gs) = self.groups.get_mut(group) {
            gs.waits_on.remove(after);
        }
        if let Some(waiters) = self.group_waiters.get_mut(after) {
            self.group_links -= waiters.remove(group) as usize;
            if waiters.is_empty() {
                self.group_waiters.remove(after);
            } else {
                crate::shrink::shrink_if_sparse(waiters);
            }
        }
    }

    /// The groups `group` has a job still waiting on. Waits none of whose
    /// jobs still wait are dropped.
    fn groups_waited_on(&mut self, group: &str) -> Vec<String> {
        let Some(gs) = self.groups.get_mut(group) else {
            return Vec::new();
        };
        let (mut live, mut stale) = (Vec::new(), Vec::new());
        for (after, waits) in gs.waits_on.iter_mut() {
            #[cfg(test)]
            WAITS_LOOKED_AT.with(|n| n.set(n.get() + 1));
            if waits.any(&self.jobs) {
                live.push(after.clone());
            } else {
                stale.push(after.clone());
            }
        }
        for after in stale {
            self.unlink_group_wait(group, &after);
        }
        live
    }

    /// The groups with a job still waiting on `group`. Waits none of whose
    /// jobs still wait are dropped.
    fn groups_waiting_on(&mut self, group: &str) -> Vec<String> {
        let Some(waiters) = self.group_waiters.get(group) else {
            return Vec::new();
        };
        let (mut live, mut stale) = (Vec::new(), Vec::new());
        for waiter in waiters {
            #[cfg(test)]
            WAITS_LOOKED_AT.with(|n| n.set(n.get() + 1));
            let waits = self
                .groups
                .get_mut(waiter)
                .and_then(|gs| gs.waits_on.get_mut(group));
            if waits.is_some_and(|waits| waits.any(&self.jobs)) {
                live.push(waiter.clone());
            } else {
                stale.push(waiter.clone());
            }
        }
        for waiter in stale {
            self.unlink_group_wait(&waiter, group);
        }
        live
    }

    /// Whether a job's `con:` key has as many reservations as its limit
    /// allows, or is waiting out its interval at `now`. The answer depends
    /// only on the key for a ready job, never on
    /// the job: `ReadyQueue` relies on that to pass over all of a blocked
    /// key's jobs at once. See [`ConKeys::blocked`].
    fn is_concurrency_blocked(&self, job_id: u64, now: Instant) -> bool {
        self.jobs
            .get(&job_id)
            .and_then(|j| j.concurrency_key())
            .is_some_and(|(key, own)| self.cons.blocked(key, *own, now))
    }

    /// Whether either of a job's keys keeps it from being reserved at `now`.
    fn is_key_blocked(&self, job_id: u64, now: Instant) -> bool {
        let rate = self.jobs.get(&job_id).and_then(|j| j.rate_key());
        self.is_concurrency_blocked(job_id, now)
            || rate.is_some_and(|key| self.rates.blocked(key, now))
    }

    /// Stop counting a reservation of a job's `con:` key.
    fn release_concurrency_key(&mut self, job_id: u64) {
        if let Some((key, _)) = self.jobs.get(&job_id).and_then(|j| j.concurrency_key()) {
            self.cons.release(key);
        }
    }

    /// Drop `job_id` from `conn_id`'s reserved set. The single choke point for
    /// a job leaving a connection — delete, release, bury, TTR timeout and
    /// flush-tube all route through here so per-connection reserved-set
    /// bookkeeping can't drift from the six call sites that used to hand-roll
    /// it. Connection teardown is the one exception: it drops the whole
    /// ConnState, so there is no surviving state to maintain.
    ///
    /// Order is not preserved (swap_remove); nothing depends on it —
    /// peek-reserved scans `self.jobs` by id rather than this list.
    fn unreserve(&mut self, conn_id: u64, job_id: u64) {
        if let Some(conn) = self.conns.get_mut(&conn_id)
            && let Some(pos) = conn.reserved_jobs.iter().position(|&jid| jid == job_id)
        {
            conn.reserved_jobs.swap_remove(pos);
            self.forget_if_spent(conn_id);
        }
    }

    /// Find the best unblocked ready job from a tube. See `ReadyQueue`.
    fn find_best_unblocked_ready(&self, tube: &Tube) -> Option<((u32, u64), u64)> {
        #[cfg(test)]
        TUBES_LOOKED_AT.with(|n| n.set(n.get() + 1));
        let now = Instant::now();
        tube.ready.best_unblocked(
            |id| self.is_concurrency_blocked(id, now),
            |key| self.rates.blocked(key, now),
        )
    }

    fn handle_command(&mut self, conn_id: u64, cmd: Command, body: Option<Vec<u8>>) -> Response {
        use std::collections::hash_map::Entry;
        match self.conns.entry(conn_id) {
            Entry::Occupied(conn) => {
                if conn.get().session_taken {
                    return Response::SessionTaken;
                }
            }
            // Auto-register connection if not known
            Entry::Vacant(e) => {
                e.insert(ConnState::new(conn_id));
                self.stats.total_connections += 1;
                self.ensure_tube("default");
                if let Some(t) = self.tubes.get_mut("default") {
                    t.watching_ct += 1;
                    t.using_ct += 1;
                }
            }
        }

        match cmd {
            Command::Put {
                pri,
                delay,
                ttr,
                bytes: _,
                tube,
                ext,
            } => {
                self.stats.op_ct[OP_PUT] += 1;
                let tube = tube.unwrap_or_else(|| self.used_tube(conn_id));
                self.put_job(Some(conn_id), tube, pri, delay, ttr, body, ext)
            }
            Command::PutBatch { jobs, .. } => {
                self.stats.op_ct[OP_PUT_BATCH] += 1;
                self.cmd_put_batch(conn_id, jobs)
            }
            Command::Use { tube } => {
                self.stats.op_ct[OP_USE] += 1;
                self.cmd_use(conn_id, &tube)
            }
            Command::Reserve => {
                self.stats.op_ct[OP_RESERVE] += 1;
                self.cmd_reserve(conn_id, None)
            }
            Command::ReserveWithTimeout { timeout } => {
                self.stats.op_ct[OP_RESERVE_TIMEOUT] += 1;
                self.cmd_reserve(conn_id, Some(timeout))
            }
            Command::ReserveJob { id } => {
                self.stats.op_ct[OP_RESERVE] += 1;
                self.cmd_reserve_job(conn_id, id)
            }
            Command::ReserveMode { mode } => {
                self.stats.op_ct[OP_RESERVE_MODE] += 1;
                self.cmd_reserve_mode(conn_id, &mode)
            }
            Command::ReserveMeta { on } => {
                self.stats.op_ct[OP_RESERVE_META] += 1;
                if let Some(conn) = self.conns.get_mut(&conn_id) {
                    conn.reserve_meta = on;
                }
                Response::ReserveMeta(on)
            }
            Command::Session { id } => {
                self.stats.op_ct[OP_SESSION] += 1;
                self.cmd_session(conn_id, id)
            }
            // Its jobs count as reserves, each as it's handed over, in
            // collect_batch: now, or when a parked batch is served.
            Command::ReserveBatch { count, timeout } => {
                self.stats.op_ct[OP_RESERVE_BATCH] += 1;
                self.cmd_reserve_batch(conn_id, count, timeout)
            }
            Command::Delete { id } => {
                self.stats.op_ct[OP_DELETE] += 1;
                self.cmd_delete(conn_id, id)
            }
            Command::DeleteBatch { ids } => {
                self.stats.op_ct[OP_DELETE_BATCH] += 1;
                self.stats.op_ct[OP_DELETE] += ids.len() as u64;
                self.cmd_delete_batch(conn_id, ids)
            }
            Command::Cancel { id } => {
                self.stats.op_ct[OP_CANCEL] += 1;
                self.cmd_cancel(id)
            }
            Command::Release { id, pri, delay } => {
                self.stats.op_ct[OP_RELEASE] += 1;
                self.cmd_release(conn_id, id, pri, delay)
            }
            Command::Bury { id, pri, reason } => {
                self.stats.op_ct[OP_BURY] += 1;
                self.cmd_bury(conn_id, id, pri, reason)
            }
            Command::Touch { id } => {
                self.stats.op_ct[OP_TOUCH] += 1;
                self.cmd_touch(conn_id, id)
            }
            Command::TouchAll => {
                // One command = one count, never per-job; see docs/statistics.md.
                self.stats.op_ct[OP_TOUCH_ALL] += 1;
                self.cmd_touch_all(conn_id)
            }
            Command::Watch { tube, weight } => {
                self.stats.op_ct[OP_WATCH] += 1;
                self.cmd_watch(conn_id, &tube, weight)
            }
            Command::Ignore { tube } => {
                self.stats.op_ct[OP_IGNORE] += 1;
                self.cmd_ignore(conn_id, &tube)
            }
            Command::Peek { id } => {
                self.stats.op_ct[OP_PEEKJOB] += 1;
                self.cmd_peek(id)
            }
            Command::PeekReady => {
                self.stats.op_ct[OP_PEEK_READY] += 1;
                self.cmd_peek_ready(conn_id)
            }
            Command::PeekDelayed => {
                self.stats.op_ct[OP_PEEK_DELAYED] += 1;
                self.cmd_peek_delayed(conn_id)
            }
            Command::PeekBuried => {
                self.stats.op_ct[OP_PEEK_BURIED] += 1;
                self.cmd_peek_buried(conn_id)
            }
            Command::PeekReserved => {
                self.stats.op_ct[OP_PEEK_RESERVED] += 1;
                self.cmd_peek_reserved(conn_id)
            }
            Command::Kick { bound } => {
                self.stats.op_ct[OP_KICK] += 1;
                self.cmd_kick(conn_id, bound)
            }
            Command::KickJob { id } => {
                self.stats.op_ct[OP_KICK] += 1;
                self.cmd_kick_job(id)
            }
            Command::StatsJob { id } => {
                self.stats.op_ct[OP_STATSJOB] += 1;
                self.cmd_stats_job(id)
            }
            Command::StatsTube { tube } => {
                self.stats.op_ct[OP_STATS_TUBE] += 1;
                self.cmd_stats_tube(&tube)
            }
            Command::StatsGroup { group } => {
                self.stats.op_ct[OP_STATS_GROUP] += 1;
                self.cmd_stats_group(&group)
            }
            Command::ListGroups => {
                self.stats.op_ct[OP_LIST_GROUPS] += 1;
                self.cmd_list_groups()
            }
            Command::StatsIdp { tube, key } => {
                self.stats.op_ct[OP_STATS_IDP] += 1;
                self.cmd_stats_idp(&tube, &key)
            }
            Command::ConSet(cs) => {
                self.stats.op_ct[OP_CON_SET] += 1;
                self.cmd_con_set(&cs)
            }
            Command::StatsCon { key } => {
                self.stats.op_ct[OP_STATS_CON] += 1;
                self.cmd_stats_con(&key)
            }
            Command::ListCons => {
                self.stats.op_ct[OP_LIST_CONS] += 1;
                self.cmd_list_cons()
            }
            Command::RateSet(rs) => {
                self.stats.op_ct[OP_RATE_SET] += 1;
                self.cmd_rate_set(&rs)
            }
            Command::StatsRate { key } => {
                self.stats.op_ct[OP_STATS_RATE] += 1;
                self.cmd_stats_rate(&key)
            }
            Command::ListRates => {
                self.stats.op_ct[OP_LIST_RATES] += 1;
                self.cmd_list_rates()
            }
            Command::ListJobs(list) => {
                self.stats.op_ct[OP_LIST_JOBS] += 1;
                self.cmd_list_jobs(&list)
            }
            Command::ListReserved => {
                self.stats.op_ct[OP_LIST_RESERVED] += 1;
                self.cmd_list_reserved(conn_id)
            }
            Command::Stats => {
                self.stats.op_ct[OP_STATS] += 1;
                self.cmd_stats()
            }
            Command::ListTubes => {
                self.stats.op_ct[OP_LIST_TUBES] += 1;
                self.cmd_list_tubes()
            }
            Command::ListTubeUsed => {
                self.stats.op_ct[OP_LIST_TUBE_USED] += 1;
                self.cmd_list_tube_used(conn_id)
            }
            Command::ListTubesWatched => {
                self.stats.op_ct[OP_LIST_TUBES_WATCHED] += 1;
                self.cmd_list_tubes_watched(conn_id)
            }
            Command::PauseTube { tube, delay } => {
                self.stats.op_ct[OP_PAUSE_TUBE] += 1;
                self.cmd_pause_tube(&tube, delay)
            }
            Command::FlushTube { tube } => {
                self.stats.op_ct[OP_FLUSH_TUBE] += 1;
                self.cmd_flush_tube(&tube)
            }
            Command::KickBuried {
                tube,
                bound,
                before,
                reason,
            } => {
                self.stats.op_ct[OP_KICK_BURIED] += 1;
                let kicked = self.kick_buried(&tube, bound, before, reason.as_deref());
                self.process_queue();
                Response::Kicked(kicked)
            }
            Command::FlushBuried { tube } => {
                self.stats.op_ct[OP_FLUSH_BURIED] += 1;
                self.cmd_flush_buried(&tube)
            }
            Command::Drain => {
                self.stats.op_ct[OP_DRAIN] += 1;
                self.drain_mode = true;
                tracing::info!("entering drain mode (requested by connection {})", conn_id);
                Response::Draining
            }
            Command::Undrain => {
                self.stats.op_ct[OP_UNDRAIN] += 1;
                self.drain_mode = false;
                tracing::info!("exiting drain mode (requested by connection {})", conn_id);
                Response::NotDraining
            }
            Command::ScheduleBegin { owner } => {
                self.stats.op_ct[OP_SCHEDULE_BEGIN] += 1;
                self.cmd_schedule_begin(conn_id, owner)
            }
            Command::SchedulePut { line, .. } => {
                self.stats.op_ct[OP_SCHEDULE_PUT] += 1;
                self.cmd_schedule_put(conn_id, line, body)
            }
            Command::ScheduleCommit => {
                self.stats.op_ct[OP_SCHEDULE_COMMIT] += 1;
                self.cmd_schedule_commit(conn_id)
            }
            Command::ScheduleAbort => {
                self.stats.op_ct[OP_SCHEDULE_ABORT] += 1;
                self.cmd_schedule_abort(conn_id)
            }
            Command::ListSchedules { owner } => {
                self.stats.op_ct[OP_LIST_SCHEDULES] += 1;
                self.cmd_list_schedules(owner.as_deref())
            }
            Command::StatsSchedule { owner, name } => {
                self.stats.op_ct[OP_STATS_SCHEDULE] += 1;
                self.cmd_stats_schedule(&owner, &name)
            }
            Command::Quit => Response::Deleted, // handled at connection level
        }
    }

    // --- Command implementations ---

    /// The connection's `use` tube, where its puts go unless they name
    /// another (`tube:`).
    fn used_tube(&self, conn_id: u64) -> String {
        self.conns
            .get(&conn_id)
            .map(|c| c.use_tube.clone())
            .unwrap_or_else(|| "default".to_string())
    }

    /// The job a put with `idp:<key>` into `tube_name` finds. The newest that
    /// holds the key, if it isn't buried: one still to run will do for the
    /// put, so a buried one needn't be kicked. If they all are, the newest
    /// that can be.
    fn job_for_idp_key(&self, tube_name: &str, key: &str) -> Option<u64> {
        let tube = self.tubes.get(tube_name)?;
        let newest = *tube.idempotency_keys.get(key)?;
        let Some(behind) = tube.idempotency_behind.get(key) else {
            return Some(newest);
        };
        let holders = || std::iter::once(newest).chain(behind.iter().rev().copied());
        let is_buried = |id| {
            self.jobs
                .get(&id)
                .is_some_and(|j| j.state == JobState::Buried)
        };
        holders()
            .find(|&id| !is_buried(id))
            .or_else(|| holders().find(|&id| self.retryable(id)))
            .or(Some(newest))
    }

    /// The answer to a put whose `idp:` key names a job in `tube_name`, live
    /// or in cooldown: `INSERTED <id> <state>`, raising a live job's priority
    /// to `pri` if that's more urgent. A buried one is kicked, for when the
    /// put's `delay` is up, and takes the put's `body` if its own can't be
    /// read (#66). A live one is added to the put's `group` (#68). If it can't
    /// do what it's asked the put is refused and changes nothing. `None` if
    /// it names none.
    fn idempotent_retry(
        &mut self,
        tube_name: &str,
        key: &str,
        pri: u32,
        delay: u32,
        group: Option<&str>,
        body: &mut Option<Vec<u8>>,
    ) -> Option<Response> {
        // Idempotency dedup: if key already exists for a live job, return original ID + state.
        // If the new put has a higher priority (lower number), upgrade the existing job's priority.
        if let Some(existing_id) = self.job_for_idp_key(tube_name, key) {
            // A retry asks to join a group the job is in already.
            let joins = group.filter(|group| {
                (self.jobs.get(&existing_id)).is_some_and(|j| j.groups().all(|g| g != *group))
            });
            if let Some(group) = joins
                && let Some(refused) = self.refuse_join(existing_id, group)
            {
                return Some(refused);
            }
            if (self.jobs.get(&existing_id)).is_some_and(|j| j.state == JobState::Buried) {
                let replace = !self.retryable(existing_id);
                if replace && let Some(refused) = self.replace_body(existing_id, body.take(), joins)
                {
                    return Some(refused);
                }
                let resp = self.retry_buried(existing_id, pri, delay, joins);
                return Some(self.unless_unwritten(replace || joins.is_some(), resp));
            }
            let upgraded_pri = if let Some(existing_job) = self.jobs.get_mut(&existing_id)
                && (pri < existing_job.priority || joins.is_some())
            {
                let old_pri = existing_job.priority;
                let raised = (pri < old_pri).then_some(pri);
                let pri = raised.unwrap_or(old_pri);
                let state = existing_job.state;
                // The record is stamped now, and replay counts its delay from
                // the stamp, so journal what is left of a delay, as
                // compaction does.
                let delay = match existing_job.deadline_at {
                    Some(deadline) if state == JobState::Delayed => {
                        deadline.saturating_duration_since(Instant::now())
                    }
                    // Its delay is up, and only its `aft:` group holds it.
                    None if state == JobState::Delayed => Duration::ZERO,
                    _ => existing_job.delay,
                };
                existing_job.priority = pri;

                if let Some(tube) = self.tubes.get_mut(tube_name) {
                    // If job is Ready, re-sort the ready heap
                    if state == JobState::Ready && raised.is_some() {
                        tube.ready.remove_by_id(existing_id);
                        tube.ready.insert(existing_job);
                        // Update urgent stats if crossing threshold. Only Ready
                        // jobs are counted as urgent; bumping the counter for a
                        // Reserved/Delayed/Buried job would drift it upward and
                        // double-count once the job later becomes ready.
                        if pri < URGENT_THRESHOLD && old_pri >= URGENT_THRESHOLD {
                            self.stats.urgent_ct += 1;
                            tube.stat.urgent_ct += 1;
                        }
                    }
                }

                self.record_change(
                    existing_id,
                    StateChange {
                        new_state: Some(state),
                        new_priority: pri,
                        new_delay_nanos: delay.as_nanos().min(u64::MAX as u128) as u64,
                        joined_group: joins.map(Into::into),
                        ..StateChange::default()
                    },
                );
                if let Some(group) = joins {
                    self.join_group(existing_id, group);
                }

                raised
            } else {
                None
            };

            let state = self
                .jobs
                .get(&existing_id)
                .expect("job must exist — just looked up by idempotency key")
                .state;
            if let Some(tube) = self.tubes.get_mut(tube_name) {
                tube.stat.idp_dedups.count(Some(state));
            }
            let resp = Response::InsertedDup(existing_id, state.as_protocol_str(), upgraded_pri);
            return Some(self.unless_unwritten(joins.is_some(), resp));
        }

        // Idempotency cooldown dedup: if key is in cooldown period, return original ID (job is deleted)
        let cooldown = self
            .tubes
            .get(tube_name)
            .and_then(|t| t.idempotency_cooldowns.get(key).copied());
        if let Some(Cooldown {
            job_id: original_id,
            expires_at: expiry,
            ..
        }) = cooldown
        {
            if SystemTime::now() < expiry {
                if let Some(tube) = self.tubes.get_mut(tube_name) {
                    tube.stat.idp_dedups.count(None);
                }
                return Some(Response::InsertedDup(original_id, "DELETED", None));
            }
            self.remove_tombstone(tube_name, key);
        }
        None
    }

    /// Whether job `id` could be kicked as it is: it's buried, and a worker
    /// could be given it. One buried because its body couldn't be read would
    /// only fail a worker's reserve and be buried again. A worker can give
    /// that reason too, so it's the body that says.
    fn retryable(&self, id: u64) -> bool {
        let Some(job) = self.jobs.get(&id) else {
            return false;
        };
        if job.state != JobState::Buried {
            return false;
        }
        let (BodyRef::External(body, crc), Some(UNREADABLE_BODY)) = (&job.body, job.bury_reason())
        else {
            return true;
        };
        (self.body_store.as_ref()).is_some_and(|bs| bs.read_body_checked(*body, *crc).is_ok())
    }

    /// The answer to a duplicate put asking job `id` to join `group`, which
    /// it isn't in, if it can't: nothing is changed then. Dropping only the
    /// group, as tuber used to, lets an `aft:` job run before work its group
    /// asked for.
    fn refuse_join(&mut self, id: u64, group: &str) -> Option<Response> {
        // A job its own `aft:` group may still hold keeps every group it's
        // in from completing until then, as one put with both tags does. A
        // buried one has been let go, so a kick won't have it held again.
        if still_waits(&self.jobs, id)
            && let Some(after) = self.jobs.get(&id)?.after_group().map(str::to_owned)
            && self.closes_cycle(group, &after)
        {
            return Some(Response::Cycle);
        }

        // As for a new job: it couldn't be made durable.
        if self.wal_failed {
            return Some(Response::InternalError);
        }

        let job = self.jobs.get(&id)?;
        if job.groups().count() >= MAX_JOB_GROUPS {
            return Some(Response::OutOfMemory);
        }
        if self.memory_limit_exceeded(memory::joining(group) + GroupState::MEMORY) {
            self.stats.refused_memory_ct += 1;
            self.recent_refusals.add(self.uptime_minutes());
            return Some(Response::OutOfMemory);
        }
        if self.storage_limit_exceeded(0) {
            self.stats.refused_storage_ct += 1;
            self.recent_refusals.add(self.uptime_minutes());
            return Some(Response::OutOfStorage);
        }
        // Compaction writes the job again with all its groups, and that has
        // to fit in a segment, as a put's record does.
        if let Some(wal) = &self.wal {
            let size = crate::wal::estimate_full_job_size(job) + 3 + group.len();
            if !wal.reserve_put(size) {
                return Some(Response::JobTooBig);
            }
        }
        None
    }

    /// Add job `id` to `group`, which it isn't in and
    /// [`ServerState::refuse_join`] has let it join.
    fn join_group(&mut self, id: u64, group: &str) {
        let Some(job) = self.jobs.get_mut(&id) else {
            return;
        };
        let cost = Self::job_memory_cost(job);
        job.ext_mut().join(group);
        self.total_job_bytes = self
            .total_job_bytes
            .saturating_add(Self::job_memory_cost(job) - cost);

        let gs = self
            .groups
            .entry(group.to_owned())
            .or_insert_with(GroupState::new);
        gs.pending += 1;
        if job.state == JobState::Buried {
            gs.buried += 1;
        }
        if still_waits(&self.jobs, id)
            && let Some(after) = self.jobs.get(&id).and_then(|j| j.after_group())
        {
            let after = after.to_owned();
            self.add_group_wait(group, &after, id);
        }
    }

    /// `resp`, unless the put it answers gave its job something of its own
    /// (`gave`: a group, or its body) and that couldn't be journalled: then
    /// it's as for a new job.
    fn unless_unwritten(&self, gave: bool, resp: Response) -> Response {
        if gave && self.wal_failed {
            return Response::InternalError;
        }
        resp
    }

    /// Give buried job `id`, whose own body can't be read, the `body` of a put
    /// that named it by its `idp:` key (#66), for the put to kick it. It keeps
    /// its id, key, groups and other tags, so what waits for it goes on
    /// waiting, and there's still one job for the key. The put's answer if it
    /// can't: nothing is changed then, unless it's this write that fails the
    /// WAL, which ends the server.
    ///
    /// The kick has a record of its own, after this one: a crash that keeps
    /// only this leaves the job buried with a body, and the next put kicks it.
    fn replace_body(
        &mut self,
        id: u64,
        body: Option<Vec<u8>>,
        joins: Option<&str>,
    ) -> Option<Response> {
        // The refusals a new job's body gets, in `add_job`'s order. Not for
        // memory: with a body store, which an unreadable body was in, a put's
        // body isn't counted there either.
        if self.wal_failed {
            return Some(Response::InternalError);
        }
        let Some(body) = body else {
            return Some(Response::InternalError);
        };
        if self.storage_limit_exceeded(body.len() as u64) {
            self.stats.refused_storage_ct += 1;
            self.recent_refusals.add(self.uptime_minutes());
            return Some(Response::OutOfStorage);
        }
        if let (Some(wal), Some(job)) = (&self.wal, self.jobs.get(&id)) {
            let size = crate::wal::estimate_full_job_size_raw(
                &job.tube_name,
                job.ext.as_deref().unwrap_or(&JobExt::default()),
                body.len(),
                crate::job::should_externalize(body.len(), self.body_store.is_some()),
            );
            if !wal.reserve_put(size + joins.map_or(0, |group| 3 + group.len())) {
                return Some(Response::JobTooBig);
            }
        }
        let body = match self.store_body(body) {
            Ok(body) => body,
            Err(refused) => return Some(refused),
        };

        let job = self.jobs.get_mut(&id)?;
        let cost = Self::job_memory_cost(job);
        let unreadable = std::mem::replace(&mut job.body, body);
        self.total_job_bytes = self
            .total_job_bytes
            .saturating_sub(cost)
            .saturating_add(Self::job_memory_cost(job));
        tracing::warn!(
            "job {id} in tube '{}' has the body of a put with its idp: key, as its own can't be read",
            job.tube_name,
        );
        self.wal_write_put(id);
        if let BodyRef::External(body_id, _) = unreadable {
            self.free_body(body_id);
        }
        self.wal_failed.then_some(Response::InternalError)
    }

    /// Where a job is to keep `body`: in TOAST if it's large enough to be
    /// worth it, and there is one, and otherwise with the job. The put's
    /// answer if TOAST can't take it.
    fn store_body(&self, body: Vec<u8>) -> Result<BodyRef, Response> {
        // External path is taken only for bodies too large to amortise
        // the body-store's per-body overhead — avoids the body-store
        // mutex hop and TOAST compaction churn for small bodies.
        match self.body_store.as_ref() {
            Some(bs) if crate::job::should_externalize(body.len(), true) => {
                match bs.write_body_with_crc(&body) {
                    Ok((body_id, crc)) => Ok(BodyRef::External(body_id, Some(crc))),
                    Err(e) => {
                        tracing::error!("body store write failed: {}", e);
                        Err(Response::InternalError)
                    }
                }
            }
            _ => Ok(BodyRef::new_inline(body)),
        }
    }

    /// Kick buried job `id` for a put that named it by its `idp:` key (#62).
    /// Left buried, it would hold the key and have every such put dropped.
    /// The put's priority counts if it's more urgent, as for any duplicate,
    /// and here its delay does too, since nothing else says when to run the
    /// job, and so does the group it `joins`. One record has it all, so a
    /// crash keeps the whole put or none.
    fn retry_buried(&mut self, id: u64, pri: u32, delay: u32, joins: Option<&str>) -> Response {
        let mut raised = None;
        if let Some(job) = self.jobs.get_mut(&id) {
            if pri < job.priority {
                job.priority = pri;
                raised = Some(pri);
            }
            if let Some(tube) = self.tubes.get_mut(&*job.tube_name) {
                tube.stat.idp_dedups.count(Some(JobState::Buried));
            }
        }
        self.unbury(id);
        let delay = Duration::from_secs(delay as u64);
        self.requeue_job_joining(id, delay, StateChangeReason::Kick, joins);
        if let Some(group) = joins {
            self.join_group(id, group);
        }
        Response::InsertedDup(id, KICKED, raised)
    }

    /// Put a job into `tube_name`: a client's `put` (`producer` is its
    /// connection), or a schedule entry firing (`None`).
    /// Both get the same checks, dedup and reply.
    #[allow(clippy::too_many_arguments)]
    fn put_job(
        &mut self,
        producer: Option<u64>,
        tube_name: String,
        pri: u32,
        delay: u32,
        ttr: u32,
        body: Option<Vec<u8>>,
        ext: JobExt,
    ) -> Response {
        let resp = self.add_job(producer, &tube_name, pri, delay, ttr, body, ext);
        if let Some(id) = queued_by(&resp)
            && self.reservable_now(id)
        {
            self.serve_waiters(Some(&tube_name));
        }
        resp
    }

    /// Whether a parked reserve could take job `id` now: it's ready, and
    /// neither of its keys is blocked. A put queues only its own job, or the
    /// buried one it kicked, and a job's `:N` can only lower its `con:` key's
    /// limit (a limit setting ignores it), so when this is false a put has
    /// given a parked reserve nothing new, and needn't walk the blocked keys
    /// to find that out.
    fn reservable_now(&self, id: u64) -> bool {
        !self.waiters.is_empty()
            && self
                .jobs
                .get(&id)
                .is_some_and(|j| j.state == JobState::Ready)
            && !self.is_key_blocked(id, Instant::now())
    }

    /// `put-batch`: each job through [`ServerState::add_job`] in order,
    /// stopping at the first one refused. A dedup hit isn't a refusal.
    /// Stopping means what got in is always the batch's first jobs, so a
    /// resent tail keeps its order, and an `aft:` job can't get in while a
    /// job of its group before it didn't.
    ///
    /// Parked reserves are served once, after the batch, not after each
    /// job: a waiting `reserve-batch` gets as many as it asked for, rather
    /// than the first job alone, and a waiting `reserve` gets the batch's
    /// most urgent job rather than its first.
    fn cmd_put_batch(&mut self, conn_id: u64, jobs: Vec<BatchJob>) -> Response {
        let used = self.used_tube(conn_id);
        // The tube all the jobs go into, if they say the same.
        let only = jobs
            .first()
            .filter(|first| jobs.iter().all(|job| job.tube == first.tube))
            .map(|first| first.tube.clone().unwrap_or_else(|| used.clone()));
        // Read before a job can fail the WAL, which drops it.
        let strict = self.wal_is_strict();
        let mut replies = Vec::with_capacity(jobs.len());
        let mut inserted = false;
        for job in jobs {
            self.stats.op_ct[OP_PUT] += 1;
            let resp = self.add_job(
                Some(conn_id),
                job.tube.as_deref().unwrap_or(&used),
                job.pri,
                job.delay,
                job.ttr,
                Some(job.body),
                job.ext,
            );
            let refused = match resp {
                Response::Inserted(_) => {
                    inserted = true;
                    false
                }
                Response::InsertedDup(..) => false,
                _ => true,
            };
            replies.push(resp);
            if refused {
                break;
            }
        }
        // Strict mode: a job whose WAL write failed dropped the unsynced
        // buffer holding the records of the jobs before it (`fail_wal`), so
        // none of them is durable. With the WAL gone this reply wouldn't wait
        // for an fsync to fail it, so answer it as one: INTERNAL_ERROR, every
        // job taken back. Relaxed mode flushes that buffer, and keeps them.
        if strict && self.wal_failed && inserted {
            for resp in &replies {
                if let Response::Inserted(id) = resp {
                    self.unput(*id);
                }
            }
            return Response::InternalError;
        }
        // As for a single put: only a job a parked reserve could take now
        // calls for a pass. Checked after the whole batch, since a later
        // job's :N can lower an earlier one's limit.
        let reservable = replies
            .iter()
            .filter_map(queued_by)
            .any(|id| self.reservable_now(id));
        if reservable {
            // Jobs in several tubes are one pass over them all, not a pass
            // each: whoever has waited longest is served first, whichever of
            // them it watches.
            self.serve_waiters(only.as_deref());
        }
        Response::InsertedBatch(replies)
    }

    /// [`ServerState::put_job`] but for serving the reserves parked on
    /// `tube_name`, which the caller does once it has put what it has.
    #[allow(clippy::too_many_arguments)]
    fn add_job(
        &mut self,
        producer: Option<u64>,
        tube_name: &str,
        pri: u32,
        delay: u32,
        ttr: u32,
        mut body: Option<Vec<u8>>,
        ext: JobExt,
    ) -> Response {
        // A retry is answered before anything that refuses a new job: it
        // adds none, and a refusal would say its job wasn't queued. One that
        // asks the job to join another group can be refused that, and one
        // whose body the job needs can be refused for it.
        if let Some(key) = ext.idempotency_key.as_ref().map(|(k, _)| k.as_str())
            && let Some(dup) =
                self.idempotent_retry(tube_name, key, pri, delay, ext.group.as_deref(), &mut body)
        {
            if let Some(conn) = producer.and_then(|id| self.conns.get_mut(&id)) {
                conn.set_producer();
            }
            return dup;
        }

        // A job that would wait on its group is checked for a cycle: one
        // with a delay may be held when it comes due, whatever its group
        // holds now, and one waiting on its own group joins it first. The
        // parser refuses that last already; this doesn't count on it.
        // Refused before the budgets, since no retry would help.
        if let (Some(group), Some(after)) = (ext.group.as_deref(), ext.after_group.as_deref())
            && (delay > 0
                || group == after
                || self.groups.get(after).is_some_and(|gs| !gs.is_complete()))
            && self.closes_cycle(group, after)
        {
            return Response::Cycle;
        }

        if self.drain_mode {
            return Response::Draining;
        }
        // Persistence was configured and has failed: acking a put now would
        // promise a durability nothing can deliver.
        if self.wal_failed {
            return Response::InternalError;
        }

        let body = match body {
            Some(b) => b,
            None => return Response::InternalError,
        };

        // Memory budget: reject new work before allocating anything. We
        // account for the job itself plus any idempotency tombstone that
        // would be created if the job is later deleted with a non-zero idp
        // TTL — that tombstone is part of the same budget, and admitting a
        // put we can't later cooldown would be dishonest. Release/bury/kick
        // never pass through this check because they don't add bytes.
        //
        // A body `store_body` will put in TOAST leaves RAM, so it doesn't
        // count toward the in-memory budget but for its place in the index.
        // A smaller one stays with the job, `-b` or not, and does. The disk
        // side is enforced separately just below.
        let tombstone_cost = ext
            .idempotency_key
            .as_ref()
            .filter(|(_, until)| until.cooldown() > 0)
            .map(|(k, _)| memory::cooldown(k))
            .unwrap_or(0);
        let body_cost = memory::body_to_store(body.len(), self.body_store.is_some());
        let job_cost =
            memory::job_cost(body_cost, Some(&ext).filter(|ext| !ext.is_empty()))
                + Self::new_keys_memory(&ext);
        if self.memory_limit_exceeded(job_cost + tombstone_cost) {
            self.stats.refused_memory_ct += 1;
            self.recent_refusals.add(self.uptime_minutes());
            return Response::OutOfMemory;
        }

        // Storage budget: combined WAL + TOAST disk usage must stay under
        // `--max-storage-bytes`, with one WAL segment's worth of headroom
        // reserved so deletes/releases can always be journalled — that
        // reserve is what lets `OUT_OF_STORAGE` be recoverable rather than
        // a deadlock. State-change records bypass this check entirely.
        if self.storage_limit_exceeded(body.len() as u64) {
            self.stats.refused_storage_ct += 1;
            self.recent_refusals.add(self.uptime_minutes());
            return Response::OutOfStorage;
        }

        // Mark connection as producer
        if let Some(conn) = producer.and_then(|id| self.conns.get_mut(&id)) {
            conn.set_producer();
        }

        // Minimum TTR is 1 second
        let ttr = ttr.max(1);

        self.ensure_tube(tube_name);

        // WAL: check space reservation
        if let Some(wal) = &self.wal {
            // The body lives inline in the WAL record unless it'll be
            // pushed to the body store. Same decision used by the put
            // path below.
            let will_externalize =
                crate::job::should_externalize(body.len(), self.body_store.is_some());
            let est_size = crate::wal::estimate_full_job_size_raw(
                tube_name,
                &ext,
                body.len(),
                will_externalize,
            );
            if !wal.reserve_put(est_size) {
                // The record (mostly metadata after Phase 3 — bodies live in
                // TOAST) is bigger than a single WAL segment can hold, so it
                // can never be journalled. Return JOB_TOO_BIG: this is the
                // existing semantic for "this individual record won't fit",
                // and the operator's only fix is to raise the segment size
                // or shrink whichever oversize field tipped the estimate.
                tracing::warn!(
                    "WAL: record ({est_size} bytes) exceeds segment size ({}) — JOB_TOO_BIG",
                    wal.max_file_size(),
                );
                return Response::JobTooBig;
            }
        }

        let id = self.next_job_id;
        self.next_job_id += 1;

        let body_ref = match self.store_body(body) {
            Ok(body_ref) => body_ref,
            Err(refused) => return refused,
        };

        // Share the tube's name allocation with the job — one Arc per
        // tube, not one per put.
        let shared_tube_name = self
            .tubes
            .get(tube_name)
            .map(|t| t.name.clone())
            .unwrap_or_else(|| std::sync::Arc::from(tube_name));
        // Boxed at construction so later mutations happen in place and the
        // insert moves a pointer, not the struct.
        let mut job = Box::new(Job::new(
            id,
            pri,
            Duration::from_secs(delay as u64),
            Duration::from_secs(ttr as u64),
            Vec::new(),
            shared_tube_name,
        ));
        job.body = body_ref;

        // Set extension fields before inserting (no allocation when the
        // put carried no tags — the common case)
        job.set_ext(ext);

        // Register idempotency key in tube index
        if let Some(key) = job.held_idp_key()
            && let Some(tube) = self.tubes.get_mut(tube_name)
        {
            tube.hold_idp_key(key, id);
        }

        // Track group membership
        if let Some(grp) = job.group() {
            let gs = self
                .groups
                .entry(grp.clone())
                .or_insert_with(GroupState::new);
            gs.pending += 1;
        }

        // Check if this is an after-group job that should be held. A group
        // with no record has no members, so it's complete: don't make one.
        let hold_for_group = job
            .after_group()
            .and_then(|ag| self.groups.get(ag))
            .is_some_and(|gs| !gs.is_complete());

        if (delay > 0 || hold_for_group)
            && let (Some(group), Some(after)) = (job.group(), job.after_group())
        {
            self.add_group_wait(group, after, id);
        }

        // Enqueue
        if delay > 0 {
            let deadline = Instant::now() + Duration::from_secs(delay as u64);
            job.state = JobState::Delayed;
            job.deadline_at = Some(deadline);
            self.insert_job(id, job);
            if let Some(tube) = self.tubes.get_mut(tube_name) {
                tube.delay.insert((deadline, id), id);
            }
        } else if hold_for_group {
            // Hold this after-job: mark as delayed with no deadline (held indefinitely)
            job.state = JobState::Delayed;
            job.deadline_at = None;
            let after_group_name = job.after_group().map(str::to_owned);
            self.insert_job(id, job);
            if let Some(ag) = &after_group_name {
                self.hold_for_group(ag, id, tube_name);
            }
        } else {
            if let Some(tube) = self.tubes.get_mut(tube_name) {
                tube.ready.insert(&job);
            }
            self.insert_job(id, job);
            self.ready_ct += 1;
            if pri < URGENT_THRESHOLD {
                self.stats.urgent_ct += 1;
                if let Some(tube) = self.tubes.get_mut(tube_name) {
                    tube.stat.urgent_ct += 1;
                }
            }
        }

        self.stats.total_jobs_ct += 1;
        if let Some(tube) = self.tubes.get_mut(tube_name) {
            tube.stat.total_jobs_ct += 1;
        }

        // WAL: write put record
        self.wal_write_put(id);

        // The write failed, so the put is answered INTERNAL_ERROR: take the
        // job back before any worker sees it, or a producer retrying after
        // the error gets it run twice.
        if self.wal_failed {
            self.unput(id);
            return Response::InternalError;
        }

        Response::Inserted(id)
    }

    fn cmd_use(&mut self, conn_id: u64, tube: &str) -> Response {
        self.ensure_tube(tube);
        if let Some(conn) = self.conns.get_mut(&conn_id) {
            // Decrement old tube
            if let Some(old) = self.tubes.get_mut(&conn.use_tube) {
                old.using_ct = old.using_ct.saturating_sub(1);
            }
            conn.use_tube = tube.to_string();
        }
        if let Some(t) = self.tubes.get_mut(tube) {
            t.using_ct += 1;
        }
        Response::Using(tube.to_string())
    }

    /// Find the next ready job for a connection, respecting reserve mode.
    fn find_next_ready_job(&mut self, conn_id: u64) -> Option<u64> {
        let reserve_mode = self
            .conns
            .get(&conn_id)
            .map(|c| c.reserve_mode)
            .unwrap_or(ReserveMode::Fifo);

        match reserve_mode {
            ReserveMode::Weighted => self
                .select_weighted_job(conn_id)
                .or_else(|| self.find_ready_job_for_conn(conn_id)),
            ReserveMode::WeightedFair => self
                .select_weighted_fair_job(conn_id)
                .or_else(|| self.find_ready_job_for_conn(conn_id)),
            ReserveMode::Fifo => self.find_ready_job_for_conn(conn_id),
        }
    }

    fn cmd_reserve(&mut self, conn_id: u64, timeout: Option<u32>) -> Response {
        if let Some(conn) = self.conns.get_mut(&conn_id) {
            conn.set_worker();
        }

        // Check deadline_soon
        if self.conn_deadline_soon(conn_id, Instant::now()) && !self.conn_has_ready_job(conn_id) {
            return Response::DeadlineSoon;
        }

        if let Some(job_id) = self.find_next_ready_job(conn_id) {
            return self.do_reserve(conn_id, job_id);
        }

        // No job available -- this will need to wait.
        // Return TimedOut for timeout=0, or let the connection task handle
        // waiting via the waiter mechanism.
        if timeout == Some(0) {
            return Response::TimedOut;
        }

        // For blocking reserve, we return a sentinel that tells the connection
        // task to use the waiting mechanism.
        Response::TimedOut // Will be overridden by the wait mechanism
    }

    fn cmd_reserve_job(&mut self, conn_id: u64, id: u64) -> Response {
        if let Some(conn) = self.conns.get_mut(&conn_id) {
            conn.set_worker();
        }

        let job = match self.jobs.get(&id) {
            Some(j) => j,
            None => return Response::NotFound,
        };

        if job.state == JobState::Reserved {
            return Response::NotFound;
        }

        // Check its con: and rate: keys
        if self.is_key_blocked(id, Instant::now()) {
            return Response::NotFound;
        }

        if self.held_by_group(job) {
            return Response::NotFound;
        }

        let state = job.state;
        let tube_name = job.tube_name.clone();

        // Materialise the body before dequeuing — if the body-store read
        // fails the job must stay where it is, not vanish from every queue.
        let body = match self.fetch_body(job) {
            Some(b) => b,
            None => return Response::InternalError,
        };

        // Remove from current state
        match state {
            JobState::Ready => {
                if let Some(tube) = self.tubes.get_mut(&*tube_name) {
                    tube.ready.remove_by_id(id);
                }
                self.ready_ct = self.ready_ct.saturating_sub(1);
                if let Some(j) = self.jobs.get(&id)
                    && j.priority < URGENT_THRESHOLD
                {
                    self.stats.urgent_ct = self.stats.urgent_ct.saturating_sub(1);
                    if let Some(tube) = self.tubes.get_mut(&*tube_name) {
                        tube.stat.urgent_ct = tube.stat.urgent_ct.saturating_sub(1);
                    }
                }
            }
            JobState::Buried => {
                if let Some(tube) = self.tubes.get_mut(&*tube_name) {
                    tube.remove_buried(id);
                    self.stats.buried_ct = self.stats.buried_ct.saturating_sub(1);
                    tube.stat.buried_ct = tube.stat.buried_ct.saturating_sub(1);
                }
                // Group tracking: un-bury decrements the buried count, as
                // in kick — otherwise the group can never complete and its
                // aft: jobs are held forever.
                self.uncount_buried_in_groups(id);
            }
            JobState::Delayed => {
                if let Some(tube) = self.tubes.get_mut(&*tube_name) {
                    tube.delay.remove_by_id(id);
                }
            }
            _ => return Response::NotFound,
        }

        self.do_reserve_inner(conn_id, id, body)
    }

    /// Bury a Ready job whose TOAST body can't be read. Mirrors `cmd_bury`'s
    /// teardown (ready-stats down, buried-stats up, group buried-count, WAL
    /// state change) but is driven by the engine on a read fault rather than by
    /// a client. Persisting the bury means the corrupt job replays as Buried,
    /// not Ready, so it can't re-wedge the tube after a restart.
    fn bury_unreadable_ready(&mut self, job_id: u64) {
        let (tube_name, is_urgent) = match self.jobs.get(&job_id) {
            Some(j) => (j.tube_name.clone(), j.priority < URGENT_THRESHOLD),
            None => return,
        };

        // Remove from the ready heap + ready/urgent stats.
        if let Some(tube) = self.tubes.get_mut(&*tube_name) {
            tube.ready.remove_by_id(job_id);
            if is_urgent {
                tube.stat.urgent_ct = tube.stat.urgent_ct.saturating_sub(1);
            }
        }
        self.ready_ct = self.ready_ct.saturating_sub(1);
        if is_urgent {
            self.stats.urgent_ct = self.stats.urgent_ct.saturating_sub(1);
        }

        self.bury_job(
            job_id,
            StateChangeReason::Bury,
            Some(UNREADABLE_BODY.into()),
        );

        tracing::error!(
            "TOAST: body for job {} unreadable; auto-burying to keep tube '{}' flowing",
            job_id,
            tube_name,
        );
    }

    fn do_reserve(&mut self, conn_id: u64, job_id: u64) -> Response {
        // Materialise the body before dequeuing. A body-store read failure here
        // (bit-rotted or unreadable TOAST body) would otherwise leave the job at
        // the head of the ready heap and fail *every* subsequent reserve —
        // wedging the whole tube. Auto-bury it instead: the tube keeps flowing,
        // and the job is preserved for operator inspection (peek-buried / kick).
        let (tube_name, is_urgent, body) = match self.jobs.get(&job_id) {
            Some(j) => match self.fetch_body(j) {
                Some(b) => (j.tube_name.clone(), j.priority < URGENT_THRESHOLD, b),
                None => {
                    self.bury_unreadable_ready(job_id);
                    return Response::InternalError;
                }
            },
            None => return Response::NotFound,
        };
        // Remove from ready heap
        if let Some(tube) = self.tubes.get_mut(&*tube_name) {
            tube.ready.remove_by_id(job_id);
            if is_urgent {
                tube.stat.urgent_ct = tube.stat.urgent_ct.saturating_sub(1);
            }
        }
        self.ready_ct = self.ready_ct.saturating_sub(1);
        if is_urgent {
            self.stats.urgent_ct = self.stats.urgent_ct.saturating_sub(1);
        }

        self.do_reserve_inner(conn_id, job_id, body)
    }

    /// Final step of every reserve path. `body` is materialised by the
    /// caller *before* the job is removed from its queue, so a body-store
    /// read failure surfaces as `INTERNAL_ERROR` while the job stays
    /// reservable.
    fn do_reserve_inner(&mut self, conn_id: u64, job_id: u64, body: Vec<u8>) -> Response {
        let now = Instant::now();
        let (tube_name, created_at, waited, ttr) = match self.jobs.get_mut(&job_id) {
            Some(job) => {
                let tube_name = job.tube_name.clone();
                // `reserve-job` can take a delayed or buried job, which wasn't
                // waiting for a worker.
                let waited = (job.state == JobState::Ready)
                    .then(|| now.saturating_duration_since(job.state_since));
                Self::set_job_state(&mut self.cons, &mut self.rates, &mut self.state_times, job, JobState::Reserved);
                job.reserver_id = Some(conn_id);
                job.session = self.conns.get(&conn_id).and_then(|c| c.session.clone());
                job.deadline_at = Some(now + job.ttr);
                if let Some((key, _)) = job.concurrency_key() {
                    self.cons.acquire(key, now);
                }
                if let Some(key) = job.rate_key() {
                    self.rates.start(key, now);
                }
                // From here a put with the key may be about something this
                // worker has already passed, so it queues another job.
                if let Some((key, HeldUntil::Reserved)) = job.idempotency_key()
                    && let Some(tube) = self.tubes.get_mut(&*tube_name)
                {
                    tube.drop_idp_key(key, job_id);
                }
                (tube_name, job.created_at, waited, job.ttr)
            }
            None => return Response::NotFound,
        };
        if let Some(tube) = self.tubes.get_mut(&*tube_name) {
            tube.stat.reserved_ct += 1;
            tube.stat.total_reserve_ct += 1;

            if let Some(waited) = waited {
                tube.stat.time_ready.record(waited, now);
            }
            TubeStats::record_timing(
                &mut tube.stat.queue_time_ewma,
                &mut tube.stat.queue_time_samples,
                &mut tube.stat.queue_time_min,
                &mut tube.stat.queue_time_max,
                now.duration_since(created_at).as_secs_f64(),
                EWMA_ALPHA,
            );
        }
        self.stats.reserved_ct += 1;

        let pri = self.job_pri(job_id);
        self.record_state_change(
            job_id,
            Some(JobState::Reserved),
            pri,
            Duration::ZERO,
            0,
            StateChangeReason::Reserve,
        );

        let mut wants_meta = false;
        if let Some(conn) = self.conns.get_mut(&conn_id) {
            conn.reserved_jobs.push(job_id);
            // The only event that can lower the connection's minimum deadline.
            // Left as None if already unknown — a bound we can't justify is
            // worse than no bound. See ConnState::min_deadline.
            let deadline = now + ttr;
            conn.min_deadline = conn.min_deadline.map(|m| m.min(deadline));
            wants_meta = conn.reserve_meta;
        }
        let meta = if wants_meta {
            self.jobs
                .get(&job_id)
                .map(|job| {
                    let waited = waited.unwrap_or_default();
                    job.reserve_meta(now, waited, self.con_in_force(job), self.rate_in_force(job))
                })
        } else {
            None
        };

        Response::Reserved { id: job_id, body, meta }
    }

    fn cmd_reserve_mode(&mut self, conn_id: u64, mode: &str) -> Response {
        let reserve_mode = match mode {
            "fifo" => ReserveMode::Fifo,
            "weighted" => ReserveMode::Weighted,
            "weighted-fair" => ReserveMode::WeightedFair,
            _ => return Response::BadFormat,
        };
        if let Some(conn) = self.conns.get_mut(&conn_id) {
            conn.reserve_mode = reserve_mode;
        }
        Response::ReserveMode(mode.to_string())
    }

    fn cmd_reserve_batch(&mut self, conn_id: u64, count: u32, timeout: Option<u32>) -> Response {
        if let Some(conn) = self.conns.get_mut(&conn_id) {
            conn.set_worker();
        }

        match self.collect_batch(conn_id, count) {
            // Nothing available. With a positive timeout, park onto the waiter
            // list by returning the TimedOut sentinel (intercepted by
            // dispatch_command, never reaches the client). Otherwise reply with
            // an empty batch immediately (non-blocking / `timeout 0` poll).
            Response::ReservedBatch { jobs, .. }
                if jobs.is_empty() && timeout.is_some_and(|t| t > 0) =>
            {
                Response::TimedOut
            }
            resp => resp,
        }
    }

    fn cmd_delete(&mut self, conn_id: u64, id: u64) -> Response {
        let Some(d) = self.detach_job(id, Some(conn_id)) else {
            return Response::NotFound;
        };

        if let Some(tube) = self.tubes.get_mut(&*d.tube_name) {
            tube.stat.total_delete_ct += 1;

            if d.state == JobState::Reserved {
                let now = Instant::now();
                let held = now.duration_since(d.state_since);
                tube.stat.record_held(held, now);
                tube.stat.time_total.record(now.duration_since(d.created_at), now);
                let secs = held.as_secs_f64();
                tube.stat.record_sample(secs);

                TubeStats::record_timing(
                    &mut tube.stat.processing_time_ewma,
                    &mut tube.stat.processing_time_samples,
                    &mut tube.stat.processing_time_min,
                    &mut tube.stat.processing_time_max,
                    secs,
                    EWMA_ALPHA,
                );

                if secs < FAST_THRESHOLD {
                    TubeStats::update_ewma(
                        &mut tube.stat.processing_time_ewma_fast,
                        &mut tube.stat.processing_time_samples_fast,
                        secs,
                        EWMA_ALPHA,
                    );
                } else {
                    TubeStats::update_ewma(
                        &mut tube.stat.processing_time_ewma_slow,
                        &mut tube.stat.processing_time_samples_slow,
                        secs,
                        EWMA_ALPHA,
                    );
                }
            }
        }
        self.stats.total_delete_ct += 1;

        // Start the idempotency key's cooldown, if it has one. A buried job
        // failed, and deleting it gives up on it rather than finishing it, so
        // a put sending it again should queue it.
        if let Some((key, until)) = &d.idempotency_key
            && until.cooldown() > 0
            && d.state != JobState::Buried
        {
            let expires_at = SystemTime::now() + Duration::from_secs(until.cooldown() as u64);
            let key = key.as_str().into();
            self.record_tombstone("write_tombstone", &d.tube_name, key, id, expires_at);
        }

        // WAL: write delete state change. A cooldown has its own record.
        self.record_state_change(id, None, 0, Duration::ZERO, 0, StateChangeReason::None);

        self.remove_detached(id, &d);
        Response::Deleted
    }

    /// Take job `id` out of its queue, its reserver's hold, its tube's `idp:`
    /// keys and its groups' counts, ahead of removing it: the part a delete,
    /// a cancel and an `unput` share. `None` if there's no such job, or,
    /// given the connection asking (`by`), if another connection has it
    /// reserved.
    fn detach_job(&mut self, id: u64, by: Option<u64>) -> Option<Detached> {
        let job = self.jobs.get(&id)?;
        if let Some(conn_id) = by
            && job.state == JobState::Reserved
            && job.reserver_id != Some(conn_id)
        {
            return None;
        }
        let d = Detached {
            state: job.state,
            tube_name: job.tube_name.clone(),
            state_since: job.state_since,
            created_at: job.created_at,
            idempotency_key: job.idempotency_key().cloned(),
            has_concurrency_key: job.concurrency_key().is_some(),
        };
        let (pri, reserver) = (job.priority, job.reserver_id);

        match d.state {
            JobState::Reserved => {
                if d.has_concurrency_key {
                    self.release_concurrency_key(id);
                }
                if let Some(conn_id) = reserver {
                    self.unreserve(conn_id, id);
                }
                self.stats.reserved_ct = self.stats.reserved_ct.saturating_sub(1);
                if let Some(tube) = self.tubes.get_mut(&*d.tube_name) {
                    tube.stat.reserved_ct = tube.stat.reserved_ct.saturating_sub(1);
                }
            }
            JobState::Ready => {
                if let Some(tube) = self.tubes.get_mut(&*d.tube_name) {
                    tube.ready.remove_by_id(id);
                }
                self.ready_ct = self.ready_ct.saturating_sub(1);
                if pri < URGENT_THRESHOLD {
                    self.stats.urgent_ct = self.stats.urgent_ct.saturating_sub(1);
                    if let Some(tube) = self.tubes.get_mut(&*d.tube_name) {
                        tube.stat.urgent_ct = tube.stat.urgent_ct.saturating_sub(1);
                    }
                }
            }
            JobState::Buried => {
                if let Some(tube) = self.tubes.get_mut(&*d.tube_name) {
                    tube.remove_buried(id);
                    tube.stat.buried_ct = tube.stat.buried_ct.saturating_sub(1);
                }
                self.stats.buried_ct = self.stats.buried_ct.saturating_sub(1);
            }
            JobState::Delayed => {
                if let Some(tube) = self.tubes.get_mut(&*d.tube_name) {
                    tube.delay.remove_by_id(id);
                }
            }
        }

        if let Some((key, _)) = &d.idempotency_key
            && let Some(tube) = self.tubes.get_mut(&*d.tube_name)
        {
            tube.drop_idp_key(key, id);
        }
        if self.leave_groups(id)
            && let Some(tube) = self.tubes.get_mut(&*d.tube_name)
        {
            tube.stat.held_ct = tube.stat.held_ct.saturating_sub(1);
        }
        Some(d)
    }

    /// Take job `id`, which is about to go, out of its groups' counts, and
    /// off the waiting list of the group it's after: whether it was on it.
    /// Its groups may be complete once it's gone
    /// ([`ServerState::complete_groups`]).
    fn leave_groups(&mut self, id: u64) -> bool {
        let Some(job) = self.jobs.get(&id) else {
            return false;
        };
        for group in job.groups() {
            if let Some(gs) = self.groups.get_mut(group) {
                gs.pending = gs.pending.saturating_sub(1);
                if job.state == JobState::Buried {
                    gs.buried = gs.buried.saturating_sub(1);
                }
            }
        }
        job.after_group()
            .and_then(|after| self.groups.get_mut(after))
            .is_some_and(|gs| gs.remove_waiting_job(id))
    }

    /// Job `id` is no longer buried, so take it out of its groups' counts of
    /// buried jobs. Left in, they could never complete, and their `aft:`
    /// jobs would be held for ever.
    fn uncount_buried_in_groups(&mut self, id: u64) {
        let Some(job) = self.jobs.get(&id) else {
            return;
        };
        for group in job.groups() {
            if let Some(gs) = self.groups.get_mut(group) {
                gs.buried = gs.buried.saturating_sub(1);
            }
        }
    }

    /// Hold `aft:` job `id` until its group completes: on the group's
    /// waiting list, which promotes it then, and counted as held in its tube.
    fn hold_for_group(&mut self, group: &str, id: u64, tube_name: &str) {
        if let Some(gs) = self.groups.get_mut(group) {
            gs.waiting_jobs.push(id);
            if let Some(tube) = self.tubes.get_mut(tube_name) {
                tube.stat.held_ct += 1;
            }
        }
    }

    /// Remove job `id`, detached by [`ServerState::detach_job`], and act on
    /// what that frees: its groups may be complete, and a `con:` slot may
    /// unblock a parked worker (mirroring `cmd_release`).
    fn remove_detached(&mut self, id: u64, d: &Detached) {
        if let Some(job) = self.delete_job(id) {
            self.complete_groups(job.groups());
        }
        if d.has_concurrency_key && !self.waiters.is_empty() {
            self.process_queue();
        }
    }

    fn cmd_delete_batch(&mut self, conn_id: u64, ids: Vec<u64>) -> Response {
        let mut deleted: u32 = 0;
        let mut not_found: u32 = 0;
        for id in ids {
            match self.cmd_delete(conn_id, id) {
                Response::Deleted => deleted += 1,
                _ => not_found += 1,
            }
        }
        Response::DeletedBatch { deleted, not_found }
    }

    /// Delete job `id` in any state, whoever has it reserved (#64), where
    /// `delete` refuses another connection's: that protects a job from the
    /// late answer of a worker that lost it. The worker isn't told. The job
    /// didn't finish, so unlike a worker's delete this starts no `idp:`
    /// cooldown and its time isn't a sample of how long jobs take.
    fn cmd_cancel(&mut self, id: u64) -> Response {
        let Some(d) = self.detach_job(id, None) else {
            return Response::NotFound;
        };
        if let Some(tube) = self.tubes.get_mut(&*d.tube_name) {
            tube.stat.total_delete_ct += 1;
        }
        self.stats.total_delete_ct += 1;
        self.record_state_change(id, None, 0, Duration::ZERO, 0, StateChangeReason::None);
        self.remove_detached(id, &d);
        Response::Cancelled
    }

    fn cmd_flush_tube(&mut self, tube_name: &str) -> Response {
        // Absent tube: nothing to flush. Report FLUSHED 0 (idempotent) rather
        // than NOT_FOUND — flush-tube is a tuber extension, not a beanstalkd
        // command, so it isn't bound to the named-admin NOT_FOUND convention.
        let tube = match self.tubes.get(tube_name) {
            Some(t) => t,
            None => return Response::Flushed(0),
        };

        // Collect all job IDs from ready, delay, and buried queues
        let mut job_ids: Vec<u64> = Vec::new();
        job_ids.extend(tube.ready.ids());
        job_ids.extend(tube.delay.ids());
        job_ids.extend(tube.buried.iter());

        // Find reserved and held-after-group jobs belonging to this tube.
        // Reserved jobs live in owning connections, and held after-jobs
        // (Delayed with no deadline) live only in their group's waiting list —
        // neither is reachable via the ready/delay/buried heaps above, so both
        // must be swept explicitly. A missed held job survives the flush and is
        // later promoted straight back into this "flushed" tube on group
        // completion. Sweeping them here (plus reserved) also means every job
        // state is now flushed, which is what makes the blanket clearing of
        // `idempotency_keys` and `idempotency_behind` below correct — no live
        // job is left behind to have its idempotency key wrongly discarded.
        let mut reserved_ids: Vec<u64> = Vec::new();
        let mut held_ids: Vec<u64> = Vec::new();
        for j in self.jobs.values() {
            if j.tube_name.as_ref() != tube_name {
                continue;
            }
            match j.state {
                JobState::Reserved => reserved_ids.push(j.id),
                JobState::Delayed if j.deadline_at.is_none() => held_ids.push(j.id),
                _ => {}
            }
        }
        job_ids.extend(&reserved_ids);
        job_ids.extend(&held_ids);

        let count = job_ids.len() as u32;
        if count == 0 {
            // Still clear cooldowns even if no jobs
            self.drain_tombstones_in_tube(tube_name);
            return Response::Flushed(0);
        }

        // Track stats adjustments
        let mut ready_removed = 0u64;
        let mut urgent_removed = 0u64;
        let mut buried_removed = 0u64;
        let mut reserved_removed = 0u64;
        let mut has_concurrency_key = false;
        // Categorize jobs by state for stats
        for &id in &job_ids {
            if let Some(job) = self.jobs.get(&id) {
                has_concurrency_key |= job.concurrency_key().is_some();
                match job.state {
                    JobState::Ready => {
                        ready_removed += 1;
                        if job.priority < URGENT_THRESHOLD {
                            urgent_removed += 1;
                        }
                    }
                    JobState::Reserved => reserved_removed += 1,
                    JobState::Buried => buried_removed += 1,
                    JobState::Delayed => {}
                }
            }
        }

        // Remove reserved jobs from owning connections and release concurrency keys
        for &id in &reserved_ids {
            self.release_concurrency_key(id);
            if let Some(reserver_id) = self.jobs.get(&id).and_then(|j| j.reserver_id) {
                self.unreserve(reserver_id, id);
            }
        }

        // Clear tombstones with accounting, then clear everything else.
        self.drain_tombstones_in_tube(tube_name);
        let tube = self.tubes.get_mut(tube_name).unwrap();
        tube.ready.clear();
        tube.delay.clear();
        tube.buried.clear();
        tube.idempotency_keys.clear();
        tube.idempotency_behind.clear();

        // Update tube stats
        tube.stat.total_delete_ct += count as u64;
        tube.stat.reserved_ct = tube.stat.reserved_ct.saturating_sub(reserved_removed);
        tube.stat.buried_ct = tube.stat.buried_ct.saturating_sub(buried_removed);
        tube.stat.urgent_ct = tube.stat.urgent_ct.saturating_sub(urgent_removed);
        tube.stat.held_ct = 0;

        // Update global stats
        self.stats.total_delete_ct += count as u64;
        self.ready_ct = self.ready_ct.saturating_sub(ready_removed);
        self.stats.urgent_ct = self.stats.urgent_ct.saturating_sub(urgent_removed);
        self.stats.buried_ct = self.stats.buried_ct.saturating_sub(buried_removed);
        self.stats.reserved_ct = self.stats.reserved_ct.saturating_sub(reserved_removed);

        // Group tracking: decrement pending/buried counts for flushed jobs
        for &id in &job_ids {
            self.leave_groups(id);
        }
        let mut affected_groups: HashSet<String> = HashSet::new();

        // WAL: write delete for each job, then drop them from the in-memory
        // map. Body releases are batched into a single BodyStore call so
        // flush-tube doesn't acquire/release the BodyStore mutex per job.
        //
        // Failure note: if `record_state_change` fails mid-batch, the
        // helper drops the WAL and the rest of the deletes proceed
        // against memory only. Those deletes won't survive a crash. This
        // is acceptable for a destructive command — flush-tube semantically
        // throws data away, and the alternative (abort the flush partway)
        // leaves the operator no clean recovery either.
        for &id in &job_ids {
            self.record_state_change(id, None, 0, Duration::ZERO, 0, StateChangeReason::None);
            if let Some(job) = self.delete_job(id) {
                affected_groups.extend(job.groups().map(str::to_owned));
            }
        }

        // Check if any affected groups completed
        self.complete_groups(affected_groups.iter().map(String::as_str));

        // As in cmd_delete: freed slots, or a looser limit, can unblock a
        // waiter on the same key in another tube.
        if has_concurrency_key && !self.waiters.is_empty() {
            self.process_queue();
        }

        Response::Flushed(count)
    }

    /// Delete every buried job in a tube, leaving ready/delayed/reserved jobs
    /// untouched. Returns `FLUSHED <count>`. Each job gets the same teardown as
    /// a single `delete` of a buried job (cmd_delete's Buried path) — stats,
    /// idempotency tombstone, group tracking, WAL delete — but body releases are
    /// batched into one BodyStore call like cmd_flush_tube. Buried jobs hold no
    /// concurrency slot (cmd_delete only releases those on the Reserved path),
    /// so there is no waiter to unblock here.
    fn cmd_flush_buried(&mut self, tube_name: &str) -> Response {
        // Absent tube: FLUSHED 0, mirroring cmd_flush_tube (see note there).
        let tube = match self.tubes.get_mut(tube_name) {
            Some(t) => t,
            None => return Response::Flushed(0),
        };

        let ids: Vec<u64> = tube.buried.drain(..).collect();
        if ids.is_empty() {
            return Response::Flushed(0);
        }

        let mut affected_groups: HashSet<String> = HashSet::new();
        // Count jobs we actually delete rather than trusting the drained-list
        // length, so a buried/jobs desync can't skew the stats counters.
        let mut deleted: u64 = 0;
        for id in ids {
            let idempotency_key = match self.jobs.get(&id) {
                Some(job) => job.idempotency_key().cloned(),
                None => continue,
            };
            deleted += 1;

            // Idempotency key: drop the index entry. No cooldown, as for
            // `delete` of a buried job: these failed and are given up on.
            if let Some(ref key_tuple) = idempotency_key
                && let Some(tube) = self.tubes.get_mut(tube_name)
            {
                tube.drop_idp_key(&key_tuple.0, id);
            }

            self.leave_groups(id);

            // WAL delete record, then drop the job from memory.
            self.record_state_change(id, None, 0, Duration::ZERO, 0, StateChangeReason::None);
            if let Some(job) = self.delete_job(id) {
                affected_groups.extend(job.groups().map(str::to_owned));
            }
        }

        // Counters: buried jobs are leaving for good. Derived from jobs actually
        // removed (`deleted`), not the drained-list length.
        if let Some(tube) = self.tubes.get_mut(tube_name) {
            tube.stat.buried_ct = tube.stat.buried_ct.saturating_sub(deleted);
            tube.stat.total_delete_ct += deleted;
        }
        self.stats.buried_ct = self.stats.buried_ct.saturating_sub(deleted);
        self.stats.total_delete_ct += deleted;

        self.complete_groups(affected_groups.iter().map(String::as_str));

        Response::Flushed(deleted as u32)
    }

    fn cmd_release(&mut self, conn_id: u64, id: u64, pri: u32, delay: u32) -> Response {
        let job = match self.jobs.get(&id) {
            Some(j) => j,
            None => return Response::NotFound,
        };

        if job.state != JobState::Reserved || job.reserver_id != Some(conn_id) {
            return Response::NotFound;
        }

        let tube_name = job.tube_name.clone();

        // Remove from reserved
        self.release_concurrency_key(id);
        self.unreserve(conn_id, id);
        self.stats.reserved_ct = self.stats.reserved_ct.saturating_sub(1);
        if let Some(tube) = self.tubes.get_mut(&*tube_name) {
            tube.stat.reserved_ct = tube.stat.reserved_ct.saturating_sub(1);
        }

        let delay = Duration::from_secs(delay as u64);
        if let Some(job) = self.jobs.get_mut(&id) {
            job.priority = pri;
            job.delay = delay;
        }
        self.requeue_job(id, delay, StateChangeReason::Release);

        self.process_queue();
        Response::Released
    }

    fn cmd_bury(&mut self, conn_id: u64, id: u64, pri: u32, reason: Option<Box<str>>) -> Response {
        let job = match self.jobs.get(&id) {
            Some(j) => j,
            None => return Response::NotFound,
        };

        if job.state != JobState::Reserved || job.reserver_id != Some(conn_id) {
            return Response::NotFound;
        }

        let tube_name = job.tube_name.clone();
        let has_concurrency_key = job.concurrency_key().is_some();
        // See requeue_job: never let a missing tube strand the job.
        self.ensure_tube(&tube_name);

        // Remove from reserved
        self.release_concurrency_key(id);
        self.unreserve(conn_id, id);
        self.stats.reserved_ct = self.stats.reserved_ct.saturating_sub(1);
        if let Some(tube) = self.tubes.get_mut(&*tube_name) {
            tube.stat.reserved_ct = tube.stat.reserved_ct.saturating_sub(1);
        }

        if let Some(job) = self.jobs.get_mut(&id) {
            job.priority = pri;
        }
        self.bury_job(id, StateChangeReason::Bury, reason);

        // Freeing a concurrency slot can unblock a parked waiter; mirror
        // cmd_delete/cmd_release so waiters wake now rather than on the next tick.
        if has_concurrency_key && !self.waiters.is_empty() {
            self.process_queue();
        }

        Response::Buried
    }

    /// Put back a job that's already out of its queue, or off the connection
    /// that held it: ready, or after `delay` if it isn't zero. Journal why.
    fn requeue_job(&mut self, job_id: u64, delay: Duration, reason: StateChangeReason) {
        self.requeue_job_joining(job_id, delay, reason, None);
    }

    /// [`ServerState::requeue_job`], with the group the job is about to join
    /// in the same record.
    fn requeue_job_joining(
        &mut self,
        job_id: u64,
        delay: Duration,
        reason: StateChangeReason,
        joins: Option<&str>,
    ) {
        let Some(tube_name) = self.jobs.get(&job_id).map(|j| j.tube_name.clone()) else {
            return;
        };
        // The tube should always exist while it has jobs, but if it is ever
        // missing the silent-skip alternative strands the job in no heap —
        // recreate it instead.
        self.ensure_tube(&tube_name);
        let (Some(job), Some(tube)) = (self.jobs.get_mut(&job_id), self.tubes.get_mut(&*tube_name))
        else {
            return;
        };
        let state = if delay.is_zero() {
            JobState::Ready
        } else {
            JobState::Delayed
        };
        if job.state == JobState::Reserved {
            let now = Instant::now();
            tube.stat.record_held(now.duration_since(job.state_since), now);
        }
        Self::set_job_state(&mut self.cons, &mut self.rates, &mut self.state_times, job, state);
        job.reserver_id = None;
        job.session = None;
        job.deadline_at = None;
        if let Some(key) = job.held_idp_key() {
            tube.hold_idp_key(key, job_id);
        }
        let pri = job.priority;
        if delay.is_zero() {
            tube.ready.insert(job);
            self.ready_ct += 1;
            if pri < URGENT_THRESHOLD {
                self.stats.urgent_ct += 1;
                tube.stat.urgent_ct += 1;
            }
        } else {
            let due = Instant::now() + delay;
            job.delay = delay;
            job.deadline_at = Some(due);
            tube.delay.insert((due, job_id), job_id);
        }
        self.record_change(
            job_id,
            StateChange {
                new_state: Some(state),
                new_priority: pri,
                new_delay_nanos: delay.as_nanos().min(u64::MAX as u128) as u64,
                reason,
                joined_group: joins.map(Into::into),
                ..StateChange::default()
            },
        );
    }

    /// Bury a job that's already out of its queue, or off the connection that
    /// held it, and journal it. `change` is what buried it, for the counters,
    /// and `reason` what the job is to say (`stats-job`, `list-jobs`).
    fn bury_job(&mut self, job_id: u64, change: StateChangeReason, reason: Option<Box<str>>) {
        let at = self.next_buried_at();
        let Some(job) = self.jobs.get_mut(&job_id) else {
            return;
        };
        let now = Instant::now();
        let held = (job.state == JobState::Reserved).then(|| now.duration_since(job.state_since));
        Self::set_job_state(&mut self.cons, &mut self.rates, &mut self.state_times, job, JobState::Buried);
        job.bury = Some(Box::new(Bury { at, reason }));
        job.reserver_id = None;
        job.session = None;
        job.deadline_at = None;
        let pri = job.priority;

        // Group tracking: buried jobs block group completion
        for group in job.groups() {
            if let Some(gs) = self.groups.get_mut(group) {
                gs.buried += 1;
            }
        }

        if let Some(tube) = self.tubes.get_mut(&*job.tube_name) {
            tube.buried.push_back(job_id);
            if let Some(key) = job.held_idp_key() {
                tube.hold_idp_key(key, job_id);
            }
            tube.stat.buried_ct += 1;
            tube.stat.total_bury_ct += 1;
            if let Some(held) = held {
                tube.stat.record_held(held, now);
            }
        }
        self.stats.buried_ct += 1;

        self.record_state_change(
            job_id,
            Some(JobState::Buried),
            pri,
            Duration::ZERO,
            0,
            change,
        );
    }

    /// Extend one job's TTR deadline, if `conn_id` still holds it.
    ///
    /// Returns the new deadline, or `None` if the job is gone, is no longer
    /// `Reserved`, or belongs to another connection. Single definition of "touch
    /// a job", shared by `touch` and `touch-all` so their semantics cannot drift.
    /// Takes the jobs map rather than `&mut self` so `cmd_touch_all` can call it
    /// while holding a borrow of the connection.
    fn touch_job(
        jobs: &mut IdMap<u64, Box<Job>>,
        conn_id: u64,
        id: u64,
        now: Instant,
    ) -> Option<Instant> {
        let job = jobs.get_mut(&id)?;

        if job.state != JobState::Reserved || job.reserver_id != Some(conn_id) {
            return None;
        }

        let deadline = now + job.ttr;
        job.deadline_at = Some(deadline);
        Some(deadline)
    }

    fn cmd_touch(&mut self, conn_id: u64, id: u64) -> Response {
        match Self::touch_job(&mut self.jobs, conn_id, id, Instant::now()) {
            Some(_) => Response::Touched,
            None => Response::NotFound,
        }
    }

    /// Heartbeat every job this connection holds. `reserved_jobs` is
    /// maintained by `do_reserve_inner`/`unreserve`, so a job the worker has
    /// already deleted, released, buried or lost to TTR is simply not in the
    /// list — every id should pass `touch_job`'s ownership check, and a miss
    /// means bookkeeping drift (handled by the `min_deadline` fallback below).
    ///
    /// Each job keeps its own ttr; this extends every deadline individually,
    /// it does not level them onto a common value.
    fn cmd_touch_all(&mut self, conn_id: u64) -> Response {
        let now = Instant::now();
        let conn = match self.conns.get_mut(&conn_id) {
            Some(conn) => conn,
            None => return Response::TouchedAll(0),
        };
        let mut touched = 0u32;
        let mut min_deadline: Option<Instant> = None;
        for &id in &conn.reserved_jobs {
            if let Some(deadline) = Self::touch_job(&mut self.jobs, conn_id, id, now) {
                touched += 1;
                min_deadline = Some(min_deadline.map_or(deadline, |m: Instant| m.min(deadline)));
            }
        }
        // Only publish the bound if every held id was touched. `min_deadline`
        // must stay a *lower* bound over all held jobs (see
        // ConnState::min_deadline); an id that failed the touch still carries
        // whatever deadline it has, so minimising over just the touched subset
        // could push the bound above it and make `tick` skip this connection
        // forever. Stale-low is free, stale-high strands a job — so fall back
        // to "unknown" and let `tick` rescan.
        conn.min_deadline = if touched as usize == conn.reserved_jobs.len() {
            min_deadline
        } else {
            None
        };
        Response::TouchedAll(touched)
    }

    fn cmd_watch(&mut self, conn_id: u64, tube: &str, weight: u32) -> Response {
        self.ensure_tube(tube);

        if let Some(conn) = self.conns.get_mut(&conn_id) {
            // Updates the weight if already watching.
            if conn.watch(tube, weight)
                && let Some(t) = self.tubes.get_mut(tube)
            {
                t.watching_ct += 1;
            }
            Response::Watching(conn.watched().len())
        } else {
            Response::InternalError
        }
    }

    fn cmd_ignore(&mut self, conn_id: u64, tube: &str) -> Response {
        if let Some(conn) = self.conns.get_mut(&conn_id) {
            if conn.watched().len() < 2 {
                return Response::NotIgnored;
            }
            if conn.ignore(tube)
                && let Some(t) = self.tubes.get_mut(tube)
            {
                t.watching_ct = t.watching_ct.saturating_sub(1);
            }
            Response::Watching(conn.watched().len())
        } else {
            Response::InternalError
        }
    }

    fn cmd_peek(&self, id: u64) -> Response {
        match self.jobs.get(&id) {
            Some(job) => self.found_or_error(job),
            None => Response::NotFound,
        }
    }

    fn cmd_peek_ready(&self, conn_id: u64) -> Response {
        let tube_name = self
            .conns
            .get(&conn_id)
            .map(|c| c.use_tube.as_str())
            .unwrap_or("default");
        if let Some(tube) = self.tubes.get(tube_name)
            && let Some((_, job_id)) = tube.ready.peek()
            && let Some(job) = self.jobs.get(&job_id)
        {
            return self.found_or_error(job);
        }
        Response::NotFound
    }

    fn cmd_peek_delayed(&self, conn_id: u64) -> Response {
        let tube_name = self
            .conns
            .get(&conn_id)
            .map(|c| c.use_tube.as_str())
            .unwrap_or("default");
        if let Some(tube) = self.tubes.get(tube_name)
            && let Some(&(_, job_id)) = tube.delay.peek()
            && let Some(job) = self.jobs.get(&job_id)
        {
            return self.found_or_error(job);
        }
        Response::NotFound
    }

    fn cmd_peek_buried(&self, conn_id: u64) -> Response {
        let tube_name = self
            .conns
            .get(&conn_id)
            .map(|c| c.use_tube.as_str())
            .unwrap_or("default");
        if let Some(tube) = self.tubes.get(tube_name)
            && let Some(&job_id) = tube.buried.front()
            && let Some(job) = self.jobs.get(&job_id)
        {
            return self.found_or_error(job);
        }
        Response::NotFound
    }

    fn cmd_peek_reserved(&self, conn_id: u64) -> Response {
        let tube_name = self
            .conns
            .get(&conn_id)
            .map(|c| c.use_tube.as_str())
            .unwrap_or("default");
        let found = self
            .jobs
            .values()
            .filter(|j| j.state == JobState::Reserved && j.tube_name.as_ref() == tube_name)
            .min_by_key(|j| j.id);
        match found {
            Some(job) => self.found_or_error(job),
            None => Response::NotFound,
        }
    }

    fn cmd_kick(&mut self, conn_id: u64, bound: u32) -> Response {
        let tube_name = self
            .conns
            .get(&conn_id)
            .map(|c| c.use_tube.clone())
            .unwrap_or_else(|| "default".to_string());

        // Kick buried jobs, or delayed ones if there are none. A delayed
        // after-job whose group is incomplete is passed over, keeping its
        // place.
        let mut kicked = self.kick_buried(&tube_name, bound, None, None);

        if kicked == 0 {
            let mut passed_over = Vec::new();
            while kicked < bound {
                let Some((deadline, job_id)) =
                    self.tubes.get_mut(&*tube_name).and_then(|t| t.delay.pop())
                else {
                    break;
                };
                if self
                    .jobs
                    .get(&job_id)
                    .is_some_and(|j| self.held_by_group(j))
                {
                    passed_over.push((deadline, job_id));
                    continue;
                }

                self.requeue_job(job_id, Duration::ZERO, StateChangeReason::Kick);
                kicked += 1;
            }
            if let Some(tube) = self.tubes.get_mut(&*tube_name) {
                for (deadline, id) in passed_over {
                    tube.delay.insert(deadline, id);
                }
            }
        }

        self.process_queue();
        Response::Kicked(kicked)
    }

    /// Kick up to `bound` of a tube's buried jobs, oldest bury first: only
    /// those buried `before` a time and for `reason`, if given, while the
    /// rest keep their places. Returns how many; the caller runs
    /// `process_queue`.
    fn kick_buried(
        &mut self,
        tube_name: &str,
        bound: u32,
        before: Option<u64>,
        reason: Option<&str>,
    ) -> u32 {
        let mut kicked = 0u32;
        let mut passed_over = Vec::new();
        while kicked < bound {
            let Some(buried) = self.tubes.get_mut(tube_name).map(|t| &mut t.buried) else {
                break;
            };
            let Some(&job_id) = buried.front() else {
                break;
            };
            // They're in the order they were buried, so the rest are later.
            if let Some(before) = before
                && let Some(bury) = self.jobs.get(&job_id).and_then(|j| j.bury.as_ref())
                && bury.at >= before
            {
                break;
            }
            buried.pop_front();
            if reason.is_some()
                && self
                    .jobs
                    .get(&job_id)
                    .is_some_and(|j| j.bury_reason() != reason)
            {
                passed_over.push(job_id);
                continue;
            }
            if let Some(tube) = self.tubes.get_mut(tube_name) {
                tube.stat.buried_ct = tube.stat.buried_ct.saturating_sub(1);
            }
            self.stats.buried_ct = self.stats.buried_ct.saturating_sub(1);

            self.uncount_buried_in_groups(job_id);
            self.requeue_job(job_id, Duration::ZERO, StateChangeReason::Kick);
            kicked += 1;
        }
        if let Some(tube) = self.tubes.get_mut(tube_name) {
            for &id in passed_over.iter().rev() {
                tube.buried.push_front(id);
            }
        }
        kicked
    }

    fn cmd_kick_job(&mut self, id: u64) -> Response {
        let job = match self.jobs.get(&id) {
            Some(j) => j,
            None => return Response::NotFound,
        };
        if self.held_by_group(job) {
            return Response::NotFound;
        }

        let state = job.state;
        let tube_name = job.tube_name.clone();

        match state {
            JobState::Buried => self.unbury(id),
            JobState::Delayed => {
                if let Some(tube) = self.tubes.get_mut(&*tube_name) {
                    tube.delay.remove_by_id(id);
                }
            }
            _ => return Response::NotFound,
        }

        self.requeue_job(id, Duration::ZERO, StateChangeReason::Kick);

        self.process_queue();
        Response::KickedOne
    }

    /// Take buried job `id` off its tube's buried list and out of the counts
    /// of buried jobs, its groups' among them, for `requeue_job` to queue.
    fn unbury(&mut self, id: u64) {
        let Some(job) = self.jobs.get(&id) else {
            return;
        };
        if let Some(tube) = self.tubes.get_mut(&*job.tube_name) {
            tube.remove_buried(id);
            tube.stat.buried_ct = tube.stat.buried_ct.saturating_sub(1);
        }
        self.stats.buried_ct = self.stats.buried_ct.saturating_sub(1);
        self.uncount_buried_in_groups(id);
    }

    fn cmd_pause_tube(&mut self, tube_name: &str, delay: u32) -> Response {
        let tube = match self.tubes.get_mut(tube_name) {
            Some(t) => t,
            None => return Response::NotFound,
        };

        // `pause-tube <t> 0` is the documented unpause idiom, so a zero delay
        // resumes the tube now rather than being floored to a whole second.
        // beanstalkd floors zero to 1 (prot.c: "Always pause for a positive
        // amount of time, to make sure that waiting clients wake up when the
        // deadline arrives"), but its `delay` is already in *nanoseconds* by
        // then — that floor is 1ns, i.e. resume now with the deadline still
        // armed. Its purpose there is to keep the tube on the unpause sweep,
        // which tuber doesn't need: the 100 ms tick sweeps unconditionally and
        // `is_paused()` reads the clock live.
        if delay == 0 {
            tube.pause = Duration::ZERO;
            tube.unpause_at = None;
            tube.stat.pause_ct += 1;
            self.record_tube_pause(tube_name);
            // Waiters parked while the tube was paused are servable now; the
            // tick would get to them, but only up to 100 ms late.
            self.process_queue();
            return Response::Paused;
        }

        let delay_dur = Duration::from_secs(delay as u64);
        tube.pause = delay_dur;
        tube.unpause_at = Some(Instant::now() + delay_dur);
        tube.stat.pause_ct += 1;
        self.record_tube_pause(tube_name);

        Response::Paused
    }

    /// Persist a tube's pause as it now stands.
    fn record_tube_pause(&mut self, tube_name: &str) {
        let Some(tube) = self.tubes.get(tube_name) else {
            return;
        };
        // The wall clock, as it has to hold over a restart.
        let pause = tube.unpause_at.map(|at| StoredPause {
            length: tube.pause,
            ends_at: jiff::Timestamp::now() + at.saturating_duration_since(Instant::now()),
        });
        let tube = tube_name.to_owned();
        self.record_setting(&StoredSetting::TubePause { tube, pause });
    }

    fn cmd_stats_job(&self, id: u64) -> Response {
        let job = match self.jobs.get(&id) {
            Some(j) => j,
            None => return Response::NotFound,
        };

        let now = Instant::now();
        let (con_limit, con_interval) = self.con_in_force(job);
        let age = now.duration_since(job.created_at).as_secs() as i64;
        let in_state = now.saturating_duration_since(job.state_since).as_secs();
        let time_ready = if job.state == JobState::Ready { in_state } else { 0 };
        let time_reserved = if job.state == JobState::Reserved { in_state } else { 0 };
        let buried_at = job.buried_time().map(|t| t.to_string());
        let groups: Vec<&str> = job.groups().collect();

        let yaml = format!(
            "---\n\
             id: {}\n\
             tube: {}\n\
             state: {}\n\
             pri: {}\n\
             age: {}\n\
             delay: {}\n\
             ttr: {}\n\
             time-left: {}\n\
             time-ready: {}\n\
             time-reserved: {}\n\
             buried-at: {}\n\
             bury-reason: {}\n\
             file: {}\n\
             reserves: {}\n\
             timeouts: {}\n\
             disconnects: {}\n\
             loss-streak: {}\n\
             releases: {}\n\
             buries: {}\n\
             kicks: {}\n\
             releases-since-kick: {}\n\
             idempotency-key: {}\n\
             idempotency-ttl: {}\n\
             idempotency-until: {}\n\
             group: {}\n\
             groups: {}\n\
             group-count: {}\n\
             after-group: {}\n\
             concurrency-key: {}\n\
             concurrency-limit: {}\n\
             concurrency-interval: {}\n\
             rate-key: {}\n\
             rate-interval: {}\n",
            job.id,
            Quoted(&job.tube_name),
            job.state.as_str(),
            job.priority,
            age,
            job.delay.as_secs(),
            job.ttr.as_secs(),
            job.time_left(now).as_secs(),
            time_ready,
            time_reserved,
            // Bare, a YAML reader makes a time of it: Ruby's `YAML.load`
            // refuses the whole reply, and others round it.
            Quoted(buried_at.as_deref().unwrap_or("")),
            Quoted(job.bury_reason().unwrap_or("")),
            job.wal_seq().unwrap_or(0),
            job.reserve_ct,
            job.timeout_ct,
            job.disconnect_ct,
            job.loss_streak,
            job.release_ct,
            job.bury_ct,
            job.kick_ct,
            job.releases_since_kick,
            Quoted(job.idempotency_key().map(|(k, _)| k.as_str()).unwrap_or("")),
            job.idempotency_key()
                .map_or(0, |(_, until)| until.cooldown()),
            Quoted(
                job.idempotency_key()
                    .map_or("", |(_, until)| until.as_str())
            ),
            Quoted(job.group().map(|s| s.as_str()).unwrap_or("")),
            // No name has a comma (`protocol::is_valid_name_byte`).
            Quoted(&groups.join(",")),
            groups.len(),
            Quoted(job.after_group().unwrap_or("")),
            Quoted(job.concurrency_key().map(|(k, _)| k.as_str()).unwrap_or("")),
            con_limit,
            con_interval.as_millis(),
            Quoted(job.rate_key().unwrap_or("")),
            self.rate_in_force(job).as_millis(),
        );
        Response::Ok(yaml.into_bytes())
    }

    fn cmd_stats_tube(&self, tube_name: &str) -> Response {
        let tube = match self.tubes.get(tube_name) {
            Some(t) => t,
            None => return Response::NotFound,
        };

        let pause_time_left = tube
            .unpause_at
            .map(|u| {
                let now = Instant::now();
                if u > now {
                    u.duration_since(now).as_secs() as i64
                } else {
                    0
                }
            })
            .unwrap_or(0);

        let (p50, p95, p99) = tube.stat.percentiles();

        let bury_rate = tube.stat.bury_rate();

        let now = Instant::now();
        let age_secs = |id: u64| -> u64 {
            self.jobs
                .get(&id)
                .map(|j| now.saturating_duration_since(j.created_at).as_secs())
                .unwrap_or(0)
        };
        let (oldest_ready_id, oldest_ready_age) = tube
            .ready
            .peek()
            .map(|(_, id)| (id, age_secs(id)))
            .unwrap_or((0, 0));
        let oldest_delayed_age = tube
            .delay
            .peek()
            .map(|(_, id)| age_secs(*id))
            .unwrap_or(0);
        let oldest_buried_age = tube
            .buried
            .front()
            .copied()
            .map(age_secs)
            .unwrap_or(0);

        let yaml = format!(
            "---\n\
             name: {}\n\
             current-jobs-urgent: {}\n\
             current-jobs-ready: {}\n\
             current-jobs-reserved: {}\n\
             current-jobs-delayed: {}\n\
             current-jobs-held: {}\n\
             current-jobs-buried: {}\n\
             total-jobs: {}\n\
             current-using: {}\n\
             current-watching: {}\n\
             current-waiting: {}\n\
             oldest-ready-id: {}\n\
             oldest-ready-age: {}\n\
             longest-time-ready: {}\n\
             longest-time-reserved: {}\n\
             time-short-of-workers: {:.3}\n\
             oldest-delayed-age: {}\n\
             oldest-buried-age: {}\n\
             cmd-delete: {}\n\
             cmd-pause-tube: {}\n\
             pause: {}\n\
             pause-time-left: {}\n\
             total-reserves: {}\n\
             total-timeouts: {}\n\
             total-disconnects: {}\n\
             total-loss-buries: {}\n\
             total-buries: {}\n\
             bury-rate: {:.6}\n\
             processing-time-ewma: {:.6}\n\
             processing-time-min: {:.6}\n\
             processing-time-max: {:.6}\n\
             processing-time-samples: {}\n\
             processing-time-fast-threshold: {:.6}\n\
             processing-time-ewma-fast: {:.6}\n\
             processing-time-samples-fast: {}\n\
             processing-time-ewma-slow: {:.6}\n\
             processing-time-samples-slow: {}\n\
             processing-time-p50: {:.6}\n\
             processing-time-p95: {:.6}\n\
             processing-time-p99: {:.6}\n\
             queue-time-ewma: {:.6}\n\
             queue-time-min: {:.6}\n\
             queue-time-max: {:.6}\n\
             queue-time-samples: {}\n\
             total-deduped-ready: {}\n\
             total-deduped-reserved: {}\n\
             total-deduped-delayed: {}\n\
             total-deduped-buried: {}\n\
             total-deduped-deleted: {}\n",
            Quoted(&tube.name),
            tube.stat.urgent_ct,
            tube.ready.len(),
            tube.stat.reserved_ct,
            tube.delay.len(),
            tube.stat.held_ct,
            tube.stat.buried_ct,
            tube.stat.total_jobs_ct,
            tube.using_ct,
            tube.watching_ct,
            tube.waiters.len() as u64,
            oldest_ready_id,
            oldest_ready_age,
            self.state_times.longest_ready(tube_name, now).as_secs(),
            self.state_times.longest_reserved(tube_name, now).as_secs(),
            tube.stat.time_short_of_workers.as_secs_f64(),
            oldest_delayed_age,
            oldest_buried_age,
            tube.stat.total_delete_ct,
            tube.stat.pause_ct,
            tube.pause.as_secs(),
            pause_time_left,
            tube.stat.total_reserve_ct,
            tube.stat.total_timeout_ct,
            tube.stat.total_disconnect_ct,
            tube.stat.total_loss_bury_ct,
            tube.stat.total_bury_ct,
            bury_rate,
            tube.stat.processing_time_ewma,
            tube.stat.processing_time_min.unwrap_or(0.0),
            tube.stat.processing_time_max.unwrap_or(0.0),
            tube.stat.processing_time_samples,
            FAST_THRESHOLD,
            tube.stat.processing_time_ewma_fast,
            tube.stat.processing_time_samples_fast,
            tube.stat.processing_time_ewma_slow,
            tube.stat.processing_time_samples_slow,
            p50,
            p95,
            p99,
            tube.stat.queue_time_ewma,
            tube.stat.queue_time_min.unwrap_or(0.0),
            tube.stat.queue_time_max.unwrap_or(0.0),
            tube.stat.queue_time_samples,
            tube.stat.idp_dedups.ready,
            tube.stat.idp_dedups.reserved,
            tube.stat.idp_dedups.delayed,
            tube.stat.idp_dedups.buried,
            tube.stat.idp_dedups.deleted,
        );
        let yaml = [
            yaml,
            tube.stat.time_ready.yaml("time-ready"),
            format!("time-reserved-ewma: {:.6}\n", tube.stat.time_reserved_ewma),
            tube.stat.time_reserved.yaml("time-reserved"),
            tube.stat.time_reserved.groups_yaml("time-reserved"),
            tube.stat.time_total.yaml("time-total"),
        ];
        Response::Ok(yaml.concat().into_bytes())
    }

    fn cmd_stats_group(&self, group_name: &str) -> Response {
        let gs = match self.groups.get(group_name) {
            Some(gs) => gs,
            None => return Response::NotFound,
        };

        let (mut ready, mut reserved, mut delayed, mut buried) = (0u64, 0u64, 0u64, 0u64);
        // The members buried first, by `Bury::at`: the heap's top is the
        // newest kept, dropped when there's one too many.
        let mut oldest = BinaryHeap::new();
        for job in self.jobs.values() {
            if job.groups().all(|g| g != group_name) {
                continue;
            }
            match job.state {
                JobState::Ready => ready += 1,
                JobState::Reserved => reserved += 1,
                JobState::Delayed => delayed += 1,
                JobState::Buried => {
                    buried += 1;
                    oldest.push((job.bury.as_ref().map_or(0, |b| b.at), job.id));
                    if oldest.len() > MAX_GROUP_BURIED_IDS {
                        oldest.pop();
                    }
                }
            }
        }
        let buried_jobs: Vec<String> = (oldest.into_sorted_vec().into_iter())
            .map(|(_, id)| id.to_string())
            .collect();

        let yaml = format!(
            "---\n\
             name: {}\n\
             ready: {}\n\
             reserved: {}\n\
             delayed: {}\n\
             buried: {}\n\
             buried-jobs: [{}]\n\
             waiting-jobs: {}\n",
            Quoted(group_name),
            ready,
            reserved,
            delayed,
            buried,
            buried_jobs.join(", "),
            gs.waiting_jobs.len(),
        );
        Response::Ok(yaml.into_bytes())
    }

    /// The unfinished groups: those with jobs not yet deleted, or `aft:` jobs
    /// waiting. Bare, as `list-tubes` is, for the readers of that
    /// (`client::parse_yaml_list`); a group's name holds only the characters
    /// a tube's may.
    fn cmd_list_groups(&self) -> Response {
        let mut yaml = "---\n".to_string();
        for (name, _) in self.groups.iter().filter(|(_, gs)| !gs.is_idle()) {
            yaml.push_str(&format!("- {name}\n"));
        }
        Response::Ok(yaml.into_bytes())
    }

    /// The job an `idp:` key names in a tube, live or in cooldown: the one a put
    /// with the key would find ([`ServerState::idempotent_retry`]), without
    /// putting one, which would kick a buried job.
    fn cmd_stats_idp(&self, tube_name: &str, key: &str) -> Response {
        let Some(tube) = self.tubes.get(tube_name) else {
            return Response::NotFound;
        };
        let (id, state, until, cooldown_left) = if let Some(id) =
            self.job_for_idp_key(tube_name, key)
            && let Some(job) = self.jobs.get(&id)
            && let Some((_, until)) = job.idempotency_key()
        {
            (id, job.state.as_str(), *until, 0)
        } else if let Some(cooldown) = tube.idempotency_cooldowns.get(key)
            && let Ok(left) = cooldown.expires_at.duration_since(SystemTime::now())
            && !left.is_zero()
        {
            // Rounded up, so that only an ended cooldown shows 0.
            let secs = left.as_secs() + u64::from(left.subsec_nanos() > 0);
            let until = HeldUntil::Deleted(0);
            (cooldown.job_id, "deleted", until, secs)
        } else {
            return Response::NotFound;
        };
        let yaml = format!(
            "---\n\
             tube: {}\n\
             key: {}\n\
             id: {}\n\
             state: {}\n\
             idempotency-until: {}\n\
             cooldown-left: {}\n",
            Quoted(tube_name),
            Quoted(key),
            id,
            state,
            Quoted(until.as_str()),
            cooldown_left,
        );
        Response::Ok(yaml.into_bytes())
    }

    fn cmd_stats(&self) -> Response {
        let delayed_ct: usize = self.tubes.values().map(|t| t.delay.len()).sum();
        let held_ct: u64 = self.tubes.values().map(|t| t.stat.held_ct).sum();
        let now = Instant::now();
        let uptime = now.duration_since(self.started_at).as_secs();
        let (threads, threads_busy) = busy::threads();
        let (threads_busy_percent, engine_busy_percent) =
            self.busy.recent_percent(now, threads, threads_busy);

        // rusage stats
        let (rusage_utime, rusage_stime, rusage_maxrss) = {
            let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
            unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut usage) };
            let utime = format!("{}.{:06}", usage.ru_utime.tv_sec, usage.ru_utime.tv_usec);
            let stime = format!("{}.{:06}", usage.ru_stime.tv_sec, usage.ru_stime.tv_usec);
            // On macOS ru_maxrss is in bytes; on Linux it's in kilobytes
            let maxrss = if cfg!(target_os = "linux") {
                usage.ru_maxrss * 1024
            } else {
                usage.ru_maxrss
            };
            (utime, stime, maxrss)
        };

        // jemalloc allocator stats. Advancing the epoch refreshes jemalloc's
        // cached counters; without it every read returns the values from the
        // last advance. `allocated` is live bytes in use (what the job set
        // actually costs), `resident` is physical pages jemalloc holds
        // (≈ its share of RSS), and `retained` is address space held back from
        // the OS but unused — freed-then-kept pages plus fragmentation, i.e.
        // the memory a delete run frees on paper but doesn't return. A ctl
        // error reports 0 for that field rather than failing the whole command.
        let (mem_allocated, mem_active, mem_resident, mem_retained) = {
            let _ = tikv_jemalloc_ctl::epoch::advance();
            (
                tikv_jemalloc_ctl::stats::allocated::read().unwrap_or(0),
                tikv_jemalloc_ctl::stats::active::read().unwrap_or(0),
                tikv_jemalloc_ctl::stats::resident::read().unwrap_or(0),
                tikv_jemalloc_ctl::stats::retained::read().unwrap_or(0),
            )
        };

        // Live process RSS, to complement the peak-only `rusage-maxrss` (a
        // high-water mark that never falls). Falls back to jemalloc's resident
        // estimate where `/proc` isn't available.
        let current_rss = current_rss_bytes().unwrap_or(mem_resident as u64);

        // WAL stats
        let (binlog_oldest, binlog_current, binlog_max_size, binlog_file_count, binlog_total_bytes) =
            match &self.wal {
                Some(wal) => (
                    wal.oldest_seq(),
                    wal.current_seq(),
                    wal.max_file_size(),
                    wal.file_count(),
                    wal.total_disk_bytes() + wal.unused_bytes(),
                ),
                None => (0, 0, 0, 0, 0),
            };

        // TOAST stats. All zero when persistence is off, mirroring how the
        // binlog-* fields behave so the YAML schema stays stable.
        let (
            toast_total_bytes,
            toast_live_bytes,
            toast_segments,
            toast_compactions_total,
            toast_bodies_migrated_total,
            toast_bodies_dropped_corrupted,
        ) = match &self.body_store {
            Some(bs) => (
                bs.total_bytes() + bs.unused_bytes(),
                bs.live_bytes(),
                bs.segment_count() as u64,
                bs.compactions_total(),
                bs.bodies_migrated_total(),
                bs.bodies_dropped_corrupted(),
            ),
            None => (0, 0, 0, 0, 0, 0),
        };

        let cmd_counts: String = CMD_COUNTERS
            .iter()
            .map(|&(name, op)| format!("{name}: {}\n", self.stats.op_ct[op]))
            .collect();

        let yaml = format!(
            "---\n\
             current-jobs-urgent: {}\n\
             current-jobs-ready: {}\n\
             current-jobs-reserved: {}\n\
             current-jobs-delayed: {}\n\
             current-jobs-held: {}\n\
             current-groups-stuck: {}\n\
             current-jobs-buried: {}\n\
             current-jobs-detached: {}\n\
             {}\
             job-timeouts: {}\n\
             job-disconnects: {}\n\
             job-loss-buries: {}\n\
             total-jobs: {}\n\
             total-jobs-created: {}\n\
             max-job-size: {}\n\
             current-jobs-size: {}\n\
             max-jobs-size: {}\n\
             max-put-batch: {}\n\
             max-put-batch-bytes: {}\n\
             max-reserve-batch: {}\n\
             max-reserve-batch-bytes: {}\n\
             max-delete-batch: {}\n\
             max-list-jobs: {}\n\
             accounting-drift-events: {}\n\
             current-tubes: {}\n\
             current-connections: {}\n\
             current-producers: {}\n\
             current-workers: {}\n\
             current-waiting: {}\n\
             total-connections: {}\n\
             current-sessions: {}\n\
             pid: {}\n\
             version: {}\n\
             rusage-utime: {}\n\
             rusage-stime: {}\n\
             rusage-maxrss: {}\n\
             threads: {}\n\
             threads-busy-percent: {}\n\
             engine-busy-percent: {}\n\
             threads-busy-seconds: {:.6}\n\
             engine-busy-seconds: {:.6}\n\
             current-rss-bytes: {}\n\
             mem-allocated-bytes: {}\n\
             mem-active-bytes: {}\n\
             mem-resident-bytes: {}\n\
             mem-retained-bytes: {}\n\
             uptime: {}\n\
             binlog-oldest-index: {}\n\
             binlog-current-index: {}\n\
             binlog-records-migrated: {}\n\
             binlog-records-written: 0\n\
             binlog-max-size: {}\n\
             binlog-enabled: {}\n\
             binlog-file-count: {}\n\
             binlog-total-bytes: {}\n\
             binlog-generation: {}\n\
             toast-total-bytes: {}\n\
             toast-live-bytes: {}\n\
             toast-segments: {}\n\
             toast-compactions-total: {}\n\
             toast-bodies-migrated-total: {}\n\
             toast-bodies-dropped-corrupted: {}\n\
             recovered-missing-bodies: {}\n\
             reclaimed-orphan-bodies: {}\n\
             reclaimed-stranded-bodies: {}\n\
             fd-soft-limit: {}\n\
             fd-storage-used: {}\n\
             fd-connections-used: {}\n\
             max-connections: {}\n\
             connections-refused: {}\n\
             connections-pruned: {}\n\
             conn-idle-timeout: {}\n\
             tcp-keepalive: {}\n\
             max-storage-bytes: {}\n\
             puts-refused-memory: {}\n\
             puts-refused-storage: {}\n\
             current-concurrency-keys: {}\n\
             current-schedules: {}\n\
             current-schedules-size: {}\n\
             draining: {}\n\
             id: {}\n\
             name: {}\n\
             hostname: {}\n\
             os: {}\n\
             platform: {}\n",
            self.stats.urgent_ct,
            self.ready_ct,
            self.stats.reserved_ct,
            delayed_ct,
            held_ct,
            // A group is dropped once idle, so there are few to look at.
            self.groups.values().filter(|gs| gs.is_stuck()).count(),
            self.stats.buried_ct,
            self.detached_jobs(),
            cmd_counts,
            self.stats.timeout_ct,
            self.stats.disconnect_ct,
            self.stats.loss_bury_ct,
            self.stats.total_jobs_ct,
            // Ids are handed out in order and never again, and with -b the
            // WAL keeps the high-water mark, so this outlasts a restart.
            self.next_job_id - 1,
            self.max_job_size,
            self.jobs_memory(),
            self.max_job_bytes.unwrap_or(0),
            // The batch limits, so a client can size its batches, and tell
            // a tuber with put-batch from one without (or from beanstalkd).
            protocol::MAX_PUT_BATCH,
            protocol::put_batch_bytes_limit(self.max_job_size),
            protocol::MAX_RESERVE_BATCH,
            protocol::put_batch_bytes_limit(self.max_job_size),
            MAX_DELETE_BATCH,
            MAX_LIST_JOBS,
            self.stats.accounting_drift_events,
            self.tubes.len(),
            self.conns.values().filter(|c| !c.detached).count(),
            self.conns.values().filter(|c| c.is_producer()).count(),
            self.conns.values().filter(|c| c.is_worker()).count(),
            self.stats.waiting_ct,
            self.stats.total_connections,
            self.sessions.len(),
            std::process::id(),
            Quoted(concat!("tuber ", env!("CARGO_PKG_VERSION"))),
            rusage_utime,
            rusage_stime,
            rusage_maxrss,
            threads,
            threads_busy_percent,
            engine_busy_percent,
            threads_busy.as_secs_f64(),
            self.busy.engine.as_secs_f64(),
            current_rss,
            mem_allocated,
            mem_active,
            mem_resident,
            mem_retained,
            uptime,
            binlog_oldest,
            binlog_current,
            self.wal.as_ref().map(|w| w.records_migrated()).unwrap_or(0),
            binlog_max_size,
            if self.wal.is_some() { "true" } else { "false" },
            binlog_file_count,
            binlog_total_bytes,
            self.wal.as_ref().map(|wal| wal.generation()).unwrap_or(0),
            toast_total_bytes,
            toast_live_bytes,
            toast_segments,
            toast_compactions_total,
            toast_bodies_migrated_total,
            toast_bodies_dropped_corrupted,
            self.stats.recovered_missing_bodies,
            self.stats.reclaimed_orphan_bodies,
            self.stats.reclaimed_stranded_bodies,
            // 0 is the "unknown / unlimited" sentinel throughout stats, matching
            // max-jobs-size and max-storage-bytes.
            self.fd_budget.soft_limit().unwrap_or(0),
            self.fd_budget.storage_fds(),
            self.fd_budget.connections(),
            self.fd_budget.max_connections().unwrap_or(0),
            self.fd_budget.refused(),
            self.fd_budget.pruned(),
            // Seconds; 0 is the "disabled" sentinel, consistent with the other
            // 0-means-no-limit fields above. Rounded *up* so a sub-second
            // timeout (only reachable from tests) reports 1 rather than
            // reading as disabled.
            self.fd_budget
                .idle_timeout()
                .map_or(0, |d| d.as_secs() + u64::from(d.subsec_nanos() > 0)),
            // Seconds; 0 when off.
            self.fd_budget.tcp_keepalive().map_or(0, |d| d.as_secs()),
            self.max_storage_bytes.unwrap_or(0),
            self.stats.refused_memory_ct,
            self.stats.refused_storage_ct,
            self.cons.running_keys(),
            self.schedules.len(),
            // Counted against max-jobs-size alongside current-jobs-size.
            self.schedules.bytes(),
            if self.drain_mode { "true" } else { "false" },
            Quoted(&self.instance_id),
            Quoted(self.name.as_deref().unwrap_or("")),
            Quoted(&self.hostname),
            Quoted(&self.os),
            Quoted(&self.platform),
        );
        Response::Ok(yaml.into_bytes())
    }

    fn cmd_list_tubes(&self) -> Response {
        let mut yaml = "---\n".to_string();
        for name in self.tubes.keys() {
            yaml.push_str(&format!("- {name}\n"));
        }
        Response::Ok(yaml.into_bytes())
    }

    fn cmd_list_tube_used(&self, conn_id: u64) -> Response {
        let tube = self
            .conns
            .get(&conn_id)
            .map(|c| c.use_tube.clone())
            .unwrap_or_else(|| "default".to_string());
        Response::Using(tube)
    }

    fn cmd_list_tubes_watched(&self, conn_id: u64) -> Response {
        let mut yaml = "---\n".to_string();
        if let Some(conn) = self.conns.get(&conn_id) {
            for w in conn.watched() {
                yaml.push_str(&format!("- {}\n", w.name));
            }
        }
        Response::Ok(yaml.into_bytes())
    }

    // --- Internal helpers ---

    fn conn_deadline_soon(&self, conn_id: u64, now: Instant) -> bool {
        let conn = match self.conns.get(&conn_id) {
            Some(c) => c,
            None => return false,
        };
        if conn.reserved_jobs.is_empty() {
            return false;
        }
        let margin = Duration::from_secs(1);
        // Fast path: the bound is a lower bound on every held deadline, so if
        // it is beyond the margin then nothing is near expiry and the walk can
        // be skipped entirely. The converse doesn't hold — a stale-low bound
        // still needs the scan to confirm — so this only short-circuits the
        // negative answer, which is the common one.
        if let Some(m) = conn.min_deadline
            && m > now + margin
        {
            return false;
        }
        for &job_id in &conn.reserved_jobs {
            if let Some(job) = self.jobs.get(&job_id)
                && let Some(deadline) = job.deadline_at
                && deadline <= now + margin
            {
                return true;
            }
        }
        false
    }

    fn conn_has_ready_job(&self, conn_id: u64) -> bool {
        let conn = match self.conns.get(&conn_id) {
            Some(c) => c,
            None => return false,
        };
        for w in conn.watched() {
            if let Some(tube) = self.tubes.get(&w.name) {
                if tube.is_paused() {
                    continue;
                }
                if tube.has_ready() {
                    return true;
                }
            }
        }
        false
    }

    fn find_ready_job_for_conn(&self, conn_id: u64) -> Option<u64> {
        let conn = self.conns.get(&conn_id)?;
        let mut best: Option<((u32, u64), u64)> = None; // (key, job_id)

        for w in conn.watched() {
            if let Some(tube) = self.tubes.get(&w.name) {
                if tube.is_paused() {
                    continue;
                }
                if let Some(entry) = self.find_best_unblocked_ready(tube) {
                    let (key, jid) = entry;
                    match &best {
                        None => best = Some((key, jid)),
                        Some((bk, _)) => {
                            if key < *bk {
                                best = Some((key, jid));
                            }
                        }
                    }
                }
            }
        }

        best.map(|(_, id)| id)
    }

    fn next_rng(&mut self) -> u64 {
        self.rng_state = self.rng_state.wrapping_add(1);
        let mut x = self.rng_state;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.rng_state = x;
        x
    }

    /// Weighted job selection with a caller-supplied weight function.
    /// For standard weighted mode, weight = raw tube weight.
    /// For weighted-fair mode, weight = raw weight / how long workers have
    /// lately held the tube's jobs, failures too: what a reserve costs.
    fn select_weighted_job_with(
        &mut self,
        conn_id: u64,
        weight_fn: fn(&WatchedTube, &Tube) -> f64,
    ) -> Option<u64> {
        let conn = self.conns.get(&conn_id)?;

        let mut candidates: Vec<(u64, f64)> = Vec::new();
        let mut total_weight: f64 = 0.0;

        for w in conn.watched() {
            if let Some(tube) = self.tubes.get(&w.name) {
                if tube.is_paused() || !tube.has_ready() {
                    continue;
                }
                if let Some((_, job_id)) = self.find_best_unblocked_ready(tube) {
                    let effective = weight_fn(w, tube);
                    total_weight += effective;
                    candidates.push((job_id, effective));
                }
            }
        }

        if total_weight == 0.0 {
            return None;
        }

        let x = self.next_rng();
        let r = (x as f64 / u64::MAX as f64) * total_weight;
        let mut cumulative: f64 = 0.0;
        for (job_id, weight) in &candidates {
            cumulative += weight;
            if r < cumulative {
                return Some(*job_id);
            }
        }

        candidates.last().map(|(id, _)| *id)
    }

    fn select_weighted_job(&mut self, conn_id: u64) -> Option<u64> {
        self.select_weighted_job_with(conn_id, |w, _| w.weight as f64)
    }

    fn select_weighted_fair_job(&mut self, conn_id: u64) -> Option<u64> {
        self.select_weighted_job_with(conn_id, |w, tube| {
            if tube.stat.time_reserved.samples() >= FAIR_MIN_SAMPLES {
                w.weight as f64 / tube.stat.time_reserved_ewma.max(FAIR_TIME_FLOOR)
            } else {
                w.weight as f64
            }
        })
    }

    /// Promote to ready the `aft:` jobs waiting on each of `groups` that's
    /// complete, then hand out what's ready.
    fn complete_groups<'a>(&mut self, groups: impl Iterator<Item = &'a str>) {
        let mut released = false;
        for group in groups {
            released |= self.complete_group(group);
        }
        if released {
            self.process_queue();
        }
    }

    /// Check if a group is complete and promote any waiting after-jobs to
    /// ready: whether there were any.
    fn complete_group(&mut self, group_name: &str) -> bool {
        let is_complete = self
            .groups
            .get(group_name)
            .map(|gs| gs.is_complete())
            .unwrap_or(false);

        if !is_complete {
            return false;
        }

        // Take waiting jobs out of the group
        let waiting_jobs = self
            .groups
            .get_mut(group_name)
            .map(|gs| std::mem::take(&mut gs.waiting_jobs))
            .unwrap_or_default();

        // Promote each waiting after-job to ready
        for job_id in &waiting_jobs {
            let mut promoted = None;
            if let Some(job) = self.jobs.get_mut(job_id)
                && job.state == JobState::Delayed
                && job.deadline_at.is_none()
            {
                Self::set_job_state(&mut self.cons, &mut self.rates, &mut self.state_times, job, JobState::Ready);
                promoted = Some((job.tube_name.clone(), job.ready_key()));
            }
            if let Some((tn, key)) = promoted {
                self.wal_write_group_release(*job_id);
                self.ensure_tube(&tn);
                if let Some(tube) = self.tubes.get_mut(&*tn)
                    && let Some(job) = self.jobs.get(job_id)
                {
                    tube.ready.insert(job);
                    tube.stat.held_ct = tube.stat.held_ct.saturating_sub(1);
                }
                self.ready_ct += 1;
                if key.0 < URGENT_THRESHOLD {
                    self.stats.urgent_ct += 1;
                    if let Some(tube) = self.tubes.get_mut(&*tn) {
                        tube.stat.urgent_ct += 1;
                    }
                }
            }
        }

        // Clean up idle groups
        if self
            .groups
            .get(group_name)
            .map(|gs| gs.is_idle())
            .unwrap_or(false)
            && let Some(gs) = self.groups.remove(group_name)
        {
            for after in gs.waits_on.keys() {
                self.unlink_group_wait(group_name, after);
            }
        }

        !waiting_jobs.is_empty()
    }

    /// Try to match waiting connections with ready jobs.
    fn process_queue(&mut self) {
        let now = Instant::now();

        // First pass: collect indices of timed-out waiters
        let mut timed_out_indices = Vec::new();

        for (i, waiter) in self.waiters.iter().enumerate() {
            if let Some(deadline) = waiter.deadline
                && now >= deadline
            {
                timed_out_indices.push(i);
            }
        }

        let mut timed_out = Vec::new();
        for &i in timed_out_indices.iter().rev() {
            timed_out.push(self.remove_waiter_at(i));
        }

        for waiter in timed_out {
            self.deliver_waiter_failure(waiter, now);
        }

        // With no job ready anywhere, none can be served: don't walk every
        // tube a parked reserve watches, which the tick would do each time.
        if self.ready_ct == 0 {
            return;
        }

        // Second pass: fulfill waiters, the longest-waiting first, as long
        // as one can be served. Only tubes a reserve is parked on are
        // searched, and each tube once per waiter served, not every tube on
        // the server.
        self.serve_waiters(None);
    }

    /// Serve parked reserves, the earliest-parked first, while one can be.
    /// With `only`, just those watching that tube: a put made a job ready
    /// there, so only they can take it, and everything else was served or
    /// couldn't be before the put.
    fn serve_waiters(&mut self, only: Option<&str>) {
        while let Some((tube_name, seq)) = self.oldest_servable_waiter(only) {
            let Ok(i) = self.waiters.binary_search_by_key(&seq, |w| w.seq) else {
                // Not parked any more. Can't happen while a connection's
                // watches stay put during its wait, but don't spin on it.
                Self::unlist_waiter(&mut self.tubes, &mut self.waited_tubes, &tube_name, seq);
                continue;
            };
            if !self.serve_waiter(i) {
                break;
            }
        }
    }

    /// Of the tubes some reserve is parked on (or just `only`), those with a
    /// job one could take now; the earliest-parked reserve watching any of
    /// them, and the tube that named it. That reserve came before every
    /// other one able to take a job, so it is served next.
    fn oldest_servable_waiter(&self, only: Option<&str>) -> Option<(Arc<str>, u64)> {
        match only {
            Some(name) => self.oldest_servable_waiter_in(self.waited_tubes.get(name)),
            None => self.oldest_servable_waiter_in(&self.waited_tubes),
        }
    }

    /// [`ServerState::oldest_servable_waiter`] over the tubes `names`.
    fn oldest_servable_waiter_in<'a>(
        &'a self,
        names: impl IntoIterator<Item = &'a Arc<str>>,
    ) -> Option<(Arc<str>, u64)> {
        let mut oldest: Option<(&Arc<str>, u64)> = None;
        for name in names {
            let Some(tube) = self.tubes.get(&**name) else {
                continue;
            };
            let Some(&seq) = tube.waiters.first() else {
                continue;
            };
            // A tube whose first reserve is the one already found has
            // nothing to add.
            if oldest.is_some_and(|(_, o)| o <= seq)
                || tube.is_paused()
                || self.find_best_unblocked_ready(tube).is_none()
            {
                continue;
            }
            oldest = Some((name, seq));
        }
        oldest.map(|(name, seq)| (Arc::clone(name), seq))
    }

    /// Hand the parked reserve at `i` its job, or its batch. False when its
    /// reserve mode finds nothing for it after all (a weighted pick can land
    /// on a tube with no job), leaving it parked.
    fn serve_waiter(&mut self, i: usize) -> bool {
        let conn_id = self.waiters[i].conn_id;
        let Some(job_id) = self.find_job_for_waiting_conn(conn_id) else {
            return false;
        };
        let waiter = self.remove_waiter_at(i);
        match waiter.batch_count {
            // Batch waiter: drain up to `count` ready jobs now. A job was
            // just confirmed available, so the batch is normally non-empty;
            // the only way back to empty is a body-store read failure, which
            // surfaces as INTERNAL_ERROR (mirroring the single-waiter path).
            Some(count) => {
                let resp = self.collect_batch(conn_id, count);
                self.reply_to_waiter(waiter.reply_tx, resp);
            }
            None => {
                let resp = self.do_reserve(conn_id, job_id);
                self.reply_to_waiter(waiter.reply_tx, resp);
            }
        }
        true
    }

    /// Same as find_ready_job_for_conn but uses inner state directly.
    fn find_ready_job_for_conn_inner(&self, conn_id: u64) -> Option<u64> {
        let conn = self.conns.get(&conn_id)?;
        let mut best: Option<((u32, u64), u64)> = None;

        for w in conn.watched() {
            if let Some(tube) = self.tubes.get(&w.name) {
                if tube.is_paused() {
                    continue;
                }
                if let Some(entry) = self.find_best_unblocked_ready(tube) {
                    let (key, jid) = entry;
                    match &best {
                        None => best = Some((key, jid)),
                        Some((bk, _)) => {
                            if key < *bk {
                                best = Some((key, jid));
                            }
                        }
                    }
                }
            }
        }

        best.map(|(_, id)| id)
    }

    /// Find a job for a waiting connection, respecting its reserve mode.
    fn find_job_for_waiting_conn(&mut self, conn_id: u64) -> Option<u64> {
        let mode = self.conns.get(&conn_id)?.reserve_mode;
        match mode {
            ReserveMode::Weighted => self.select_weighted_job(conn_id),
            ReserveMode::WeightedFair => self.select_weighted_fair_job(conn_id),
            ReserveMode::Fifo => self.find_ready_job_for_conn_inner(conn_id),
        }
    }

    fn add_waiter(
        &mut self,
        conn_id: u64,
        reply_tx: oneshot::Sender<Response>,
        deadline: Option<Instant>,
        batch_count: Option<u32>,
    ) {
        self.stats.waiting_ct += 1;
        let seq = self.next_waiter_seq;
        self.next_waiter_seq += 1;
        if let Some(conn) = self.conns.get(&conn_id) {
            for w in conn.watched() {
                if let Some(tube) = self.tubes.get_mut(&w.name) {
                    tube.waiters.insert(seq);
                    if !self.waited_tubes.contains(&*tube.name) {
                        self.waited_tubes.insert(Arc::clone(&tube.name));
                    }
                }
            }
        }
        self.waiters.push(WaitingReserve {
            seq,
            conn_id,
            reply_tx,
            deadline,
            batch_count,
        });
    }

    /// Deliver the "no job for you" reply to a waiter being removed without a
    /// job. DEADLINE_SOON takes priority for everyone: it's an out-of-band
    /// interrupt telling the connection to service its about-to-expire reserved
    /// job, not an answer to the reserve, so a batch waiter gets it too (mirrors
    /// `reserve-with-timeout`). Otherwise batch waiters get an empty
    /// `RESERVED_BATCH 0` and single waiters get TIMED_OUT.
    fn deliver_waiter_failure(&self, waiter: WaitingReserve, now: Instant) {
        let resp = if self.conn_deadline_soon(waiter.conn_id, now) {
            Response::DeadlineSoon
        } else if waiter.batch_count.is_some() {
            Response::ReservedBatch { jobs: Vec::new(), more: false }
        } else {
            Response::TimedOut
        };
        let _ = waiter.reply_tx.send(resp);
    }

    /// Reserve up to `count` ready jobs for `conn_id`, respecting watched tubes
    /// and reserve mode. Replies `ReservedBatch` with whatever is immediately
    /// available (may be fewer than `count`, possibly none), or
    /// `INTERNAL_ERROR` if the first job's body can't be read, so that batch
    /// clients don't mistake a fault for an empty queue. (Parking would only
    /// retry it.) A later job that can't be read ends the batch. Either way
    /// do_reserve buries it, as for a single `reserve`.
    ///
    /// Stops too at the job whose body would take the reply past
    /// `put_batch_bytes_limit`, leaving it ready: the reply is built in
    /// memory, where nothing else bounds it. The first job always goes, since
    /// one from before `--max-job-size` was lowered can be over the limit by
    /// itself. A connection with `reserve-meta on` is told (`more`).
    ///
    /// Shared by the non-blocking `reserve-batch` path and blocking
    /// batch-waiter fulfilment.
    fn collect_batch(&mut self, conn_id: u64, count: u32) -> Response {
        let limit = u64::from(protocol::put_batch_bytes_limit(self.max_job_size));
        let mut bytes = 0;
        let mut jobs: Vec<ReservedJob> = Vec::new();
        let mut more = false;
        for _ in 0..count {
            let Some(jid) = self.find_next_ready_job(conn_id) else {
                break;
            };
            bytes += self.jobs.get(&jid).map_or(0, |job| self.body_len(job));
            if bytes > limit && !jobs.is_empty() {
                more = self.conns.get(&conn_id).is_some_and(|c| c.reserve_meta);
                break;
            }
            match self.do_reserve(conn_id, jid) {
                Response::Reserved { id, body, meta } => {
                    self.stats.op_ct[OP_RESERVE] += 1;
                    jobs.push(ReservedJob { id, body, meta });
                }
                Response::InternalError if jobs.is_empty() => return Response::InternalError,
                // Any other non-Reserved result means the job is no longer
                // reservable, so just stop draining and return what we have.
                _ => break,
            }
        }
        Response::ReservedBatch { jobs, more }
    }

    /// Pop the waiter at `i`, decrement the global waiting count and take it
    /// off each tube it watches. Keeps the `waiters` vec, the tubes' lists
    /// and stats strictly in sync.
    fn remove_waiter_at(&mut self, i: usize) -> WaitingReserve {
        let waiter = self.waiters.remove(i);
        self.stats.waiting_ct = self.stats.waiting_ct.saturating_sub(1);
        if let Some(conn) = self.conns.get(&waiter.conn_id) {
            for w in conn.watched() {
                Self::unlist_waiter(&mut self.tubes, &mut self.waited_tubes, &w.name, waiter.seq);
            }
        }
        waiter
    }

    /// Take parked reserve `seq` off `tube_name`'s list. A field-level
    /// helper, so callers iterating a connection's watches can use it.
    fn unlist_waiter(
        tubes: &mut HashMap<String, Tube>,
        waited_tubes: &mut HashSet<Arc<str>>,
        tube_name: &str,
        seq: u64,
    ) {
        match tubes.get_mut(tube_name) {
            Some(tube) => {
                tube.waiters.remove(&seq);
                if tube.waiters.is_empty() {
                    waited_tubes.remove(tube_name);
                }
            }
            None => {
                waited_tubes.remove(tube_name);
            }
        }
    }

    /// The client hung up, or half-closed, while parked. End the wait the way
    /// beanstalkd does, with the reserve's empty answer — TIMED_OUT, or
    /// `RESERVED_BATCH 0` for a batch — since a half-closed client can still
    /// read it. A no-op once the reserve has been answered: commands from one
    /// connection arrive in order, so a job handed over before the hang-up is
    /// replied to normally, and goes back to ready on the disconnect if the
    /// client really has gone.
    fn end_wait(&mut self, conn_id: u64) {
        if let Some(i) = self.waiters.iter().position(|w| w.conn_id == conn_id) {
            let waiter = self.remove_waiter_at(i);
            let resp = if waiter.batch_count.is_some() {
                Response::ReservedBatch { jobs: Vec::new(), more: false }
            } else {
                Response::TimedOut
            };
            let _ = waiter.reply_tx.send(resp);
        }
    }

    fn remove_waiter(&mut self, conn_id: u64) {
        self.answer_waiter(conn_id, || Response::TimedOut);
    }

    /// End `conn_id`'s parked reserve, if it has one, with `resp`.
    fn answer_waiter(&mut self, conn_id: u64, resp: impl Fn() -> Response) {
        let mut i = 0;
        while i < self.waiters.len() {
            if self.waiters[i].conn_id == conn_id {
                let waiter = self.remove_waiter_at(i);
                let _ = waiter.reply_tx.send(resp());
            } else {
                i += 1;
            }
        }
    }

    // --- WAL helpers ---

    /// Current priority of a job, or 0 if the job is gone.
    /// Used by WAL state-change writes where the priority is not being changed.
    fn job_pri(&self, id: u64) -> u32 {
        self.jobs.get(&id).map_or(0, |j| j.priority)
    }

    /// True iff the WAL has buffered writes since its last successful sync.
    /// Drives the engine's group-commit decisions; see the `serve` loop banner.
    fn wal_is_dirty(&self) -> bool {
        self.wal.as_ref().is_some_and(|w| w.is_dirty())
    }

    /// True iff the WAL is configured for strict durability (sync_interval
    /// == 0). Computed once per recv arm; threaded into `dispatch_command`
    /// to decide Pending vs Immediate without re-reading state.
    fn wal_is_strict(&self) -> bool {
        self.wal
            .as_ref()
            .is_some_and(|w| w.sync_interval().is_zero())
    }

    /// Deliver a woken waiter's reply. In strict durability mode the ack is
    /// parked in `deferred_replies` so the engine loop releases it only after
    /// the fsync that persists the reserve — otherwise a crash could leave the
    /// consumer holding a `RESERVED` job that never reached the WAL. In relaxed
    /// mode the reply goes out immediately, as before.
    fn reply_to_waiter(&mut self, reply_tx: oneshot::Sender<Response>, resp: Response) {
        if self.wal_is_strict() {
            self.deferred_replies.push((reply_tx, resp));
        } else {
            let _ = reply_tx.send(resp);
        }
    }

    /// fsync TOAST then WAL. Drops the WAL on error (`fail_wal`); the engine
    /// keeps serving existing jobs from memory but refuses new puts.
    ///
    /// Returns `false` iff the WAL has failed — in this fsync, or in a write
    /// earlier in the batch. In strict mode the caller must not ack the
    /// batch's writes as success on a `false` return: their durability
    /// contract (ack ⇒ durable) was violated, so they get `INTERNAL_ERROR`
    /// instead. A no-op sync on a clean WAL, or with persistence never
    /// configured, returns `true`.
    #[must_use]
    fn sync_wal(&mut self) -> bool {
        if let Some(wal) = self.wal.as_mut() {
            match wal.sync() {
                // Every delete written so far is durable: their bodies can go.
                Ok(()) => {
                    if let Some(bs) = &self.body_store {
                        bs.delete_many(&std::mem::take(&mut self.bodies_to_free));
                    }
                    self.publish_manifest();
                }
                Err(e) => self.fail_wal("sync", e),
            }
        }
        !self.wal_failed
    }

    /// Publish to `hub` what's durable now and after every sync, for a
    /// standby's sender.
    fn attach_mirror(&mut self, hub: Arc<crate::mirror::Hub>) {
        self.mirror = Some(hub);
        self.publish_manifest();
    }

    /// Publish to a standby's sender what's durable now, if there is one
    /// and it has moved ([`crate::mirror::Manifest`]). The WAL's part is
    /// read first, then TOAST's: what makes the directory it describes one
    /// a crash could have left. On the engine's thread, so no delete is
    /// synced, and no body freed, between the two.
    fn publish_manifest(&self) {
        let (Some(hub), Some(wal)) = (&self.mirror, &self.wal) else {
            return;
        };
        let wal_part = wal.durable_segments();
        let toast = (self.body_store.as_ref())
            .map(|bs| bs.durable_segments())
            .unwrap_or_default();
        hub.publish(wal.generation(), wal_part, toast);
    }

    /// Take back a put answered INTERNAL_ERROR because its WAL record failed,
    /// as if it had never been made: out of its queue or group, and away from
    /// a worker woken by it in the same strict-mode batch, whose reply is
    /// INTERNAL_ERROR too. Unlike a delete it starts no `idp:` cooldown and
    /// counts no delete. The id isn't reused: the record may be on disk yet,
    /// and a restart may bring the job back, which is why a client should
    /// retry such a put with an `idp:` key.
    fn unput(&mut self, id: u64) {
        let Some(d) = self.detach_job(id, None) else {
            return;
        };
        self.stats.total_jobs_ct = self.stats.total_jobs_ct.saturating_sub(1);
        if let Some(tube) = self.tubes.get_mut(&*d.tube_name) {
            tube.stat.total_jobs_ct = tube.stat.total_jobs_ct.saturating_sub(1);
        }
        self.remove_detached(id, &d);
    }

    /// Drop the WAL after an I/O error, then exit, in a server. The fd isn't
    /// retried: after a failed fsync the kernel may have discarded the dirty
    /// pages, so a later fsync on it can report success falsely. Nothing
    /// written since the last sync can be trusted, so a server ends as a
    /// crash would and restarts from what's on disk, as PostgreSQL does.
    /// Where nothing serves, the state refuses puts instead.
    fn fail_wal(&mut self, op: &str, e: io::Error) {
        if self.exit_on_wal_failure.is_some() {
            tracing::error!(
                "WAL {op} error: {e}; exiting with status {EXIT_WAL_FAILED} to recover \
                 from what's on disk"
            );
        } else {
            tracing::error!("WAL {op} error: {e}; persistence lost, refusing puts until restart");
        }
        // Strict mode: nothing in the buffer was acked, and the batch is
        // about to be answered INTERNAL_ERROR, or not at all, so keep it off
        // the disk. Relaxed mode: the buffer holds acked writes, deletes
        // among them, so the drop still flushes it, as far as the fd allows:
        // a deleted job needn't run again after the restart.
        if let Some(wal) = self.wal.take()
            && wal.sync_interval().is_zero()
        {
            wal.abandon();
        }
        self.wal_failed = true;
        if let Some(exit) = self.exit_on_wal_failure {
            exit();
        }
    }

    /// True iff the WAL is dirty AND its sync-staleness SLA has elapsed.
    /// Tick-branch backstop predicate; reads the WAL exactly once.
    fn wal_sync_due(&self) -> bool {
        let Some(wal) = self.wal.as_ref() else { return false };
        if !wal.is_dirty() {
            return false;
        }
        let interval = wal.sync_interval();
        interval.is_zero() || wal.last_sync_elapsed() >= interval
    }

    fn wal_write_put(&mut self, job_id: u64) {
        // `write_put` changes only the job's WAL bookkeeping, nothing the
        // job map's accounting counts, so the job is written in place.
        if let (Some(wal), Some(job)) = (self.wal.as_mut(), self.jobs.get_mut(&job_id))
            && let Err(e) = wal.write_put(job)
        {
            self.fail_wal("write_put", e);
        }
    }

    /// A new `Bury::at`: the time now, or just after the last bury's if
    /// the clock has gone back since, so buried jobs always sort in the order
    /// they were buried.
    fn next_buried_at(&mut self) -> u64 {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        self.last_buried_at = (now.as_nanos() as u64).max(self.last_buried_at + 1);
        self.last_buried_at
    }

    /// Journal an `aft:` job's release by its group as a change to Ready, so
    /// a restart doesn't hold it again (see `held_by_group`).
    fn wal_write_group_release(&mut self, job_id: u64) {
        let Some(job) = self.jobs.get(&job_id) else {
            return;
        };
        let (pri, delay) = (job.priority, job.delay);
        self.record_state_change(
            job_id,
            Some(JobState::Ready),
            pri,
            delay,
            0,
            StateChangeReason::None,
        );
    }

    /// Count a job's change to `state`, `None` for a delete, in its own
    /// counters, and journal it.
    fn record_state_change(
        &mut self,
        job_id: u64,
        state: Option<JobState>,
        pri: u32,
        delay: Duration,
        expiry_epoch_secs: u64,
        reason: StateChangeReason,
    ) {
        self.record_change(
            job_id,
            StateChange {
                new_state: state,
                new_priority: pri,
                new_delay_nanos: delay.as_nanos().min(u64::MAX as u128) as u64,
                expiry_epoch_secs,
                reason,
                ..StateChange::default()
            },
        );
    }

    /// [`ServerState::record_state_change`], for one that says more. The WAL
    /// fills in what it takes from the job (`Wal::write_change`).
    fn record_change(&mut self, job_id: u64, change: StateChange) {
        let Some(job) = self.jobs.get_mut(&job_id) else {
            return;
        };
        if let Some(state) = change.new_state {
            job.count_change(state, change.reason);
        }
        if let Some(wal) = self.wal.as_mut()
            && let Err(e) = wal.write_change(job, change)
        {
            self.fail_wal("write_state_change", e);
        }
    }

}

/// A text field of a stats reply, as a double-quoted YAML string, so that a
/// YAML reader keeps it a string: bare, `12345` reads as a number, `yes` as a
/// boolean, `2026-12-09` as a date. Empty is `""`. A character that would need
/// an escape, or that a YAML reader refuses or reads differently, goes out as
/// `?` (`unquotable`), so a reply holds no escapes: what's between the quotes
/// is the value, and a reader that strips them reads it right.
struct Quoted<'a>(&'a str);

/// A character `Quoted` sends as `?`, and `--name` refuses (`cli::parse_name`):
/// `"` and `\`, which a double-quoted string would have to escape; a control
/// character, which could end the line (U+0085 is a YAML 1.1 line break, and
/// Psych folds it to a space); U+FFFE and U+FFFF, which Psych and PyYAML
/// refuse, failing the whole reply; U+2028 and U+2029, line breaks in YAML
/// 1.1; and U+FEFF, a byte order mark, which YAML 1.2 doesn't allow inside a
/// document. Names and keys can't hold any of them
/// (`protocol::is_valid_name_byte`), so only `uname()` or a name set in code
/// reaches the `?`.
pub(crate) fn unquotable(c: char) -> bool {
    c.is_control()
        || matches!(
            c,
            '"' | '\\' | '\u{2028}' | '\u{2029}' | '\u{feff}' | '\u{fffe}' | '\u{ffff}'
        )
}

impl std::fmt::Display for Quoted<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        use std::fmt::Write;
        f.write_char('"')?;
        for c in self.0.chars() {
            f.write_char(if unquotable(c) { '?' } else { c })?;
        }
        f.write_char('"')
    }
}

/// Parse a human-readable byte count (`1g`, `500M`, `100k`, or raw bytes) into u64.
/// Case-insensitive. Trailing `B` accepted (`2GB`, `500MB`). No decimals.
/// Live resident set size of this process, in bytes. Linux exposes resident
/// pages as field 2 of `/proc/self/statm`; on other platforms we have no cheap
/// live RSS, so the caller falls back to jemalloc's resident estimate.
#[cfg(target_os = "linux")]
fn current_rss_bytes() -> Option<u64> {
    let statm = std::fs::read_to_string("/proc/self/statm").ok()?;
    let resident_pages: u64 = statm.split_whitespace().nth(1)?.parse().ok()?;
    let page_size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    (page_size > 0).then(|| resident_pages * page_size as u64)
}

#[cfg(not(target_os = "linux"))]
fn current_rss_bytes() -> Option<u64> {
    None
}

pub fn parse_bytes(s: &str) -> Result<u64, String> {
    let s = s.trim();
    if s.is_empty() {
        return Err("empty byte count".to_string());
    }
    // Strip an optional trailing "B" / "b" (e.g. "2GB").
    let s_no_b = s.strip_suffix(['B', 'b']).unwrap_or(s);
    let (num_part, multiplier): (&str, u64) = match s_no_b.chars().last() {
        Some('k' | 'K') => (&s_no_b[..s_no_b.len() - 1], 1024),
        Some('m' | 'M') => (&s_no_b[..s_no_b.len() - 1], 1024 * 1024),
        Some('g' | 'G') => (&s_no_b[..s_no_b.len() - 1], 1024 * 1024 * 1024),
        Some('t' | 'T') => (&s_no_b[..s_no_b.len() - 1], 1024u64.pow(4)),
        _ => (s_no_b, 1),
    };
    let n: u64 = num_part
        .trim()
        .parse()
        .map_err(|e| format!("invalid byte count {s:?}: {e}"))?;
    n.checked_mul(multiplier)
        .ok_or_else(|| format!("byte count {s:?} overflows u64"))
}

/// Everything [`build_state`] needs, bundled so the CLI entry point and the
/// test-only `run_with_listener*` variants name their knobs at the call site
/// rather than lining up eight positional arguments.
struct StateConfig<'a> {
    max_job_size: u32,
    max_job_bytes: Option<u64>,
    max_storage_bytes: Option<u64>,
    wal_dir: Option<&'a Path>,
    sync_interval: Duration,
    migrate_wal: bool,
    wal_skip_corrupt: bool,
    /// Make a directory that isn't a primary's one, though nobody has asked by
    /// a `request` in it: for `tuber check`, which works on a copy.
    promote: bool,
    /// The WAL version to write (`--wal-format`).
    wal_format: u32,
    loss_policy: LossPolicy,
    name: Option<String>,
    fd_budget: Arc<FdBudget>,
    status: Arc<Status>,
    mirror: Option<Arc<crate::mirror::Hub>>,
    segment_sizes: SegmentSizes,
}

/// How big WAL and TOAST segments grow before the next is started. Smaller
/// in tests, so a short workload rotates, compacts and collects them.
#[derive(Clone, Copy, Debug)]
struct SegmentSizes {
    wal: usize,
    toast: u64,
    /// [`crate::wal::WalConfig::fill`].
    wal_fill: usize,
    /// Strict mode's zeros ahead of the bodies in TOAST.
    toast_fill: crate::body_store::Fill,
}

impl Default for SegmentSizes {
    fn default() -> Self {
        SegmentSizes {
            wal: crate::wal::DEFAULT_MAX_FILE_SIZE,
            toast: crate::body_store::DEFAULT_SEGMENT_SIZE,
            wal_fill: crate::wal::DEFAULT_FILL,
            toast_fill: crate::body_store::DEFAULT_FILL,
        }
    }
}

impl Default for StateConfig<'_> {
    /// In-memory and unbudgeted — what the `run_with_listener*`
    /// variants all start from, so each one spells out only the knob it
    /// exists to exercise and a new field costs one edit here instead of
    /// one per call site.
    fn default() -> Self {
        StateConfig {
            max_job_size: crate::job::JOB_DATA_SIZE_LIMIT_DEFAULT,
            max_job_bytes: None,
            max_storage_bytes: None,
            wal_dir: None,
            sync_interval: crate::wal::DEFAULT_SYNC_INTERVAL,
            migrate_wal: false,
            wal_skip_corrupt: false,
            promote: false,
            wal_format: crate::wal::WAL_VERSION,
            loss_policy: LossPolicy::default(),
            name: None,
            // `Some(0)` is the unlimited sentinel: tests must not inherit
            // the host's `ulimit -n` as a connection ceiling.
            fd_budget: Arc::new(FdBudget::new(Some(0))),
            status: Arc::default(),
            mirror: None,
            segment_sizes: SegmentSizes::default(),
        }
    }
}

/// The settings of the start [`check_startup`] runs: those of a server's
/// that change what startup does.
pub struct CheckConfig<'a> {
    pub dir: &'a Path,
    pub max_job_size: u32,
    /// `--max-jobs-size`: over it, a start serves but refuses puts.
    pub max_job_bytes: Option<u64>,
    pub migrate_wal: bool,
    pub wal_skip_corrupt: bool,
    pub promote: bool,
    pub wal_format: u32,
}

/// What a start on a WAL directory gave, for `tuber check`.
#[derive(Debug)]
pub struct StartupCheck {
    /// What WAL replay and opening TOAST did to segments, in order.
    pub changes: Vec<crate::wal::StartupChange>,
    pub jobs: usize,
    /// As `stats` counts them.
    pub ready: u64,
    pub reserved: u64,
    pub delayed: u64,
    pub held: u64,
    pub buried: u64,
    pub cooldowns: usize,
    pub tubes: usize,
    pub schedule_owners: usize,
    pub schedule_entries: usize,
    /// What all of these are charged against `--max-jobs-size`.
    pub memory: u64,
    /// Jobs dropped because TOAST lacks their bodies, or holds others.
    pub missing_bodies: u64,
    /// TOAST bodies dropped: of jobs the WAL saw deleted, then of no job.
    pub orphan_bodies: u64,
    pub stranded_bodies: u64,
}

/// Start on `cfg.dir` as `tuber server -b` would, up to serving, and say
/// what that gave. The directory is changed as a start changes it, so
/// `tuber check` runs this on a copy. An error is what the server would
/// stop with.
pub fn check_startup(cfg: CheckConfig<'_>) -> io::Result<StartupCheck> {
    let state = build_state(StateConfig {
        max_job_size: cfg.max_job_size,
        max_job_bytes: cfg.max_job_bytes,
        // Only puts are refused for disk: a start never is.
        max_storage_bytes: Some(u64::MAX),
        wal_dir: Some(cfg.dir),
        migrate_wal: cfg.migrate_wal,
        wal_skip_corrupt: cfg.wal_skip_corrupt,
        promote: cfg.promote,
        wal_format: cfg.wal_format,
        ..StateConfig::default()
    })?;
    let mut changes = Vec::new();
    if let Some(wal) = &state.wal {
        changes.extend_from_slice(wal.startup_changes());
    }
    if let Some(body_store) = &state.body_store {
        changes.extend_from_slice(body_store.startup_changes());
    }
    Ok(StartupCheck {
        changes,
        jobs: state.jobs.len(),
        ready: state.ready_ct,
        reserved: state.stats.reserved_ct,
        delayed: state.tubes.values().map(|t| t.delay.len() as u64).sum(),
        held: state.tubes.values().map(|t| t.stat.held_ct).sum(),
        buried: state.stats.buried_ct,
        cooldowns: state.cooldown_expiry.len(),
        tubes: state.tubes.len(),
        schedule_owners: state.schedules.owners().count(),
        schedule_entries: state.schedules.len(),
        memory: state.memory_in_use(),
        missing_bodies: state.stats.recovered_missing_bodies,
        orphan_bodies: state.stats.reclaimed_orphan_bodies,
        stranded_bodies: state.stats.reclaimed_stranded_bodies,
    })
}

/// Build ServerState, replaying the WAL if `wal_dir` is set.
///
/// On a large binlog this can take seconds to minutes and allocate
/// proportional RAM. Callers that care about TCP readiness (e.g. [`run`])
/// must complete this step *before* binding the listener, so the accept
/// port only becomes reachable once the server is genuinely able to serve
/// commands.
fn build_state(cfg: StateConfig<'_>) -> io::Result<ServerState> {
    let StateConfig {
        max_job_size,
        max_job_bytes,
        max_storage_bytes,
        wal_dir,
        sync_interval,
        migrate_wal,
        wal_skip_corrupt,
        promote,
        wal_format,
        loss_policy,
        name,
        fd_budget,
        status,
        mirror,
        segment_sizes,
    } = cfg;
    let progress = status.progress.clone();
    let mut state = ServerState::new(
        max_job_size,
        max_job_bytes,
        max_storage_bytes,
        name,
        fd_budget,
    );
    state.loss_policy = loss_policy;
    state.status = status;

    if let Some(dir) = wal_dir {
        // Persistence requires an explicit disk budget. Without one, TOAST
        // grows unbounded and the operator typically realises only after
        // the disk fills — exactly the footgun the design doc set out to
        // avoid. Refuse to start with a clear pointer at the missing flag.
        if max_storage_bytes.is_none() {
            return Err(io::Error::other(
                "--binlog-dir requires --max-storage-bytes (env TUBER_MAX_STORAGE_BYTES). \
                 Pick a number you'd be comfortable having entirely consumed by the queue \
                 — Tuber will return OUT_OF_STORAGE on puts once the projected WAL+TOAST \
                 footprint would exceed it. Suggested starting point: 80% of the volume.",
            ));
        }

        // Open the WAL first so we can peek at file format versions before
        // doing any TOAST/body-store work — that way a refusal returns
        // cleanly with no on-disk side effects. Opening it refuses a segment
        // a newer tuber wrote (`wal::NewerFormat`): a rollback mustn't take
        // it for damage.
        //
        // Before that, a directory that isn't a primary's is refused, or if
        // it's to be promoted made what its `mirror` file says it is.
        let lock = crate::wal::DirLock::take(dir)?;
        let mut promotion =
            crate::standby::Promotion::begin(dir, promote, wal_skip_corrupt, &lock)?;
        let wal_skip_corrupt = promotion
            .as_ref()
            .map_or(wal_skip_corrupt, |p| p.skip_corrupt);
        let mut wal = Wal::open_locked(
            dir,
            crate::wal::WalConfig {
                max_file_size: Some(segment_sizes.wal),
                sync_interval,
                skip_corrupt: wal_skip_corrupt,
                format: wal_format,
                fill: segment_sizes.wal_fill,
            },
            lock,
        )?;
        wal.set_progress(progress.clone());
        if let Some(promotion) = &mut promotion {
            wal.add_startup_changes(promotion.take_changes());
        }

        // Legacy-format gate: pre-v5 records carry inline bodies that the
        // replay path lifts into the body store. We refuse to migrate
        // silently — operators who haven't reasoned about the upgrade
        // should hit a clear stop sign before any data is touched. Only
        // the newest segment counts: a current-version one means an
        // earlier start already had --migrate-wal, and older segments
        // linger until compaction or GC empties them.
        let legacy_version = wal
            .format_versions()?
            .filter(|vs| vs.newest < wal.format())
            .map(|vs| vs.min());
        if let Some(min_version) = legacy_version {
            if !migrate_wal {
                let what = if min_version < 5 {
                    "Re-run with --migrate-wal to convert (small inline bodies stay \
                     inline; large bodies are promoted into TOAST)."
                } else {
                    "Re-run with --migrate-wal to upgrade. No records are rewritten, \
                     but older tuber versions can't read the files this one writes."
                };
                return Err(io::Error::other(format!(
                    "WAL contains v{min_version} records, but this binary writes \
                     v{}. {what} Back up {} first if you want a rollback option.",
                    wal.format(),
                    dir.display(),
                )));
            }
            tracing::info!(
                "WAL legacy format detected (v{} → v{}); migrating via --migrate-wal",
                min_version,
                wal.format(),
            );
        }

        // What's refused above leaves a standby's copy one still. From here
        // the start writes.
        if let Some(promotion) = &mut promotion {
            promotion.starting(wal.generation())?;
        }
        // Before anything is published for a standby, which copies it.
        if let Some(hub) = &mirror {
            hub.set_id(crate::standby::DirId::of(dir)?);
        }

        // Body store sits next to the WAL in `<dir>/toast/`. Open it after
        // the version check so any v5 `BodyId` references in WAL records
        // can resolve during replay. The directory is created on demand —
        // existing operators upgrading without TOAST data see an empty
        // index, which is correct.
        //
        // The WAL's TOAST recovery point decides how much of the newest
        // segment a crash could have torn; damage before it stops startup
        // as in an older segment. Once open, the body store's end is the
        // point the new WAL segment opens with, superseding the old mark.
        let toast_dir = dir.join("toast");
        tracing::info!("TOAST: scanning body store at {:?}", toast_dir);
        //
        // A WAL that would have a mark had TOAST ever been fsynced, and has
        // none, says that too: nothing in TOAST is known to be on disk.
        let mut recovery_point = wal.read_toast_mark();
        if recovery_point.is_none()
            && let Some(versions) = wal.format_versions()?
            && versions.min() >= crate::wal::WAL_VERSION_TOAST_MARKS
        {
            recovery_point = Some(crate::body_store::DurablePoint::START);
        }
        let mut body_store = BodyStore::open_with_progress(
            &toast_dir,
            segment_sizes.toast,
            wal_skip_corrupt,
            recovery_point,
            &progress,
        )?;
        if sync_interval.is_zero() {
            body_store = body_store.with_fill(segment_sizes.toast_fill);
        }
        let body_store = Arc::new(body_store);
        wal.set_toast_mark(body_store.synced_point());
        // Before replay, which checks the newest segment's jobs have their
        // bodies, and so that every WAL fsync from here is preceded by a
        // TOAST fsync: the durability invariant for v5 records.
        wal.set_body_store(Arc::clone(&body_store));

        let on_disk = wal.total_disk_bytes();

        tracing::info!(
            "WAL: replaying {} segments / {} from {:?} (not yet accepting connections)",
            wal.file_count(),
            crate::wal::format_bytes(on_disk),
            dir,
        );
        let (mut jobs, next_id, tombstones, orphan_bodies) = wal.replay()?;
        progress.set("restoring jobs");
        let replayed_schedules = wal.take_replayed_schedules();
        let job_count = jobs.len();
        let tombstone_count = tombstones.len();

        // Drop TOAST index entries for bodies whose owning job the WAL
        // replay saw deleted. Routine, not a crash signal: runtime
        // `BodyStore::delete` is index-only — the bytes stay in the
        // segment until compaction rewrites it — and `BodyStore::open`
        // rebuilds the index by scanning those segments, so every
        // deleted-but-uncompacted body comes back looking live. This
        // pass re-kills the ones the retained WAL still names; the rest
        // fall to the stranded sweep below. Only the counters differ —
        // both are unreferenced bodies, so `orphan_segs` is handed to
        // that sweep and the two share one compaction step. It counts
        // the bodies it finds, not the deletes: a WAL segment outlives
        // the TOAST segments its jobs' bodies were in, so many of the
        // deletes it names are of bodies compaction already removed.
        let mut orphan_segs = std::collections::HashSet::new();
        if !orphan_bodies.is_empty() {
            let dropped;
            (dropped, orphan_segs) = body_store.delete_many_tracking_segments(&orphan_bodies);
            state.stats.reclaimed_orphan_bodies = dropped;
            if dropped > 0 {
                tracing::info!(
                    "TOAST: dropped {dropped} bodies of jobs the WAL replay saw deleted"
                );
            }
        }

        // Migrate inline bodies recovered from pre-v5 WAL records into
        // the body store, but only for bodies large enough to belong
        // there. v5 records replay as External (len=0) and skip the
        // guard; v3/v4 small bodies stay inline.
        let mut migrated = 0u64;
        for job in jobs.values_mut() {
            if job.body.len() > crate::job::HEAP_INLINE_MAX
                && let Some(bytes) = job.body.take_inline()
            {
                let (body_id, crc) = body_store.write_body_with_crc(&bytes)?;
                job.body = BodyRef::External(body_id, Some(crc));
                migrated += 1;
            }
        }
        if migrated > 0 {
            // Force the body store to disk before the WAL replay completes
            // — bodies must outlive their referencing FullJob records.
            body_store.fsync()?;
            tracing::info!("WAL→TOAST: migrated {} large inline bodies into the body store", migrated);
        }

        // Integrity check: WAL records that reference TOAST bodies which
        // no longer exist, or whose TOAST record isn't the body the WAL
        // wrote (its CRC differs from the one the v9 record carries).
        // Causes: segment corruption, manual `rm`, the
        // CRC-failure drop in `compact_segment`. A crash leaves a
        // missing body only past the newest segment's last ToastMark,
        // which replay cut (`Wal::job_without_its_body`), so here it is
        // disk faults and operator mistakes. Reap before
        // `restore_jobs` so we don't have to unwind heaps + stats — the
        // broken jobs never enter the live set. Each reap is journalled
        // as a state-change-delete so the next restart sees them gone.
        //
        // Operational consequence: wiping `<wal-dir>/toast/` while the
        // WAL survives reaps every job. There's nothing to serve their
        // bodies from. Operators who want a clean restart should move
        // the WAL aside too.
        // Reap in place rather than rebuilding the map — an
        // `into_iter().collect()` here keeps two full job tables alive
        // at once, which at millions of replayed jobs is hundreds of MB
        // of avoidable peak RSS at the exact moment the process is most
        // OOM-prone (startup, before it can serve anything). A single
        // `retain` pass also avoids re-hashing every reaped id.
        let mut recovered_missing_bodies = 0u64;
        jobs.retain(|id, job| {
            let (body_id, wal_crc) = match &job.body {
                BodyRef::External(body_id, crc) => (*body_id, *crc),
                _ => return true,
            };
            // The index holds each record header's CRC, so this reads no
            // body.
            let problem = match (body_store.body_crc(body_id), wal_crc) {
                (None, _) => "WAL references body missing from TOAST: reaping job (lost data)",
                (Some(toast), Some(wal)) if toast != wal => {
                    "TOAST holds a body other than the one the WAL wrote: reaping job (lost data)"
                }
                (Some(toast), _) => {
                    // A pre-v9 record carries no CRC: take the one TOAST
                    // holds, so every live job is checked on read and
                    // writes one the next time its record is rewritten.
                    job.body = BodyRef::External(body_id, Some(toast));
                    return true;
                }
            };
            tracing::error!(
                job_id = id,
                tube = %job.tube_name,
                body_id = body_id.0,
                state = job.state.as_str(),
                "{problem}",
            );
            recovered_missing_bodies += 1;
            // Best-effort: journal the delete so the warning doesn't
            // re-fire on every restart. WAL errors here aren't fatal —
            // in-memory state is already correct (the job is gone), and
            // the next restart will just re-reap.
            if let Err(e) =
                wal.write_state_change(job, None, 0, Duration::ZERO, 0, StateChangeReason::None)
            {
                tracing::error!(
                    job_id = job.id,
                    "WAL delete journal failed for reaped job: {}",
                    e,
                );
            }
            false
        });
        state.stats.recovered_missing_bodies = recovered_missing_bodies;

        // Reclaim every TOAST body no live job points at. Dominant cause
        // is ordinary garbage: a job deleted at runtime frees its body
        // from the index only, and once the WAL segment carrying its
        // FullJob is reclaimed there is nothing left to name the body —
        // so the startup scan re-indexes it and it lands here rather
        // than in the orphan pass above. This is also the sweep that
        // catches the genuine leak: a put that wrote the body but failed
        // the WAL write. The two are indistinguishable on disk, so this
        // logs at info; see "TOAST/WAL write-failure matrix" in
        // docs/wal-format.md. The complementary direction (WAL FullJob
        // with missing TOAST) is handled by the recovered-missing-bodies
        // pass above.
        let live_body_ids = crate::job::live_external_body_ids(jobs.values().map(Box::as_ref));
        // Index-only deletes don't move `total_bytes`; compaction does. So
        // this spans the whole reclamation, orphan segments included.
        let bytes_before = body_store.total_bytes();
        let stranded_count = body_store.reclaim_stranded(&live_body_ids, &orphan_segs);
        state.stats.reclaimed_stranded_bodies = stranded_count;
        let bytes_freed = bytes_before.saturating_sub(body_store.total_bytes());
        if stranded_count > 0 {
            tracing::info!(
                "TOAST: dropped {stranded_count} bodies no job points at (of jobs \
                 deleted since the WAL dropped their records, plus any put whose \
                 WAL write failed)"
            );
        }
        // Separate from the counts: it covers both passes' bodies.
        if bytes_freed > 0 {
            tracing::info!(
                "TOAST: compacting the segments that held dropped bodies freed {} on disk",
                crate::wal::format_bytes(bytes_freed),
            );
        }

        state.restore_jobs(jobs, next_id, tombstones);
        state.restore_settings(wal.settings());

        // Before any record a client caused, so that what this server writes
        // can be told from what the old primary may still be writing.
        if let Some(promotion) = &promotion {
            promotion.raise(&mut wal)?;
        }

        state.wal = Some(wal);
        state.body_store = Some(body_store);
        state.persist_legacy_cooldowns();
        // Schedule entries are in the WAL too; see `crate::schedule::store`.
        state.restore_schedules(dir, replayed_schedules)?;
        if let Some(hub) = mirror {
            state.attach_mirror(hub);
        }

        // Over the memory budget, start anyway: puts are refused until
        // there's room, as on a server that fills up while it runs. Only
        // workers can empty the queue, and they need a server. Refusing
        // would save no memory either: the jobs are in it by now.
        if let Some(max) = max_job_bytes
            && state.memory_in_use() > max
        {
            tracing::warn!(
                "over --max-jobs-size: {} bytes of jobs and {} of schedules, of {max}. Puts are \
                 refused with OUT_OF_MEMORY until there's room. Work through or delete jobs, or \
                 raise the limit",
                state.jobs_memory(),
                state.schedules.bytes(),
            );
        }

        // Only a start that can serve is one that promoted the standby. If
        // its WAL failed, the next start tries again. The request that asked
        // for it stays until the server serves (`serve`).
        if let Some(promotion) = promotion
            && !state.wal_failed
        {
            promotion.finish()?;
        }

        tracing::info!(
            "WAL: replayed {} jobs and {} idempotency tombstones from {:?}",
            job_count,
            tombstone_count,
            dir
        );
    } else if mirror.is_some() {
        // `ee/`'s own hook refuses that before it gets here.
        tracing::warn!("mirror ignored: no WAL directory configured");
    }

    Ok(state)
}

/// Default listen address. Shared with clap's `--listen` default so the
/// CLI and [`ServerConfig::default`] cannot drift apart.
pub const DEFAULT_LISTEN_ADDR: &str = "0.0.0.0";

/// Default listen port; shared with clap's `--port` default.
pub const DEFAULT_PORT: u16 = 11300;

/// Everything [`run`] needs, one field per server knob. Mirrors the
/// `server` flags (`cli::server_config` builds one from them), but exists as
/// an owned value so code can change it before the server starts, as the
/// hook `cli::run` takes does, or build one with [`Default::default`] and
/// hand it to [`run`].
///
/// `mirror`, `status` and `stop` have no flags, being hooks and not knobs. Only
/// code can build them (`ee/`'s replication does), so a command line has nothing
/// to say. A clone shares them.
#[derive(Clone)]
pub struct ServerConfig {
    /// Listen address, or `unix:<path>` for a Unix socket; see
    /// [`DEFAULT_LISTEN_ADDR`].
    pub addr: String,
    /// Listen port, unused on a Unix socket; see [`DEFAULT_PORT`].
    pub port: u16,
    /// Largest single job body accepted, in bytes.
    pub max_job_size: u32,
    /// In-memory budget for the live job set; `None` = unlimited.
    pub max_job_bytes: Option<u64>,
    /// On-disk budget for WAL + TOAST; required when `wal_dir` is set.
    pub max_storage_bytes: Option<u64>,
    /// WAL directory; `None` runs in-memory.
    pub wal_dir: Option<PathBuf>,
    /// Group-commit fsync interval; `Duration::ZERO` = fsync every write.
    pub sync_interval: Duration,
    /// Permit upgrading a WAL written by an older tuber (`--migrate-wal`).
    pub migrate_wal: bool,
    /// Start past a damaged WAL or TOAST segment, keeping it as
    /// `<segment>.corrupt`, instead of refusing (`--wal-skip-corrupt`).
    pub wal_skip_corrupt: bool,
    /// The WAL version to write (`--wal-format`), [`crate::wal::WAL_VERSION`]
    /// by default.
    pub wal_format: u32,
    /// What happens to a job its workers keep losing.
    pub loss_policy: LossPolicy,
    /// Serve Prometheus metrics on this port; `None` = disabled.
    pub metrics_port: Option<u16>,
    /// Address the metrics endpoint listens on; `None` = the `addr` one, or
    /// loopback when that's a Unix socket.
    pub metrics_listen: Option<String>,
    /// Port of the HTTP front, where a client upgrades to the protocol
    /// ([`crate::http`]); `None` = none, unless `http_listen` is a Unix socket.
    pub http_port: Option<u16>,
    /// Address the HTTP front listens on, which can be `unix:<path>`; `None` =
    /// loopback, whatever `addr` is, as it's for a proxy in front.
    pub http_listen: Option<String>,
    /// Instance name, echoed in logs and `stats`.
    pub name: Option<String>,
    /// Connection ceiling; `None` derives one from the fd rlimit.
    pub max_connections: Option<usize>,
    /// Idle-connection pruning; `None` = disabled.
    pub conn_idle_timeout: Option<Duration>,
    /// TCP keepalive idle time on accepted sockets; `None` = off, as it
    /// always is on a Unix socket.
    pub tcp_keepalive: Option<Duration>,
    /// Where a standby's sender gets what it sends ([`crate::mirror`]).
    /// Ignored when `wal_dir` is `None`.
    pub mirror: Option<Arc<crate::mirror::Hub>>,
    /// Where the server says how it is, for whatever else answers for it.
    pub status: Arc<Status>,
    /// The server stops, as on a SIGTERM, once this is `true`.
    pub stop: Option<watch::Receiver<bool>>,
}

impl Default for ServerConfig {
    fn default() -> Self {
        ServerConfig {
            addr: DEFAULT_LISTEN_ADDR.to_string(),
            port: DEFAULT_PORT,
            max_job_size: crate::job::JOB_DATA_SIZE_LIMIT_DEFAULT,
            max_job_bytes: Some(crate::job::JOBS_SIZE_LIMIT_DEFAULT),
            max_storage_bytes: None,
            wal_dir: None,
            sync_interval: crate::wal::DEFAULT_SYNC_INTERVAL,
            migrate_wal: false,
            wal_skip_corrupt: false,
            wal_format: crate::wal::WAL_VERSION,
            loss_policy: LossPolicy::default(),
            metrics_port: None,
            metrics_listen: None,
            http_port: None,
            http_listen: None,
            name: None,
            max_connections: None,
            conn_idle_timeout: None,
            tcp_keepalive: Some(Duration::from_secs(DEFAULT_TCP_KEEPALIVE_SECS)),
            mirror: None,
            status: Arc::default(),
            stop: None,
        }
    }
}

/// The status a server exits with when its WAL fails: `EX_IOERR`, from
/// sysexits.h.
pub const EXIT_WAL_FAILED: i32 = 74;

/// End a server whose WAL failed ([`ServerState::fail_wal`]). A supervisor
/// restarts it, and the start recovers from what's on disk.
fn exit_after_wal_failure() -> ! {
    std::process::exit(EXIT_WAL_FAILED)
}

/// The host `--metrics-port` listens on: `--metrics-listen`, or else where the
/// queue does (`addr`), or loopback if that's a Unix socket.
pub fn metrics_host<'a>(metrics_listen: Option<&'a str>, addr: &'a str) -> &'a str {
    match metrics_listen {
        Some(listen) => listen,
        None if net::unix_path(addr).is_some() => "127.0.0.1",
        None => addr,
    }
}

/// Open `--metrics-port`, if `config` has one, for `status` to answer on, and
/// return where ([`metrics_host`]). One that can't be opened is an error in the
/// log, and doesn't stop the start.
pub async fn open_metrics(
    config: &ServerConfig,
    status: &Arc<Status>,
) -> Option<std::net::SocketAddr> {
    let port = config.metrics_port?;
    let listen = metrics_host(config.metrics_listen.as_deref(), &config.addr);
    let listener = match crate::metrics::bind(listen, port).await {
        Ok(listener) => listener,
        Err(e) => {
            tracing::error!("metrics server can't listen on {listen}:{port}: {e}");
            return None;
        }
    };
    let addr = listener.local_addr().ok();
    tokio::spawn(crate::metrics::serve(listener, Arc::clone(status)));
    addr
}

/// How long a stopped server waits for its standby to have the last of what
/// it wrote. Well under the 10 seconds Docker gives a container to stop in.
const LAST_SEND: Duration = Duration::from_secs(5);

/// Start the beanstalkd server.
///
/// WAL replay runs *before* the listener is bound, so the accept port only
/// becomes reachable once the server is ready to handle commands. This
/// makes TCP-level health checks (e.g. `nc -z host 11300`) an honest signal of
/// readiness — during replay there is nothing to connect to, rather than a
/// listening socket that silently never calls `accept()`.
///
/// The HTTP port, for `/metrics` and `/status`, is bound before the replay,
/// so `/status` can say that's what it's doing. The replay holds this thread,
/// so that takes a runtime with others.
pub async fn run(config: ServerConfig) -> io::Result<()> {
    let status = Arc::clone(&config.status);
    if let Some(reports) = config.mirror.as_ref().and_then(|hub| hub.reports()) {
        status.report_mirror(reports);
    }
    status.starting();
    let metrics_addr = open_metrics(&config, &status).await;
    let http_front = http_front_addr(config.http_port, config.http_listen.as_deref())?;
    // Keepalive is for TCP connections, which either listener can take.
    let takes_tcp = net::unix_path(&config.addr).is_none()
        || http_front
            .as_ref()
            .is_some_and(|(http_addr, _)| net::unix_path(http_addr).is_none());
    let fd_budget = Arc::new(
        FdBudget::new(config.max_connections)
            .with_idle_timeout(config.conn_idle_timeout)
            .with_tcp_keepalive(config.tcp_keepalive.filter(|_| takes_tcp)),
    );
    // Before the WAL is read too, so its `/status` can say that's what's
    // happening; `/tuber` is refused until the server serves. Unlike the
    // metrics port, one that can't listen stops the start: clients connect
    // there.
    let mut http_front_task = None;
    let mut http_front_at = None;
    if let Some((http_addr, http_port)) = &http_front {
        let listener = Listener::bind(http_addr, *http_port).await?;
        http_front_at = Some(match &listener {
            Listener::Tcp(l) => l.local_addr()?.to_string(),
            Listener::Unix(_) => http_addr.clone(),
        });
        let front = HttpFront {
            status: Arc::clone(&status),
            fd_budget: Arc::clone(&fd_budget),
            max_job_size: config.max_job_size,
        };
        http_front_task = Some(tokio::spawn(serve_http_front(listener, Arc::new(front))));
    }
    let opened = Opened {
        metrics_addr,
        http_front_at,
        fd_budget,
        takes_tcp,
    };
    let served = start_and_serve(config, opened).await;
    // Answering `stopping` until here. Closed and awaited, so a Unix socket's
    // file is removed before the process exits. After a start that failed too:
    // the process may go on, as a standby that couldn't be promoted, and open it
    // again.
    if let Some(task) = http_front_task {
        task.abort();
        let _ = task.await;
    }
    served
}

/// What [`run`] opens before the start.
struct Opened {
    metrics_addr: Option<std::net::SocketAddr>,
    http_front_at: Option<String>,
    fd_budget: Arc<FdBudget>,
    /// Whether any client can come over TCP.
    takes_tcp: bool,
}

/// Read the WAL, open the queue's port, and serve until told to stop.
async fn start_and_serve(config: ServerConfig, opened: Opened) -> io::Result<()> {
    let Opened {
        metrics_addr,
        http_front_at,
        fd_budget,
        takes_tcp,
    } = opened;
    let ServerConfig {
        addr,
        port,
        max_job_size,
        max_job_bytes,
        max_storage_bytes,
        wal_dir,
        sync_interval,
        migrate_wal,
        wal_skip_corrupt,
        wal_format,
        loss_policy,
        metrics_port: _,
        metrics_listen: _,
        http_port: _,
        http_listen: _,
        name,
        max_connections: _,
        conn_idle_timeout: _,
        tcp_keepalive: _,
        mirror,
        status,
        stop,
    } = config;
    let on_unix_socket = net::unix_path(&addr).is_some();

    let mut state = build_state(StateConfig {
        max_job_size,
        max_job_bytes,
        max_storage_bytes,
        wal_dir: wal_dir.as_deref(),
        sync_interval,
        migrate_wal,
        wal_skip_corrupt,
        promote: false,
        wal_format,
        loss_policy,
        name: name.clone(),
        fd_budget: Arc::clone(&fd_budget),
        status: Arc::clone(&status),
        mirror: mirror.clone(),
        segment_sizes: SegmentSizes::default(),
    })?;
    // A write the start made failed (a schedule moved in, a cooldown
    // rewritten): don't serve without the WAL.
    if state.wal_failed {
        return Err(io::Error::other("the WAL failed during startup"));
    }
    state.exit_on_wal_failure = Some(exit_after_wal_failure);

    let listener = Listener::bind(&addr, port).await?;
    let mut opts = format!(" max-job-size={max_job_size}");
    match max_job_bytes {
        Some(b) => opts.push_str(&format!(" max-jobs-size={b}")),
        // Always log it. Unlimited is now a deliberate opt-out rather than
        // the default, so its absence from the line would be ambiguous.
        None => opts.push_str(" max-jobs-size=unlimited"),
    }
    if let Some(b) = max_storage_bytes {
        opts.push_str(&format!(" max-storage-bytes={b}"));
    }
    match fd_budget.max_connections() {
        Some(n) => opts.push_str(&format!(" max-connections={n}")),
        None => opts.push_str(" max-connections=unlimited"),
    }
    // Only logged when enabled: pruning is opt-in, so its absence is the
    // documented default rather than an ambiguous omission.
    if let Some(d) = fd_budget.idle_timeout() {
        opts.push_str(&format!(" conn-idle-timeout={}s", d.as_secs()));
    }
    // Always logged on TCP: it's on by default there, so "off" is a
    // deliberate choice.
    match fd_budget.tcp_keepalive() {
        Some(d) => opts.push_str(&format!(" tcp-keepalive={}s", d.as_secs())),
        None if !takes_tcp => {}
        None => opts.push_str(" tcp-keepalive=off"),
    }
    // Always logged too, as both are on by default.
    opts.push_str(&format!(
        " max-losses={} loss-delay={}s",
        loss_policy.max_losses,
        loss_policy.delay.as_secs()
    ));
    if let Some(ref dir) = wal_dir {
        opts.push_str(&format!(" binlog={}", dir.display()));
        if sync_interval.is_zero() {
            opts.push_str(" sync=every-write");
        } else {
            opts.push_str(&format!(" sync={}ms", sync_interval.as_millis()));
        }
    }
    if let Some(metrics_addr) = metrics_addr {
        opts.push_str(&format!(" metrics={metrics_addr}"));
    }
    if let Some(at) = &http_front_at {
        opts.push_str(&format!(" http={at}"));
    }
    // Where `/metrics` dials this server.
    status.set_queue_addr(match &listener {
        Listener::Tcp(l) => l.local_addr()?.to_string(),
        Listener::Unix(_) => addr.clone(),
    });
    let listening_on = if on_unix_socket {
        addr
    } else {
        format!("{addr}:{port}")
    };
    if let Some(ref n) = name {
        tracing::info!(
            "tuber v{} [{}] listening on {listening_on}{opts}",
            env!("CARGO_PKG_VERSION"),
            n,
        );
    } else {
        tracing::info!(
            "tuber v{} listening on {listening_on}{opts}",
            env!("CARGO_PKG_VERSION"),
        );
    }

    let served = serve(listener, state, max_job_size, stop).await;
    // So promoting the standby after a clean stop loses nothing.
    if let Some(hub) = mirror
        && !hub.sent_all(LAST_SEND).await
    {
        tracing::warn!(
            "stopping before the standby had everything: promoted, it would lack the last \
             of what this server answered"
        );
    }
    served
}

/// Where the HTTP front listens, if anywhere: `listen`, which can be a
/// `unix:<path>`, or else loopback, at `port`. A TCP address needs the port.
///
/// Loopback whatever the queue's address, as the front is for a proxy in
/// front, which does TLS and authentication. Once tuber takes identity
/// headers from that proxy (`docs/auth.md`), anything that reached the front
/// without it could write its own.
fn http_front_addr(port: Option<u16>, listen: Option<&str>) -> io::Result<Option<(String, u16)>> {
    match (listen, port) {
        (Some(listen), _) if net::unix_path(listen).is_some() => Ok(Some((listen.to_string(), 0))),
        (Some(listen), Some(port)) => Ok(Some((listen.to_string(), port))),
        (Some(listen), None) => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("--http-listen {listen} needs an --http-port, unless it's a unix: socket"),
        )),
        (None, Some(port)) => Ok(Some(("127.0.0.1".to_string(), port))),
        (None, None) => Ok(None),
    }
}

/// What the HTTP front needs of the server. It runs from before the WAL is
/// read, so it has no engine of its own: it asks `status` for it, which has
/// one only while the server serves.
struct HttpFront {
    status: Arc<Status>,
    fd_budget: Arc<FdBudget>,
    max_job_size: u32,
}

/// Accept connections on the HTTP front ([`crate::http`]), until aborted.
/// They count toward the same connection ceiling as the queue's.
async fn serve_http_front(listener: Listener, front: Arc<HttpFront>) {
    let mut last_refuse_warn: Option<std::time::Instant> = None;
    // They close with the front, as the queue's do (`serve`).
    let mut conns = tokio::task::JoinSet::new();
    loop {
        let accepted = tokio::select! {
            accepted = listener.accept() => accepted,
            Some(_) = conns.join_next() => continue,
        };
        let conn = match accepted {
            Ok(conn) => conn,
            // Such as being out of file descriptors, which passes. Giving up
            // would leave the front closed for good.
            Err(e) => {
                tracing::warn!("the HTTP front can't accept a connection: {e}");
                tokio::time::sleep(Duration::from_secs(1)).await;
                continue;
            }
        };
        if !front.fd_budget.try_acquire() {
            if last_refuse_warn.is_none_or(|t| t.elapsed() >= ACCEPT_WARN_INTERVAL) {
                last_refuse_warn = Some(std::time::Instant::now());
                tracing::warn!(
                    peer = %conn,
                    max = front.fd_budget.max_connections().unwrap_or(0),
                    "HTTP connection refused: at the connection ceiling",
                );
            }
            continue;
        }
        if let Conn::Tcp(socket, peer) = &conn {
            let _ = socket.set_nodelay(true);
            if let Some(idle) = front.fd_budget.tcp_keepalive()
                && let Err(e) = set_tcp_keepalive(socket, idle)
            {
                tracing::debug!(peer = %peer, "could not enable TCP keepalive: {e}");
            }
        }
        let front = Arc::clone(&front);
        conns.spawn(async move {
            match conn {
                Conn::Tcp(socket, _) => {
                    let (reader, writer) = socket.into_split();
                    http_connection(reader, writer, &front).await;
                }
                Conn::Unix(socket) => {
                    let (reader, writer) = socket.into_split();
                    http_connection(reader, writer, &front).await;
                }
            }
            front.fd_budget.release();
        });
    }
}

/// One connection on the HTTP front: an upgrade to the protocol while the
/// server serves (`503` while it starts or stops), or a path the metrics port
/// has, answered as it does. The reader that read the upgrade goes on to the
/// protocol, with what's in its buffer.
async fn http_connection<R, W>(reader: R, mut writer: W, front: &HttpFront)
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let mut reader = BufReader::new(reader);
    match crate::http::accept(&mut reader, &mut writer).await {
        crate::http::Request::Tuber(_) => {
            let Some(engine_tx) = front.status.engine() else {
                let refused = crate::http::unavailable();
                let _ = writer.write_all(refused.as_bytes()).await;
                return;
            };
            if crate::http::switch(&mut writer, crate::http::TUBER_PROTOCOL)
                .await
                .is_ok()
            {
                let idle_timeout = front.fd_budget.idle_timeout();
                handle_connection(reader, writer, engine_tx, front.max_job_size, idle_timeout)
                    .await;
            }
        }
        crate::http::Request::Other(head) => {
            let answered = crate::metrics::respond(&head.start, &front.status, &mut writer);
            if let Err(e) = answered.await {
                tracing::debug!("HTTP request error: {e}");
            }
        }
        crate::http::Request::Done => {}
    }
}

/// Run the server with a pre-bound listener. Used by tests and benches that
/// need to bind port 0 and learn the ephemeral port before starting the
/// server. Production startup goes through [`run`] instead, which replays
/// the WAL before binding.
pub async fn run_with_listener(
    listener: TcpListener,
    max_job_size: u32,
    wal_dir: Option<&Path>,
    name: Option<String>,
) -> io::Result<()> {
    // Test-only entry point: enable migration so legacy fixtures work
    // without the integration-test harness gaining a flag of its own.
    // When a WAL is requested, supply a generous default disk budget so
    // tests don't have to thread one through — production callers must
    // set --max-storage-bytes explicitly (enforced in `build_state`).
    let default_budget: Option<u64> = wal_dir.map(|_| 1024 * 1024 * 1024);
    run_with_listener_limited(
        listener,
        max_job_size,
        None,
        default_budget,
        wal_dir,
        true,
        name,
    )
    .await
}

/// Test-only: [`run_with_listener`] with no WAL, and an HTTP front on
/// `http`, where clients upgrade to the protocol ([`crate::http`]). The front
/// answers from the start, so `/tuber` may be a `503` until the server serves.
pub async fn run_with_http_listener(listener: TcpListener, http: TcpListener) -> io::Result<()> {
    let state = build_state(StateConfig {
        max_job_size: crate::job::JOB_DATA_SIZE_LIMIT_DEFAULT,
        ..Default::default()
    })?;
    // Where `/metrics` dials this server, as `run` sets it.
    let queue_addr = listener.local_addr()?.to_string();
    state.status.set_queue_addr(queue_addr);
    let front = HttpFront {
        status: Arc::clone(&state.status),
        fd_budget: Arc::clone(&state.fd_budget),
        max_job_size: crate::job::JOB_DATA_SIZE_LIMIT_DEFAULT,
    };
    tokio::spawn(serve_http_front(Listener::Tcp(http), Arc::new(front)));
    serve(listener, state, crate::job::JOB_DATA_SIZE_LIMIT_DEFAULT, None).await
}

/// Like [`run_with_listener`] but with explicit memory and storage budgets.
/// Exists so integration tests can exercise the budget enforcement paths
/// without going through the `run` CLI path.
pub async fn run_with_listener_limited(
    listener: TcpListener,
    max_job_size: u32,
    max_job_bytes: Option<u64>,
    max_storage_bytes: Option<u64>,
    wal_dir: Option<&Path>,
    migrate_wal: bool,
    name: Option<String>,
) -> io::Result<()> {
    let state = build_state(StateConfig {
        max_job_size,
        max_job_bytes,
        max_storage_bytes,
        wal_dir,
        migrate_wal,
        name,
        ..Default::default()
    })?;
    serve(listener, state, max_job_size, None).await
}

/// Test-only: same as [`run_with_listener`] but with `--sync-interval 0`,
/// so the group-commit hot path runs at strictest durability. Used by the
/// throughput test to verify that batching keeps the ceiling well above
/// the per-put-fsync ceiling we'd see without it. Same generous default
/// disk budget as `run_with_listener` — production callers must pick one.
pub async fn run_with_listener_sync_zero(
    listener: TcpListener,
    max_job_size: u32,
    wal_dir: &Path,
) -> io::Result<()> {
    let state = build_state(StateConfig {
        max_job_size,
        max_storage_bytes: Some(1024 * 1024 * 1024),
        wal_dir: Some(wal_dir),
        sync_interval: Duration::ZERO,
        migrate_wal: true,
        ..Default::default()
    })?;
    serve(listener, state, max_job_size, None).await
}

/// Test-only: run with an explicit connection ceiling, bypassing the
/// fd-derived default. Lets the cap be exercised without depending on the
/// test host's `ulimit -n`.
pub async fn run_with_listener_max_connections(
    listener: TcpListener,
    max_job_size: u32,
    max_connections: usize,
) -> io::Result<()> {
    let state = build_state(StateConfig {
        max_job_size,
        fd_budget: Arc::new(FdBudget::new(Some(max_connections))),
        ..Default::default()
    })?;
    serve(listener, state, max_job_size, None).await
}

/// Test-only: run with idle pruning enabled at `idle_timeout`, which
/// production reaches via `--conn-idle-timeout`. Sub-second values are allowed
/// here so tests don't have to sleep for whole seconds.
pub async fn run_with_listener_idle_timeout(
    listener: TcpListener,
    max_job_size: u32,
    idle_timeout: Duration,
) -> io::Result<()> {
    let state = build_state(StateConfig {
        max_job_size,
        fd_budget: Arc::new(FdBudget::new(Some(0)).with_idle_timeout(Some(idle_timeout))),
        ..Default::default()
    })?;
    serve(listener, state, max_job_size, None).await
}

/// Test-only: run with TCP keepalive at `idle` (`None` = off), which production
/// reaches via `--tcp-keepalive`. The other constructors use the default.
pub async fn run_with_listener_tcp_keepalive(
    listener: TcpListener,
    max_job_size: u32,
    idle: Option<Duration>,
) -> io::Result<()> {
    let state = build_state(StateConfig {
        max_job_size,
        fd_budget: Arc::new(FdBudget::new(Some(0)).with_tcp_keepalive(idle)),
        ..Default::default()
    })?;
    serve(listener, state, max_job_size, None).await
}

/// Maximum number of acks the engine will buffer before forcing a sync.
/// Channel is 1024; cap at half so the drain loop doesn't monopolise the
/// task and the tail of a fully-loaded batch sees ≤ one fsync of latency.
/// A `put-batch` counts as the jobs it tried ([`ack_weight`]), or one drain
/// could apply hundreds of thousands of puts before its fsync.
const MAX_BATCH: usize = 512;

/// Send the `RESERVED` replies a reserve woken outside a command deferred in
/// strict mode (by a tick's TTR expiry or delay promotion, or an interval's
/// end), fsyncing first so the worker can't hold a job the WAL hasn't
/// persisted. On fsync failure they get INTERNAL_ERROR instead, rather than
/// a RESERVED the client can't rely on. Whether there were any.
fn send_deferred_replies(state: &mut ServerState) -> bool {
    if state.deferred_replies.is_empty() {
        return false;
    }
    let ok = state.sync_wal();
    for (tx, r) in state.deferred_replies.drain(..) {
        let _ = tx.send(if ok { r } else { Response::InternalError });
    }
    true
}

/// What an ack counts toward [`MAX_BATCH`]: a `put-batch` reply its jobs,
/// anything else one.
fn ack_weight(resp: &Response) -> usize {
    match resp {
        Response::InsertedBatch(rs) => rs.len().max(1),
        _ => 1,
    }
}

/// Result of dispatching a single command. Drives the engine's group-commit
/// decision: should the response go out now, defer until the next sync, or
/// disappear entirely (because a reserve queued onto the waiter list)?
enum DispatchOutcome {
    /// Command dirtied the WAL — defer the ack into `pending` so a single
    /// fsync at the end of the drain covers every write in the batch.
    Pending(oneshot::Sender<Response>, Response),
    /// Read-only command; ack immediately.
    Immediate(oneshot::Sender<Response>, Response),
    /// Reserve with no available job parked onto the waiter list. Reply
    /// will be sent later by `process_queue` (post-sync) or the tick.
    Deferred,
}

#[derive(PartialEq, Eq)]
enum ProcessResult {
    Continue,
    Shutdown,
}

/// Run a single Command through `state.handle_command` and classify the
/// outcome. Reserve-with-timeout that returns `TimedOut` is bounced onto
/// the waiter list (reply held by the waiter, returns `Deferred`).
///
/// Durability mode is controlled by `--sync-interval`:
/// - `sync_interval == 0`: **strict.** Defer the ack (Pending) so the
///   engine's drain-then-fsync loop covers the whole batch with one fsync
///   before any client hears `INSERTED`. This is the group-commit hot path.
/// - `sync_interval > 0`: **relaxed.** Ack immediately even though the
///   WAL has buffered bytes; the tick branch will fsync within
///   `sync_interval` of every write. Up to `sync_interval` of acked work
///   can be lost on a process kill or power failure. This is the
///   pre-Phase-8 default behaviour and the throughput operators expect.
fn dispatch_command(
    state: &mut ServerState,
    strict: bool,
    conn_id: u64,
    cmd: Command,
    body: Option<Vec<u8>>,
    reply_tx: oneshot::Sender<Response>,
) -> DispatchOutcome {
    // Single match decides is-this-a-reserve, what timeout was set, and whether
    // it's a batch reserve. `wait` is `Some((timeout, batch_count))`:
    // timeout `None` = infinite-wait Reserve, `Some(t)` = with timeout;
    // batch_count `None` = single reserve, `Some(n)` = batch wanting up to n.
    // A `reserve-batch` with no/zero timeout never parks (returns `None` here).
    let wait: Option<(Option<u32>, Option<u32>)> = match &cmd {
        Command::Reserve => Some((None, None)),
        Command::ReserveWithTimeout { timeout } => Some((Some(*timeout), None)),
        Command::ReserveBatch {
            count,
            timeout: Some(t),
        } if *t > 0 => Some((Some(*t), Some(*count))),
        _ => None,
    };

    let resp = state.handle_command(conn_id, cmd, body);

    // Reserve with no available job — park onto the waiter list rather
    // than ack TimedOut. The reply_tx travels with the waiter; it'll fire
    // when a put wakes the waiter (after that put's sync) or on timeout.
    if let Some((t, batch_count)) = wait
        && matches!(resp, Response::TimedOut)
        && t != Some(0)
    {
        let deadline = t.map(|secs| Instant::now() + Duration::from_secs(secs as u64));
        state.add_waiter(conn_id, reply_tx, deadline, batch_count);
        return DispatchOutcome::Deferred;
    }

    if strict && state.wal_is_dirty() {
        DispatchOutcome::Pending(reply_tx, resp)
    } else {
        DispatchOutcome::Immediate(reply_tx, resp)
    }
}

/// Process one engine message; classify into pending/immediate/deferred or
/// signal Shutdown. Disconnects update connection state but never produce
/// a reply.
fn process_message(
    state: &mut ServerState,
    strict: bool,
    msg: EngineMsg,
    pending: &mut Vec<(oneshot::Sender<Response>, Response)>,
) -> ProcessResult {
    match msg.payload {
        EnginePayload::Command { cmd, body, reply_tx } => {
            match dispatch_command(state, strict, msg.conn_id, cmd, body, reply_tx) {
                DispatchOutcome::Pending(tx, r) => pending.push((tx, r)),
                DispatchOutcome::Immediate(tx, r) => {
                    let _ = tx.send(r);
                }
                DispatchOutcome::Deferred => {}
            }
            ProcessResult::Continue
        }
        EnginePayload::IdleCheck { reply_tx } => {
            let prune = state.conn_is_prunable(msg.conn_id);
            // Counted here rather than in the connection task: a `true` answer
            // is acted on unconditionally, and this is the only place with the
            // shared budget to count into.
            if prune {
                state.fd_budget.note_pruned();
            }
            let _ = reply_tx.send(prune);
            ProcessResult::Continue
        }
        EnginePayload::Health { reply_tx } => {
            let _ = reply_tx.send(state.health());
            ProcessResult::Continue
        }
        EnginePayload::Hangup => {
            state.end_wait(msg.conn_id);
            ProcessResult::Continue
        }
        EnginePayload::Disconnect { quit } => {
            if quit {
                state.end_session(msg.conn_id);
            }
            state.unregister_conn(msg.conn_id);
            ProcessResult::Continue
        }
        EnginePayload::Shutdown => ProcessResult::Shutdown,
    }
}

/// Most times [`gather_batch`] lets the connections run. Each time takes in
/// more of what has arrived, with less left to take: on one thread with 8
/// producers, once gave 3,300 puts a second, twice 5,400, and 4 times 6,100,
/// as many as going on until nothing came. The limit is for clients whose
/// commands need no fsync, which could otherwise hold a batch open for good:
/// they don't count toward [`MAX_BATCH`].
const GATHER_YIELDS: usize = 4;

/// Fill a strict-mode batch, begun by the message that woke the engine, with
/// every command that has arrived, up to [`MAX_BATCH`].
///
/// Draining the channel isn't enough. On one thread, the default, a
/// connection that queues a command wakes the engine, and tokio runs a task
/// woken like that next, ahead of the other connections with a command to
/// read. The channel then never holds more than one, and each put gets an
/// fsync to itself. So before the fsync, yield: tokio comes back to the engine
/// once the tasks that were ready have run and it has polled the sockets
/// again. That costs microseconds, against an fsync's hundreds, and is
/// skipped if there's nothing to sync.
///
/// `woke` is when the engine's busy time began, if this wake is timed; the
/// time the others run isn't the engine's.
async fn gather_batch(
    state: &mut ServerState,
    engine_rx: &mut mpsc::Receiver<EngineMsg>,
    pending: &mut Vec<(oneshot::Sender<Response>, Response)>,
    woke: &mut Option<Instant>,
) -> ProcessResult {
    let mut weight: usize = pending.iter().map(|(_, r)| ack_weight(r)).sum();
    let mut yields = 0;
    loop {
        while weight < MAX_BATCH {
            let Ok(msg) = engine_rx.try_recv() else { break };
            let before = pending.len();
            if process_message(state, true, msg, pending) == ProcessResult::Shutdown {
                return ProcessResult::Shutdown;
            }
            weight += pending[before..]
                .iter()
                .map(|(_, r)| ack_weight(r))
                .sum::<usize>();
        }
        if weight >= MAX_BATCH || pending.is_empty() || yields == GATHER_YIELDS {
            return ProcessResult::Continue;
        }
        state.busy.add_timed(*woke);
        tokio::task::yield_now().await;
        *woke = woke.map(|_| Instant::now());
        yields += 1;
        if engine_rx.is_empty() {
            return ProcessResult::Continue;
        }
    }
}

/// The job a put's reply says it queued: a new one, or a buried one it kicked.
fn queued_by(resp: &Response) -> Option<u64> {
    match resp {
        Response::Inserted(id) | Response::InsertedDup(id, KICKED, _) => Some(*id),
        _ => None,
    }
}

/// End a strict-mode group-commit batch: fsync, then release its acks, or
/// fail them all if the fsync failed. Waiter acks deferred during the batch
/// ride along.
fn commit_batch(state: &mut ServerState, pending: &mut Vec<(oneshot::Sender<Response>, Response)>) {
    pending.append(&mut state.deferred_replies);
    // A non-empty `pending` implies a dirty WAL for the command acks; the
    // merged waiter acks may ride along on an already-clean WAL, but
    // sync_wal() is a no-op in that case, so a single guarded fsync covers
    // both.
    if pending.is_empty() {
        return;
    }
    if state.sync_wal() {
        drain_pending(pending);
    } else {
        // fsync failed: writes aren't durable, so in strict mode we must not
        // ack them as success. The batch's puts are answered INTERNAL_ERROR,
        // so take them back too, from any worker woken by one. A put-batch
        // answered INTERNAL_ERROR takes back every job it inserted.
        let mut puts = Vec::new();
        for (_, r) in pending.iter() {
            match r {
                Response::Inserted(id) => puts.push(*id),
                Response::InsertedBatch(rs) => puts.extend(rs.iter().filter_map(|r| match r {
                    Response::Inserted(id) => Some(*id),
                    _ => None,
                })),
                _ => {}
            }
        }
        fail_pending(pending);
        for id in puts {
            state.unput(id);
        }
    }
}

/// Drain every deferred ack. Disconnected clients silently ignored —
/// the WAL write is durable regardless of whether the client hears about it.
fn drain_pending(pending: &mut Vec<(oneshot::Sender<Response>, Response)>) {
    for (tx, r) in pending.drain(..) {
        let _ = tx.send(r);
    }
}

/// Drain deferred acks after a *failed* strict-mode fsync: the writes they
/// represent are not durable, so replacing each success ack with
/// `INTERNAL_ERROR` keeps the ack ⇒ durable contract honest rather than lying
/// to the client. `commit_batch` takes back the batch's puts; other state
/// changes stand in memory, with only the on-disk guarantee gone (and the WAL
/// now disabled).
fn fail_pending(pending: &mut Vec<(oneshot::Sender<Response>, Response)>) {
    for (tx, _) in pending.drain(..) {
        let _ = tx.send(Response::InternalError);
    }
}

/// Do `work`, which blocks, on a thread of its own, and wait for it. With
/// `--threads 1`, the thread this is called on also answers `/status`.
///
/// Not `spawn_blocking`: if the OS won't start another thread, tokio leaves
/// the work for one it has, and those may all be workers, which never take
/// it. The engine's last sync would then never run, nor the server stop. This
/// does the work on the caller's thread instead.
async fn on_its_own_thread<F: FnOnce() + Send + 'static>(work: F) {
    // Shared, as a thread that fails to start drops what it was given.
    let work = Arc::new(Mutex::new(Some(work)));
    let take = |work: &Mutex<Option<F>>| work.lock().unwrap().take();
    let (done, finished) = oneshot::channel::<()>();
    let theirs = Arc::clone(&work);
    let thread = std::thread::Builder::new().spawn(move || {
        if let Some(work) = take(&theirs) {
            work();
        }
        drop(done);
    });
    match thread {
        // Always an error, as `done` is only ever dropped: by a panic too.
        Ok(_) => _ = finished.await,
        Err(e) => {
            tracing::warn!("no thread for the last sync, so /status waits for it: {e}");
            if let Some(work) = take(&work) {
                work();
            }
        }
    }
}

/// End the process by `signal`, as it would have if this hadn't been listening
/// for it.
pub fn die_of(signal: i32) -> ! {
    unsafe {
        libc::signal(signal, libc::SIG_DFL);
        libc::raise(signal);
    }
    std::process::exit(128 + signal)
}

/// Wait until `stop` is `true`. For ever, without one, or once nobody is left
/// to say so.
pub async fn told_to(stop: &mut Option<watch::Receiver<bool>>) {
    if let Some(stop) = stop
        && stop.wait_for(|stop| *stop).await.is_ok()
    {
        return;
    }
    std::future::pending().await
}

/// Run the engine task and accept loop with a fully-built [`ServerState`],
/// until a signal, or `stop` ([`ServerConfig::stop`]).
async fn serve(
    listener: impl Into<Listener>,
    mut state: ServerState,
    max_job_size: u32,
    mut stop: Option<watch::Receiver<bool>>,
) -> io::Result<()> {
    let listener = listener.into();
    // Grabbed before `state` moves into the engine task.
    let fd_budget_for_accept = Arc::clone(&state.fd_budget);
    let status = Arc::clone(&state.status);
    state.restart_session_clocks();
    let (engine_tx, mut engine_rx) = mpsc::channel::<EngineMsg>(1024);
    status.serving(&engine_tx);
    // Not before `/status` says `primary`: whoever asked for a standby to be
    // promoted waits for this to go.
    if let Some(wal) = &state.wal {
        crate::standby::Request::remove(wal.dir())?;
    }

    // TOAST compaction lives in its own task: when a sealed segment's live
    // ratio drops below the threshold, copy its surviving bodies into the
    // current write segment and unlink the old file. The engine task
    // remains the sole writer of `ServerState`; compaction only touches
    // `BodyStore`, which is internally synchronized.
    let compaction_shutdown = Arc::new(tokio::sync::Notify::new());
    let compaction_handle: Option<tokio::task::JoinHandle<()>> =
        if let Some(bs) = state.body_store.as_ref() {
            let bs = Arc::clone(bs);
            let shutdown = Arc::clone(&compaction_shutdown);
            Some(tokio::spawn(async move {
                let mut interval = tokio::time::interval(TOAST_COMPACTION_INTERVAL);
                interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                loop {
                    tokio::select! {
                        biased;
                        _ = shutdown.notified() => break,
                        _ = interval.tick() => {}
                    }
                    // Drain eligible segments until the per-tick budget
                    // expires. Bail on any error so a persistently-failing
                    // segment can't hot-spin within the budget — the next
                    // tick will try fresh.
                    let tick_start = std::time::Instant::now();
                    while tick_start.elapsed() < TOAST_COMPACTION_TICK_BUDGET {
                        let Some(seq) = bs.compaction_candidate(
                            crate::body_store::COMPACTION_LIVE_RATIO_THRESHOLD,
                        ) else {
                            break;
                        };
                        let bs_for_blocking = Arc::clone(&bs);
                        let result = tokio::task::spawn_blocking(move || {
                            bs_for_blocking.compact_segment(seq)
                        })
                        .await;
                        match result {
                            Ok(Ok(n)) if n > 0 => {
                                tracing::info!(seq, migrated = n, "TOAST segment compacted");
                            }
                            Ok(Ok(_)) => {
                                tracing::debug!(seq, "TOAST segment compacted (empty)");
                            }
                            Ok(Err(e)) => {
                                tracing::error!(seq, error = %e, "TOAST compaction failed");
                                break;
                            }
                            Err(je) => {
                                tracing::error!(seq, error = %je, "TOAST compaction task panicked");
                                break;
                            }
                        }
                    }
                }
            }))
        } else {
            None
        };

    // Shrink the engine tick when the WAL fsync interval is tighter than the
    // default 100 ms tick, so fsync cadence isn't rate-limited by the tick.
    // `sync_interval == 0` (per-write fsync) stays on the 100 ms tick — the
    // tick only drives GC/maintenance, not the per-write sync.
    let default_tick = Duration::from_millis(100);
    let tick_period = state
        .wal
        .as_ref()
        .map(|w| w.sync_interval())
        .filter(|d| !d.is_zero() && *d < default_tick)
        .unwrap_or(default_tick);

    // Engine task. Two durability modes governed by `--sync-interval`:
    //
    //   sync_interval == 0  → strict, group-commit hot path:
    //     1. Receive a message; dispatch it (Pending if dirty).
    //     2. Gather what else has arrived, up to MAX_BATCH (`gather_batch`).
    //     3. fsync once covering the whole batch.
    //     4. Send every deferred ack — clients see their `INSERTED` only
    //        AFTER sync, so the durability invariant "ack ⇒ on disk" holds.
    //
    //   sync_interval >  0  → relaxed:
    //     dispatch acks Immediately even on dirty writes (Pending is never
    //     produced). The tick branch fsyncs once per `sync_interval`.
    //     Up to `sync_interval` of acked work can be lost on crash — same
    //     contract as pre-Phase-8.
    let engine_handle = tokio::spawn(async move {
        let mut tick_interval = tokio::time::interval(tick_period);
        // Wakes the engine when a `con:` or `rate:` key's interval ends while
        // a reserve is parked (`next_key_wake`). One timer, moved only when
        // the soonest wake changes, not a new one per message.
        let key_timer = tokio::time::sleep(Duration::ZERO);
        tokio::pin!(key_timer);
        let mut key_timer_at: Option<Instant> = None;
        let mut sigusr1 =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::user_defined1())
                .expect("failed to register SIGUSR1 handler");
        let mut pending: Vec<(oneshot::Sender<Response>, Response)> =
            Vec::with_capacity(MAX_BATCH);

        loop {
            let wake = state.next_key_wake();
            if wake != key_timer_at {
                if let Some(at) = wake {
                    key_timer.as_mut().reset(tokio::time::Instant::from_std(at));
                }
                key_timer_at = wake;
            }
            tokio::select! {
                msg = engine_rx.recv() => {
                    let Some(msg) = msg else { break };
                    let mut woke = state.busy.timing();

                    // Computed once per recv arm and threaded through so
                    // dispatch_command doesn't have to re-read the WAL.
                    let strict = state.wal_is_strict();

                    let mut shutdown_seen =
                        process_message(&mut state, strict, msg, &mut pending) == ProcessResult::Shutdown;

                    if strict {
                        // Group commit: gather what else has arrived, so one
                        // fsync amortises across the whole burst.
                        // Relaxed mode (sync_interval > 0) skips this —
                        // process_message already sent the ack as Immediate,
                        // and a drain loop here would starve per-connection
                        // tasks waiting to deliver those acks. (Removing
                        // this gate causes a 50× throughput regression at
                        // sync_interval > 0; see docs/architecture.md.)
                        if !shutdown_seen {
                            shutdown_seen =
                                gather_batch(&mut state, &mut engine_rx, &mut pending, &mut woke)
                                    .await
                                    == ProcessResult::Shutdown;
                        }
                        // Move any waiter acks that process_queue deferred
                        // during this batch (RESERVED for consumers woken by a
                        // put/delete/release/bury) into `pending` so they are
                        // released only after the fsync in `commit_batch` —
                        // the woken consumer must not hold a job whose
                        // reserve record could still be lost to a crash.
                        commit_batch(&mut state, &mut pending);
                    }
                    state.busy.add_timed(woke);

                    if shutdown_seen {
                        tracing::info!("engine shutting down, flushing WAL");
                        on_its_own_thread(move || {
                            // All of it, not only the WAL, so it's dropped
                            // here: with a lot of jobs, that's slow as well.
                            let mut state = state;
                            if let Some(wal) = &mut state.wal {
                                wal.flush_and_sync();
                            }
                            // The last, for a standby to have everything
                            // (`run` waits for it).
                            state.publish_manifest();
                        })
                        .await;
                        break;
                    }
                }
                _ = tick_interval.tick() => {
                    let woke = Instant::now();
                    state.tick();
                    // Republish storage fd usage. Both counts move while the
                    // server runs — TOAST holds one fd per segment and gains
                    // them as bodies accumulate — so the connection ceiling is
                    // recomputed from live numbers rather than a startup guess.
                    let toast_fds = state.body_store.as_ref().map_or(0, |bs| bs.segment_count());
                    let wal_fds = state.wal.as_ref().map_or(0, |w| w.file_count());
                    state.fd_budget.set_storage_fds(toast_fds + wal_fds);
                    // Compaction fsyncs the bodies it moves with no WAL write
                    // of its own; have the backstop record a recovery point
                    // past them.
                    if let Some(wal) = state.wal.as_mut() {
                        wal.note_toast_progress();
                    }
                    // SLA backstop. state.tick() can dirty the WAL via TTR
                    // expiry; pending is always empty here because the recv
                    // arm flushes its own before yielding.
                    if !send_deferred_replies(&mut state) && state.wal_sync_due() {
                        // Backstop fsync only; acks were already sent
                        // (Immediate) in relaxed mode, so the return is moot.
                        let _ = state.sync_wal();
                    }
                    // GC's removals, on a WAL with nothing to sync.
                    state.publish_manifest();
                    state.busy.add(woke);
                }
                _ = &mut key_timer, if key_timer_at.is_some() => {
                    // A finished timer stays ready: disarm it until the loop
                    // sets the next wake.
                    key_timer_at = None;
                    let woke = Instant::now();
                    state.key_wake();
                    send_deferred_replies(&mut state);
                    state.busy.add(woke);
                }
                _ = sigusr1.recv() => {
                    tracing::info!("received SIGUSR1, entering drain mode");
                    state.drain_mode = true;
                }
                else => break,
            }
        }
        tracing::info!("engine stopped");
    });

    // Accept loop with graceful shutdown on SIGINT/SIGTERM
    let mut sigint = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())
        .expect("failed to register SIGINT handler");
    let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .expect("failed to register SIGTERM handler");

    let fd_budget = Arc::clone(&fd_budget_for_accept);
    let mut last_refuse_warn: Option<std::time::Instant> = None;

    // Rate-limit the accept-failure warning: under sustained fd exhaustion the
    // loop retries every ACCEPT_BACKOFF, and logging each attempt would bury
    // the log in duplicates of the same condition.
    let mut last_accept_warn: Option<std::time::Instant> = None;

    // Closed on return, idle ones too: the process may go on without this
    // server (`ServerConfig::stop`), and its clients have to find another.
    let mut conns = tokio::task::JoinSet::new();

    loop {
        tokio::select! {
            Some(_) = conns.join_next() => {}
            result = listener.accept() => {
                let conn = match result {
                    Ok(conn) => conn,
                    Err(e) => {
                        // An accept error must never terminate the server. These are
                        // properties of one connection attempt or of transient
                        // resource pressure — the listener stays valid, and bailing
                        // out turns "briefly out of file descriptors" into a total
                        // outage that needs a restart and a WAL replay.
                        //
                        // EMFILE/ENFILE need a backoff, not just a retry: the pending
                        // connection keeps the listener readable, so an immediate
                        // retry spins at 100% CPU for as long as the pressure lasts.
                        // Sleeping also gives in-flight connections a chance to close
                        // and free the descriptors we're waiting on.
                        let exhausted = matches!(
                            e.raw_os_error(),
                            Some(libc::EMFILE) | Some(libc::ENFILE)
                        );
                        if last_accept_warn.is_none_or(|t| t.elapsed() >= ACCEPT_WARN_INTERVAL) {
                            last_accept_warn = Some(std::time::Instant::now());
                            if exhausted {
                                tracing::warn!(
                                    error = %e,
                                    "accept failed: out of file descriptors — new connections \
                                     are being refused. Raise the limit (ulimit -n); note TOAST \
                                     holds one fd per segment, so a large body store reduces \
                                     the headroom available to connections.",
                                );
                            } else {
                                tracing::warn!(error = %e, "accept failed; continuing");
                            }
                        }
                        if exhausted {
                            tokio::time::sleep(ACCEPT_BACKOFF).await;
                        }
                        continue;
                    }
                };
                // Enforce the ceiling before spawning. The socket is already
                // accepted at this point — there is no way to decline in the
                // kernel — so refusing means closing it immediately. Dropped
                // without a reply: the client has sent nothing yet, and an
                // unsolicited line would be read as the response to whatever
                // command it sends next.
                if !fd_budget.try_acquire() {
                    if last_refuse_warn.is_none_or(|t| t.elapsed() >= ACCEPT_WARN_INTERVAL) {
                        last_refuse_warn = Some(std::time::Instant::now());
                        tracing::warn!(
                            peer = %conn,
                            connections = fd_budget.connections(),
                            max = fd_budget.max_connections().unwrap_or(0),
                            storage_fds = fd_budget.storage_fds(),
                            refused_total = fd_budget.refused(),
                            "connection refused: at the connection ceiling. The default \
                             ceiling is derived from the fd soft limit minus descriptors \
                             held by TOAST/WAL; raise `ulimit -n` or set --max-connections.",
                        );
                    }
                    drop(conn);
                    continue;
                }
                if let Conn::Tcp(socket, peer) = &conn {
                    let _ = socket.set_nodelay(true);
                    if let Some(idle) = fd_budget.tcp_keepalive()
                        && let Err(e) = set_tcp_keepalive(socket, idle)
                    {
                        tracing::debug!(peer = %peer, "could not enable TCP keepalive: {e}");
                    }
                }
                tracing::debug!("accepted connection from {conn}");

                let tx = engine_tx.clone();
                let budget = Arc::clone(&fd_budget);
                let idle_timeout = fd_budget.idle_timeout();
                conns.spawn(async move {
                    match conn {
                        Conn::Tcp(socket, _) => {
                            let (reader, writer) = socket.into_split();
                            let reader = BufReader::new(reader);
                            handle_connection(reader, writer, tx, max_job_size, idle_timeout).await;
                        }
                        Conn::Unix(socket) => {
                            let (reader, writer) = socket.into_split();
                            let reader = BufReader::new(reader);
                            handle_connection(reader, writer, tx, max_job_size, idle_timeout).await;
                        }
                    }
                    // Released here rather than inside handle_connection so the
                    // slot is held for the socket's entire life, including the
                    // drop at the end of this task.
                    budget.release();
                });
            }
            _ = sigint.recv() => {
                tracing::info!("received SIGINT, shutting down gracefully");
                break;
            }
            _ = sigterm.recv() => {
                tracing::info!("received SIGTERM, shutting down gracefully");
                break;
            }
            // Whoever says so says why.
            _ = told_to(&mut stop) => break,
        }
    }

    // Closed now, not on return: what's left can take a while, and a client
    // let in would wait through it for nothing. Refused, it can try another
    // server.
    drop(listener);
    status.stopping();
    let _ = engine_tx
        .send(EngineMsg {
            conn_id: 0,
            payload: EnginePayload::Shutdown,
        })
        .await;

    // Drop the sender so the engine loop exits after processing Shutdown,
    // then await the task so the WAL is fully flushed before we return.
    drop(engine_tx);
    let _ = engine_handle.await;

    // Stop compaction after the engine has drained: an in-flight migration
    // can take the BodyStore mutex briefly, so the engine's final fsync
    // shouldn't race against it. notify_one + await joins cleanly.
    if let Some(handle) = compaction_handle {
        compaction_shutdown.notify_one();
        let _ = handle.await;
    }

    Ok(())
}

/// Atomic counter for connection IDs (simpler than engine round-trip).
static NEXT_CONN_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

/// Maximum digits in a u64 value (18446744073709551615).
const MAX_U64_DIGITS: usize = 20;

/// Maximum command line length in bytes, including the trailing \r\n.
/// The longest possible command is delete-batch with MAX_DELETE_BATCH (1000) u64 IDs:
///   "delete-batch "                                  =  13
///   1000 × (u64 + space)                             = 21000  (1000 × (20 + 1))
///   "\r\n"                                           =   2
///   Total                                            = 21015
///
/// For reference, put with all extensions is 891 bytes (well under this limit).
const MAX_LINE_LEN: u64 = (13 + MAX_DELETE_BATCH * (MAX_U64_DIGITS + 1) + 2) as u64;

/// Most of its line buffer a connection keeps between commands.
const LINE_BUF_KEEP_BYTES: usize = 4096;

/// Outcome of reading one command line from a client.
enum LineRead {
    /// A complete, newline-terminated line is in `line_buf`.
    Line,
    /// The peer closed cleanly.
    Eof,
    /// `MAX_LINE_LEN` bytes accumulated with no newline in sight.
    TooLong,
    Error(io::Error),
    /// Idle past the timeout, and the engine confirmed the connection holds
    /// nothing. Close it without a reply.
    Idle,
}

/// The idle deadline has passed with nothing read. Ask the engine whether this
/// connection is holding anything; `true` means close it.
///
/// A `false` answer resets `last_activity`, which is what keeps a busy worker
/// from being re-checked in a tight loop: the next check is then a full idle
/// period away rather than immediate, since nothing else would ever move the
/// timestamp for a connection that is silent by nature.
///
/// An unreachable or dead engine answers `false` — never close a connection we
/// could not verify. The connection loop is about to fail on its own anyway,
/// because its next command reply will come from the same channel.
async fn engine_approves_prune(
    conn_id: u64,
    engine_tx: &mpsc::Sender<EngineMsg>,
    last_activity: &mut Instant,
) -> bool {
    let (reply_tx, reply_rx) = oneshot::channel();
    let sent = engine_tx
        .send(EngineMsg {
            conn_id,
            payload: EnginePayload::IdleCheck { reply_tx },
        })
        .await
        .is_ok();
    if sent && reply_rx.await.unwrap_or(false) {
        return true;
    }
    *last_activity = Instant::now();
    false
}

/// Read one command line, enforcing the idle deadline if one is configured.
/// A buffer an earlier line grew past [`LINE_BUF_KEEP_BYTES`], a full
/// `delete-batch` say, is shrunk first, rather than held at that size until
/// the connection closes.
///
/// Retries around a fired-but-refused deadline rather than returning, so a busy
/// connection resumes the same read. That is safe because `read_until` appends
/// into a caller-owned buffer and consumes as it copies: a cancelled attempt
/// loses the byte *count* (which the caller does not use) but never the bytes.
/// The `take` budget is recomputed from what has already accumulated, so a
/// client dribbling a line across several attempts still stops at
/// `MAX_LINE_LEN` in total rather than getting a fresh allowance each time.
async fn read_command_line<R: AsyncRead + Unpin>(
    reader: &mut BufReader<R>,
    line_buf: &mut Vec<u8>,
    conn_id: u64,
    engine_tx: &mpsc::Sender<EngineMsg>,
    idle_timeout: Option<Duration>,
    last_activity: &mut Instant,
) -> LineRead {
    line_buf.shrink_to(LINE_BUF_KEEP_BYTES);
    loop {
        // Limit the read to prevent unbounded memory growth from clients that
        // send data without a newline. Matches beanstalkd behavior.
        let remaining = MAX_LINE_LEN.saturating_sub(line_buf.len() as u64);
        if remaining == 0 {
            return LineRead::TooLong;
        }
        // Bound to a local so the `Take` adaptor outlives the read future it is
        // borrowed by; both are dropped before the next attempt, which is what
        // lets the recomputed `remaining` above take effect on a resumed read.
        let mut limited = (&mut *reader).take(remaining);
        let read = limited.read_until(b'\n', line_buf);

        let result = match idle_timeout {
            None => read.await,
            Some(limit) => {
                // Budget measured from the last *completed command*, not from
                // the start of this attempt: a client sending one byte per
                // almost-a-period must still hit the deadline instead of
                // resetting it forever.
                let left = limit.saturating_sub(last_activity.elapsed());
                match tokio::time::timeout(left, read).await {
                    Ok(r) => r,
                    Err(_) => {
                        if engine_approves_prune(conn_id, engine_tx, last_activity).await {
                            return LineRead::Idle;
                        }
                        continue;
                    }
                }
            }
        };

        return match result {
            Ok(0) => LineRead::Eof,
            Ok(_) if line_buf.ends_with(b"\n") => LineRead::Line,
            Ok(_) => LineRead::TooLong,
            Err(e) => LineRead::Error(e),
        };
    }
}

/// Fill `buf` completely, enforcing the idle deadline if one is configured.
///
/// Hand-rolled rather than `read_exact` because the deadline has to be able to
/// interrupt this read too. A `put` header commits the connection to a body,
/// and without this a client could send one header and then go silent forever —
/// a one-line bypass of the whole idle timeout. `read_exact` cannot be used
/// under a cancelling timeout: its progress lives inside the future, so a
/// cancelled attempt loses track of how much landed and a restart would refill
/// from the top. Tracking `filled` here keeps a resumed read correct.
///
/// Returns `Ok(true)` when the buffer is full, `Ok(false)` when the deadline
/// fired and the engine agreed to close.
async fn read_body_exact<R: AsyncRead + Unpin>(
    reader: &mut BufReader<R>,
    buf: &mut [u8],
    conn_id: u64,
    engine_tx: &mpsc::Sender<EngineMsg>,
    idle_timeout: Option<Duration>,
    last_activity: &mut Instant,
) -> io::Result<bool> {
    let mut filled = 0;
    while filled < buf.len() {
        let read = reader.read(&mut buf[filled..]);
        let n = match idle_timeout {
            None => read.await?,
            Some(limit) => {
                let left = limit.saturating_sub(last_activity.elapsed());
                match tokio::time::timeout(left, read).await {
                    Ok(r) => r?,
                    Err(_) => {
                        if engine_approves_prune(conn_id, engine_tx, last_activity).await {
                            return Ok(false);
                        }
                        continue;
                    }
                }
            }
        };
        if n == 0 {
            return Err(io::Error::from(io::ErrorKind::UnexpectedEof));
        }
        filled += n;
    }
    Ok(true)
}

/// Chunk size for discarding a body the server has already refused. The point
/// is to consume the bytes, not to keep them, and a refused body can be up to
/// `JOB_DATA_SIZE_LIMIT_MAX`.
const DRAIN_CHUNK: usize = 8192;

/// Discard exactly `n` bytes, enforcing the idle deadline if one is configured.
///
/// Used after the server has answered `JOB_TOO_BIG` or rejected a `put` line:
/// the declared body is still inbound and has to be consumed so it isn't parsed
/// as commands. Loops over a small scratch buffer instead of
/// `io::copy(take(n), sink())` so a deadline that fires part-way through knows
/// how much is left and can resume — `copy` reports its progress only on
/// success, so a cancelled one loses the count.
///
/// Returns `Ok(true)` when fully drained, `Ok(false)` when the deadline fired
/// and the engine agreed to close.
async fn drain_bytes<R: AsyncRead + Unpin>(
    reader: &mut BufReader<R>,
    n: u64,
    conn_id: u64,
    engine_tx: &mpsc::Sender<EngineMsg>,
    idle_timeout: Option<Duration>,
    last_activity: &mut Instant,
) -> io::Result<bool> {
    // Heap, not a `[u8; DRAIN_CHUNK]` local: this future is awaited from
    // `handle_connection`, and an inline array would be folded into that state
    // machine's size for every connection's whole lifetime, not just while
    // draining. Right-sized for small refusals, and allocated only on this
    // already-exceptional path.
    let mut scratch = vec![0u8; n.min(DRAIN_CHUNK as u64) as usize];
    let mut left = n;
    while left > 0 {
        let want = left.min(DRAIN_CHUNK as u64) as usize;
        let read = reader.read(&mut scratch[..want]);
        let got = match idle_timeout {
            None => read.await?,
            Some(limit) => {
                let limit_left = limit.saturating_sub(last_activity.elapsed());
                match tokio::time::timeout(limit_left, read).await {
                    Ok(r) => r?,
                    Err(_) => {
                        if engine_approves_prune(conn_id, engine_tx, last_activity).await {
                            return Ok(false);
                        }
                        continue;
                    }
                }
            }
        };
        if got == 0 {
            return Err(io::Error::from(io::ErrorKind::UnexpectedEof));
        }
        left -= got as u64;
    }
    Ok(true)
}

/// Outcome of reading a `put-batch` frame.
enum FrameRead {
    /// The frame's jobs, for the engine.
    Jobs(Vec<BatchJob>),
    /// The frame was read and refused: send this, then read the next
    /// command. Nothing reaches the engine.
    Refused(Response),
    /// The read failed, the peer closed, or the idle deadline fired.
    Close,
}

/// The chunk a `put-batch` frame is read through, and its buffer's first
/// capacity.
const FRAME_FIRST_CHUNK: usize = 64 * 1024;

/// How far to grow a `put-batch` frame's buffer, holding `filled` bytes of a
/// `total`-byte frame, before appending more to it: [`FRAME_FIRST_CHUNK`] to
/// start, then at most double what has arrived, and never past the frame. A
/// frame's line commits the server to nothing until its bytes come in, so a
/// client that sends one and goes quiet holds one chunk, not the 16 MiB its
/// line can name.
fn frame_grow_to(filled: usize, total: usize) -> usize {
    total.min(filled.saturating_add(filled.max(FRAME_FIRST_CHUNK)))
}

/// Read a `put-batch` frame of `bytes` and the `count` jobs in it. The whole
/// frame is read before any of it is looked at, so a refusal still consumes
/// it, and none of it is read as commands: that is what the frame length on
/// the command line is for. A frame over the limit is discarded unread. The
/// buffer grows as the frame arrives ([`frame_grow_to`]).
#[allow(clippy::too_many_arguments)]
async fn read_put_batch<R: AsyncRead + Unpin>(
    reader: &mut BufReader<R>,
    count: u32,
    bytes: u32,
    max_job_size: u32,
    conn_id: u64,
    engine_tx: &mpsc::Sender<EngineMsg>,
    idle_timeout: Option<Duration>,
    last_activity: &mut Instant,
) -> FrameRead {
    if bytes > protocol::put_batch_bytes_limit(max_job_size) {
        return match drain_bytes(
            reader,
            bytes.into(),
            conn_id,
            engine_tx,
            idle_timeout,
            last_activity,
        )
        .await
        {
            Ok(true) => FrameRead::Refused(Response::JobTooBig),
            Ok(false) | Err(_) => FrameRead::Close,
        };
    }
    // Read through a chunk and append, rather than zero-filling the frame
    // ahead of the bytes and reading into it: the zeroing would touch the
    // pages, making memory resident before anything arrives to fill it.
    let total = bytes as usize;
    let mut chunk = vec![0u8; total.min(FRAME_FIRST_CHUNK)];
    let mut frame = Vec::new();
    while frame.len() < total {
        let want = chunk.len().min(total - frame.len());
        match read_body_exact(
            reader,
            &mut chunk[..want],
            conn_id,
            engine_tx,
            idle_timeout,
            last_activity,
        )
        .await
        {
            Ok(true) => {}
            Ok(false) => {
                tracing::debug!(conn_id, "closing idle connection mid-frame");
                return FrameRead::Close;
            }
            Err(e) => {
                tracing::debug!(conn_id, error = %e, "put-batch frame read error");
                return FrameRead::Close;
            }
        }
        if frame.capacity() - frame.len() < want {
            // Exact, so the last step doesn't double the capacity past the
            // frame.
            frame.reserve_exact(frame_grow_to(frame.len(), total) - frame.len());
        }
        frame.extend_from_slice(&chunk[..want]);
    }
    match protocol::parse_put_batch_frame(&frame, count, max_job_size) {
        Ok(jobs) => FrameRead::Jobs(jobs),
        Err(resp) => FrameRead::Refused(resp),
    }
}

/// Serve one client connection.
///
/// **Idle pruning.** When `idle_timeout` is set, a connection that neither
/// completes a command nor sends a byte for that long is closed. The timer lives
/// here, in the connection's own task, rather than as a sweep over `ConnState`
/// in the engine tick, for three reasons:
///
/// - A worker parked in `reserve` — silent, but the single most legitimate thing
///   a connection can be doing, and the normal steady state for a worker pool —
///   is blocked awaiting its reply below, not reading. Its timer structurally
///   cannot fire, so it is excluded by construction instead of by a predicate
///   that has to be remembered and got right.
/// - A connection that has never sent a command has no `ConnState` at all
///   (`handle_command` registers lazily), so an engine-side sweep would miss the
///   cheapest way to hold a slot: connect and send nothing.
/// - No per-tick clock scan across every connection.
///
/// What this task cannot see is whether the connection holds reserved jobs, so
/// the deadline asks the engine before acting (`EnginePayload::IdleCheck`).
/// Closing is silent, for the same reason a refused connection is: the client is
/// not awaiting a reply, so an unsolicited line would be read as the response to
/// whatever it sends next.
/// Await the reply to a reserve that may park in the engine, while watching the
/// socket for the client going away.
///
/// A plain `reply_rx.await` reads nothing while it waits, so a client that died
/// mid-reserve was never noticed: its slot, fd and waiter entry stayed until a
/// job arrived, and that job then bounced through every such ghost before
/// reaching a live worker. Idle pruning can't help, as it exempts waiters.
///
/// On EOF or a read error this sends the engine `Hangup`, which ends the wait
/// with the reserve's empty answer. The reply is still awaited and written —
/// a half-closed client can read it — and the next read sees EOF and
/// disconnects as usual. beanstalkd does the same (`prot.c`, `STATE_WAIT`).
///
/// Bytes that arrive instead are the client's next command, pipelined: they
/// stay in `reader`'s buffer and the wait carries on unwatched, as it does
/// when the buffer already held some.
async fn await_parked_reply<R: AsyncRead + Unpin>(
    conn_id: u64,
    engine_tx: &mpsc::Sender<EngineMsg>,
    reader: &mut BufReader<R>,
    mut reply_rx: oneshot::Receiver<Response>,
) -> Result<Response, oneshot::error::RecvError> {
    if !reader.buffer().is_empty() {
        return reply_rx.await;
    }
    tokio::select! {
        biased;
        reply = &mut reply_rx => return reply,
        read = reader.fill_buf() => {
            let hung_up = read.map_or(true, |buf| buf.is_empty());
            if hung_up {
                let _ = engine_tx
                    .send(EngineMsg {
                        conn_id,
                        payload: EnginePayload::Hangup,
                    })
                    .await;
            }
        }
    }
    reply_rx.await
}

/// Most of its response buffer a connection keeps between responses.
const RESP_BUF_KEEP_BYTES: usize = 64 * 1024;

/// Write `resp` to the client, serialized in the connection's reusable
/// buffer `buf`. A job body, from `reserve` or a `peek`, goes out as it is
/// rather than copied in behind its line. A buffer grown past
/// [`RESP_BUF_KEEP_BYTES`] anyway, by a `reserve-batch` say, is shrunk once
/// sent, rather than held at that size until the connection closes.
async fn send_response<W: AsyncWrite + Unpin>(
    writer: &mut W,
    buf: &mut Vec<u8>,
    resp: &Response,
) -> io::Result<()> {
    buf.clear();
    let sent = match resp.split_body(buf) {
        Some(body) => {
            let mut parts = [IoSlice::new(buf), IoSlice::new(body), IoSlice::new(b"\r\n")];
            write_all_vectored(writer, &mut parts).await
        }
        None => {
            resp.serialize_into(buf);
            writer.write_all(buf).await
        }
    };
    buf.clear();
    buf.shrink_to(RESP_BUF_KEEP_BYTES);
    sent
}

/// Write all of `parts`, in as many writes as it takes.
async fn write_all_vectored<W: AsyncWrite + Unpin>(
    writer: &mut W,
    mut parts: &mut [IoSlice<'_>],
) -> io::Result<()> {
    while !parts.is_empty() {
        let n = writer.write_vectored(parts).await?;
        if n == 0 {
            return Err(io::ErrorKind::WriteZero.into());
        }
        IoSlice::advance_slices(&mut parts, n);
    }
    Ok(())
}

/// How long [`quit_is_next`] waits: what a client sent before it closed is
/// already here.
const QUIT_WAIT: Duration = Duration::from_secs(1);

/// Whether a client that a reply couldn't be written to had sent `quit` next.
/// It can while it waits in a reserve, and close without reading the answer.
/// It's done with its session then, and hasn't just lost its connection.
async fn quit_is_next<R: AsyncRead + Unpin>(reader: &mut BufReader<R>) -> bool {
    let mut line = [0; b"quit\r\n".len()];
    let read = tokio::time::timeout(QUIT_WAIT, reader.read_exact(&mut line)).await;
    matches!(read, Ok(Ok(_))) && line == *b"quit\r\n"
}

/// Serve the protocol on a connection. `reader` is buffered by the caller, so
/// one from the HTTP front keeps what arrived behind its request.
async fn handle_connection<R, W>(
    mut reader: BufReader<R>,
    mut writer: W,
    engine_tx: mpsc::Sender<EngineMsg>,
    max_job_size: u32,
    idle_timeout: Option<Duration>,
) where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let conn_id = NEXT_CONN_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let mut quit = false;

    // Read raw bytes, not a String: beanstalkd's protocol is byte-oriented, so
    // a non-UTF-8 command line must be answered with UNKNOWN_COMMAND rather than
    // dropping the connection (which a String read would do, since read_line
    // errors on invalid UTF-8).
    let mut line_buf: Vec<u8> = Vec::new();
    let mut resp_buf = Vec::with_capacity(256);
    let mut last_activity = Instant::now();

    loop {
        line_buf.clear();
        match read_command_line(
            &mut reader,
            &mut line_buf,
            conn_id,
            &engine_tx,
            idle_timeout,
            &mut last_activity,
        )
        .await
        {
            LineRead::Line => {}
            LineRead::Eof => break,
            LineRead::TooLong => {
                // Line exceeded MAX_LINE_LEN without a newline — bad client
                let _ = writer.write_all(b"BAD_FORMAT\r\n").await;
                break;
            }
            LineRead::Error(e) => {
                tracing::debug!("read error for conn {}: {}", conn_id, e);
                break;
            }
            LineRead::Idle => {
                tracing::debug!(
                    conn_id,
                    idle_secs = idle_timeout.map_or(0, |d| d.as_secs()),
                    "closing idle connection",
                );
                break;
            }
        }
        last_activity = Instant::now();

        // Strip trailing \r\n (byte-wise), then require valid UTF-8. A non-UTF-8
        // command line is answered with UNKNOWN_COMMAND — byte-oriented
        // beanstalkd responds rather than silently dropping the connection.
        let mut line = &line_buf[..];
        if line.ends_with(b"\n") {
            line = &line[..line.len() - 1];
        }
        if line.ends_with(b"\r") {
            line = &line[..line.len() - 1];
        }
        // Parse command
        let mut cmd = match protocol::parse_line(line) {
            Ok(cmd) => cmd,
            Err(resp) => {
                let _ = send_response(&mut writer, &mut resp_buf, &resp).await;
                // If the rejected line was a `put` with a known declared body
                // length, the body is still inbound — drain it (plus the
                // trailing CRLF) so the client's payload isn't parsed as
                // commands. Mirrors the JOB_TOO_BIG drain path below. A
                // `put-batch` line's frame is drained the same way; one that
                // doesn't say how long its frame is can't be, so the
                // connection closes, as for EXPECTED_CRLF. So it does on an
                // HTTP request, whose body may be a web page's.
                let to_drain = match protocol::refused_line_trailer(line) {
                    protocol::Trailer::None => None,
                    protocol::Trailer::Bytes(n) => Some(n),
                    protocol::Trailer::Unknown => break,
                };
                if let Some(to_drain) = to_drain {
                    match drain_bytes(
                        &mut reader,
                        to_drain,
                        conn_id,
                        &engine_tx,
                        idle_timeout,
                        &mut last_activity,
                    )
                    .await
                    {
                        Ok(true) => {}
                        Ok(false) | Err(_) => break,
                    }
                }
                continue;
            }
        };

        // Handle quit
        if matches!(cmd, Command::Quit) {
            quit = true;
            break;
        }

        if let Command::PutBatch { count, bytes, jobs } = &mut cmd {
            match read_put_batch(
                &mut reader,
                *count,
                *bytes,
                max_job_size,
                conn_id,
                &engine_tx,
                idle_timeout,
                &mut last_activity,
            )
            .await
            {
                FrameRead::Jobs(read) => *jobs = read,
                FrameRead::Refused(resp) => {
                    if send_response(&mut writer, &mut resp_buf, &resp)
                        .await
                        .is_err()
                    {
                        quit = quit_is_next(&mut reader).await;
                        break;
                    }
                    continue;
                }
                FrameRead::Close => break,
            }
        }

        // If it's a put or schedule-put, read the body
        let declared = match &cmd {
            Command::Put { bytes, .. } => Some(*bytes),
            Command::SchedulePut { bytes, .. } => *bytes,
            _ => None,
        };
        let body = if let Some(bytes) = declared {
            let body_size = bytes as usize;

            // Check size BEFORE allocating to prevent OOM from malicious clients
            if body_size > max_job_size as usize {
                // A refused schedule-put still has to reach the engine, so
                // that the sync it belongs to aborts; the engine replies.
                if !matches!(cmd, Command::SchedulePut { .. }) {
                    let _ = writer.write_all(b"JOB_TOO_BIG\r\n").await;
                }
                // Drain the body + \r\n so the connection stays usable
                let to_drain = body_size as u64 + 2;
                match drain_bytes(
                    &mut reader,
                    to_drain,
                    conn_id,
                    &engine_tx,
                    idle_timeout,
                    &mut last_activity,
                )
                .await
                {
                    Ok(true) => {}
                    Ok(false) | Err(_) => break,
                }
                let Command::SchedulePut { line, .. } = &mut cmd else {
                    continue;
                };
                *line = Err(Response::JobTooBig);
                None
            } else {
                let mut body_buf = vec![0u8; body_size + 2]; // +2 for \r\n
                match read_body_exact(
                    &mut reader,
                    &mut body_buf,
                    conn_id,
                    &engine_tx,
                    idle_timeout,
                    &mut last_activity,
                )
                .await
                {
                    // Deadline fired mid-body and the engine agreed to close. The
                    // partial body is discarded with the connection; nothing was
                    // acked, so the client's put simply never happened.
                    Ok(false) => {
                        tracing::debug!(conn_id, "closing idle connection mid-body");
                        break;
                    }
                    Ok(true) => {
                        // Verify trailing \r\n
                        if body_buf[body_size] != b'\r' || body_buf[body_size + 1] != b'\n' {
                            let _ = writer.write_all(b"EXPECTED_CRLF\r\n").await;
                            // Close rather than continue. A missing trailer means the
                            // declared `<bytes>` disagreed with what the client sent, so
                            // the stream is desynchronised and there is no way to locate
                            // the next command boundary — the excess is an unknown length
                            // by definition. Resuming the parse loop would interpret the
                            // remainder of the *body* as commands, which turns a client
                            // that miscounts bytes (UTF-16 `.length`, `String#length`
                            // instead of `#bytesize`) into a command-injection path for
                            // whoever controls the payload.
                            //
                            // beanstalkd resumes here; tuber deliberately does not. See
                            // the over-long command line above for the same reasoning.
                            break;
                        }
                        body_buf.truncate(body_size);

                        Some(body_buf)
                    }
                    Err(e) => {
                        tracing::debug!("body read error for conn {}: {}", conn_id, e);
                        break;
                    }
                }
            }
        } else {
            None
        };

        // Send to engine and await response. A reserve can park in the engine
        // indefinitely, so its wait also watches the socket.
        let can_park = matches!(
            cmd,
            Command::Reserve | Command::ReserveWithTimeout { .. } | Command::ReserveBatch { .. }
        );
        let (reply_tx, reply_rx) = oneshot::channel();
        let _ = engine_tx
            .send(EngineMsg {
                conn_id,
                payload: EnginePayload::Command {
                    cmd,
                    body,
                    reply_tx,
                },
            })
            .await;

        let reply = if can_park {
            await_parked_reply(conn_id, &engine_tx, &mut reader, reply_rx).await
        } else {
            reply_rx.await
        };
        match reply {
            Ok(resp) => {
                if send_response(&mut writer, &mut resp_buf, &resp)
                    .await
                    .is_err()
                {
                    quit = quit_is_next(&mut reader).await;
                    break;
                }
                if matches!(resp, Response::SessionTaken) {
                    break;
                }
            }
            Err(_) => break, // engine dropped
        }
    }

    // Disconnect
    let _ = engine_tx
        .send(EngineMsg {
            conn_id,
            payload: EnginePayload::Disconnect { quit },
        })
        .await;
}

mod busy;
mod cons;
mod lists;
mod losses;
mod rates;
mod schedules;
mod sessions;
mod status;
mod tick;

#[cfg(test)]
mod tests;
#[cfg(test)]
pub(crate) mod crash_tests;
#[cfg(test)]
pub(crate) mod promote_tests;
