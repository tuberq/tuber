use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;
use std::time::SystemTime;

use jiff::Timestamp;

use crate::session::SessionId;
use crate::wal::StateChangeReason;

pub const MAX_TUBE_NAME_LEN: usize = 200;
pub const URGENT_THRESHOLD: u32 = 1024;
/// Default per-job body cap. Raised from beanstalkd's 65535 once bodies
/// moved out to TOAST: with persistence on, a resident job costs ~512 B of
/// metadata regardless of body size, so the old 64 KiB ceiling no longer
/// tracks anything real.
///
/// The value is set by the *peak* cost, not the steady-state one. A body is
/// fully materialised in RAM on both put (read off the socket before the
/// engine sees it) and reserve/peek (`ServerState::fetch_body` reads TOAST
/// into a `Vec`), so the transient exposure is this value times the number
/// of concurrent puts and reserves in flight — and a client can force a
/// put-side allocation with nothing but a header line. 1 MiB matches Kafka's
/// `message.max.bytes` and NATS' `max_payload`, and stays well under
/// `body_store::DEFAULT_SEGMENT_SIZE` so TOAST compaction has something to
/// amortise over.
pub const JOB_DATA_SIZE_LIMIT_DEFAULT: u32 = 1_048_576;
pub const JOB_DATA_SIZE_LIMIT_MAX: u32 = 1_073_741_824;

/// Default total in-memory job budget. Backpressure (`OUT_OF_MEMORY`) rather
/// than a silent OOM kill. `0` on the command line means unlimited.
pub const JOBS_SIZE_LIMIT_DEFAULT: u64 = 1024 * 1024 * 1024;

const _: () = assert!(JOB_DATA_SIZE_LIMIT_DEFAULT <= JOB_DATA_SIZE_LIMIT_MAX);
// The per-job default must leave TOAST room to amortise: a body approaching
// the segment size makes the live-ratio compaction heuristic useless.
const _: () = assert!(
    (JOB_DATA_SIZE_LIMIT_DEFAULT as u64) < crate::body_store::DEFAULT_SEGMENT_SIZE / 8,
    "default job size should stay well under a TOAST segment"
);

/// Logical identifier for a body stored in the external body store
/// (`BodyStore`). Monotonic and never reused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct BodyId(pub u64);

/// Inline-body upper bound for the zero-heap-alloc `Tiny` variant.
/// Sized to fit a binary UUID (16B) and a `u64` decimal (≤20B) with
/// room to spare, while keeping the enum slot the same width as the
/// 24-byte `Vec<u8>`/`BodyId` payload it sits next to (23 bytes data +
/// 1 byte length).
pub const TINY_INLINE_BYTES: usize = 23;

/// Upper bound for inline-in-WAL bodies. Above this, bodies go through
/// the external body store so the per-body TOAST overhead amortises.
/// Below this they ride along inside the WAL FullJob record.
pub const HEAP_INLINE_MAX: usize = 256;

/// Single source of truth for the put-time / size-estimate placement
/// decision: a body goes to the external body store iff the store is
/// configured and the body is larger than the inline threshold.
pub fn should_externalize(body_len: usize, body_store_enabled: bool) -> bool {
    body_store_enabled && body_len > HEAP_INLINE_MAX
}

/// Where a job's body lives.
///
/// `Tiny` keeps very small bodies inside the enum slot itself (no heap
/// allocation). `Heap` keeps medium bodies on the heap but still inline
/// in the WAL record (no body-store traffic). `External` references a
/// body owned by the `BodyStore` (TOAST), with the body's CRC32 as the WAL
/// records it, so a read can check TOAST returned the body the WAL wrote.
/// The CRC is `None` only between replaying a pre-v9 record, which has
/// none, and startup taking it from the TOAST index.
#[derive(Debug, Clone)]
pub enum BodyRef {
    Tiny { len: u8, bytes: [u8; TINY_INLINE_BYTES] },
    Heap(Vec<u8>),
    External(BodyId, Option<u32>),
}

impl BodyRef {
    /// Wrap owned bytes in the cheapest inline tier. Bytes that fit in
    /// `TINY_INLINE_BYTES` go into the enum slot; larger ones stay on
    /// the heap. Never produces `External` — that decision lives at the
    /// put path where the body-store is available.
    pub fn new_inline(bytes: Vec<u8>) -> Self {
        if bytes.len() <= TINY_INLINE_BYTES {
            let mut buf = [0u8; TINY_INLINE_BYTES];
            buf[..bytes.len()].copy_from_slice(&bytes);
            BodyRef::Tiny { len: bytes.len() as u8, bytes: buf }
        } else {
            BodyRef::Heap(bytes)
        }
    }

    /// Number of body bytes resident in RAM. `External` returns 0
    /// because those bytes live in the body store, not this `Job`.
    /// Drives the in-memory budget accounting.
    pub fn len(&self) -> usize {
        match self {
            BodyRef::Tiny { len, .. } => *len as usize,
            BodyRef::Heap(v) => v.len(),
            BodyRef::External(..) => 0,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Borrow inline bytes if the body is `Tiny` or `Heap`. Returns
    /// `None` for `External` (where bytes live in the body store).
    pub fn as_inline_bytes(&self) -> Option<&[u8]> {
        match self {
            BodyRef::Tiny { len, bytes } => Some(&bytes[..*len as usize]),
            BodyRef::Heap(v) => Some(v.as_slice()),
            BodyRef::External(..) => None,
        }
    }

    /// If this body is inline (`Tiny` or `Heap`), take its bytes and
    /// leave an empty placeholder. Returns `None` for `External`. Used
    /// by the legacy WAL replay migration path.
    pub fn take_inline(&mut self) -> Option<Vec<u8>> {
        match self {
            BodyRef::Tiny { len, bytes } => {
                let v = bytes[..*len as usize].to_vec();
                *len = 0;
                Some(v)
            }
            BodyRef::Heap(_) => {
                let placeholder = BodyRef::Heap(Vec::new());
                let BodyRef::Heap(bytes) = std::mem::replace(self, placeholder) else {
                    unreachable!()
                };
                Some(bytes)
            }
            BodyRef::External(..) => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JobState {
    Ready,
    Reserved,
    Delayed,
    Buried,
}

impl JobState {
    pub fn as_str(&self) -> &'static str {
        match self {
            JobState::Ready => "ready",
            JobState::Reserved => "reserved",
            JobState::Delayed => "delayed",
            JobState::Buried => "buried",
        }
    }

    pub fn as_protocol_str(&self) -> &'static str {
        match self {
            JobState::Ready => "READY",
            JobState::Reserved => "RESERVED",
            JobState::Delayed => "DELAYED",
            JobState::Buried => "BURIED",
        }
    }

    /// The inverse of [`as_protocol_str`](Self::as_protocol_str). `None`
    /// for anything else, notably the `DELETED` of a dedup reply that hit a
    /// cooldown tombstone.
    pub fn from_protocol_str(s: &str) -> Option<JobState> {
        [JobState::Ready, JobState::Reserved, JobState::Delayed, JobState::Buried]
            .into_iter()
            .find(|state| state.as_protocol_str() == s)
    }
}

/// How long a job holds its `idp:` key, so that a put with the key adds no
/// job: what the tag has after the key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HeldUntil {
    /// Until the job is deleted, and for this many seconds after (0 if the
    /// tag doesn't say).
    Deleted(u32),
    /// Until a worker reserves the job (#63), and again if it comes back.
    Reserved,
}

impl HeldUntil {
    /// The tag's word for [`HeldUntil::Reserved`].
    pub const UNTIL_RESERVED: &str = "until-reserved";

    /// What ends the hold, as stats show it.
    pub fn as_str(self) -> &'static str {
        match self {
            HeldUntil::Deleted(_) => "deleted",
            HeldUntil::Reserved => "reserved",
        }
    }

    /// How many seconds the key is still taken for once the job is deleted.
    pub fn cooldown(self) -> u32 {
        match self {
            HeldUntil::Deleted(secs) => secs,
            HeldUntil::Reserved => 0,
        }
    }
}

/// Extension keys carried by `idp:`/`grp:`/`aft:`/`con:`/`rate:` put tags. Most
/// jobs have none, so `Job` holds these behind `Option<Box<JobExt>>` —
/// see the field comment there. Allocate only when a tag is present.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct JobExt {
    pub idempotency_key: Option<(String, HeldUntil)>,
    pub group: Option<String>,
    /// A `Box<str>`, which leaves room for `joined`.
    pub after_group: Option<Box<str>>,
    pub concurrency_key: Option<(String, u32)>,
    /// A `Box<str>`, as every job with any tag pays for this field.
    pub rate_key: Option<Box<str>>,
    /// The groups the job is in besides `group`: no put carries these, a
    /// duplicate put adds its own ([`JobExt::join`]).
    pub joined: Option<Box<JoinedGroups>>,
}

// Every job with a tag has one of these, and the allocator's next size after
// 128 bytes is 160.
const _: () = assert!(std::mem::size_of::<JobExt>() <= 128);

/// The groups that puts naming a job by its `idp:` key added it to, after its
/// first (#68), in the order they did. Boxed in [`JobExt`], as few jobs with
/// tags have any.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct JoinedGroups(Vec<Box<str>>);

/// The tags as a put line would carry them, defaults left out.
impl std::fmt::Display for JobExt {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut sep = "";
        let mut tag = |f: &mut std::fmt::Formatter<'_>, args: std::fmt::Arguments<'_>| {
            let r = write!(f, "{sep}{args}");
            sep = " ";
            r
        };
        match &self.idempotency_key {
            Some((key, HeldUntil::Deleted(0))) => tag(f, format_args!("idp:{key}"))?,
            Some((key, HeldUntil::Deleted(ttl))) => tag(f, format_args!("idp:{key}:{ttl}"))?,
            Some((key, HeldUntil::Reserved)) => {
                tag(f, format_args!("idp:{key}:{}", HeldUntil::UNTIL_RESERVED))?;
            }
            None => {}
        }
        if let Some(group) = &self.group {
            tag(f, format_args!("grp:{group}"))?;
        }
        if let Some(after) = &self.after_group {
            tag(f, format_args!("aft:{after}"))?;
        }
        match &self.concurrency_key {
            Some((key, 1)) => tag(f, format_args!("con:{key}"))?,
            Some((key, limit)) => tag(f, format_args!("con:{key}:{limit}"))?,
            None => {}
        }
        if let Some(key) = &self.rate_key {
            tag(f, format_args!("rate:{key}"))?;
        }
        Ok(())
    }
}

impl JobExt {
    /// The groups the job is in, the one it was put with first.
    pub fn groups(&self) -> impl Iterator<Item = &str> {
        self.group
            .as_deref()
            .into_iter()
            .chain(self.joined_groups())
    }

    /// The groups it's in besides `group`.
    pub fn joined_groups(&self) -> impl Iterator<Item = &str> {
        self.joined.iter().flat_map(|j| j.0.iter().map(|g| &**g))
    }

    /// Add the job to `group`, if it isn't in it: its first, if it has none.
    pub fn join(&mut self, group: &str) {
        if self.groups().any(|g| g == group) {
            return;
        }
        if self.group.is_none() {
            self.group = Some(group.to_owned());
        } else {
            self.joined.get_or_insert_default().0.push(group.into());
        }
    }

    /// True when every key is absent — such an ext should not be stored.
    pub fn is_empty(&self) -> bool {
        self.idempotency_key.is_none()
            && self.group.is_none()
            && self.after_group.is_none()
            && self.concurrency_key.is_none()
            && self.rate_key.is_none()
            && self.joined.is_none()
    }
}

/// When and why a buried job was buried.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Bury {
    /// In nanoseconds since the epoch: the order a tube's buried jobs are
    /// kicked in. No two jobs share one (`ServerState::next_buried_at`).
    pub at: u64,
    /// The name its worker gave (`bury ... reason=`), or tuber's own.
    pub reason: Option<Box<str>>,
}

#[derive(Debug, Clone)]
pub struct Job {
    pub id: u64,
    pub priority: u32,
    pub delay: Duration,
    pub ttr: Duration,
    pub body: BodyRef,
    pub state: JobState,
    /// Shared with the owning `Tube` (and every sibling job): one
    /// allocation per tube name, not per job. Clones are a refcount
    /// bump. Derefs to `&str`, so reads look like the `String` it
    /// replaced.
    pub tube_name: Arc<str>,

    // Future feature extension fields
    /// Rarely-used extension keys (`idp:`/`grp:`/`aft:`/`con:`/`rate:` put tags),
    /// boxed so the common untagged job pays 8 bytes instead of 128.
    /// `Job` lives by value in the server's job table, so its inline size
    /// multiplies across every slot (including empty ones); keep cold,
    /// mostly-absent fields behind a pointer.
    pub ext: Option<Box<JobExt>>,

    pub created_at: Instant,
    /// For delayed jobs: when it becomes ready.
    /// For reserved jobs: when TTR expires.
    pub deadline_at: Option<Instant>,

    /// Connection ID of the reserver, if reserved.
    pub reserver_id: Option<u64>,
    /// The session it's reserved in, if any, for the WAL: a start keeps such a
    /// job reserved. Shared with the connection's, so a reserve allocates
    /// nothing.
    pub session: Option<Arc<SessionId>>,

    /// When the job entered the state it's in: how long a ready one has waited
    /// for a worker, and a worker has held a reserved one.
    /// `ServerState::set_job_state` keeps it.
    pub state_since: Instant,

    // Counters
    pub reserve_ct: u32,
    pub timeout_ct: u32,
    /// Times the job was put back because the connection holding it closed.
    pub disconnect_ct: u32,
    /// Timeouts and disconnects since a worker last released or buried the
    /// job, or it was kicked. Enough of them bury it (`LossPolicy`).
    pub loss_streak: u32,
    pub release_ct: u32,
    /// Releases since the job's last kick, or since its put without one. A
    /// worker that buries a job after so many releases goes by this one, so
    /// that a kick gives the job its tries again (#56). Tuber doesn't act on
    /// it: a release can also mean "not now".
    pub releases_since_kick: u32,
    pub bury_ct: u32,
    pub kick_ct: u32,

    // WAL persistence fields. Never serialized — rebuilt on every
    // replay — so these can be as narrow as the values demand: segment
    // seqs start at 1 (NonZeroU32 keeps Option free), and the largest
    // possible record is a legacy v3/v4 FullJob inlining a body capped
    // at JOB_DATA_SIZE_LIMIT_MAX (1 GiB) — v7 bodies over 256 B live in
    // TOAST, referenced by id — so u32 is ample for both.
    pub wal_file_seq: Option<std::num::NonZeroU32>,
    pub wal_used: u32,
    pub created_at_epoch: u64,
    /// `None` unless the job is buried, so boxed: every other job pays only
    /// the pointer.
    pub bury: Option<Box<Bury>>,
}

impl Job {
    /// Count a change to `state` for `reason` in the job's counters. The server
    /// calls it as it journals a change (`ServerState::record_state_change`)
    /// and replay as it reads one back, so a restart leaves the counts as they
    /// were.
    pub fn count_change(&mut self, state: JobState, reason: StateChangeReason) {
        match reason {
            StateChangeReason::None => {}
            StateChangeReason::Reserve => self.reserve_ct += 1,
            StateChangeReason::Release => {
                self.release_ct += 1;
                self.releases_since_kick += 1;
            }
            StateChangeReason::Bury => self.bury_ct += 1,
            StateChangeReason::Kick => {
                self.kick_ct += 1;
                self.releases_since_kick = 0;
            }
            StateChangeReason::Timeout => self.timeout_ct += 1,
            StateChangeReason::Disconnect => self.disconnect_ct += 1,
        }
        match reason {
            StateChangeReason::None | StateChangeReason::Reserve => {}
            StateChangeReason::Release | StateChangeReason::Bury | StateChangeReason::Kick => {
                self.loss_streak = 0;
            }
            StateChangeReason::Timeout | StateChangeReason::Disconnect => {
                self.loss_streak = self.loss_streak.saturating_add(1);
                // One loss too many in a row (`LossPolicy`).
                if state == JobState::Buried {
                    self.bury_ct += 1;
                }
            }
        }
    }

    /// Whether the job is still in the delay it was put with. A released job
    /// can be delayed again, by a release or a loss, which takes a reserve
    /// first, or by a put that kicks it once it's buried (#62), which counts
    /// as a kick. One buried because its body couldn't be read may never have
    /// been reserved.
    pub fn never_ready(&self) -> bool {
        self.state == JobState::Delayed && (self.reserve_ct, self.kick_ct) == (0, 0)
    }

    pub fn new(
        id: u64,
        priority: u32,
        delay: Duration,
        ttr: Duration,
        body: Vec<u8>,
        tube_name: impl Into<Arc<str>>,
    ) -> Self {
        let now = Instant::now();
        let (state, deadline_at) = if delay.is_zero() {
            (JobState::Ready, None)
        } else {
            (JobState::Delayed, Some(now + delay))
        };

        Job {
            id,
            priority,
            delay,
            ttr,
            body: BodyRef::new_inline(body),
            state,
            tube_name: tube_name.into(),
            ext: None,
            created_at: now,
            deadline_at,
            reserver_id: None,
            session: None,
            state_since: now,
            reserve_ct: 0,
            timeout_ct: 0,
            disconnect_ct: 0,
            loss_streak: 0,
            release_ct: 0,
            releases_since_kick: 0,
            bury_ct: 0,
            kick_ct: 0,
            wal_file_seq: None,
            wal_used: 0,
            created_at_epoch: SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs(),
            bury: None,
        }
    }

    /// Returns the priority sort key for the ready heap: (priority, id).
    /// Lower priority number = higher urgency. Ties broken by lower id (FIFO).
    pub fn ready_key(&self) -> (u32, u64) {
        (self.priority, self.id)
    }

    /// The fields a `RESERVED` line carries after its byte count, for a
    /// connection that sent `reserve-meta on`: `key=value`, space-separated,
    /// under `stats-job`'s names and with its values, taken at `now`. Each tag
    /// follows the counts only when the job has it. Tube names and tag keys
    /// can't hold a space or `=` (`protocol::is_valid_name_byte`), so a client
    /// splits the line on spaces, then each field at its first `=`, and finds
    /// a field by its key. `docs/protocol.md` promises that no key holds a
    /// space or `=`, no value a space, and that the order isn't fixed: a field
    /// added here must keep to that. `con` is the job's `con:` limit and
    /// interval in force (`ServerState::con_in_force`), and `rate` its `rate:`
    /// interval (`rate_in_force`), which the keys' settings decide, not the
    /// job. `waited` is how long the job was ready before this reserve, which
    /// `state_since` no longer says.
    pub fn reserve_meta(
        &self,
        now: Instant,
        waited: Duration,
        con: (u32, Duration),
        rate: Duration,
    ) -> String {
        self.fields(
            now,
            format_args!("time-ready={}", waited.as_secs()),
            con,
            rate,
        )
    }

    /// `reserve_meta`'s fields, with `times` for those that depend on the
    /// job's state. `list-jobs` and `list-reserved` give them too.
    pub fn fields(
        &self,
        now: Instant,
        times: std::fmt::Arguments<'_>,
        con: (u32, Duration),
        rate: Duration,
    ) -> String {
        use std::fmt::Write;
        let mut meta = String::with_capacity(128);
        let _ = write!(
            meta,
            "tube={} pri={} delay={} ttr={} age={} {times} reserves={} timeouts={} disconnects={} \
             loss-streak={} releases={} buries={} kicks={} releases-since-kick={}",
            self.tube_name,
            self.priority,
            self.delay.as_secs(),
            self.ttr.as_secs(),
            now.duration_since(self.created_at).as_secs(),
            self.reserve_ct,
            self.timeout_ct,
            self.disconnect_ct,
            self.loss_streak,
            self.release_ct,
            self.bury_ct,
            self.kick_ct,
            self.releases_since_kick,
        );
        if let Some((key, until)) = self.idempotency_key() {
            let _ = write!(
                meta,
                " idempotency-key={key} idempotency-ttl={} idempotency-until={}",
                until.cooldown(),
                until.as_str(),
            );
        }
        if let Some(group) = self.group() {
            let _ = write!(meta, " group={group}");
            // How many, not which: they could be 200 kB (`stats-job` says).
            let groups = self.groups().count();
            if groups > 1 {
                let _ = write!(meta, " group-count={groups}");
            }
        }
        if let Some(after) = self.after_group() {
            let _ = write!(meta, " after-group={after}");
        }
        if let Some((key, _)) = self.concurrency_key() {
            let (limit, interval) = con;
            let _ = write!(
                meta,
                " concurrency-key={key} concurrency-limit={limit} concurrency-interval={}",
                interval.as_millis()
            );
        }
        if let Some(key) = self.rate_key() {
            let _ = write!(meta, " rate-key={key} rate-interval={}", rate.as_millis());
        }
        meta
    }

    /// How long until a reserved job's TTR runs out, or a delayed one is
    /// ready. Zero in any other state.
    pub fn time_left(&self, now: Instant) -> Duration {
        match self.state {
            JobState::Reserved | JobState::Delayed => self
                .deadline_at
                .map_or(Duration::ZERO, |d| d.saturating_duration_since(now)),
            JobState::Ready | JobState::Buried => Duration::ZERO,
        }
    }

    /// When a buried job was buried, as clients see it. It prints as RFC 3339
    /// in UTC, to the nanosecond: `list-jobs after=` takes it back, and a
    /// rounded one would skip jobs or repeat them.
    pub fn buried_time(&self) -> Option<Timestamp> {
        let bury = self.bury.as_ref()?;
        Some(Timestamp::from_nanosecond(bury.at.into()).unwrap_or(Timestamp::MAX))
    }

    pub fn bury_reason(&self) -> Option<&str> {
        self.bury.as_ref()?.reason.as_deref()
    }

    // --- extension-key accessors (see the `ext` field comment) ---

    pub fn idempotency_key(&self) -> Option<&(String, HeldUntil)> {
        self.ext.as_ref().and_then(|e| e.idempotency_key.as_ref())
    }

    /// The job's `idp:` key, if the job holds it in the state it's in: one
    /// with `until-reserved` doesn't while it's reserved.
    pub fn held_idp_key(&self) -> Option<&str> {
        let (key, until) = self.idempotency_key()?;
        (*until != HeldUntil::Reserved || self.state != JobState::Reserved).then_some(key)
    }

    pub fn group(&self) -> Option<&String> {
        self.ext.as_ref().and_then(|e| e.group.as_ref())
    }

    /// The groups the job is in: the one it was put with, and those
    /// duplicate puts added (#68).
    pub fn groups(&self) -> impl Iterator<Item = &str> {
        self.ext.iter().flat_map(|e| e.groups())
    }

    /// The groups it's in besides [`Job::group`].
    pub fn joined_groups(&self) -> impl Iterator<Item = &str> {
        self.ext.iter().flat_map(|e| e.joined_groups())
    }

    pub fn after_group(&self) -> Option<&str> {
        self.ext.as_ref().and_then(|e| e.after_group.as_deref())
    }

    pub fn concurrency_key(&self) -> Option<&(String, u32)> {
        self.ext.as_ref().and_then(|e| e.concurrency_key.as_ref())
    }

    pub fn rate_key(&self) -> Option<&str> {
        self.ext.as_ref().and_then(|e| e.rate_key.as_deref())
    }

    /// Mutable access to the extension keys, allocating the box on first
    /// use. Callers that may end up storing nothing should prefer
    /// `set_ext`, which never leaves an all-`None` allocation behind.
    pub fn ext_mut(&mut self) -> &mut JobExt {
        self.ext.get_or_insert_with(Default::default)
    }

    /// The job's tags, if it has any.
    pub fn ext(&self) -> Option<&JobExt> {
        self.ext.as_deref()
    }

    /// Store `ext` unless it is empty (all keys `None`).
    pub fn set_ext(&mut self, ext: JobExt) {
        self.ext = if ext.is_empty() {
            None
        } else {
            Some(Box::new(ext))
        };
    }

    // --- WAL tracking accessors (see the field comment) ---

    /// Record where this job's FullJob record lives in the WAL.
    pub fn set_wal_ref(&mut self, seq: u64, used: usize) {
        debug_assert!(seq <= u32::MAX as u64, "WAL segment seq overflows u32");
        debug_assert!(used <= u32::MAX as usize, "WAL record size overflows u32");
        self.wal_file_seq = std::num::NonZeroU32::new(seq as u32);
        self.wal_used = used as u32;
    }

    pub fn clear_wal_ref(&mut self) {
        self.wal_file_seq = None;
        self.wal_used = 0;
    }

    /// Segment seq as the WAL's native width.
    pub fn wal_seq(&self) -> Option<u64> {
        self.wal_file_seq.map(|s| s.get() as u64)
    }

    pub fn is_urgent(&self) -> bool {
        self.priority < URGENT_THRESHOLD
    }

    pub fn body_size(&self) -> usize {
        self.body.len()
    }
}

/// Collect every `BodyId` referenced by an External body in `jobs`. Used
/// by both the WAL replay's orphan filter (re-creates within the same
/// WAL invalidate orphan candidates) and the startup integrity pass
/// (TOAST bodies without a WAL anchor).
pub fn live_external_body_ids<I>(jobs: I) -> std::collections::HashSet<BodyId>
where
    I: IntoIterator,
    I::Item: std::borrow::Borrow<Job>,
{
    use std::borrow::Borrow;
    jobs.into_iter()
        .filter_map(|j| match &j.borrow().body {
            BodyRef::External(id, _) => Some(*id),
            BodyRef::Tiny { .. } | BodyRef::Heap(_) => None,
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_test_job(id: u64, pri: u32) -> Job {
        Job::new(
            id,
            pri,
            Duration::ZERO,
            Duration::from_secs(1),
            vec![],
            "default",
        )
    }

    // Mirrors cttest_job_creation
    #[test]
    fn test_job_creation() {
        let j = make_test_job(1, 10);
        assert_eq!(j.id, 1);
        assert_eq!(j.priority, 10);
        assert_eq!(j.state, JobState::Ready);
        assert_eq!(j.tube_name.as_ref(), "default");
    }

    // Mirrors cttest_job_cmp_pris
    #[test]
    fn test_job_cmp_priorities() {
        let j1 = make_test_job(1, 1);
        let j2 = make_test_job(2, 2);
        // Lower priority number is "less" (higher urgency)
        assert!(j1.ready_key() < j2.ready_key());
    }

    // Mirrors cttest_job_cmp_ids
    #[test]
    fn test_job_cmp_ids() {
        let j1 = make_test_job(1, 1);
        let j2 = make_test_job(2, 1);
        // Same priority, lower ID wins
        assert!(j1.ready_key() < j2.ready_key());
    }

    // Mirrors cttest_job_large_pris
    #[test]
    fn test_job_large_priorities() {
        let j1 = make_test_job(1, 0);
        let j2 = make_test_job(2, u32::MAX);
        assert!(j1.ready_key() < j2.ready_key());
    }

    // Mirrors cttest_job_hash_free -- in Rust this is just HashMap remove
    #[test]
    fn test_job_hash_free() {
        use std::collections::HashMap;
        let mut jobs: HashMap<u64, Job> = HashMap::new();
        let j = make_test_job(1, 1);
        jobs.insert(j.id, j);
        assert_eq!(jobs.len(), 1);
        jobs.remove(&1);
        assert_eq!(jobs.len(), 0);
    }

    // Mirrors cttest_job_hash_free_next
    #[test]
    fn test_job_hash_free_chain() {
        use std::collections::HashMap;
        let mut jobs: HashMap<u64, Job> = HashMap::new();
        let j1 = make_test_job(1, 1);
        let j2 = make_test_job(2, 1);
        jobs.insert(j1.id, j1);
        jobs.insert(j2.id, j2);
        assert_eq!(jobs.len(), 2);

        jobs.remove(&1);
        assert_eq!(jobs.len(), 1);
        assert!(jobs.contains_key(&2));

        jobs.remove(&2);
        assert_eq!(jobs.len(), 0);
    }

    // Mirrors cttest_job_all_jobs_used
    #[test]
    fn test_job_count() {
        use std::collections::HashMap;
        let mut jobs: HashMap<u64, Job> = HashMap::new();
        for i in 1..=5 {
            jobs.insert(i, make_test_job(i, 1));
        }
        assert_eq!(jobs.len(), 5);
        jobs.remove(&3);
        assert_eq!(jobs.len(), 4);
    }

    // Mirrors cttest_job_100_000_jobs
    #[test]
    fn test_job_100k_jobs() {
        use std::collections::HashMap;
        let mut jobs: HashMap<u64, Job> = HashMap::new();
        let n = 100_000u64;
        for i in 1..=n {
            jobs.insert(i, make_test_job(i, 1));
        }
        assert_eq!(jobs.len(), n as usize);

        for i in 1..=n {
            jobs.remove(&i);
        }
        assert_eq!(jobs.len(), 0);
    }

    #[test]
    fn test_job_state_str() {
        assert_eq!(JobState::Ready.as_str(), "ready");
        assert_eq!(JobState::Reserved.as_str(), "reserved");
        assert_eq!(JobState::Delayed.as_str(), "delayed");
        assert_eq!(JobState::Buried.as_str(), "buried");
    }

    #[test]
    fn test_job_state_since_creation() {
        let j = make_test_job(1, 10);
        assert_eq!(j.state_since, j.created_at);
    }

    #[test]
    fn test_body_ref_new_inline_picks_tier() {
        // ≤ TINY_INLINE_BYTES → Tiny, no heap allocation.
        let tiny = BodyRef::new_inline(b"abc".to_vec());
        assert!(matches!(tiny, BodyRef::Tiny { len: 3, .. }));
        assert_eq!(tiny.len(), 3);
        assert_eq!(tiny.as_inline_bytes(), Some(&b"abc"[..]));

        // exactly TINY_INLINE_BYTES → still Tiny.
        let edge = BodyRef::new_inline(vec![7u8; TINY_INLINE_BYTES]);
        assert!(matches!(edge, BodyRef::Tiny { .. }));
        assert_eq!(edge.len(), TINY_INLINE_BYTES);

        // TINY_INLINE_BYTES + 1 → Heap.
        let heap = BodyRef::new_inline(vec![8u8; TINY_INLINE_BYTES + 1]);
        assert!(matches!(heap, BodyRef::Heap(_)));
        assert_eq!(heap.len(), TINY_INLINE_BYTES + 1);
    }

    #[test]
    fn test_body_ref_job_new_uses_tier() {
        // 11-byte body fits in Tiny.
        let job = Job::new(
            1,
            10,
            Duration::ZERO,
            Duration::from_secs(1),
            b"hello-toast".to_vec(),
            "default",
        );
        assert!(matches!(job.body, BodyRef::Tiny { len: 11, .. }));
        assert_eq!(job.body_size(), 11);
        assert_eq!(job.body.as_inline_bytes(), Some(&b"hello-toast"[..]));

        // 64-byte body spills to Heap.
        let big = Job::new(
            2,
            10,
            Duration::ZERO,
            Duration::from_secs(1),
            vec![1u8; 64],
            "default",
        );
        assert!(matches!(big.body, BodyRef::Heap(_)));
        assert_eq!(big.body_size(), 64);
    }

    #[test]
    fn test_body_ref_take_inline_tiny() {
        let mut b = BodyRef::new_inline(b"abc".to_vec());
        assert!(matches!(b, BodyRef::Tiny { len: 3, .. }));
        assert_eq!(b.take_inline().as_deref(), Some(&b"abc"[..]));
        assert!(b.is_empty());
    }

    #[test]
    fn test_body_ref_take_inline_heap() {
        let mut b = BodyRef::Heap(b"a much longer body that won't fit in Tiny".to_vec());
        assert_eq!(
            b.take_inline().as_deref(),
            Some(&b"a much longer body that won't fit in Tiny"[..]),
        );
        assert!(matches!(b, BodyRef::Heap(ref v) if v.is_empty()));
    }

    #[test]
    fn test_body_ref_take_inline_external_returns_none() {
        let mut external = BodyRef::External(BodyId(7), Some(0xC0FFEE));
        assert!(external.take_inline().is_none());
        assert!(matches!(
            external,
            BodyRef::External(BodyId(7), Some(0xC0FFEE))
        ));
    }

    #[test]
    fn test_job_urgent() {
        let urgent = make_test_job(1, 0);
        assert!(urgent.is_urgent());

        let urgent2 = make_test_job(2, 1023);
        assert!(urgent2.is_urgent());

        let not_urgent = make_test_job(3, 1024);
        assert!(!not_urgent.is_urgent());
    }

    /// Pin the shipped defaults. `main.rs` wires both into clap via
    /// `default_value_t`, so these constants *are* the CLI defaults — a change
    /// here changes what every operator gets on upgrade, and should be
    /// deliberate enough to update this test. The invariants that relate them
    /// to other constants are enforced at compile time instead; see the
    /// `const _` blocks above.
    #[test]
    fn default_size_limits_are_pinned() {
        assert_eq!(JOB_DATA_SIZE_LIMIT_DEFAULT, 1024 * 1024);
        assert_eq!(JOBS_SIZE_LIMIT_DEFAULT, 1024 * 1024 * 1024);
    }
}
