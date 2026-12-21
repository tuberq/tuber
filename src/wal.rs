// Write-ahead log for persistence.
//
// When enabled via `-b <dir>`, all job mutations are logged to append-only files.
// On restart, the WAL is replayed to restore state.

use std::collections::{HashMap, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use jiff::Timestamp;

use crate::body_store::BodyStore;
use crate::body_store::DurablePoint;
use crate::id_hash::IdMap;
use crate::job::{BodyId, BodyRef, Bury, HeldUntil, Job, JobExt, JobState};
use crate::progress::{Progress, percent};
use crate::session::SessionId;

pub(crate) mod scan;
/// For other modules' tests that build segments.
#[cfg(test)]
pub(crate) use tests::serialize_record;

// --- Constants ---

const WAL_MAGIC: &[u8; 4] = b"TWAL";
/// Current WAL format version.
///
/// - v3: original format.
/// - v4: state-change records gained a `reason` byte.
/// - v5: `FullJob` records carry a `BodyId` instead of inline body bytes.
///   Bodies live in the external body store ("TOAST").
/// - v6: `FullJob` body field is a per-record `body_kind` discriminant
///   followed by either inline bytes (kind=0) or a `BodyId` (kind=1).
///   Small bodies stay inline in the WAL record; only larger ones
///   are pushed to the body store. The discriminant decouples the
///   on-disk format from the runtime threshold choice — changing
///   `HEAP_INLINE_MAX` doesn't require a format bump.
/// - v7: state-change records gained a `change_epoch_secs` (wall-clock
///   second the change was applied). A release/kick-to-delayed job
///   replays with its remaining delay instead of resetting to the
///   full delay on every restart. Pre-v7 records replay full-delay.
/// - v8: two new record types. A tombstone record carries an `idp:`
///   cooldown whole (tube, key, job id, expiry), so it no longer depends
///   on the job's put record surviving, and holds a reference on its
///   segment until it expires; compaction carries it forward. An id mark
///   opens every segment with the highest job id assigned so far, so ids
///   never go backwards when older segments are collected.
/// - v9: a TOAST mark record names how far the body store was durable at
///   each fsync (its recovery point), and a `FullJob` referencing a TOAST
///   body also carries the body's CRC32 (body kind 2). Startup uses the
///   first to tell a torn TOAST tail from corruption, and the second to
///   check TOAST holds the body the WAL wrote. See
///   `docs/toast-recovery-point.md`. Recurring schedules moved into the
///   WAL too, from two files beside it: a schedule set record holds one
///   owner's entries, and a schedule fired record one entry's last fire.
/// - v10: `FullJob` and state-change records can end in extension fields,
///   each an id, a length and its bytes ([`PayloadReader::ext_field`]). A
///   reader skips the ids it doesn't know, so a later field needs no bump.
///   A setting record holds a `con:` key's limit, a `rate:` key's interval or
///   a tube's pause, so they outlast a restart ([`StoredSetting`]).
/// - v11: integers are LEB128 varints, a record's job id and length too. A
///   `FullJob`'s flags byte says which of its rarer parts follow, and its TTR
///   is in seconds when it's whole. A `StateChange` holds its state and
///   reason in one byte, its delay in an extension field, and no expiry.
///   See `docs/wal-format.md`, "v11: varints".
///
/// The version this binary writes, unless [`WalConfig::format`] says
/// otherwise.
pub const WAL_VERSION: u32 = 10;
/// The newest WAL version this binary reads: one past what it writes, so a
/// directory a later release has written to can be started on by this one.
pub const WAL_VERSION_MAX: u32 = 11;
/// The oldest WAL version this binary reads.
pub const WAL_VERSION_MIN: u32 = 3;
/// The versions this binary can write ([`WalConfig::format`]).
pub const WAL_VERSIONS_WRITTEN: std::ops::RangeInclusive<u32> = 10..=WAL_VERSION_MAX;

// v6 body_kind discriminant values
const BODY_KIND_INLINE: u8 = 0x00;
const BODY_KIND_EXTERNAL: u8 = 0x01;
const BODY_KIND_EXTERNAL_CRC: u8 = 0x02; // v9
const HEADER_SIZE: usize = 12; // magic(4) + version(4) + generation(4)
const RECORD_TYPE_FULL_JOB: u8 = 0x01;
const RECORD_TYPE_STATE_CHANGE: u8 = 0x02;
const RECORD_TYPE_TOMBSTONE: u8 = 0x03; // v8
const RECORD_TYPE_ID_MARK: u8 = 0x04; // v8
const RECORD_TYPE_TOAST_MARK: u8 = 0x05; // v9
const RECORD_TYPE_SCHEDULE_SET: u8 = 0x06; // v9
const RECORD_TYPE_SCHEDULE_FIRED: u8 = 0x07; // v9
const RECORD_TYPE_SETTING: u8 = 0x08; // v10
/// First version with tombstone and id-mark records.
const WAL_VERSION_TOMBSTONES: u32 = 8;
/// First version with TOAST marks and body CRCs.
const WAL_VERSION_TOAST_MARKS: u32 = 9;
/// First version with schedule records.
const WAL_VERSION_SCHEDULES: u32 = 9;
/// First version with extension fields.
const WAL_VERSION_EXT_FIELDS: u32 = 10;
/// First version with setting records.
const WAL_VERSION_SETTINGS: u32 = 10;
/// First version whose losses count towards a job's loss streak.
const WAL_VERSION_LOSS_STREAKS: u32 = 10;
/// First version whose integers are varints, with the `FullJob` and
/// `StateChange` layouts that came with them.
const WAL_VERSION_VARINTS: u32 = 11;

// Setting kinds
const SETTING_UNKNOWN: u8 = 0;
const SETTING_CON_LIMIT: u8 = 1;
const SETTING_TUBE_PAUSE: u8 = 2;
const SETTING_RATE_INTERVAL: u8 = 3;

// A FullJob's extension fields
const EXT_RATE_KEY: u8 = 1;
const EXT_BURIED_AT: u8 = 2;
const EXT_DISCONNECTS: u8 = 3;
const EXT_LOSS_STREAK: u8 = 4;
const EXT_BURY_REASON: u8 = 5;
const EXT_SESSION: u8 = 6;
/// One for each group after the job's first.
const EXT_JOINED_GROUP: u8 = 7;
const EXT_IDP_UNTIL_RESERVED: u8 = 8;
const EXT_RELEASES_SINCE_KICK: u8 = 9;

// And a StateChange's, numbered separately
const STATE_CHANGE_EXT_BURIED_AT: u8 = 1;
const STATE_CHANGE_EXT_BURY_REASON: u8 = 2;
const STATE_CHANGE_EXT_SESSION: u8 = 3;
const STATE_CHANGE_EXT_JOINED_GROUP: u8 = 4;
/// The new delay (v11), which v10 had in the fixed layout.
const STATE_CHANGE_EXT_DELAY: u8 = 5;

// A v11 FullJob's flags: which of its parts follow, and the TTR's unit.
const FLAG_DELAY: u8 = 1 << 0;
const FLAG_COUNTERS: u8 = 1 << 1;
const FLAG_IDP_KEY: u8 = 1 << 2;
const FLAG_GROUP: u8 = 1 << 3;
const FLAG_AFTER_GROUP: u8 = 1 << 4;
const FLAG_CON_KEY: u8 = 1 << 5;
const FLAG_TTR_NANOS: u8 = 1 << 6;
/// The one bit no v11 tuber sets.
const FLAG_UNUSED: u8 = 1 << 7;

/// Size of an id-mark record: type(1) + high_water(8) + payload_len(4) + crc(4).
#[cfg(test)]
const ID_MARK_RECORD_SIZE: usize = 1 + 8 + 4 + 4;
/// Size of a TOAST mark record: type(1) + seq(8) + payload_len(4) +
/// offset(8) + crc(4).
#[cfg(test)]
const TOAST_MARK_RECORD_SIZE: usize = 1 + 8 + 4 + 8 + 4;
const STATE_CHANGE_PAYLOAD_LEN_V3: u32 = 21;
const STATE_CHANGE_PAYLOAD_LEN_V4: u32 = 22; // v4: added reason byte
const STATE_CHANGE_PAYLOAD_LEN_V7: u32 = 30; // v7: added change_epoch_secs (u64)
/// Payload length written by the current serializer (v7).
const STATE_CHANGE_PAYLOAD_LEN: u32 = STATE_CHANGE_PAYLOAD_LEN_V7;
/// Size of a state change record: type(1) + job_id(8) + payload_len(4) + payload + crc(4)
const STATE_CHANGE_RECORD_SIZE: usize = 1 + 8 + 4 + STATE_CHANGE_PAYLOAD_LEN as usize + 4;
/// Default cap on a single WAL segment before rotation (10 MiB).
pub const DEFAULT_MAX_FILE_SIZE: usize = 10 * 1024 * 1024;
const FILE_PREFIX: &str = "binlog.";
/// Userland write buffer capacity per WAL file. Amortises syscall overhead.
/// Durability is not affected: every path that calls `sync_all` first calls `flush`.
const BUF_CAPACITY: usize = 64 * 1024;
/// Default interval between fsyncs. `Duration::ZERO` means fsync on every write.
pub const DEFAULT_SYNC_INTERVAL: Duration = Duration::from_millis(100);

// --- State encoding ---

fn state_to_u8(state: JobState) -> u8 {
    match state {
        JobState::Ready => 0,
        JobState::Reserved => 1,
        JobState::Delayed => 2,
        JobState::Buried => 3,
    }
}

const STATE_DELETED: u8 = 0xFF;
/// A deleted job's state in a v11 `StateChange`, whose state has three bits.
const STATE_DELETED_V11: u8 = 7;

// --- State change reason encoding ---

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum StateChangeReason {
    #[default]
    None = 0,
    Reserve = 1,
    Release = 2,
    Bury = 3,
    Kick = 4,
    Timeout = 5,
    /// The connection holding the job closed (v10+).
    Disconnect = 6,
}

fn reason_to_u8(r: StateChangeReason) -> u8 {
    r as u8
}

fn u8_to_reason(v: u8) -> StateChangeReason {
    match v {
        1 => StateChangeReason::Reserve,
        2 => StateChangeReason::Release,
        3 => StateChangeReason::Bury,
        4 => StateChangeReason::Kick,
        5 => StateChangeReason::Timeout,
        6 => StateChangeReason::Disconnect,
        _ => StateChangeReason::None,
    }
}

fn u8_to_state(v: u8) -> Option<JobState> {
    match v {
        0 => Some(JobState::Ready),
        1 => Some(JobState::Reserved),
        2 => Some(JobState::Delayed),
        3 => Some(JobState::Buried),
        _ => None,
    }
}

// --- Varints (v11) ---

/// `v` as LEB128: seven bits a byte, the lowest first, with the top bit set
/// on every byte but the last. Returns the bytes and how many there are.
fn varint(mut v: u64) -> ([u8; 10], usize) {
    let mut out = [0; 10];
    let mut n = 0;
    while v >= 0x80 {
        out[n] = v as u8 | 0x80;
        v >>= 7;
        n += 1;
    }
    out[n] = v as u8;
    (out, n + 1)
}

/// The LEB128 value `data` starts with, and how many bytes it took.
/// `Truncated` if `data` ends inside it. `InvalidData` if it's longer than
/// it need be, which no tuber writes, or holds more than 64 bits.
fn read_varint(data: &[u8]) -> Result<(u64, usize), WalError> {
    let mut v = 0;
    for (i, &byte) in data.iter().enumerate().take(10) {
        if i == 9 && byte > 1 {
            return Err(WalError::InvalidData);
        }
        v |= u64::from(byte & 0x7f) << (7 * i);
        if byte & 0x80 == 0 {
            if byte == 0 && i > 0 {
                return Err(WalError::InvalidData);
            }
            return Ok((v, i + 1));
        }
    }
    Err(WalError::Truncated)
}

/// A signed value as an unsigned one, small either side of 0: 0, -1, 1, -2
/// become 0, 1, 2, 3.
fn zigzag(v: i64) -> u64 {
    ((v << 1) ^ (v >> 63)) as u64
}

fn unzigzag(v: u64) -> i64 {
    (v >> 1) as i64 ^ -((v & 1) as i64)
}

// --- Error type ---

#[derive(Debug)]
pub enum WalError {
    Io(io::Error),
    BadMagic,
    BadVersion(u32),
    BadCrc,
    Truncated,
    InvalidData,
    UnknownRecordType(u8),
}

impl From<io::Error> for WalError {
    fn from(e: io::Error) -> Self {
        WalError::Io(e)
    }
}

impl std::fmt::Display for WalError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            WalError::Io(e) => write!(f, "WAL I/O error: {}", e),
            WalError::BadMagic => write!(f, "WAL bad magic"),
            WalError::BadVersion(v) => write!(f, "WAL bad version: {}", v),
            WalError::BadCrc => write!(f, "WAL CRC mismatch"),
            WalError::Truncated => write!(f, "WAL record truncated"),
            WalError::InvalidData => write!(f, "WAL invalid data"),
            WalError::UnknownRecordType(t) => write!(f, "WAL unknown record type: {}", t),
        }
    }
}

/// How far above the newest version this binary reads a segment's header
/// can be and still be taken for a newer tuber's ([`NewerFormat`]). A
/// version further up is no version a tuber could have written, so it's
/// damage, which `--wal-skip-corrupt` can get past. At one format version a
/// release, this lasts for years.
pub const NEWER_FORMAT_SPAN: u32 = 16;

/// Whether `version`, from a segment header, is one a newer tuber than this
/// one, reading up to `newest`, could have written.
pub(crate) fn written_by_a_newer_tuber(version: u32, newest: u32) -> bool {
    version
        .checked_sub(newest)
        .is_some_and(|ahead| (1..=NEWER_FORMAT_SPAN).contains(&ahead))
}

/// A segment a newer tuber wrote: a whole header with the store's magic and
/// a format version up to [`NEWER_FORMAT_SPAN`] above the newest this binary
/// reads. That isn't damage (a crash leaves a header cut short, not one from
/// the future), and replaying
/// past it would lose its records, so startup refuses it before touching
/// any segment, `--wal-skip-corrupt` or not. [`Wal::open`] returns it for a
/// WAL segment and [`BodyStore::open_with_recovery_point`] for a TOAST one,
/// as an `io::Error` it can be taken back out of with
/// `err.get_ref().and_then(|e| e.downcast_ref::<NewerFormat>())`.
///
/// [`BodyStore::open_with_recovery_point`]: crate::body_store::BodyStore::open_with_recovery_point
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewerFormat {
    /// `"WAL"` or `"TOAST"`.
    pub store: &'static str,
    pub segment: PathBuf,
    /// The segment's version.
    pub version: u32,
    /// The versions this binary reads.
    pub reads: std::ops::RangeInclusive<u32>,
}

impl std::fmt::Display for NewerFormat {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{store} segment {} was written by a newer tuber ({store} v{}; this binary \
             reads v{}-v{}). Start the newer version, or restore the backup taken before \
             upgrading. If no newer tuber has run on this directory, the header is damaged: \
             move the segment aside to start without its records.",
            self.segment.display(),
            self.version,
            self.reads.start(),
            self.reads.end(),
            store = self.store,
        )
    }
}

impl std::error::Error for NewerFormat {}

impl From<NewerFormat> for io::Error {
    fn from(e: NewerFormat) -> Self {
        io::Error::other(e)
    }
}

/// Damage that stops startup: a WAL or TOAST segment that holds what was
/// once durable and can't be read whole. The message names the segment and
/// the way forward. Inside the `io::Error` that [`Wal::replay`] and
/// [`BodyStore::open_with_recovery_point`] return, so `tuber check` can tell
/// it from a refusal that loses nothing.
///
/// [`BodyStore::open_with_recovery_point`]: crate::body_store::BodyStore::open_with_recovery_point
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Damaged(pub String);

impl std::fmt::Display for Damaged {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Damaged {}

impl From<Damaged> for io::Error {
    fn from(e: Damaged) -> Self {
        io::Error::other(e)
    }
}

/// Something a start did to a WAL or TOAST file beyond reading it. The
/// server logs each as it happens; [`Wal::startup_changes`] and
/// [`BodyStore::startup_changes`] keep them for `tuber check`.
///
/// [`BodyStore::startup_changes`]: crate::body_store::BodyStore::startup_changes
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StartupChange {
    pub path: PathBuf,
    /// What was found, as the log says it, e.g. "has a corrupt record at
    /// offset 120 of 300 bytes (...)".
    pub found: String,
    pub action: ChangeAction,
    /// Whether what went had been durable. False only for what a crash
    /// leaves: a torn tail, or a segment created just before it.
    pub lost: bool,
    /// The TOAST bodies of the jobs whose records went, kept beside the
    /// segment's `.corrupt` copy, if any of its dropped records name one.
    pub kept: Option<KeptBodies>,
}

/// The TOAST bodies a start kept for the jobs whose records it cut from a
/// WAL segment (`BodyStore::keep`), so they can still be put again: once
/// no record names a body, the start drops it from TOAST (#100).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeptBodies {
    /// `<segment>.corrupt.bodies` ([`kept_bodies_path`]), if `bodies`
    /// isn't 0.
    pub path: PathBuf,
    pub bodies: u64,
    /// The bodies the records named that TOAST didn't have, or couldn't
    /// read.
    pub gone: u64,
}

/// What a start did to a file ([`StartupChange`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChangeAction {
    /// Cut at byte `at`, dropping the `dropped` bytes past it. A damaged
    /// segment's copy is kept as `.corrupt` first, if it could be.
    Cut { at: u64, dropped: u64 },
    /// Moved aside whole, as `.corrupt`.
    SetAside,
    /// Replayed without, left where it is: moving it aside failed.
    Skipped,
    /// Removed: it held nothing.
    Removed,
    /// Its torn file header written again.
    HeaderRewritten,
    /// Left as it is: it ends before the TOAST recovery point, so the
    /// bodies that were past its end are gone.
    EndsEarly,
    /// A standby's copy lacks some or all of a segment it had fsynced, and
    /// was promoted without it.
    Missing,
}

impl std::fmt::Display for StartupChange {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} {}: ", self.path.display(), self.found)?;
        match self.action {
            ChangeAction::Cut { at, dropped } => {
                write!(f, "cut at byte {at}, dropping the {dropped} bytes past it")?
            }
            ChangeAction::SetAside => write!(f, "set aside as .corrupt")?,
            ChangeAction::Skipped => write!(
                f,
                "left in place and replayed without, as setting it aside failed"
            )?,
            ChangeAction::Removed => write!(f, "removed")?,
            ChangeAction::HeaderRewritten => write!(f, "header written again")?,
            ChangeAction::EndsEarly => write!(f, "the bodies past its end are gone")?,
            ChangeAction::Missing => write!(f, "promoted without what it lacks")?,
        }
        if !self.lost {
            write!(f, " (what a crash leaves)")?;
        }
        if let Some(kept) = &self.kept {
            write!(f, "; {kept}")?;
        }
        Ok(())
    }
}

impl std::fmt::Display for KeptBodies {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let named = self.bodies + self.gone;
        let bodies = if named == 1 { "body" } else { "bodies" };
        match (self.bodies, self.gone) {
            (0, gone) => write!(
                f,
                "the {gone} TOAST {bodies} the dropped records name had gone"
            ),
            (kept, 0) => write!(
                f,
                "kept the {kept} TOAST {bodies} the dropped records name as {}",
                self.path.display()
            ),
            (kept, gone) => write!(
                f,
                "kept {kept} of the {named} TOAST {bodies} the dropped records name as {} \
                 ({gone} had gone)",
                self.path.display()
            ),
        }
    }
}

// --- WAL record types ---

/// The format versions of a WAL directory's segments (`Wal::format_versions`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FormatVersions {
    /// The lowest version of any segment.
    pub min: u32,
    /// The newest segment's version: what the last server to start wrote.
    pub newest: u32,
}

/// A record that holds a reference on its segment until it is released:
/// the segment's seq and the record's size.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecordRef {
    pub seq: u64,
    pub len: u32,
}

/// An idempotency tombstone recovered from WAL replay.
#[derive(Debug)]
pub struct IdpTombstone {
    pub tube_name: std::sync::Arc<str>,
    pub key: String,
    pub job_id: u64,
    pub expires_at: SystemTime,
    /// Its v8 tombstone record. `None` for a cooldown rebuilt from a pre-v8
    /// delete record, which holds no reference and must be rewritten.
    pub record: Option<RecordRef>,
}

/// A recurring schedule entry as the WAL holds it. `line` is its
/// `schedule-put` arguments, parsed back through the protocol parser on
/// restore, so a restored entry passes exactly the checks a synced one did.
#[derive(Debug, Clone, PartialEq)]
pub struct ScheduleRecord<B = Vec<u8>> {
    pub line: String,
    /// Owned when replayed; borrowed from the entry when written.
    pub body: B,
    /// When its definition took effect.
    pub synced_at: Timestamp,
    pub last_fire: Option<Timestamp>,
}

/// The schedules [`Wal::replay`] found ([`Wal::take_replayed_schedules`]).
#[derive(Debug, Default)]
pub struct ReplayedSchedules {
    /// Each owner's latest set, and the record holding it.
    pub sets: HashMap<String, (Vec<ScheduleRecord>, RecordRef)>,
    /// Last fires written since their owner's set, by (owner, name), and
    /// the records holding them.
    pub stamps: HashMap<(String, String), (Option<Timestamp>, RecordRef)>,
    /// Whether any schedule record was read, an owner's removal included:
    /// the WAL holds the schedules, not files an earlier tuber kept.
    pub seen: bool,
}

/// A setting made on a running server, as the WAL holds it (v10). A record
/// holds one, superseding any earlier record of the same one; `None` clears
/// it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoredSetting {
    /// `con-set`'s limit on a `con:` key.
    ConLimit { key: String, limit: Option<u32> },
    /// `rate-set`'s interval on a `rate:` key.
    RateInterval {
        key: String,
        interval: Option<Duration>,
    },
    /// A tube's pause.
    TubePause {
        tube: String,
        pause: Option<StoredPause>,
    },
    /// A kind this tuber doesn't know, which a later one wrote: skipped.
    Unknown,
}

/// A tube's pause: `length` from when it was paused, to `ends_at`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StoredPause {
    pub length: Duration,
    pub ends_at: Timestamp,
}

impl StoredSetting {
    /// Which setting this is: its kind and the key or tube it's on.
    fn slot(&self) -> Option<(u8, String)> {
        match self {
            StoredSetting::ConLimit { key, .. } => Some((SETTING_CON_LIMIT, key.clone())),
            StoredSetting::RateInterval { key, .. } => Some((SETTING_RATE_INTERVAL, key.clone())),
            StoredSetting::TubePause { tube, .. } => Some((SETTING_TUBE_PAUSE, tube.clone())),
            StoredSetting::Unknown => None,
        }
    }

    /// Whether the record sets something that still holds at `now`, rather
    /// than clearing it: one that does holds a reference on its segment.
    fn holds_at(&self, now: Timestamp) -> bool {
        match self {
            StoredSetting::ConLimit { limit, .. } => limit.is_some(),
            StoredSetting::RateInterval { interval, .. } => interval.is_some(),
            StoredSetting::TubePause { pause, .. } => pause.is_some_and(|p| p.ends_at > now),
            StoredSetting::Unknown => false,
        }
    }
}

/// What [`Wal::replay`] returns: `(jobs, next_job_id, idempotency
/// tombstones, orphaned body ids)`.
pub type ReplayOutcome = (
    IdMap<u64, Box<Job>>,
    u64,
    Vec<IdpTombstone>,
    Vec<BodyId>,
);

/// A change to a job's state, field for field as its record holds it.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct StateChange {
    pub job_id: u64,
    /// `None` for a delete.
    pub new_state: Option<JobState>,
    pub new_priority: u32,
    pub new_delay_nanos: u64,
    /// When the cooldown a delete leaves ends; 0 = none. Before v8, which
    /// gives a cooldown a record of its own.
    pub expiry_epoch_secs: u64,
    pub reason: StateChangeReason,
    /// Wall-clock second at which this change was applied (v7+). Lets a
    /// release/kick-to-delayed job replay with its *remaining* delay rather
    /// than resetting to the full delay on every restart. 0 = absent
    /// (pre-v7 record) → fall back to full delay.
    pub change_epoch_secs: u64,
    /// For a bury, the job's `Bury::at` (v10+). 0 = absent.
    pub buried_at: u64,
    /// And its `Bury::reason`.
    pub bury_reason: Option<Box<str>>,
    /// For a change to reserved, the session it's reserved in (v10+), if any:
    /// a replay keeps such a job reserved, and puts back any other.
    pub session: Option<SessionId>,
    /// The group a duplicate put added the job to (v10+), if that's what
    /// changed it or came with it ([`JobExt::join`]).
    pub joined_group: Option<Box<str>>,
}

#[derive(Debug)]
pub enum WalRecord {
    FullJob(Box<Job>),
    StateChange(StateChange),
    /// An `idp:` cooldown (v8+): `key` in `tube` stays taken by `job_id`
    /// until `expires_epoch_secs`. Supersedes any earlier record for the
    /// same tube and key; `expires_epoch_secs == 0` clears the cooldown.
    Tombstone {
        job_id: u64,
        tube: String,
        key: String,
        expires_epoch_secs: u64,
    },
    /// The highest job id assigned when its segment was created (v8+).
    IdMark {
        high_water: u64,
    },
    /// How far the body store was durable when this record was written
    /// (v9+): the TOAST recovery point.
    ToastMark(DurablePoint),
    /// One owner's recurring schedules (v9+), replacing its earlier set
    /// and every last fire written since. Empty once the owner has none.
    ScheduleSet {
        owner: String,
        entries: Vec<ScheduleRecord>,
    },
    /// An entry's last fire (v9+), superseding the one in its owner's set
    /// and any earlier record. `None` when a refused fire is put back on
    /// an entry that hadn't fired.
    ScheduleFired {
        owner: String,
        name: String,
        last_fire: Option<Timestamp>,
    },
    /// A `con:` key's limit, a `rate:` key's interval or a tube's pause (v10+).
    Setting(StoredSetting),
}

impl WalRecord {
    /// Borrow this record as the [`WalEvent`] the live tee would have
    /// reported for it. Lets a consumer that both scans history with a
    /// [`WalReader`] and follows the tee run *one* match over both, which
    /// is what makes "one record shape" (see [`WalEvent`]) true in practice
    /// rather than only on paper.
    pub fn as_event(&self) -> WalEvent<'_> {
        match self {
            WalRecord::FullJob(job) => WalEvent::Put { job },
            WalRecord::StateChange(change) => WalEvent::StateChange(change.clone()),
            WalRecord::Tombstone {
                job_id,
                tube,
                key,
                expires_epoch_secs,
            } => WalEvent::Tombstone {
                job_id: *job_id,
                tube,
                key,
                expires_epoch_secs: *expires_epoch_secs,
            },
            WalRecord::IdMark { high_water } => WalEvent::IdMark {
                high_water: *high_water,
            },
            WalRecord::ToastMark(point) => WalEvent::ToastMark(*point),
            WalRecord::ScheduleSet { owner, entries } => WalEvent::ScheduleSet {
                owner,
                entries: ScheduleEntries(entries),
            },
            WalRecord::ScheduleFired {
                owner,
                name,
                last_fire,
            } => WalEvent::ScheduleFired {
                owner,
                name,
                last_fire: *last_fire,
            },
            WalRecord::Setting(setting) => WalEvent::Setting(setting),
        }
    }
}

// --- Observation ---

/// Byte-exact location of a record in the WAL: the segment's sequence
/// number and the offset of the record's first byte within that segment
/// (header included, so the first record of a segment sits at
/// `HEADER_SIZE`). Lexicographic order is log order: `a < b` means `a` was
/// appended before `b`. Positions are stable across restarts — they name
/// bytes in files, not anything in memory — which makes them usable as a
/// resume cursor by external readers (backups, replication, audit tails).
///
/// The fields are private on purpose. A position is log *identity*, and
/// identity grows a generation number the moment failover exists: after a
/// promotion, two divergent logs both have a `seg 7, offset 4096` and only
/// a generation tells them apart. So external code never assembles one
/// from parts — it takes positions from this module and persists them via
/// [`Display`](std::fmt::Display)/[`FromStr`](std::str::FromStr), the one
/// encoding that can gain a component without invalidating cursors already
/// written to disk. Ordering derives from field order, so a generation
/// added as the *first* field keeps `a < b` meaning "earlier in the log".
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Position {
    seg: u64,
    offset: u64,
}

impl Position {
    /// Sorts below every real position (segments start at 1, records at
    /// `HEADER_SIZE`), so a reader opened here yields the whole log. This
    /// is the bootstrap cursor: the WAL is its own base backup.
    pub const ZERO: Position = Position { seg: 0, offset: 0 };

    /// Which segment this position names, for diagnostics and
    /// segment-level bookkeeping (retention, pinning a segment against
    /// deletion while it is scanned). Resuming a read takes the whole
    /// `Position`, never this on its own.
    pub fn seg(&self) -> u64 {
        self.seg
    }

    /// Byte offset of the record within its segment, for diagnostics.
    pub fn offset(&self) -> u64 {
        self.offset
    }
}

/// `"<seg>:<offset>"` — the durable form of a cursor, round-tripping
/// through [`FromStr`](std::str::FromStr). A generation would extend this
/// to `"<gen>:<seg>:<offset>"`, with the two-field form parsed as
/// generation 0, so cursors persisted by today's consumers keep working.
impl std::fmt::Display for Position {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}:{}", self.seg, self.offset)
    }
}

impl std::str::FromStr for Position {
    type Err = ParsePositionError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let (seg, offset) = s.split_once(':').ok_or(ParsePositionError)?;
        Ok(Position {
            seg: seg.parse().map_err(|_| ParsePositionError)?,
            offset: offset.parse().map_err(|_| ParsePositionError)?,
        })
    }
}

/// The string handed to `Position::from_str` was not a cursor this module
/// emitted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ParsePositionError;

impl std::fmt::Display for ParsePositionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "invalid WAL position (expected \"<seg>:<offset>\")")
    }
}

impl std::error::Error for ParsePositionError {}

/// A WAL record at the moment of its append, in logical (pre-serialization)
/// form. Field-for-field identical to what `deserialize_record` yields for
/// the same bytes, so a consumer sees one record shape whether it taps the
/// live write path or scans segment files.
#[derive(Debug)]
pub enum WalEvent<'a> {
    /// A FullJob record was appended. Covers both client puts and
    /// compaction migrations (a migration is a rewrite of a live job into
    /// the tail; replay semantics treat it as a replacement, and observers
    /// must too). For `BodyRef::External` bodies only the reference is in
    /// the job — the bytes live in the body store.
    Put { job: &'a Job },
    /// A StateChange record was appended.
    StateChange(StateChange),
    /// A Tombstone record was appended: an `idp:` cooldown set, or cleared
    /// when `expires_epoch_secs == 0`.
    Tombstone {
        job_id: u64,
        tube: &'a str,
        key: &'a str,
        expires_epoch_secs: u64,
    },
    /// An IdMark record was appended — the first record of every segment.
    IdMark { high_water: u64 },
    /// A ToastMark record was appended: how far this server's body store
    /// was durable. Names local TOAST bytes, so it means nothing to a peer;
    /// reported because it occupies a position like any other record.
    ToastMark(DurablePoint),
    /// A ScheduleSet record was appended: `owner`'s recurring schedules,
    /// replacing its earlier set and every last fire written since. No
    /// entries once the owner has none.
    ScheduleSet {
        owner: &'a str,
        entries: ScheduleEntries<'a>,
    },
    /// A ScheduleFired record was appended: the last fire of `owner`'s
    /// entry `name`, superseding the one in its set and any earlier record.
    ScheduleFired {
        owner: &'a str,
        name: &'a str,
        last_fire: Option<Timestamp>,
    },
    /// A Setting record was appended: a `con:` key's limit, a `rate:` key's
    /// interval or a tube's pause, set or cleared.
    Setting(&'a StoredSetting),
}

/// The entries of a [`WalEvent::ScheduleSet`], in record order. Borrowed
/// either way: from the set being written, whose bodies are borrowed from
/// the server's entries, or from a [`WalRecord::ScheduleSet`] read back,
/// which owns them. The two hold their bodies differently, hence the view.
#[derive(Clone, Copy)]
pub struct ScheduleEntries<'a>(&'a dyn ScheduleEntryList);

impl<'a> ScheduleEntries<'a> {
    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.len() == 0
    }

    pub fn iter(&self) -> impl Iterator<Item = ScheduleEntry<'a>> + 'a {
        let list = self.0;
        (0..list.len()).map(move |i| list.entry(i))
    }
}

impl std::fmt::Debug for ScheduleEntries<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_list().entries(self.iter()).finish()
    }
}

/// One entry of a [`WalEvent::ScheduleSet`]: a [`ScheduleRecord`],
/// borrowed.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ScheduleEntry<'a> {
    pub line: &'a str,
    pub body: &'a [u8],
    pub synced_at: Timestamp,
    pub last_fire: Option<Timestamp>,
}

impl<'a, B: AsRef<[u8]>> From<&'a ScheduleRecord<B>> for ScheduleEntry<'a> {
    fn from(r: &'a ScheduleRecord<B>) -> Self {
        ScheduleEntry {
            line: &r.line,
            body: r.body.as_ref(),
            synced_at: r.synced_at,
            last_fire: r.last_fire,
        }
    }
}

/// What [`ScheduleEntries`] reads through: a list of schedule records,
/// whatever holds their bodies. On the sized holders, since a slice can't
/// be made a trait object itself.
trait ScheduleEntryList {
    fn len(&self) -> usize;
    fn entry(&self, i: usize) -> ScheduleEntry<'_>;
}

impl<B: AsRef<[u8]>> ScheduleEntryList for &[ScheduleRecord<B>] {
    fn len(&self) -> usize {
        <[_]>::len(self)
    }

    fn entry(&self, i: usize) -> ScheduleEntry<'_> {
        (&self[i]).into()
    }
}

impl<B: AsRef<[u8]>> ScheduleEntryList for Vec<ScheduleRecord<B>> {
    fn len(&self) -> usize {
        Vec::len(self)
    }

    fn entry(&self, i: usize) -> ScheduleEntry<'_> {
        (&self[i]).into()
    }
}

/// Handles an observer needs beyond the record stream itself, delivered
/// once by [`Wal::set_observer`]. Everything here is a capability the tee
/// alone can't provide: resolving external body references, scanning the
/// history that predates the attach, and knowing where that history ends.
pub struct ObserverContext {
    /// Lineage of the log being observed; see [`Wal::promote`]. An
    /// observer that ships records to a peer needs this to answer "are we
    /// even talking about the same log" — segment numbers repeat across a
    /// promotion, so a position alone cannot.
    pub generation: u32,
    /// The live body store, if one is attached (the server always attaches
    /// one before the observer; a bare `Wal` may not). Resolving a
    /// `BodyRef::External` reference goes through this — reads follow the
    /// live index, so a body relocated by TOAST compaction still resolves.
    pub body_store: Option<Arc<BodyStore>>,
    /// The WAL directory, for opening [`WalReader`]s over history.
    pub dir: PathBuf,
    /// Where the tee begins: every record at a position strictly below
    /// this is history (reachable only via [`WalReader`]); every position
    /// `on_record` will ever report is at or above it.
    pub attach_position: Position,
}

/// Tap into the WAL write path. `on_record` fires synchronously for every
/// record appended — puts, state changes, tombstones, schedule records,
/// and the marks a segment opens with or a sync appends — after the
/// record's bytes have been appended to the segment buffer and its
/// position assigned — but before any fsync, so an observed record is *not
/// yet durable*. A consumer that must not run ahead of durability should
/// buffer until `on_sync` reports a covering position.
///
/// Implementations must be fast and infallible: this runs on the engine's
/// hot path, and there is no way to fail the write from here. Anything
/// slow (IO, network) belongs behind a channel — and if that channel is
/// bounded, the observer must drop or disconnect its consumer rather than
/// block.
pub trait WalObserver: Send {
    /// Called once, synchronously, from [`Wal::set_observer`] — before any
    /// `on_record`. Default: ignore.
    fn on_attach(&mut self, ctx: ObserverContext) {
        let _ = ctx;
    }

    fn on_record(&mut self, pos: Position, event: WalEvent<'_>);

    /// Every record at a position strictly below `end` is durable on disk.
    /// `end` is the position one-past the last synced byte (i.e. where the
    /// *next* record will land), not the position of a record. Default:
    /// ignore.
    fn on_sync(&mut self, end: Position) {
        let _ = end;
    }
}

// --- Serialization ---

pub fn serialize_full_job(job: &Job, version: u32) -> Vec<u8> {
    // What a lost or buried job adds (`bury` and so on) isn't counted:
    // it's rewritten seldom, and the buffer grows.
    let size = estimate_full_job_size(job) - Payload::HEADER - 4;
    let mut p = Payload::with_capacity(version, size);
    let counts = [
        job.reserve_ct,
        job.timeout_ct,
        job.release_ct,
        job.bury_ct,
        job.kick_ct,
    ];
    let idp_key = job.idempotency_key();
    let con_key = job.concurrency_key();
    if p.varints() {
        // A flag for each part that's often missing, which is then left out.
        let ttr = nanos(job.ttr);
        let mut flags = 0;
        for (set, flag) in [
            (!job.delay.is_zero(), FLAG_DELAY),
            (counts != [0; 5], FLAG_COUNTERS),
            (idp_key.is_some(), FLAG_IDP_KEY),
            (job.group().is_some(), FLAG_GROUP),
            (job.after_group().is_some(), FLAG_AFTER_GROUP),
            (con_key.is_some(), FLAG_CON_KEY),
            (!ttr.is_multiple_of(NANOS_PER_SEC), FLAG_TTR_NANOS),
        ] {
            if set {
                flags |= flag;
            }
        }
        p.u32(job.priority);
        p.u8(state_to_u8(job.state));
        p.u8(flags);
        if flags & FLAG_DELAY != 0 {
            p.u64(nanos(job.delay));
        }
        p.u64(if flags & FLAG_TTR_NANOS != 0 {
            ttr
        } else {
            ttr / NANOS_PER_SEC
        });
        p.u64(job.created_at_epoch);
        if flags & FLAG_COUNTERS != 0 {
            counts.into_iter().for_each(|count| p.u32(count));
        }
        p.str16(&job.tube_name);
        if let Some((key, until)) = idp_key {
            p.str16(key);
            p.u32(until.cooldown());
        }
        if let Some(group) = job.group() {
            p.str16(group);
        }
        if let Some(group) = job.after_group() {
            p.str16(group);
        }
        if let Some((key, limit)) = con_key {
            p.str16(key);
            p.u32(*limit);
        }
    } else {
        p.u32(job.priority);
        p.u64(nanos(job.delay));
        p.u64(nanos(job.ttr));
        p.u64(job.created_at_epoch);
        p.u8(state_to_u8(job.state));
        counts.into_iter().for_each(|count| p.u32(count));
        p.str16(&job.tube_name);
        // The `idp:` key and how long it's held after a delete, the groups,
        // and the `con:` key and its limit.
        p.opt_str16(idp_key.map(|(k, _)| k.as_str()));
        p.u32(idp_key.map_or(0, |(_, until)| until.cooldown()));
        p.opt_str16(job.group().map(String::as_str));
        p.opt_str16(job.after_group());
        p.opt_str16(con_key.map(|(k, _)| k.as_str()));
        p.u32(con_key.map_or(0, |(_, l)| *l));
    }

    // The body (v6): a kind, then inline bytes, or a TOAST body's id and
    // (v9) its CRC.
    match (&job.body, job.body.as_inline_bytes()) {
        (_, Some(bytes)) => {
            p.u8(BODY_KIND_INLINE);
            p.bytes(bytes);
        }
        (BodyRef::External(id, Some(crc)), _) => {
            p.u8(BODY_KIND_EXTERNAL_CRC);
            p.u64(id.0);
            p.crc32(*crc);
        }
        (BodyRef::External(id, None), _) => {
            p.u8(BODY_KIND_EXTERNAL);
            p.u64(id.0);
        }
        _ => unreachable!("as_inline_bytes returned None ⇒ External"),
    }

    // Extension fields (v10)
    if let Some(key) = job.rate_key() {
        p.ext(EXT_RATE_KEY, |p| p.raw(key.as_bytes()));
    }
    if let Some(bury) = &job.bury {
        p.ext(EXT_BURIED_AT, |p| p.fixed_u64(bury.at));
        if let Some(reason) = &bury.reason {
            p.ext(EXT_BURY_REASON, |p| p.raw(reason.as_bytes()));
        }
    }
    if job.disconnect_ct != 0 {
        p.ext(EXT_DISCONNECTS, |p| p.u32(job.disconnect_ct));
    }
    if job.loss_streak != 0 {
        p.ext(EXT_LOSS_STREAK, |p| p.u32(job.loss_streak));
    }
    if job.state == JobState::Reserved
        && let Some(session) = &job.session
    {
        p.ext(EXT_SESSION, |p| p.raw(session.as_bytes()));
    }
    for group in job.joined_groups() {
        p.ext(EXT_JOINED_GROUP, |p| p.raw(group.as_bytes()));
    }
    if let Some((_, HeldUntil::Reserved)) = job.idempotency_key() {
        p.ext(EXT_IDP_UNTIL_RESERVED, |_| {});
    }
    if job.releases_since_kick != unsaid_releases_since_kick(job.release_ct, job.kick_ct) {
        p.ext(EXT_RELEASES_SINCE_KICK, |p| p.u32(job.releases_since_kick));
    }

    p.frame(RECORD_TYPE_FULL_JOB, job.id)
}

/// A duration in nanoseconds, as a `u64` holds it: up to 584 years.
fn nanos(d: Duration) -> u64 {
    d.as_nanos().min(u64::MAX.into()) as u64
}

const NANOS_PER_SEC: u64 = 1_000_000_000;

/// What a FullJob without the field has for `Job::releases_since_kick`: every
/// release, if the job was never kicked, and otherwise none. A tuber up to
/// 0.33.0 writes no field for a kicked job that was released since, as it
/// doesn't count them, so that job gets its tries again.
fn unsaid_releases_since_kick(releases: u32, kicks: u32) -> u32 {
    if kicks == 0 { releases } else { 0 }
}

pub fn serialize_state_change(change: &StateChange, version: u32) -> Vec<u8> {
    let mut p = Payload::with_capacity(version, STATE_CHANGE_PAYLOAD_LEN as usize);
    if p.varints() {
        // v11: the state and reason in a byte, the priority and time, then
        // extension fields, the delay among them. Nothing has written an
        // expiry but 0 since v8, which gives a cooldown its own record.
        debug_assert_eq!(change.expiry_epoch_secs, 0, "v11 has no expiry");
        let state = change.new_state.map_or(STATE_DELETED_V11, state_to_u8);
        p.u8(state | reason_to_u8(change.reason) << 3);
        p.u32(change.new_priority);
        p.u64(change.change_epoch_secs);
        if change.new_delay_nanos != 0 {
            p.ext(STATE_CHANGE_EXT_DELAY, |p| p.u64(change.new_delay_nanos));
        }
    } else {
        // v7: state + priority + delay_nanos + expiry_epoch_secs + reason
        //   + change_epoch_secs, then extension fields (v10)
        p.u8(change.new_state.map_or(STATE_DELETED, state_to_u8));
        p.u32(change.new_priority);
        p.u64(change.new_delay_nanos);
        p.u64(change.expiry_epoch_secs);
        p.u8(reason_to_u8(change.reason));
        p.u64(change.change_epoch_secs);
    }
    if change.buried_at != 0 {
        p.ext(STATE_CHANGE_EXT_BURIED_AT, |p| {
            p.fixed_u64(change.buried_at)
        });
    }
    if let Some(reason) = &change.bury_reason {
        p.ext(STATE_CHANGE_EXT_BURY_REASON, |p| p.raw(reason.as_bytes()));
    }
    if let Some(session) = &change.session {
        p.ext(STATE_CHANGE_EXT_SESSION, |p| p.raw(session.as_bytes()));
    }
    if let Some(group) = &change.joined_group {
        p.ext(STATE_CHANGE_EXT_JOINED_GROUP, |p| p.raw(group.as_bytes()));
    }
    p.frame(RECORD_TYPE_STATE_CHANGE, change.job_id)
}

/// A v8 tombstone record. `expires_epoch_secs == 0` clears the cooldown.
pub fn serialize_tombstone(
    job_id: u64,
    tube: &str,
    key: &str,
    expires_epoch_secs: u64,
    version: u32,
) -> Vec<u8> {
    let mut p = Payload::with_capacity(version, 8 + 2 + tube.len() + 2 + key.len());
    p.u64(expires_epoch_secs);
    p.str16(tube);
    p.str16(key);
    p.frame(RECORD_TYPE_TOMBSTONE, job_id)
}

/// A v8 id mark, carrying `high_water` in the job-id field.
pub fn serialize_id_mark(high_water: u64, version: u32) -> Vec<u8> {
    Payload::with_capacity(version, 0).frame(RECORD_TYPE_ID_MARK, high_water)
}

/// A v9 TOAST mark, carrying the segment seq in the job-id field and the
/// offset as its payload.
pub fn serialize_toast_mark(point: DurablePoint, version: u32) -> Vec<u8> {
    let mut p = Payload::with_capacity(version, 8);
    p.u64(point.offset);
    p.frame(RECORD_TYPE_TOAST_MARK, point.seq)
}

/// A v9 schedule set record: `owner`'s entries, replacing its earlier set.
pub fn serialize_schedule_set<B: AsRef<[u8]>>(
    owner: &str,
    entries: &[ScheduleRecord<B>],
    version: u32,
) -> Vec<u8> {
    let mut p = Payload::with_capacity(version, schedule_set_size(owner, entries));
    p.bytes(owner.as_bytes());
    p.u32(entries.len() as u32);
    for e in entries {
        p.bytes(e.line.as_bytes());
        p.bytes(e.body.as_ref());
        p.time(e.synced_at);
        p.opt_time(e.last_fire);
    }
    p.frame(RECORD_TYPE_SCHEDULE_SET, 0)
}

/// The payload size of a schedule set record, at most.
fn schedule_set_size<B: AsRef<[u8]>>(owner: &str, entries: &[ScheduleRecord<B>]) -> usize {
    let entries: usize = entries
        .iter()
        .map(|e| schedule_entry_size(&e.line, e.body.as_ref().len()))
        .sum();
    4 + owner.len() + 4 + entries
}

/// What one entry adds to a schedule set record, at most: its line, its
/// body, its sync time and its last fire.
pub fn schedule_entry_size(line: &str, body_len: usize) -> usize {
    4 + line.len() + 4 + body_len + Payload::TIME + Payload::OPT_TIME
}

/// A v9 schedule fired record: the last fire of `owner`'s entry `name`.
pub fn serialize_schedule_fired(
    owner: &str,
    name: &str,
    last_fire: Option<Timestamp>,
    version: u32,
) -> Vec<u8> {
    let size = 4 + owner.len() + 4 + name.len() + Payload::OPT_TIME;
    let mut p = Payload::with_capacity(version, size);
    p.bytes(owner.as_bytes());
    p.bytes(name.as_bytes());
    p.opt_time(last_fire);
    p.frame(RECORD_TYPE_SCHEDULE_FIRED, 0)
}

/// A v10 setting record: its kind, the key or tube it's on, a flag byte that
/// is 1 if it's set, and then its value.
pub fn serialize_setting(setting: &StoredSetting, version: u32) -> Vec<u8> {
    let mut p = Payload::with_capacity(version, 0);
    match setting {
        StoredSetting::ConLimit { key, limit } => {
            p.u8(SETTING_CON_LIMIT);
            p.str16(key);
            p.opt(*limit, Payload::u32);
        }
        StoredSetting::RateInterval { key, interval } => {
            p.u8(SETTING_RATE_INTERVAL);
            p.str16(key);
            // At most a day.
            p.opt(*interval, |p, interval| p.u32(interval.as_millis() as u32));
        }
        StoredSetting::TubePause { tube, pause } => {
            p.u8(SETTING_TUBE_PAUSE);
            p.str16(tube);
            p.opt(*pause, |p, pause| {
                // A pause is set in whole seconds, as a u32.
                p.u32(pause.length.as_secs() as u32);
                p.time(pause.ends_at);
            });
        }
        StoredSetting::Unknown => p.u8(SETTING_UNKNOWN),
    }
    p.frame(RECORD_TYPE_SETTING, 0)
}

/// Builds a record: type(1) + job_id + payload_len + payload + crc(4), the
/// CRC covering everything before it. The payload is written after room for
/// the header [`Payload::frame`] fills in, so it is copied at most once.
///
/// Every field of every record is written by one of its methods, and read
/// by [`PayloadReader`]'s of the same name, so how a field is encoded is
/// decided here and nowhere else, from the version the record is written in.
/// Up to v10 an integer is little-endian, fixed-width: a record's job id 8
/// bytes and its length 4, bytes `len:u32 + bytes` (`len:u16` for
/// [`Payload::str16`]), and a time `seconds:i64 nanos:i32`. From v11 each is
/// a varint, zigzagged if signed. An optional value is a flag byte and then
/// the value if the flag is 1, in every version.
struct Payload(Vec<u8>, u32);

impl Payload {
    /// The header up to v10.
    const HEADER: usize = 1 + 8 + 4;
    /// The most a v11 header takes: a job id of 10 bytes and a length of 5.
    const HEADER_V11: usize = 1 + 10 + 5;
    const TIME: usize = 8 + 4;
    const OPT_TIME: usize = 1 + Self::TIME;

    fn with_capacity(version: u32, payload_len: usize) -> Payload {
        let header = if version >= WAL_VERSION_VARINTS {
            Self::HEADER_V11
        } else {
            Self::HEADER
        };
        let mut record = Vec::with_capacity(header + payload_len + 4);
        record.resize(header, 0);
        Payload(record, version)
    }

    /// Whether integers are varints (v11).
    fn varints(&self) -> bool {
        self.1 >= WAL_VERSION_VARINTS
    }

    /// The framed record.
    fn frame(mut self, record_type: u8, job_id: u64) -> Vec<u8> {
        if self.varints() {
            // The header goes just before the payload, and the room it
            // didn't need goes.
            let payload_len = self.0.len() - Self::HEADER_V11;
            let (id, id_len) = varint(job_id);
            let (len, len_len) = varint(payload_len as u64);
            let start = Self::HEADER_V11 - 1 - id_len - len_len;
            self.0[start] = record_type;
            self.0[start + 1..start + 1 + id_len].copy_from_slice(&id[..id_len]);
            self.0[start + 1 + id_len..Self::HEADER_V11].copy_from_slice(&len[..len_len]);
            self.0.drain(..start);
        } else {
            let payload_len = (self.0.len() - Self::HEADER) as u32;
            self.0[0] = record_type;
            self.0[1..9].copy_from_slice(&job_id.to_le_bytes());
            self.0[9..13].copy_from_slice(&payload_len.to_le_bytes());
        }
        let crc = crc32fast::hash(&self.0);
        self.0.extend_from_slice(&crc.to_le_bytes());
        self.0
    }

    fn varint(&mut self, v: u64) {
        let (bytes, len) = varint(v);
        self.0.extend_from_slice(&bytes[..len]);
    }

    fn u8(&mut self, v: u8) {
        self.0.push(v);
    }

    fn u16(&mut self, v: u16) {
        match self.varints() {
            true => self.varint(v.into()),
            false => self.0.extend_from_slice(&v.to_le_bytes()),
        }
    }

    fn u32(&mut self, v: u32) {
        match self.varints() {
            true => self.varint(v.into()),
            false => self.0.extend_from_slice(&v.to_le_bytes()),
        }
    }

    fn u64(&mut self, v: u64) {
        match self.varints() {
            true => self.varint(v),
            false => self.0.extend_from_slice(&v.to_le_bytes()),
        }
    }

    fn i32(&mut self, v: i32) {
        match self.varints() {
            true => self.varint(zigzag(v.into())),
            false => self.0.extend_from_slice(&v.to_le_bytes()),
        }
    }

    fn i64(&mut self, v: i64) {
        match self.varints() {
            true => self.varint(zigzag(v)),
            false => self.0.extend_from_slice(&v.to_le_bytes()),
        }
    }

    /// A `u64` that's 8 bytes in every version, for a value a varint would
    /// make no shorter: a bury time in nanoseconds since the epoch takes 9.
    fn fixed_u64(&mut self, v: u64) {
        self.0.extend_from_slice(&v.to_le_bytes());
    }

    /// A CRC32, which is 4 bytes in every version.
    fn crc32(&mut self, crc: u32) {
        self.0.extend_from_slice(&crc.to_le_bytes());
    }

    /// Bytes with no length, for the end of an extension field, whose own
    /// length bounds them.
    fn raw(&mut self, b: &[u8]) {
        self.0.extend_from_slice(b);
    }

    fn bytes(&mut self, b: &[u8]) {
        self.u32(b.len() as u32);
        self.raw(b);
    }

    fn str16(&mut self, s: &str) {
        self.u16(s.len() as u16);
        self.raw(s.as_bytes());
    }

    /// A string, or none as an empty one.
    fn opt_str16(&mut self, s: Option<&str>) {
        self.str16(s.unwrap_or(""));
    }

    /// One of the extension fields (v10) a payload ends in: its id, the
    /// length of its value as a `u16`, and the value as `value` writes it.
    fn ext(&mut self, id: u8, value: impl FnOnce(&mut Self)) {
        self.u8(id);
        let at = self.0.len();
        if self.varints() {
            // The length goes in front once it's known. A value is a few
            // bytes, so moving it costs little.
            value(self);
            let value_len = self.0.len() - at;
            debug_assert!(value_len <= u16::MAX.into());
            let (len, n) = varint(value_len as u64);
            self.0.splice(at..at, len[..n].iter().copied());
        } else {
            self.0.extend_from_slice(&[0, 0]);
            value(self);
            let len = (self.0.len() - at - 2) as u16;
            self.0[at..at + 2].copy_from_slice(&len.to_le_bytes());
        }
    }

    fn time(&mut self, t: Timestamp) {
        self.i64(t.as_second());
        self.i32(t.subsec_nanosecond());
    }

    fn opt_time(&mut self, t: Option<Timestamp>) {
        self.opt(t, Self::time);
    }

    /// A flag byte, 1 if there's a value, and then the value as `write` writes
    /// it.
    fn opt<T>(&mut self, value: Option<T>, write: impl FnOnce(&mut Self, T)) {
        self.u8(value.is_some().into());
        if let Some(value) = value {
            write(self, value);
        }
    }
}

/// Reads a payload [`Payload`] built, a method for each of its own. What's
/// read is whole, its CRC checked, so a field that runs past it is damage
/// (`InvalidData`), never `Truncated`.
struct PayloadReader<'a> {
    rest: &'a [u8],
    version: u32,
}

impl<'a> PayloadReader<'a> {
    fn new(payload: &'a [u8], version: u32) -> Self {
        PayloadReader {
            rest: payload,
            version,
        }
    }

    /// Whether integers are varints (v11).
    fn varints(&self) -> bool {
        self.version >= WAL_VERSION_VARINTS
    }

    fn take(&mut self, n: usize) -> Result<&'a [u8], WalError> {
        if self.rest.len() < n {
            return Err(WalError::InvalidData);
        }
        let (head, rest) = self.rest.split_at(n);
        self.rest = rest;
        Ok(head)
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N], WalError> {
        Ok(self.take(N)?.try_into().unwrap())
    }

    fn varint(&mut self) -> Result<u64, WalError> {
        let (v, len) = read_varint(self.rest).map_err(|_| WalError::InvalidData)?;
        self.rest = &self.rest[len..];
        Ok(v)
    }

    /// A varint that must fit a `T`.
    fn varint_as<T: TryFrom<u64>>(&mut self) -> Result<T, WalError> {
        T::try_from(self.varint()?).map_err(|_| WalError::InvalidData)
    }

    fn u8(&mut self) -> Result<u8, WalError> {
        Ok(self.take(1)?[0])
    }

    fn u16(&mut self) -> Result<u16, WalError> {
        match self.varints() {
            true => self.varint_as(),
            false => self.array().map(u16::from_le_bytes),
        }
    }

    fn u32(&mut self) -> Result<u32, WalError> {
        match self.varints() {
            true => self.varint_as(),
            false => self.array().map(u32::from_le_bytes),
        }
    }

    fn u64(&mut self) -> Result<u64, WalError> {
        match self.varints() {
            true => self.varint(),
            false => self.array().map(u64::from_le_bytes),
        }
    }

    fn i32(&mut self) -> Result<i32, WalError> {
        match self.varints() {
            true => i32::try_from(unzigzag(self.varint()?)).map_err(|_| WalError::InvalidData),
            false => self.array().map(i32::from_le_bytes),
        }
    }

    fn i64(&mut self) -> Result<i64, WalError> {
        match self.varints() {
            true => Ok(unzigzag(self.varint()?)),
            false => self.array().map(i64::from_le_bytes),
        }
    }

    fn fixed_u64(&mut self) -> Result<u64, WalError> {
        self.array().map(u64::from_le_bytes)
    }

    fn crc32(&mut self) -> Result<u32, WalError> {
        self.array().map(u32::from_le_bytes)
    }

    /// The rest of the payload: an extension field's value.
    fn raw(self) -> &'a [u8] {
        self.rest
    }

    /// The rest of the payload, as text.
    fn text(self) -> Result<&'a str, WalError> {
        std::str::from_utf8(self.raw()).map_err(|_| WalError::InvalidData)
    }

    /// A reader of `part` of this payload, in the same version.
    fn of(&self, part: &'a [u8]) -> PayloadReader<'a> {
        PayloadReader::new(part, self.version)
    }

    fn bytes(&mut self) -> Result<&'a [u8], WalError> {
        let len = self.u32()? as usize;
        self.take(len)
    }

    fn string(&mut self) -> Result<String, WalError> {
        let bytes = self.bytes()?;
        Ok(self.of(bytes).text()?.to_owned())
    }

    fn str16(&mut self) -> Result<String, WalError> {
        let len = self.u16()? as usize;
        let bytes = self.take(len)?;
        Ok(self.of(bytes).text()?.to_owned())
    }

    /// A string, or none if it's empty.
    fn opt_str16(&mut self) -> Result<Option<String>, WalError> {
        Ok(Some(self.str16()?).filter(|s| !s.is_empty()))
    }

    fn time(&mut self) -> Result<Timestamp, WalError> {
        let secs = self.i64()?;
        let nanos = self.i32()?;
        Timestamp::new(secs, nanos).map_err(|_| WalError::InvalidData)
    }

    fn opt_time(&mut self) -> Result<Option<Timestamp>, WalError> {
        self.opt(Self::time)
    }

    /// A flag byte, then the value `read` takes if the flag is 1.
    fn opt<T>(
        &mut self,
        read: impl FnOnce(&mut Self) -> Result<T, WalError>,
    ) -> Result<Option<T>, WalError> {
        match self.u8()? {
            0 => Ok(None),
            1 => read(self).map(Some),
            _ => Err(WalError::InvalidData),
        }
    }

    /// The next of the extension fields (v10) a payload ends in, as its id
    /// and a reader of its value: `id u8 + len u16 + bytes`. `None` at the
    /// payload's end.
    fn ext_field(&mut self) -> Result<Option<(u8, PayloadReader<'a>)>, WalError> {
        if self.rest.is_empty() {
            return Ok(None);
        }
        let id = self.u8()?;
        let len = self.u16()?;
        let value = self.take(len.into())?;
        Ok(Some((id, self.of(value))))
    }

    /// The one value `read` takes, which must be all there is: an extension
    /// field's.
    fn all<T>(
        mut self,
        read: impl FnOnce(&mut Self) -> Result<T, WalError>,
    ) -> Result<T, WalError> {
        let value = read(&mut self)?;
        self.finish()?;
        Ok(value)
    }

    /// The payload must be used up: anything left over is damage.
    fn finish(self) -> Result<(), WalError> {
        if self.rest.is_empty() {
            Ok(())
        } else {
            Err(WalError::InvalidData)
        }
    }
}

/// On-wire size of the v6 body section for a FullJob record.
/// `body_external == true` selects the BodyId encoding; otherwise the
/// body rides inline as `len + bytes`.
fn body_section_bytes(body_len: usize, body_external: bool) -> usize {
    if body_external {
        1 + 8 + 4 // body_kind + BodyId + crc32
    } else {
        1 + 4 + body_len // body_kind + body_len + bytes
    }
}

/// The size of `job`'s record when it's new: neither buried nor lost yet.
pub fn estimate_full_job_size(job: &Job) -> usize {
    let body_external = matches!(job.body, BodyRef::External(..));
    let no_tags = JobExt::default();
    let tags = job.ext.as_deref().unwrap_or(&no_tags);
    estimate_full_job_size_raw(&job.tube_name, tags, job.body.len(), body_external)
}

/// Estimate full job record size without needing a Job struct.
///
/// `body_len` is the body byte count; `body_external` indicates the
/// body lives in the body store (BodyId reference) rather than inline.
pub fn estimate_full_job_size_raw(
    tube_name: &str,
    tags: &JobExt,
    body_len: usize,
    body_external: bool,
) -> usize {
    // v6 layout (excluding the body section, which body_section_bytes covers):
    //   type(1) + job_id(8) + payload_len(4) + crc(4) = 17 overhead
    //   payload: pri(4) + delay(8) + ttr(8) + epoch(8) + state(1)
    //          + 5 counters * 4 = 20 + tube_name_len(2) + tube_name
    //          + 4 option_strings (2 bytes each min) + idp_ttl(4)
    //          + concurrency_limit(4)
    let fixed = 17 + 4 + 8 + 8 + 8 + 1 + 20 + 2 + 8 + 4 + 4;
    let variable = tube_name.len()
        + tags.idempotency_key.as_ref().map_or(0, |(key, _)| key.len())
        + tags.group.as_ref().map_or(0, String::len)
        + tags.after_group.as_ref().map_or(0, |group| group.len())
        + tags.concurrency_key.as_ref().map_or(0, |(key, _)| key.len())
        // an extension field: id(1) + len(2) + key
        + tags.rate_key.as_ref().map_or(0, |key| 3 + key.len())
        + match tags.idempotency_key {
            Some((_, HeldUntil::Reserved)) => 3,
            _ => 0,
        }
        + tags.joined_groups().map(|group| 3 + group.len()).sum::<usize>();
    fixed + variable + body_section_bytes(body_len, body_external)
}

// --- Deserialization ---

/// Deserialize a single record from `data`. Returns (record, bytes_consumed).
pub fn deserialize_record(data: &[u8], version: u32) -> Result<(WalRecord, usize), WalError> {
    let (record, len, _) = read_record(data, version)?;
    Ok((record, len))
}

/// [`deserialize_record`], and a `FullJob`'s state as its record has it.
/// The job it reads is ready to replay, which changes the state of one
/// reserved outside a session to ready. For `tuber wal dump`.
pub(crate) fn read_record(
    data: &[u8],
    version: u32,
) -> Result<(WalRecord, usize, Option<JobState>), WalError> {
    if data.is_empty() {
        return Err(WalError::Truncated);
    }

    let record_type = data[0];
    if record_type == RECORD_TYPE_FULL_JOB {
        let (job, len, written) = deserialize_full_job(data, version)?;
        return Ok((WalRecord::FullJob(job), len, Some(written)));
    }
    let (record, len) = match record_type {
        RECORD_TYPE_STATE_CHANGE => deserialize_state_change(data, version),
        RECORD_TYPE_TOMBSTONE if version >= WAL_VERSION_TOMBSTONES => {
            deserialize_tombstone(data, version)
        }
        RECORD_TYPE_ID_MARK if version >= WAL_VERSION_TOMBSTONES => {
            deserialize_id_mark(data, version)
        }
        RECORD_TYPE_TOAST_MARK if version >= WAL_VERSION_TOAST_MARKS => {
            deserialize_toast_mark(data, version)
        }
        RECORD_TYPE_SCHEDULE_SET if version >= WAL_VERSION_SCHEDULES => {
            deserialize_schedule_set(data, version)
        }
        RECORD_TYPE_SCHEDULE_FIRED if version >= WAL_VERSION_SCHEDULES => {
            deserialize_schedule_fired(data, version)
        }
        RECORD_TYPE_SETTING if version >= WAL_VERSION_SETTINGS => {
            deserialize_setting(data, version)
        }
        _ => Err(WalError::UnknownRecordType(record_type)),
    }?;
    Ok((record, len, None))
}

/// Check a framed record's length and CRC. Returns its job-id field, its
/// payload and its total size. `Truncated` if `data` ends before the record
/// does, which at the end of the newest segment is a write not yet whole.
fn unframe_record(data: &[u8], version: u32) -> Result<(u64, &[u8], usize), WalError> {
    let (job_id, payload_len, header) = if version >= WAL_VERSION_VARINTS {
        let (job_id, id_len) = read_varint(data.get(1..).ok_or(WalError::Truncated)?)?;
        let (payload_len, len_len) = read_varint(&data[1 + id_len..])?;
        let payload_len = u32::try_from(payload_len).map_err(|_| WalError::InvalidData)?;
        (job_id, payload_len as usize, 1 + id_len + len_len)
    } else {
        if data.len() < Payload::HEADER {
            return Err(WalError::Truncated);
        }
        let job_id = u64::from_le_bytes(data[1..9].try_into().unwrap());
        let payload_len = u32::from_le_bytes(data[9..13].try_into().unwrap());
        (job_id, payload_len as usize, Payload::HEADER)
    };
    let total_len = header + payload_len + 4;
    if data.len() < total_len {
        return Err(WalError::Truncated);
    }
    let stored_crc = u32::from_le_bytes(data[total_len - 4..total_len].try_into().unwrap());
    if crc32fast::hash(&data[..total_len - 4]) != stored_crc {
        return Err(WalError::BadCrc);
    }
    Ok((job_id, &data[header..header + payload_len], total_len))
}

fn deserialize_tombstone(data: &[u8], version: u32) -> Result<(WalRecord, usize), WalError> {
    let (job_id, payload, total_len) = unframe_record(data, version)?;
    let mut r = PayloadReader::new(payload, version);
    let expires_epoch_secs = r.u64()?;
    let tube = r.str16()?;
    let key = r.str16()?;
    Ok((
        WalRecord::Tombstone {
            job_id,
            tube,
            key,
            expires_epoch_secs,
        },
        total_len,
    ))
}

fn deserialize_id_mark(data: &[u8], version: u32) -> Result<(WalRecord, usize), WalError> {
    let (high_water, _, total_len) = unframe_record(data, version)?;
    Ok((WalRecord::IdMark { high_water }, total_len))
}

fn deserialize_toast_mark(data: &[u8], version: u32) -> Result<(WalRecord, usize), WalError> {
    let (seq, payload, total_len) = unframe_record(data, version)?;
    let offset = PayloadReader::new(payload, version).all(PayloadReader::u64)?;
    Ok((
        WalRecord::ToastMark(DurablePoint { seq, offset }),
        total_len,
    ))
}

fn deserialize_schedule_set(data: &[u8], version: u32) -> Result<(WalRecord, usize), WalError> {
    let (_, payload, total_len) = unframe_record(data, version)?;
    let mut r = PayloadReader::new(payload, version);
    let owner = r.string()?;
    let count = r.u32()?;
    let mut entries = Vec::new();
    for _ in 0..count {
        entries.push(ScheduleRecord {
            line: r.string()?,
            body: r.bytes()?.to_vec(),
            synced_at: r.time()?,
            last_fire: r.opt_time()?,
        });
    }
    r.finish()?;
    Ok((WalRecord::ScheduleSet { owner, entries }, total_len))
}

fn deserialize_schedule_fired(data: &[u8], version: u32) -> Result<(WalRecord, usize), WalError> {
    let (_, payload, total_len) = unframe_record(data, version)?;
    let mut r = PayloadReader::new(payload, version);
    let owner = r.string()?;
    let name = r.string()?;
    let last_fire = r.opt_time()?;
    r.finish()?;
    Ok((
        WalRecord::ScheduleFired {
            owner,
            name,
            last_fire,
        },
        total_len,
    ))
}

fn deserialize_setting(data: &[u8], version: u32) -> Result<(WalRecord, usize), WalError> {
    let (_, payload, total_len) = unframe_record(data, version)?;
    let mut r = PayloadReader::new(payload, version);
    let setting = match r.u8()? {
        SETTING_CON_LIMIT => StoredSetting::ConLimit {
            key: r.str16()?,
            limit: r.opt(PayloadReader::u32)?,
        },
        SETTING_RATE_INTERVAL => StoredSetting::RateInterval {
            key: r.str16()?,
            interval: r.opt(|r| Ok(Duration::from_millis(r.u32()?.into())))?,
        },
        SETTING_TUBE_PAUSE => StoredSetting::TubePause {
            tube: r.str16()?,
            pause: r.opt(|r| {
                Ok(StoredPause {
                    length: Duration::from_secs(r.u32()?.into()),
                    ends_at: r.time()?,
                })
            })?,
        },
        _ => return Ok((WalRecord::Setting(StoredSetting::Unknown), total_len)),
    };
    r.finish()?;
    Ok((WalRecord::Setting(setting), total_len))
}

/// A `FullJob`'s job, ready to replay, its size, and its state as the record
/// has it.
fn deserialize_full_job(
    data: &[u8],
    version: u32,
) -> Result<(Box<Job>, usize, JobState), WalError> {
    let (job_id, payload, total_len) = unframe_record(data, version)?;
    let mut r = PayloadReader::new(payload, version);
    let priority = r.u32()?;
    let (delay_nanos, ttr_nanos, created_at_epoch, state_byte);
    let mut counts = [0; 5];
    let tube_name;
    // The `idp:` key and how long it's held after a delete, the groups, and
    // the `con:` key and its limit.
    let (idempotency_key_str, idempotency_ttl, group, after_group);
    let (concurrency_key_str, concurrency_limit);
    if r.varints() {
        // v11: what the flags leave out is 0, or none.
        state_byte = r.u8()?;
        let flags = r.u8()?;
        if flags & FLAG_UNUSED != 0 {
            return Err(WalError::InvalidData);
        }
        let has = |flag| flags & flag != 0;
        delay_nanos = if has(FLAG_DELAY) { r.u64()? } else { 0 };
        ttr_nanos = match (r.u64()?, has(FLAG_TTR_NANOS)) {
            (nanos, true) => nanos,
            (secs, false) => secs
                .checked_mul(NANOS_PER_SEC)
                .ok_or(WalError::InvalidData)?,
        };
        created_at_epoch = r.u64()?;
        if has(FLAG_COUNTERS) {
            for count in &mut counts {
                *count = r.u32()?;
            }
        }
        tube_name = r.str16()?;
        (idempotency_key_str, idempotency_ttl) = match has(FLAG_IDP_KEY) {
            true => (Some(r.str16()?), r.u32()?),
            false => (None, 0),
        };
        group = has(FLAG_GROUP).then(|| r.str16()).transpose()?;
        after_group = has(FLAG_AFTER_GROUP).then(|| r.str16()).transpose()?;
        (concurrency_key_str, concurrency_limit) = match has(FLAG_CON_KEY) {
            true => (Some(r.str16()?), r.u32()?),
            false => (None, 0),
        };
    } else {
        delay_nanos = r.u64()?;
        ttr_nanos = r.u64()?;
        created_at_epoch = r.u64()?;
        state_byte = r.u8()?;
        for count in &mut counts {
            *count = r.u32()?;
        }
        tube_name = r.str16()?;
        idempotency_key_str = r.opt_str16()?;
        idempotency_ttl = r.u32()?;
        group = r.opt_str16()?;
        after_group = r.opt_str16()?;
        concurrency_key_str = r.opt_str16()?;
        concurrency_limit = r.u32()?;
    }
    let state = u8_to_state(state_byte).ok_or(WalError::InvalidData)?;
    let [reserve_ct, timeout_ct, release_ct, bury_ct, kick_ct] = counts;
    let mut idempotency_key = idempotency_key_str.map(|k| (k, HeldUntil::Deleted(idempotency_ttl)));
    let concurrency_key = concurrency_key_str.map(|k| (k, concurrency_limit.max(1)));

    // body — v6 records carry a body_kind discriminant + variant payload.
    // v5 records always reference a BodyId (external). v3/v4 records carry
    // raw inline bytes that the legacy migration step promotes into the
    // appropriate tier.
    let body_ref = if version >= 6 {
        match r.u8()? {
            BODY_KIND_INLINE => BodyRef::new_inline(r.bytes()?.to_vec()),
            BODY_KIND_EXTERNAL => BodyRef::External(BodyId(r.u64()?), None),
            BODY_KIND_EXTERNAL_CRC if version >= WAL_VERSION_TOAST_MARKS => {
                let body_id = r.u64()?;
                BodyRef::External(BodyId(body_id), Some(r.crc32()?))
            }
            _ => return Err(WalError::InvalidData),
        }
    } else if version == 5 {
        BodyRef::External(BodyId(r.u64()?), None)
    } else {
        BodyRef::new_inline(r.bytes()?.to_vec())
    };

    // Extension fields (v10). One it doesn't know is skipped, but one that
    // doesn't fit is damage. Earlier versions wrote none, and ignored
    // anything here.
    let mut rate_key = None;
    let mut buried_at = 0;
    let mut bury_reason = None;
    let mut disconnect_ct = 0;
    let mut loss_streak = 0;
    let mut releases_since_kick = unsaid_releases_since_kick(release_ct, kick_ct);
    let mut session = None;
    let mut joined: Vec<&str> = Vec::new();
    if version >= WAL_VERSION_EXT_FIELDS {
        while let Some((id, value)) = r.ext_field()? {
            match id {
                EXT_RATE_KEY => rate_key = Some(value.text()?.into()),
                EXT_BURY_REASON => bury_reason = Some(value.text()?.into()),
                EXT_BURIED_AT => buried_at = value.all(PayloadReader::fixed_u64)?,
                EXT_DISCONNECTS => disconnect_ct = value.all(PayloadReader::u32)?,
                EXT_LOSS_STREAK => loss_streak = value.all(PayloadReader::u32)?,
                EXT_RELEASES_SINCE_KICK => {
                    releases_since_kick = value.all(PayloadReader::u32)?;
                }
                EXT_SESSION => session = Some(ext_session(value)?),
                EXT_IDP_UNTIL_RESERVED => {
                    if let Some((_, until)) = &mut idempotency_key {
                        *until = HeldUntil::Reserved;
                    }
                }
                EXT_JOINED_GROUP => joined.push(value.text()?),
                _ => {}
            }
        }
    }

    let delay = Duration::from_nanos(delay_nanos);
    let ttr = Duration::from_nanos(ttr_nanos);
    let now = Instant::now();
    // How long ago the job was put, by the wall clock the record keeps. The
    // job's age and its remaining delay both count from then, from the same
    // `now`, so a delayed job still becomes ready `delay` after its put.
    let now_epoch = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(created_at_epoch);
    let since_put = Duration::from_secs(now_epoch.saturating_sub(created_at_epoch));

    let (replay_state, deadline_at) = match state {
        // A reserved job replays as Ready, unless it's in a session, whose
        // worker may be back for it.
        JobState::Reserved if session.is_none() => (JobState::Ready, None),
        JobState::Delayed => {
            // Replay with the *remaining* delay, not the full original delay,
            // so a delayed job doesn't reset its countdown on every restart
            // (a 1h-delay job restarted at t=59m would otherwise wait another
            // full hour). For an initial delayed put, the delay started at the
            // put. A later release/kick-to-delayed is superseded on replay by
            // its v7 StateChange record, which carries its own
            // change_epoch_secs — see the StateChange replay arm.
            (
                JobState::Delayed,
                Some(now + delay.saturating_sub(since_put)),
            )
        }
        _ => (state, None),
    };

    // Construct the Job with an empty inline body, then overwrite with the
    // version-specific BodyRef. This keeps `Job::new`'s public signature
    // stable while supporting both v5 (External) and pre-v5 (Inline) replay.
    let mut job = Job::new(job_id, priority, Duration::ZERO, ttr, Vec::new(), tube_name);
    job.body = body_ref;
    job.delay = delay;
    job.state = replay_state;
    job.session = session
        .filter(|_| replay_state == JobState::Reserved)
        .map(Arc::new);
    job.deadline_at = deadline_at;
    job.created_at_epoch = created_at_epoch;
    if state == JobState::Buried {
        // Without a time, replay gives it one.
        job.bury = Some(Box::new(Bury {
            at: buried_at,
            reason: bury_reason,
        }));
    }
    // `age` counts from the put, not from this replay (`stats-job`,
    // `stats-tube`'s oldest ages, `reserve-meta`). An Instant can't reach back
    // past its clock's start, the boot on macOS, so a job older than that
    // counts its age from now.
    job.created_at = now.checked_sub(since_put).unwrap_or(now);
    job.reserve_ct = reserve_ct;
    job.timeout_ct = timeout_ct;
    job.disconnect_ct = disconnect_ct;
    job.loss_streak = loss_streak;
    job.release_ct = release_ct;
    job.bury_ct = bury_ct;
    job.kick_ct = kick_ct;
    job.releases_since_kick = releases_since_kick;
    // set_ext skips the allocation when every key is None — the common
    // case, and the one that matters at replay scale.
    job.set_ext(crate::job::JobExt {
        idempotency_key,
        group,
        after_group: after_group.map(Into::into),
        concurrency_key,
        rate_key,
        joined: None,
    });
    for group in joined {
        job.ext_mut().join(group);
    }
    job.reserver_id = None;
    // The record doesn't say when the job became ready. One never delayed,
    // held or reserved has been since its put. Any other counts from now.
    let ready_since_put = state == JobState::Ready
        && delay.is_zero()
        && job.after_group().is_none()
        && (reserve_ct, kick_ct) == (0, 0);
    job.state_since = if ready_since_put { job.created_at } else { now };

    Ok((Box::new(job), total_len, state))
}

/// A session's ID, from an extension field.
fn ext_session(value: PayloadReader) -> Result<SessionId, WalError> {
    SessionId::new(value.raw()).ok_or(WalError::InvalidData)
}

fn deserialize_state_change(data: &[u8], version: u32) -> Result<(WalRecord, usize), WalError> {
    let (job_id, payload, total_len) = unframe_record(data, version)?;
    let mut r = PayloadReader::new(payload, version);
    let (new_state, new_priority, mut new_delay_nanos, expiry_epoch_secs, reason);
    let change_epoch_secs;
    if r.varints() {
        // v11: the state in the low three bits and the reason above them,
        // then the priority and the time. The delay is an extension field.
        let head = r.u8()?;
        new_state = match head & 7 {
            STATE_DELETED_V11 => None,
            state => Some(u8_to_state(state).ok_or(WalError::InvalidData)?),
        };
        reason = u8_to_reason(head >> 3);
        new_priority = r.u32()?;
        change_epoch_secs = r.u64()?;
        (new_delay_nanos, expiry_epoch_secs) = (0, 0);
    } else {
        // The payload's length gives its version: v3 (21), v4-v6 (22) or v7
        // (30), so a newer reader can still decode older, shorter records.
        // From v10, extension fields can follow the 30.
        let payload_len = payload.len() as u32;
        let has_ext_fields =
            payload_len > STATE_CHANGE_PAYLOAD_LEN_V7 && version >= WAL_VERSION_EXT_FIELDS;
        if payload_len != STATE_CHANGE_PAYLOAD_LEN_V3
            && payload_len != STATE_CHANGE_PAYLOAD_LEN_V4
            && payload_len != STATE_CHANGE_PAYLOAD_LEN_V7
            && !has_ext_fields
        {
            return Err(WalError::InvalidData);
        }
        let state_byte = r.u8()?;
        new_state = if state_byte == STATE_DELETED {
            None
        } else {
            Some(u8_to_state(state_byte).ok_or(WalError::InvalidData)?)
        };
        new_priority = r.u32()?;
        new_delay_nanos = r.u64()?;
        expiry_epoch_secs = r.u64()?;
        reason = if payload_len >= STATE_CHANGE_PAYLOAD_LEN_V4 {
            u8_to_reason(r.u8()?)
        } else {
            StateChangeReason::None
        };
        change_epoch_secs = if payload_len >= STATE_CHANGE_PAYLOAD_LEN_V7 {
            r.u64()?
        } else {
            0
        };
    }
    let mut buried_at = 0;
    let mut bury_reason = None;
    let mut session = None;
    let mut joined_group = None;
    while let Some((id, value)) = r.ext_field()? {
        match id {
            STATE_CHANGE_EXT_DELAY => new_delay_nanos = value.all(PayloadReader::u64)?,
            STATE_CHANGE_EXT_BURIED_AT => buried_at = value.all(PayloadReader::fixed_u64)?,
            STATE_CHANGE_EXT_BURY_REASON => bury_reason = Some(value.text()?.into()),
            STATE_CHANGE_EXT_SESSION => session = Some(ext_session(value)?),
            STATE_CHANGE_EXT_JOINED_GROUP => joined_group = Some(value.text()?.into()),
            // As in a `FullJob`, one it doesn't know is skipped.
            _ => {}
        }
    }

    Ok((
        WalRecord::StateChange(StateChange {
            job_id,
            new_state,
            new_priority,
            new_delay_nanos,
            expiry_epoch_secs,
            reason,
            change_epoch_secs,
            buried_at,
            bury_reason,
            session,
            joined_group,
        }),
        total_len,
    ))
}

/// A job a crash kept in the newest segment without its body
/// ([`Wal::job_without_its_body`]).
struct LostBody {
    /// Where its record starts.
    at: usize,
    job_id: u64,
    /// Whether an unreadable record follows.
    damaged: bool,
    /// The highest job id the segment's readable records name, those cut
    /// off included: a client may have been told one, so none is reused.
    max_id: u64,
}

/// Path a corrupt segment is moved/copied aside to: `<path>.corrupt`.
pub(crate) fn corrupt_sidecar_path(path: &Path) -> PathBuf {
    let mut os = path.as_os_str().to_os_string();
    os.push(".corrupt");
    PathBuf::from(os)
}

/// Path the TOAST bodies a cut strands are kept in, beside the segment's
/// `.corrupt` copy: `<path>.corrupt.bodies` (#100). Each copy's are
/// `<copy>.bodies`, which `tuber wal dump` reads.
pub(crate) fn kept_bodies_path(path: &Path) -> PathBuf {
    let mut os = corrupt_sidecar_path(path).into_os_string();
    os.push(".bodies");
    PathBuf::from(os)
}

/// Rename a corrupt segment to `<path>.corrupt` so it is preserved for operator
/// recovery instead of being skipped-then-GC-unlinked (which turns a transient
/// read error into permanent loss of the segment's live jobs). Returns the
/// sidecar path on success.
fn quarantine_corrupt_segment(path: &Path) -> io::Result<PathBuf> {
    let dest = corrupt_sidecar_path(path);
    #[cfg(test)]
    crate::crash_sim::before("rename", path);
    fs::rename(path, &dest)?;
    #[cfg(test)]
    crate::crash_sim::renamed(path, &dest);
    Ok(dest)
}

/// The error that stops a replay at a damaged segment. `damage` completes
/// "WAL segment <path> ...". `older` says a newer segment exists, which a
/// crash can't explain: rotation fsyncs a segment before creating the next.
fn damaged_segment_error(path: &Path, damage: &str, older: bool) -> io::Error {
    let why = if older {
        "It is not the newest segment, so this is not a write cut short by a crash: \
         its records were fsynced. "
    } else {
        ""
    };
    Damaged(format!(
        "WAL segment {} {damage}. {why}Replaying past the damage would lose the \
         changes recorded there: a lost delete brings its job back, and a lost put \
         loses its job. \
         Restore the WAL directory from a backup, or start with --wal-skip-corrupt \
         (env TUBER_WAL_SKIP_CORRUPT) to replay what remains, keeping the damaged \
         segment as {}.",
        path.display(),
        corrupt_sidecar_path(path).display(),
    ))
    .into()
}

/// The error that stops a `--wal-skip-corrupt` replay at a damaged older
/// segment it can't keep a copy of. Cutting the segment without one would
/// destroy the records past the damage, which may still be recoverable.
fn uncopied_segment_error(path: &Path, damage: &str, err: &io::Error) -> io::Error {
    Damaged(format!(
        "WAL segment {} {damage}. --wal-skip-corrupt replays the records before the \
         damage and cuts the segment there, but couldn't keep a copy of it as {} first \
         ({err}), and cutting it without one would destroy the records past the damage. \
         Free some disk space, or fix whatever stopped the copy, and start again with \
         --wal-skip-corrupt, or restore the WAL directory from a backup.",
        path.display(),
        corrupt_sidecar_path(path).display(),
    ))
    .into()
}

/// The error that stops a `--wal-skip-corrupt` replay at a damaged older
/// segment whose records past the damage name TOAST bodies it can't keep.
/// Once those records are gone nothing names the bodies, and the start
/// drops them, so the jobs couldn't be put again.
fn unkept_bodies_error(path: &Path, damage: &str, err: &io::Error) -> io::Error {
    Damaged(format!(
        "WAL segment {} {damage}. --wal-skip-corrupt goes on without the records past \
         the damage, but couldn't first keep the TOAST bodies of their jobs as {} \
         ({err}): without those records nothing names the bodies, and this start would \
         drop them. Free some disk space, or fix whatever stopped the copy, and start \
         again with --wal-skip-corrupt, or restore the WAL directory from a backup.",
        path.display(),
        kept_bodies_path(path).display(),
    ))
    .into()
}

fn write_header(w: &mut impl Write, version: u32, generation: u32) -> io::Result<()> {
    w.write_all(WAL_MAGIC)?;
    w.write_all(&version.to_le_bytes())?;
    w.write_all(&generation.to_le_bytes())?;
    Ok(())
}

/// Returns `(version, generation)` from a WAL file header. Validates that
/// the version is within the supported range.
///
/// The third word was reserved-and-always-zero through v9, which is why
/// generations needed no format bump: every pre-failover segment already
/// reads as generation 0, the correct answer for a log that has never been
/// promoted. See [`Wal::promote`].
fn read_header(data: &[u8]) -> Result<(u32, u32), WalError> {
    if data.len() < HEADER_SIZE {
        return Err(WalError::Truncated);
    }
    if &data[0..4] != WAL_MAGIC {
        return Err(WalError::BadMagic);
    }
    let version = u32::from_le_bytes(data[4..8].try_into().map_err(|_| WalError::Truncated)?);
    if !(WAL_VERSION_MIN..=WAL_VERSION_MAX).contains(&version) {
        return Err(WalError::BadVersion(version));
    }
    let generation = u32::from_le_bytes(data[8..12].try_into().map_err(|_| WalError::Truncated)?);
    Ok((version, generation))
}

/// Human-readable byte size for log lines. Picks the largest binary
/// prefix where the value would render with a meaningful integer part.
pub(crate) fn format_bytes(n: u64) -> String {
    const KIB: u64 = 1024;
    const MIB: u64 = KIB * 1024;
    const GIB: u64 = MIB * 1024;
    const TIB: u64 = GIB * 1024;
    if n >= TIB {
        format!("{:.2} TiB", n as f64 / TIB as f64)
    } else if n >= GIB {
        format!("{:.2} GiB", n as f64 / GIB as f64)
    } else if n >= MIB {
        format!("{:.1} MiB", n as f64 / MIB as f64)
    } else if n >= KIB {
        format!("{:.1} KiB", n as f64 / KIB as f64)
    } else {
        format!("{} B", n)
    }
}

// --- WAL file management ---

/// Path of segment `seq` in `dir`. The zero-padding is cosmetic (keeps
/// `ls` sorted); parsing is lenient about width.
pub(crate) fn segment_path(dir: &Path, seq: u64) -> PathBuf {
    dir.join(format!("{}{:06}", FILE_PREFIX, seq))
}

/// Sequence numbers of every segment present in `dir`, ascending.
/// Non-segment names — including `.corrupt` quarantine sidecars, whose
/// suffix fails the numeric parse — are skipped.
pub(crate) fn list_segment_seqs(dir: &Path) -> io::Result<Vec<u64>> {
    list_seqs(dir, FILE_PREFIX)
}

/// The numbers of the files in `dir` named `prefix` and a number, ascending.
pub(crate) fn list_seqs(dir: &Path, prefix: &str) -> io::Result<Vec<u64>> {
    let mut seqs: Vec<u64> = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if let Some(seq_str) = name.strip_prefix(prefix)
            && let Ok(seq) = seq_str.parse::<u64>()
        {
            seqs.push(seq);
        }
    }
    seqs.sort();
    Ok(seqs)
}

/// A WAL directory, held by this process until it's dropped: a server's, or
/// a standby's receiver's. `tuber check` holds one shared.
pub struct DirLock(#[allow(dead_code)] File); // held for flock's side effect

impl DirLock {
    /// Take `dir`'s lock, creating the directory if it's missing. Refused if
    /// another process has it.
    pub fn take(dir: &Path) -> io::Result<DirLock> {
        fs::create_dir_all(dir)?;
        let lock_path = dir.join("lock");
        let f = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(false)
            .open(&lock_path)?;

        // Use flock on unix
        #[cfg(unix)]
        {
            use std::os::unix::io::AsRawFd;
            let ret = unsafe { libc::flock(f.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
            if ret != 0 {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "WAL directory is locked by another process",
                ));
            }
        }

        Ok(DirLock(f))
    }
}

struct WalFile {
    seq: u64,
    path: PathBuf,
    fd: Option<BufWriter<File>>,
    refs: u64,
    bytes_written: usize,
    /// How many of its bytes are fsynced, for a standby's manifest
    /// ([`Wal::durable_segments`]). A segment found at startup is durable
    /// whole: opening fsyncs it, and replay's cuts fsync too.
    durable: u64,
    /// Value of `Wal::ops_written` when `refs` last dropped to zero.
    /// GC only unlinks the file once `synced_ops` has caught up — the
    /// records that superseded this file's contents (migration FullJobs,
    /// delete StateChanges) must be durable before the old copy goes away.
    zero_refs_at_op: u64,
}

impl WalFile {
    /// Where this file's next record will land — the single definition of
    /// "a position is a segment's seq plus its written length". Both write
    /// paths take a record's position from here before appending, and
    /// [`Wal::end_position`] reads it off the tail file.
    fn position(&self) -> Position {
        Position {
            seg: self.seq,
            offset: self.bytes_written as u64,
        }
    }
}

/// Configuration for [`Wal::open`].
#[derive(Debug, Clone)]
pub struct WalConfig {
    /// Maximum size of a single segment file before rotation. `None` uses [`DEFAULT_MAX_FILE_SIZE`].
    pub max_file_size: Option<usize>,
    /// Minimum interval between fsyncs. `Duration::ZERO` fsyncs on every write
    /// (blocking the caller until durable). Positive values bound how much committed
    /// state can be lost on crash.
    pub sync_interval: Duration,
    /// Let replay carry on past a damaged segment, setting it aside as
    /// `.corrupt` (`--wal-skip-corrupt`). Without it, damage that a crash
    /// can't explain stops the replay with an error; see [`Wal::replay`].
    pub skip_corrupt: bool,
    /// The version of the segments this WAL creates, one of
    /// [`WAL_VERSIONS_WRITTEN`]. [`WAL_VERSION`] by default.
    pub format: u32,
}

impl Default for WalConfig {
    fn default() -> Self {
        WalConfig {
            max_file_size: None,
            sync_interval: DEFAULT_SYNC_INTERVAL,
            skip_corrupt: false,
            format: WAL_VERSION,
        }
    }
}

impl WalConfig {
    /// Convenience for callers that only need to override the file size.
    pub fn with_max_file_size(max: usize) -> Self {
        WalConfig {
            max_file_size: Some(max),
            ..WalConfig::default()
        }
    }
}

pub struct Wal {
    dir: PathBuf,
    max_file_size: usize,
    sync_interval: Duration,
    /// See [`WalConfig::skip_corrupt`].
    skip_corrupt: bool,
    /// See [`WalConfig::format`].
    format: u32,
    /// Highest job id replayed or written, stamped into each new segment's
    /// id mark.
    max_job_id: u64,
    last_sync_at: Instant,
    files: VecDeque<WalFile>,
    next_seq: u64,
    reserved_bytes: u64,
    alive_bytes: u64,
    /// Sum of `WalFile.bytes_written` across all files. Maintained
    /// incrementally so `total_disk_bytes()` is O(1) on the put hot path.
    total_disk_bytes: u64,
    records_migrated: u64,
    /// True iff there are buffered writes since the last `sync()`. Set on
    /// every `write_put` / `write_state_change`; cleared by `sync()`.
    dirty: bool,
    /// Monotonic count of records written (puts + state changes).
    ops_written: u64,
    /// Value of `ops_written` covered by the last completed fsync. Pairs
    /// with `WalFile::zero_refs_at_op` to gate GC on durability.
    synced_ops: u64,
    /// External body store. When present, every WAL fsync is preceded by a
    /// body-store fsync so that any `BodyId` referenced by an acked WAL
    /// record is already durable on disk.
    body_store: Option<Arc<BodyStore>>,
    /// The TOAST recovery point last written (or, at startup, set): how
    /// far the body store is known durable. `sync` records a newer one
    /// after each TOAST fsync, and every new segment repeats it after its
    /// id mark, so GC never takes the last one.
    toast_mark: Option<DurablePoint>,
    /// A `FullJob` with a TOAST body was written since the last mark. A sync
    /// writes a mark then even if TOAST hasn't moved (a compaction rewrite
    /// names a body already durable), so a `FullJob` past the newest
    /// segment's last mark is one no sync covered
    /// ([`Wal::job_without_its_body`]).
    body_refs_since_mark: bool,
    /// The schedules the last replay found, until taken.
    replayed_schedules: ReplayedSchedules,
    /// The settings in force, by what each is on, with the record holding
    /// each, which keeps its segment until the setting changes or ends.
    settings: HashMap<(u8, String), (StoredSetting, RecordRef)>,
    /// What the last replay did to segments beyond reading them.
    startup_changes: Vec<StartupChange>,
    /// Where replay says how far it has got; see [`Wal::set_progress`].
    progress: Progress,
    /// Optional tap on the write path; see [`WalObserver`]. Absent in
    /// normal operation — a `None` check is the whole hot-path cost.
    observer: Option<Box<dyn WalObserver>>,
    /// Where a standby's sender gets each segment GC removes
    /// ([`crate::mirror`]). `None` without one.
    mirror: Option<Arc<crate::mirror::Hub>>,
    /// Lineage this process writes; stamped into the header of every
    /// segment it creates. See [`Wal::promote`].
    generation: u32,
    _lock: DirLock,
    #[cfg(test)]
    sync_count: u64,
    /// Test-only: when set, every write and sync after this many more fails
    /// as a full disk would.
    #[cfg(test)]
    fail_io_after: Option<u32>,
}

impl Wal {
    /// Sequence number of the oldest (first) WAL file, or 0 if none.
    pub fn oldest_seq(&self) -> u64 {
        self.files.front().map(|f| f.seq).unwrap_or(0)
    }

    /// Sequence number of the current (last) writable WAL file, or 0 if none.
    pub fn current_seq(&self) -> u64 {
        self.files.back().map(|f| f.seq).unwrap_or(0)
    }

    /// The version of the segments this WAL creates ([`WalConfig::format`]).
    pub fn format(&self) -> u32 {
        self.format
    }

    /// Maximum file size for WAL files.
    pub fn max_file_size(&self) -> usize {
        self.max_file_size
    }

    /// Number of WAL files currently on disk.
    pub fn file_count(&self) -> usize {
        self.files.len()
    }

    /// Total bytes written across all WAL files.
    pub fn total_disk_bytes(&self) -> u64 {
        self.total_disk_bytes
    }

    /// Format versions of the WAL files on disk: the lowest, and the newest
    /// segment's. `Ok(None)` means the WAL directory is empty (no files yet).
    /// Reads only the first 12 bytes of each file — used at startup to decide
    /// whether legacy migration is required, before any expensive replay work.
    pub fn format_versions(&self) -> io::Result<Option<FormatVersions>> {
        use std::io::Read;
        let mut versions: Option<FormatVersions> = None;
        for f in self.files.iter() {
            let mut buf = [0u8; HEADER_SIZE];
            let mut file = match File::open(&f.path) {
                Ok(f) => f,
                Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                Err(e) => return Err(e),
            };
            if file.read_exact(&mut buf).is_err() {
                continue; // empty/truncated file — replay path will warn
            }
            if let Ok((v, _)) = read_header(&buf) {
                versions = Some(FormatVersions {
                    min: versions.map_or(v, |vs| vs.min.min(v)),
                    newest: v,
                });
            }
        }
        Ok(versions)
    }

    /// Number of job records migrated during compaction.
    pub fn records_migrated(&self) -> u64 {
        self.records_migrated
    }

    /// Increment the compaction migration counter.
    pub fn record_migration(&mut self) {
        self.records_migrated += 1;
    }

    /// Returns the oldest file's seq and how many jobs to migrate, if compaction is needed.
    ///
    /// Uses the beanstalkd waste-ratio strategy: ratio = waste / live.
    /// When ratio >= 2 (i.e. 2/3+ of WAL space is dead), migrate `ratio` jobs per tick
    /// from the oldest file. Self-regulating: more waste = more jobs moved per tick.
    pub fn compaction_target(&self) -> Option<(u64, usize)> {
        if self.files.len() <= 1 {
            return None;
        }

        let live_bytes = self.alive_bytes + self.reserved_bytes;
        if live_bytes == 0 {
            return None;
        }

        let total_space = self.files.len() as u64 * self.max_file_size as u64;
        let waste = total_space.saturating_sub(live_bytes);
        let ratio = waste / live_bytes;

        if ratio < 2 {
            return None;
        }

        let oldest_seq = self.files.front().unwrap().seq;
        Some((oldest_seq, ratio as usize))
    }

    pub fn open(dir: &Path, config: WalConfig) -> io::Result<Self> {
        Self::open_locked(dir, config, DirLock::take(dir)?)
    }

    /// [`open`](Self::open) with `dir`'s lock already held, for a start that
    /// has something to do there first (`standby::Promotion`).
    pub fn open_locked(dir: &Path, config: WalConfig, lock: DirLock) -> io::Result<Self> {
        if !WAL_VERSIONS_WRITTEN.contains(&config.format) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "WAL format {} can't be written: this binary writes v{} to v{}",
                    config.format,
                    WAL_VERSIONS_WRITTEN.start(),
                    WAL_VERSIONS_WRITTEN.end()
                ),
            ));
        }
        // Read the segments from the disk, not from pages a failed write left
        // in the cache.
        crate::page_cache::drop_cached(dir, FILE_PREFIX)?;

        let mut wal = Wal {
            dir: dir.to_path_buf(),
            max_file_size: config.max_file_size.unwrap_or(DEFAULT_MAX_FILE_SIZE),
            sync_interval: config.sync_interval,
            skip_corrupt: config.skip_corrupt,
            format: config.format,
            max_job_id: 0,
            last_sync_at: Instant::now(),
            files: VecDeque::new(),
            next_seq: 1,
            reserved_bytes: 0,
            alive_bytes: 0,
            total_disk_bytes: 0,
            records_migrated: 0,
            dirty: false,
            ops_written: 0,
            synced_ops: 0,
            body_store: None,
            toast_mark: None,
            body_refs_since_mark: false,
            replayed_schedules: ReplayedSchedules::default(),
            settings: HashMap::new(),
            startup_changes: Vec::new(),
            progress: Progress::default(),
            observer: None,
            mirror: None,
            generation: 0,
            _lock: lock,
            #[cfg(test)]
            sync_count: 0,
            #[cfg(test)]
            fail_io_after: None,
        };

        wal.scan_dir()?;

        Ok(wal)
    }

    /// Returns the configured fsync interval. After group commit, this
    /// is the **maximum ack staleness SLA** — the engine drives sync via
    /// `sync()` whenever its message channel drains, and the tick loop
    /// uses this interval as a backstop. `Duration::ZERO` means "no SLA,
    /// sync as soon as the channel is empty."
    pub fn sync_interval(&self) -> Duration {
        self.sync_interval
    }

    /// True iff there are buffered writes since the last successful sync.
    pub fn is_dirty(&self) -> bool {
        self.dirty
    }

    /// Time since the last successful fsync.
    pub fn last_sync_elapsed(&self) -> Duration {
        self.last_sync_at.elapsed()
    }

    /// fsync TOAST then WAL; clear `dirty`. No-op on a clean WAL — safe to
    /// call from both group-commit hot paths (skip the syscalls when
    /// nothing's buffered) and shutdown (where being clean is fine).
    pub fn sync(&mut self) -> io::Result<()> {
        if !self.dirty {
            return Ok(());
        }
        #[cfg(test)]
        self.injected_failure()?;
        let point = self.pre_sync_body_store()?;
        if let Some(f) = self.files.back_mut()
            && let Some(fd) = f.fd.as_mut()
        {
            // Record how far TOAST is now durable, in the batch this fsync
            // makes durable. Written after the TOAST fsync returned, so a
            // mark on disk never names bytes a crash could still tear.
            if let Some(p) = point
                && (point != self.toast_mark || self.body_refs_since_mark)
            {
                // Not `f.position()`: `fd` holds `f` mutably here.
                let pos = Position {
                    seg: f.seq,
                    offset: f.bytes_written as u64,
                };
                let mark = serialize_toast_mark(p, self.format);
                fd.write_all(&mark)?;
                f.bytes_written += mark.len();
                self.total_disk_bytes += mark.len() as u64;
                self.toast_mark = point;
                self.body_refs_since_mark = false;
                if let Some(obs) = self.observer.as_mut() {
                    obs.on_record(pos, WalEvent::ToastMark(p));
                }
            }
            Self::flush_and_fsync(fd, &f.path)?;
            f.durable = f.bytes_written as u64;
        }
        self.record_sync();
        self.dirty = false;
        Ok(())
    }

    /// Attach a body store whose fsync must complete before any WAL fsync.
    /// Called once at startup, after the body store has been opened and
    /// before any WAL writes.
    pub fn set_body_store(&mut self, bs: Arc<BodyStore>) {
        self.body_store = Some(bs);
    }

    /// Set the TOAST recovery point that the next segment opens with. At
    /// startup, the body store's end once it is open
    /// ([`BodyStore::synced_point`]): it supersedes the mark it was opened
    /// with, which `--wal-skip-corrupt` may have cut the store short of.
    pub fn set_toast_mark(&mut self, point: Option<DurablePoint>) {
        self.toast_mark = point;
    }

    /// Mark the WAL dirty if the body store's fsyncs have gone past the last
    /// recorded mark, so the next sync records a new one. Compaction moves
    /// bodies and fsyncs them with no WAL write of its own; without this an
    /// idle WAL would leave them past the recovery point indefinitely. Or if
    /// the body store has stopped after a failed fsync
    /// ([`BodyStore::has_failed`]), compaction's perhaps: the sync then
    /// fails too, and the WAL is dropped, even with nothing to write.
    pub fn note_toast_progress(&mut self) {
        if let Some(bs) = &self.body_store
            && (bs.synced_point() > self.toast_mark || bs.has_failed())
        {
            self.dirty = true;
        }
    }

    /// Say how far [`Wal::replay`] has got in `progress`.
    pub fn set_progress(&mut self, progress: Progress) {
        self.progress = progress;
    }

    /// Attach an observer to the write path; see [`WalObserver`]. Called
    /// once at startup, before any writes — records appended while no
    /// observer is attached are only reachable through a file scan. Attach
    /// the body store first: the [`ObserverContext`] captures whatever is
    /// set at this moment.
    pub fn set_observer(&mut self, mut obs: Box<dyn WalObserver>) {
        obs.on_attach(ObserverContext {
            generation: self.generation,
            body_store: self.body_store.clone(),
            dir: self.dir.clone(),
            attach_position: self.end_position(),
        });
        self.observer = Some(obs);
    }

    /// Position one-past the end of the log: where the next record will be
    /// appended. Every existing record sits at a position strictly below
    /// this. An empty WAL reports the start of the first future segment.
    pub fn end_position(&self) -> Position {
        self.files.back().map(WalFile::position).unwrap_or(Position {
            seg: self.next_seq,
            offset: HEADER_SIZE as u64,
        })
    }

    /// fsync the body store (if attached) so referenced bodies are durable
    /// before we promise the same of any WAL record. The TOAST-then-WAL
    /// order means a crash mid-sync produces orphan bodies (recoverable as
    /// wasted space) rather than dangling references. Returns how far the
    /// body store is now durable.
    fn pre_sync_body_store(&self) -> io::Result<Option<DurablePoint>> {
        match &self.body_store {
            Some(bs) => Ok(bs.fsync()?),
            None => Ok(None),
        }
    }

    /// The latest TOAST recovery point the WAL recorded, read before the
    /// body store is opened so its startup scan can be judged by it. Every
    /// segment a v9 server creates repeats the latest mark after its id
    /// mark, so the newest segment whose opening reads has the answer, and
    /// none in it means there is none: older segments aren't read. One that
    /// can't be read or parsed is left to [`Wal::replay`] to report, and
    /// only its records before the damage count. `None` before v9, or with
    /// no TOAST writes yet.
    pub fn read_toast_mark(&self) -> Option<DurablePoint> {
        for f in self.files.iter().rev() {
            let Ok(data) = fs::read(&f.path) else {
                continue;
            };
            let Ok((version, _)) = read_header(&data) else {
                continue;
            };
            if version < WAL_VERSION_TOAST_MARKS {
                return None;
            }
            let mut latest = None;
            let mut offset = HEADER_SIZE;
            while let Ok((record, consumed)) = deserialize_record(&data[offset..], version) {
                if let WalRecord::ToastMark(point) = record {
                    latest = Some(point);
                }
                offset += consumed;
            }
            if latest.is_some() || offset > HEADER_SIZE {
                return latest;
            }
        }
        None
    }

    fn scan_dir(&mut self) -> io::Result<()> {
        for seq in list_segment_seqs(&self.dir)? {
            let path = segment_path(&self.dir, seq);
            let meta = fs::metadata(&path)?;
            let bytes = meta.len() as usize;
            self.files.push_back(WalFile {
                seq,
                path,
                fd: None,
                refs: 0,
                bytes_written: bytes,
                durable: bytes as u64,
                zero_refs_at_op: 0,
            });
            self.total_disk_bytes += bytes as u64;
            if seq >= self.next_seq {
                self.next_seq = seq + 1;
            }
        }

        self.generation = self.scan_headers()?;
        Ok(())
    }

    /// Highest lineage stamped on any segment in the directory, or 0 for a
    /// directory that has none — fresh, or written entirely before
    /// generations existed (their reserved word was zero, which is the
    /// right answer).
    ///
    /// The *maximum* rather than the newest segment's, so that a
    /// generation-unaware binary appending a gen-0 segment after a
    /// promotion cannot make this process continue the regression. Replay
    /// logs that anomaly; this makes sure it doesn't compound. Costs one
    /// 12-byte read per segment at startup, the same shape as
    /// `format_versions`.
    ///
    /// This is the first read of the headers, so it's also where a segment a
    /// newer tuber wrote is refused ([`NewerFormat`]), before any segment
    /// has been touched.
    fn scan_headers(&self) -> io::Result<u32> {
        use std::io::Read;
        let mut max = 0u32;
        for f in self.files.iter() {
            let mut buf = [0u8; HEADER_SIZE];
            let mut file = match File::open(&f.path) {
                Ok(file) => file,
                Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                Err(e) => return Err(e),
            };
            // Short or malformed headers are replay's business (quarantine
            // or quiet removal); here they simply carry no lineage.
            if file.read_exact(&mut buf).is_err() {
                continue;
            }
            match read_header(&buf) {
                Ok((_version, generation)) => max = max.max(generation),
                Err(WalError::BadVersion(version))
                    if written_by_a_newer_tuber(version, WAL_VERSION_MAX) =>
                {
                    return Err(NewerFormat {
                        store: "WAL",
                        segment: f.path.clone(),
                        version,
                        reads: WAL_VERSION_MIN..=WAL_VERSION_MAX,
                    }
                    .into());
                }
                Err(_) => {}
            }
        }
        Ok(max)
    }

    fn file_path(&self, seq: u64) -> PathBuf {
        segment_path(&self.dir, seq)
    }

    fn create_next_file(&mut self) -> io::Result<()> {
        let seq = self.next_seq;
        self.next_seq += 1;
        let path = self.file_path(seq);

        let file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&path)?;

        // Persist the dirent: without a directory fsync a crash can lose
        // the file entirely even after its contents are fsynced, and a
        // vanished segment drops every record in it — including delete
        // records, which would resurrect jobs from older segments.
        crate::body_store::fsync_dir(&self.dir)?;

        let mut fd = BufWriter::with_capacity(BUF_CAPACITY, file);
        write_header(&mut fd, self.format, self.generation)?;
        // Open with the id high-water mark. GC never removes the newest
        // segment, so the mark survives every older segment being collected,
        // and replay can't hand out an id twice. The TOAST recovery point
        // follows for the same reason.
        let id_mark = serialize_id_mark(self.max_job_id, self.format);
        fd.write_all(&id_mark)?;
        let mut opening_bytes = HEADER_SIZE + id_mark.len();
        if let Some(point) = self.toast_mark {
            let toast_mark = serialize_toast_mark(point, self.format);
            fd.write_all(&toast_mark)?;
            opening_bytes += toast_mark.len();
            self.body_refs_since_mark = false;
        }
        // Make the header durable immediately. Without this, a crash any
        // time before the first sync leaves a 0-byte or partial file that
        // the next replay flags as corrupt ("bad header ... quarantined")
        // even though it never held a record — a crash-looping server
        // then mints one spurious .corrupt sidecar per restart.
        Self::flush_and_fsync(&mut fd, &path)?;

        self.files.push_back(WalFile {
            seq,
            path,
            fd: Some(fd),
            refs: 0,
            bytes_written: opening_bytes,
            durable: opening_bytes as u64,
            zero_refs_at_op: 0,
        });
        self.total_disk_bytes += opening_bytes as u64;

        if let Some(obs) = self.observer.as_mut() {
            let mut offset = HEADER_SIZE as u64;
            obs.on_record(
                Position { seg: seq, offset },
                WalEvent::IdMark {
                    high_water: self.max_job_id,
                },
            );
            offset += id_mark.len() as u64;
            if let Some(point) = self.toast_mark {
                obs.on_record(Position { seg: seq, offset }, WalEvent::ToastMark(point));
            }
        }

        Ok(())
    }

    fn current_file_mut(&mut self) -> io::Result<&mut WalFile> {
        if self.files.is_empty() || self.files.back().and_then(|f| f.fd.as_ref()).is_none() {
            self.create_next_file()?;
        }
        Ok(self.files.back_mut().unwrap())
    }

    fn should_rotate(&self) -> bool {
        self.files
            .back()
            .map(|f| f.bytes_written >= self.max_file_size)
            .unwrap_or(true)
    }

    /// Flush the userland buffer of `fd` and fsync the inner file, which is
    /// `path`.
    fn flush_and_fsync(fd: &mut BufWriter<File>, path: &Path) -> io::Result<()> {
        fd.flush()?;
        crate::body_store::fsync_file(path, || fd.get_ref().sync_all())
    }

    /// Record that a sync happened, updating tracking state. Only called
    /// after everything buffered so far is durable (`sync()` fsyncs the
    /// current file; rotation fsyncs the outgoing file, and all older
    /// files were fsynced at their own rotation).
    ///
    /// Being the one place that fact is known is also why the observer's
    /// durable-frontier callback fires from here rather than from `sync()`:
    /// rotation's fsync advances the frontier too, and any future fsync
    /// site inherits the notification instead of silently skipping it.
    fn record_sync(&mut self) {
        #[cfg(test)]
        {
            self.sync_count += 1;
        }
        self.last_sync_at = Instant::now();
        self.synced_ops = self.ops_written;
        if self.observer.is_some() {
            // `end_position` needs `&self`, so it can't run while the
            // observer is mutably borrowed — hence the two-step lookup.
            let end = self.end_position();
            if let Some(obs) = self.observer.as_mut() {
                obs.on_sync(end);
            }
        }
    }

    fn rotate_if_needed(&mut self) -> io::Result<()> {
        if self.should_rotate() {
            self.rotate()?;
        }
        Ok(())
    }

    /// Seal the current segment and open a fresh one, durably: the outgoing
    /// file is fsynced before the new one exists. Size-based rotation and
    /// [`promote`](Self::promote) share it — the latter needs an
    /// unconditional roll, since the generation lives in the segment header
    /// and so cannot change mid-file.
    fn rotate(&mut self) -> io::Result<()> {
        // Close current file. Sync TOAST first so any BodyId references
        // about to land in the WAL are already durable. The next segment
        // opens with the point that reached.
        if let Some(point) = self.pre_sync_body_store()? {
            self.toast_mark = Some(point);
        }
        if let Some(f) = self.files.back_mut()
            && let Some(mut fd) = f.fd.take()
        {
            Self::flush_and_fsync(&mut fd, &f.path)?;
            f.durable = f.bytes_written as u64;
            self.record_sync();
        }
        self.create_next_file()
    }

    /// Each segment, oldest first, and how far it's fsynced: the WAL's part
    /// of a standby's manifest ([`crate::mirror::Manifest`]).
    pub fn durable_segments(&self) -> Vec<crate::mirror::Durable> {
        (self.files.iter())
            .map(|f| crate::mirror::Durable {
                seq: f.seq,
                len: f.durable,
            })
            .collect()
    }

    /// Hand each segment GC removes to `hub` first, for a standby's sender.
    pub fn set_mirror(&mut self, hub: Arc<crate::mirror::Hub>) {
        self.mirror = Some(hub);
    }

    /// The lineage this WAL writes. Segments stamped with a lower value
    /// were written before the most recent promotion; a peer reporting a
    /// different one is not talking about the same log.
    pub fn generation(&self) -> u32 {
        self.generation
    }

    /// Begin a new lineage: bump the generation and roll onto a segment
    /// stamped with it, returning the new value.
    ///
    /// This is the mechanism half of failover; the policy half — fencing
    /// the old primary, flipping the VIP, deciding a promotion should
    /// happen at all — belongs to the caller. What this guarantees is the
    /// ordering that makes the rest safe: it returns only once generation
    /// N+1 is durable, so a caller that opens its client listener
    /// afterwards can never ack a write that a crash would replay as
    /// generation N. Fencing prevents divergence; generations only let you
    /// *detect* it, and only if that ordering holds.
    ///
    /// Costs one nearly-empty segment, since a generation cannot change
    /// mid-file.
    pub fn promote(&mut self) -> io::Result<u32> {
        // Everything written under the old lineage goes down first, so the
        // gen-N/gen-N+1 boundary on disk is exactly the segment boundary.
        self.sync()?;
        self.generation += 1;
        self.rotate()?;
        Ok(self.generation)
    }

    // --- Space reservation ---

    pub fn reserve_put(&self, record_size: usize) -> bool {
        // The WAL creates new files on demand, so total space is unbounded.
        // Just verify the record + its future delete fit in a single file.
        let needed = record_size + STATE_CHANGE_RECORD_SIZE;
        needed <= self.max_file_size
    }

    // --- Write operations ---

    pub fn write_put(&mut self, job: &mut Job) -> io::Result<()> {
        self.max_job_id = self.max_job_id.max(job.id);
        let record = self.append(
            &serialize_full_job(job, self.format),
            WalEvent::Put { job: &*job },
        )?;
        if matches!(job.body, BodyRef::External(..)) {
            self.body_refs_since_mark = true;
        }

        // Update job's WAL tracking
        let old_seq = job.wal_seq();
        let old_used = job.wal_used;
        job.set_wal_ref(record.seq, record.len as usize);

        // Decref old file
        if let Some(old) = old_seq {
            self.decref_file(old, old_used as usize);
        }

        self.hold(record);

        // Reserve space for future state change (delete).
        // Only add a reservation for NEW jobs (old_seq is None).
        // Compaction migrations (old_seq is Some) already have a reservation
        // from the original put — adding another would leak reserved_bytes
        // on every migration cycle.
        if old_seq.is_none() {
            self.reserved_bytes += STATE_CHANGE_RECORD_SIZE as u64;
        }
        Ok(())
    }

    pub fn write_state_change(
        &mut self,
        job: &mut Job,
        new_state: Option<JobState>,
        new_priority: u32,
        new_delay: Duration,
        expiry_epoch_secs: u64,
        reason: StateChangeReason,
    ) -> io::Result<()> {
        let change = StateChange {
            new_state,
            new_priority,
            new_delay_nanos: new_delay.as_nanos().min(u64::MAX as u128) as u64,
            expiry_epoch_secs,
            reason,
            ..StateChange::default()
        };
        self.write_change(job, change)
    }

    /// Journal `change` to `job`, whose id, time, bury and session are
    /// filled in here.
    pub fn write_change(&mut self, job: &mut Job, mut change: StateChange) -> io::Result<()> {
        // Stamp the wall-clock instant of this change so a delayed replay can
        // subtract the elapsed time (v7). For a release/kick-to-delayed, this
        // is when the delay started; for other changes it is simply unused.
        change.change_epoch_secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        let new_state = change.new_state;
        let bury = match new_state {
            Some(JobState::Buried) => job.bury.as_deref(),
            _ => None,
        };
        change.job_id = job.id;
        change.buried_at = bury.map_or(0, |b| b.at);
        change.bury_reason = bury.and_then(|b| b.reason.clone());
        change.session = match new_state {
            Some(JobState::Reserved) => job.session.as_deref().copied(),
            _ => None,
        };
        self.append(
            &serialize_state_change(&change, self.format),
            WalEvent::StateChange(change),
        )?;

        // Release reservation
        self.reserved_bytes = self
            .reserved_bytes
            .saturating_sub(STATE_CHANGE_RECORD_SIZE as u64);

        // For deletes, decref old file and reduce alive bytes
        if new_state.is_none() {
            if let Some(old_seq) = job.wal_seq() {
                self.decref_file(old_seq, job.wal_used as usize);
            }
            job.clear_wal_ref();
        } else {
            // For non-delete state changes (bury, release, kick), do NOT move
            // the job's WAL ref. The wal_file_seq must keep pointing at the file
            // containing the FullJob record, since StateChange records don't
            // carry the full job body. Moving the ref would allow GC to delete
            // the FullJob's file, causing silent data loss on replay.
        }
        Ok(())
    }

    /// Write an `idp:` cooldown record: `key` in `tube` stays taken by
    /// `job_id` until `expires_epoch_secs`. A live cooldown's record holds a
    /// reference on its segment, returned so the caller can release it when
    /// the cooldown ends ([`Wal::release_record`]) and compaction can carry
    /// it forward. `expires_epoch_secs == 0` clears the cooldown instead,
    /// and holds no reference: it is only needed while an earlier record
    /// for the key survives, and GC collects segments oldest first.
    pub fn write_tombstone(
        &mut self,
        tube: &str,
        key: &str,
        job_id: u64,
        expires_epoch_secs: u64,
    ) -> io::Result<Option<RecordRef>> {
        self.max_job_id = self.max_job_id.max(job_id);
        let record = self.append(
            &serialize_tombstone(job_id, tube, key, expires_epoch_secs, self.format),
            WalEvent::Tombstone {
                job_id,
                tube,
                key,
                expires_epoch_secs,
            },
        )?;
        Ok((expires_epoch_secs != 0).then(|| self.hold(record)))
    }

    /// Journal `owner`'s schedule set, replacing its earlier one and every
    /// last fire written since. A set with entries holds a reference on its
    /// segment until the owner's next set is written, and compaction
    /// carries it forward. An empty one, the owner's removal, holds none:
    /// it is only needed while an earlier set survives, and GC collects
    /// segments oldest first.
    pub fn write_schedule_set<B: AsRef<[u8]>>(
        &mut self,
        owner: &str,
        entries: &[ScheduleRecord<B>],
    ) -> io::Result<Option<RecordRef>> {
        // A commit is capped far below this (`schedule::MAX_SET_BYTES`), but
        // the files an earlier tuber left weren't.
        if schedule_set_size(owner, entries) > u32::MAX as usize {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("schedules: {owner}'s set is too large for a WAL record"),
            ));
        }
        let record = self.append(
            &serialize_schedule_set(owner, entries, self.format),
            WalEvent::ScheduleSet {
                owner,
                entries: ScheduleEntries(&entries),
            },
        )?;
        Ok((!entries.is_empty()).then(|| self.hold(record)))
    }

    /// Journal the last fire of `owner`'s entry `name`. It holds a reference
    /// on its segment until superseded: by the entry's next one, or by the
    /// owner's next set, which carries every entry's last fire.
    pub fn write_schedule_fired(
        &mut self,
        owner: &str,
        name: &str,
        last_fire: Option<Timestamp>,
    ) -> io::Result<RecordRef> {
        let record = self.append(
            &serialize_schedule_fired(owner, name, last_fire, self.format),
            WalEvent::ScheduleFired {
                owner,
                name,
                last_fire,
            },
        )?;
        Ok(self.hold(record))
    }

    /// Journal a setting, unless it's what is in force already. One that
    /// holds keeps a reference on its segment until it's changed, cleared or
    /// over. One that clears keeps none, as for a tombstone.
    pub fn write_setting(&mut self, setting: &StoredSetting) -> io::Result<()> {
        let now = Timestamp::now();
        let held = setting.slot().and_then(|slot| self.settings.get(&slot));
        let unchanged = match held {
            Some((held, _)) => held == setting,
            None => !setting.holds_at(now),
        };
        if unchanged {
            return Ok(());
        }
        self.append_setting(setting.clone(), now)
    }

    fn append_setting(&mut self, setting: StoredSetting, now: Timestamp) -> io::Result<()> {
        let record = self.append(
            &serialize_setting(&setting, self.format),
            WalEvent::Setting(&setting),
        )?;
        self.keep_setting(setting, record, now);
        Ok(())
    }

    /// Put `setting`, which `record` holds, in the place of any earlier one.
    fn keep_setting(&mut self, setting: StoredSetting, record: RecordRef, now: Timestamp) {
        let Some(slot) = setting.slot() else {
            return;
        };
        if let Some((_, old)) = self.settings.remove(&slot) {
            self.release_record(old);
        }
        if setting.holds_at(now) {
            let record = self.hold(record);
            self.settings.insert(slot, (setting, record));
        }
    }

    /// A tube's pause is over. Its record needs no successor: replay ignores
    /// one that has ended.
    pub fn end_pause(&mut self, tube: &str) {
        if let Some((_, record)) = self.settings.remove(&(SETTING_TUBE_PAUSE, tube.to_owned())) {
            self.release_record(record);
        }
    }

    /// Compaction: record up to `count` of the settings in segment `seq`
    /// again, in the current one, so it can be collected.
    pub fn migrate_settings(&mut self, seq: u64, count: usize) -> io::Result<()> {
        let moving: Vec<StoredSetting> = self
            .settings
            .values()
            .filter(|(_, record)| record.seq == seq)
            .map(|(setting, _)| setting.clone())
            .take(count)
            .collect();
        let now = Timestamp::now();
        for setting in moving {
            self.append_setting(setting, now)?;
            self.record_migration();
        }
        Ok(())
    }

    /// Append `record` to the current segment, taking no reference, and tee
    /// it to the observer as `event`. Every record goes through here, so a
    /// new kind can't miss the tee; only the marks a segment opens with and
    /// the one a sync appends are written, and teed, where they're made.
    /// Group commit: the bytes go into the BufWriter and `dirty` is set,
    /// but nothing is fsynced until the engine drains its channel and calls
    /// [`Wal::sync`]. The op is counted before a caller decrefs what the
    /// record supersedes: that segment's zero-refs stamp must include this
    /// record.
    fn append(&mut self, record: &[u8], event: WalEvent<'_>) -> io::Result<RecordRef> {
        #[cfg(test)]
        self.injected_failure()?;
        self.rotate_if_needed()?;

        let file = self.current_file_mut()?;
        // The record's position: assigned here, at layout time, so the
        // observer tee and any later file scan name this record identically.
        let pos = file.position();
        let fd = file
            .fd
            .as_mut()
            .ok_or_else(|| io::Error::other("WAL file not open for writing"))?;
        fd.write_all(record)?;
        file.bytes_written += record.len();
        let seq = file.seq;
        self.total_disk_bytes += record.len() as u64;
        self.ops_written += 1;
        self.dirty = true;
        if let Some(obs) = self.observer.as_mut() {
            obs.on_record(pos, event);
        }
        Ok(RecordRef {
            seq,
            len: record.len() as u32,
        })
    }

    /// The schedules the last [`Wal::replay`] found. Empty if taken already.
    pub fn take_replayed_schedules(&mut self) -> ReplayedSchedules {
        std::mem::take(&mut self.replayed_schedules)
    }

    /// The settings in force.
    pub fn settings(&self) -> impl Iterator<Item = &StoredSetting> {
        self.settings.values().map(|(setting, _)| setting)
    }

    /// Bytes of the records that hold a reference on their segment.
    #[cfg(test)]
    pub fn alive_bytes(&self) -> u64 {
        self.alive_bytes
    }

    /// What the last [`Wal::replay`] did to segments beyond reading them:
    /// each one it cut, set aside or removed, in order.
    pub fn startup_changes(&self) -> &[StartupChange] {
        &self.startup_changes
    }

    /// Add what the start did, or went without, before it opened the WAL.
    pub fn add_startup_changes(&mut self, changes: Vec<StartupChange>) {
        self.startup_changes.extend(changes);
    }

    /// Drop the reference a record holds on its segment, once what it
    /// records has ended (an expired cooldown) or been rewritten elsewhere.
    pub fn release_record(&mut self, record: RecordRef) {
        self.decref_file(record.seq, record.len as usize);
    }

    /// Take a reference on `record`'s segment, keeping it from GC until
    /// [`Wal::release_record`].
    fn hold(&mut self, record: RecordRef) -> RecordRef {
        self.incref_file(record.seq, record.len as usize);
        record
    }

    fn incref_file(&mut self, seq: u64, used: usize) {
        for f in self.files.iter_mut() {
            if f.seq == seq {
                f.refs += 1;
                break;
            }
        }
        self.alive_bytes += used as u64;
    }

    fn decref_file(&mut self, seq: u64, used: usize) {
        let ops_written = self.ops_written;
        for f in self.files.iter_mut() {
            if f.seq == seq {
                f.refs = f.refs.saturating_sub(1);
                if f.refs == 0 {
                    f.zero_refs_at_op = ops_written;
                }
                break;
            }
        }
        self.alive_bytes = self.alive_bytes.saturating_sub(used as u64);
    }

    // --- Replay ---

    /// The first job in the newest segment whose record a crash kept and
    /// whose body it lost, if one did. Its record and the ones after it were
    /// never synced: the buffer's writes reach the file before a sync (the
    /// tick's flush, a full buffer), but a sync fsyncs TOAST first and then
    /// writes a mark, whenever TOAST moved or a job with a TOAST body was
    /// written since the last (`body_refs_since_mark`), so a job past the
    /// segment's last [`WalRecord::ToastMark`] is one no sync covered. Its body, appended to TOAST since that fsync,
    /// may not have reached the disk with it. Before the last mark, a missing
    /// body was durable once, and is lost data (`build_state`'s reap).
    ///
    /// Needs the body store ([`Wal::set_body_store`]) and segments that carry
    /// marks (v9).
    fn job_without_its_body(&self, data: &[u8], version: u32) -> Option<LostBody> {
        let bs = self.body_store.as_ref()?;
        if version < WAL_VERSION_TOAST_MARKS || data.len() < HEADER_SIZE {
            return None;
        }
        let mut lost = None;
        let mut max_id = 0;
        let mut offset = HEADER_SIZE;
        while let Ok((record, consumed)) = deserialize_record(&data[offset..], version) {
            match record {
                WalRecord::ToastMark(_) => lost = None,
                WalRecord::FullJob(job) => {
                    max_id = max_id.max(job.id);
                    if lost.is_none()
                        && let BodyRef::External(body_id, _) = job.body
                        && bs.body_crc(body_id).is_none()
                    {
                        lost = Some((offset, job.id));
                    }
                }
                WalRecord::StateChange(StateChange { job_id, .. })
                | WalRecord::Tombstone { job_id, .. } => max_id = max_id.max(job_id),
                WalRecord::IdMark { high_water } => max_id = max_id.max(high_water),
                _ => {}
            }
            offset += consumed;
        }
        lost.map(|(at, job_id)| LostBody {
            at,
            job_id,
            damaged: offset < data.len(),
            max_id,
        })
    }

    /// Cut the newest segment at `lost`, a job whose body a crash lost, and
    /// `data`, its bytes, with it. What goes was never synced, as with a torn
    /// tail; unreadable records past it are kept as `.corrupt` first, as
    /// replay keeps any damage it cuts, with the TOAST bodies the records it
    /// cuts name.
    fn cut_at_lost_body(
        &mut self,
        path: &Path,
        seq: u64,
        data: &mut Vec<u8>,
        version: u32,
        lost: LostBody,
    ) -> io::Result<()> {
        let dropped = data.len() - lost.at;
        let found = format!(
            "has job {} past its last TOAST recovery point, without its body",
            lost.job_id
        );
        let mut kept = None;
        if lost.damaged {
            let dest = corrupt_sidecar_path(path);
            match crate::body_store::copy_durably(path, &dest) {
                Ok(()) => {
                    tracing::error!(
                        "WAL: corrupt record in {:?} past job {}; copy kept as {:?}",
                        path,
                        lost.job_id,
                        dest
                    );
                    kept = self.keep_dropped_bodies(path, data, lost.at, version, false, &found)?;
                }
                Err(e) => tracing::error!(
                    "WAL: corrupt record in {:?} past job {}; failed to keep a copy ({})",
                    path,
                    lost.job_id,
                    e
                ),
            }
        }
        tracing::warn!(
            "WAL: {:?} {}: a crash came before they were synced; cutting at offset {}, \
             dropping {} bytes",
            path,
            found,
            lost.at,
            dropped,
        );
        #[cfg(test)]
        crate::crash_sim::before("cut", path);
        let f = OpenOptions::new().write(true).open(path)?;
        f.set_len(lost.at as u64)?;
        crate::body_store::fsync_file(path, || f.sync_data())?;
        data.truncate(lost.at);
        if let Some(f) = self.files.iter_mut().find(|f| f.seq == seq) {
            f.bytes_written = lost.at;
            f.durable = lost.at as u64;
        }
        self.total_disk_bytes = self.total_disk_bytes.saturating_sub(dropped as u64);
        self.startup_changes.push(StartupChange {
            path: path.to_path_buf(),
            found,
            action: ChangeAction::Cut {
                at: lost.at as u64,
                dropped: dropped as u64,
            },
            lost: false,
            kept,
        });
        Ok(())
    }

    /// Before a cut or a set-aside drops the records of `data` from `from`
    /// on, keep the TOAST bodies they name beside the segment's `.corrupt`
    /// copy (#100): after it, nothing names them, and the start drops them
    /// from TOAST. As with the copy, an older segment's must be kept, or
    /// replay stops with the segment left whole; a failure in the newest is
    /// logged, as appends continue past a torn tail.
    fn keep_dropped_bodies(
        &self,
        path: &Path,
        data: &[u8],
        from: usize,
        version: u32,
        older: bool,
        damage: &str,
    ) -> io::Result<Option<KeptBodies>> {
        let Some(bs) = &self.body_store else {
            return Ok(None);
        };
        let ids = scan::bodies_named(data, from, version);
        if ids.is_empty() {
            return Ok(None);
        }
        let dest = kept_bodies_path(path);
        match bs.keep(&ids, &dest) {
            Ok(kept) => {
                tracing::warn!("WAL: segment {path:?}: {kept}");
                Ok(Some(kept))
            }
            Err(e) if older => Err(unkept_bodies_error(path, damage, &e)),
            Err(e) => {
                tracing::error!(
                    "WAL: segment {path:?}: failed to keep the TOAST bodies its dropped \
                     records name as {dest:?} ({e})"
                );
                Ok(None)
            }
        }
    }

    /// With `skip_corrupt`, replay goes on without a damaged segment: move
    /// it aside as `.corrupt`. `found` completes "segment <path> ...". If
    /// the move fails, it stays where it is, still skipped: lost either way.
    fn set_aside_damaged(&mut self, path: &Path, found: String, kept: Option<KeptBodies>) {
        let action = match quarantine_corrupt_segment(path) {
            Ok(dest) => {
                tracing::error!("WAL: segment {path:?} {found}; quarantined to {dest:?}");
                ChangeAction::SetAside
            }
            Err(e) => {
                tracing::error!("WAL: segment {path:?} {found}; quarantine failed: {e}");
                ChangeAction::Skipped
            }
        };
        self.startup_changes.push(StartupChange {
            path: path.to_path_buf(),
            found,
            action,
            lost: true,
            kept,
        });
    }

    /// Rebuild job state from the WAL. Returns `(jobs, next_job_id,
    /// idempotency tombstones, orphaned body ids)`. Every buried job has its
    /// `Bury::at`, for rebuilding each tube's buried FIFO oldest-first.
    ///
    /// A crash can only damage the newest segment, by cutting its last
    /// writes short, and replay truncates that quietly. It cuts too where a
    /// crash kept records whose bodies it lost
    /// ([`Wal::job_without_its_body`]). Anything else — a
    /// corrupt record or bad header in an older segment, or any segment
    /// that can't be read — means records that were once durable are lost,
    /// so replay returns an error before touching the disk, unless
    /// `skip_corrupt` lets it set the segment aside as `.corrupt` and go on.
    /// A copy it can't write is an error still, with the segment left whole.
    pub fn replay(&mut self) -> io::Result<ReplayOutcome> {
        let mut jobs: IdMap<u64, Box<Job>> = IdMap::default();
        let mut max_id: u64 = 0;
        // Live cooldowns by (tube, key), the latest record winning. Legacy
        // ones, rebuilt from a pre-v8 delete record, have no record of their
        // own (`record: None`).
        let mut cooldowns: HashMap<(Arc<str>, String), IdpTombstone> = HashMap::new();
        // When a job was buried, from what its record saved. Before v10 that
        // was the second of the bury, or for a job compaction had rewritten,
        // nothing: such buries keep their order in the WAL.
        let mut last_bury = 0;
        let mut buried_at = |saved: u64, epoch_secs: u64| {
            if saved != 0 {
                return saved;
            }
            last_bury = epoch_secs.saturating_mul(1_000_000_000).max(last_bury + 1);
            last_bury
        };
        // Bodies referenced by jobs that the WAL says are deleted. The
        // runtime delete path calls `BodyStore::delete` after the WAL
        // delete record lands, but a crash between the two leaves the
        // body orphaned in TOAST. Replay collects those ids so the
        // caller can drop them after rebuilding state.
        let mut orphan_bodies: Vec<BodyId> = Vec::new();
        let mut schedules = ReplayedSchedules::default();
        let replay_time = SystemTime::now();
        let replay_epoch = replay_time
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        let replay_now = Timestamp::now();
        let replay_started = Instant::now();

        // Read and process each file
        let file_infos: Vec<(u64, PathBuf)> =
            self.files.iter().map(|f| (f.seq, f.path.clone())).collect();

        // Reset refs
        for f in self.files.iter_mut() {
            f.refs = 0;
        }
        self.alive_bytes = 0;
        self.reserved_bytes = 0;
        self.settings.clear();

        let total_segments = file_infos.len();
        let total_bytes = self.total_disk_bytes;
        let mut bytes_done: u64 = 0;
        // Tube-name intern cache: deserialization allocates a fresh
        // Arc<str> per FullJob record; swap it for a shared one so the
        // surviving job set holds one allocation per tube, not per job.
        let mut tube_names: std::collections::HashSet<Arc<str>> = std::collections::HashSet::new();
        let mut last_log = Instant::now();
        // Segments no longer on disk under their original name after this
        // replay — quarantined to `.corrupt` (unreadable/bad header) or
        // deleted outright (headerless newest segment). Dropped from
        // `self.files` after the loop so GC can't chase a missing path.
        // Not a corruption signal: benign empty-segment removals land here
        // too, so don't key alerts or metrics off this list.
        let mut removed_seqs: Vec<u64> = Vec::new();
        // Only the newest segment can be a benign headerless artifact (a
        // crash between segment creation and the header fsync). Any older
        // sub-header segment was once a full segment with fsynced records
        // and must be treated as corruption, not cleaned up.
        let newest_seq: u64 = file_infos.iter().map(|(s, _)| *s).max().unwrap_or(0);
        // Lineage of the newest segment inspected so far; see the
        // monotonicity check below.
        let mut last_generation: u32 = 0;
        const PROGRESS_INTERVAL: Duration = Duration::from_secs(5);

        for (idx, (seq, path)) in file_infos.iter().enumerate() {
            self.progress.set_fraction("reading WAL", bytes_done, total_bytes);
            let older = *seq != newest_seq;
            let mut data = match fs::read(path) {
                Ok(d) => d,
                Err(e) => {
                    if !self.skip_corrupt {
                        return Err(damaged_segment_error(
                            path,
                            &format!("is unreadable ({e})"),
                            older,
                        ));
                    }
                    self.set_aside_damaged(path, format!("is unreadable ({e})"), None);
                    removed_seqs.push(*seq);
                    continue;
                }
            };

            let version = match read_header(&data) {
                Ok((v, segment_generation)) => {
                    // Segments are visited in ascending seq order, so
                    // lineage must never go backwards. When it does,
                    // something appended to this directory after a
                    // promotion without knowing about generations — an
                    // older binary, or two directories merged. The records
                    // themselves are still valid, so replay them: refusing
                    // to start would turn a detectable anomaly into an
                    // outage, and `scan_headers` has already made sure
                    // this process won't extend the regression.
                    if segment_generation < last_generation {
                        tracing::error!(
                            "WAL: segment {} is generation {} but an earlier segment is \
                             generation {} — this directory was written by a process \
                             unaware of promotions; records replay normally, but treat \
                             its lineage as suspect",
                            seq,
                            segment_generation,
                            last_generation,
                        );
                    }
                    last_generation = segment_generation;
                    v
                }
                Err(e) => {
                    // A *newest* file shorter than the segment header is
                    // the artifact of a crash between segment creation and
                    // the header fsync — it never held a record. Remove it
                    // quietly instead of minting a .corrupt sidecar and an
                    // ERROR on every restart of a crash-looping server.
                    // An older sub-header segment is different: it was
                    // written and fsynced past its header once (later
                    // segments exist), so a short read means it was
                    // truncated by a filesystem fault. That is data loss —
                    // records it held (including deletes) are gone — so it
                    // takes the quarantine path below, preserving the
                    // evidence and logging at ERROR.
                    if data.len() < HEADER_SIZE && *seq == newest_seq {
                        #[cfg(test)]
                        crate::crash_sim::before("remove", path);
                        match fs::remove_file(path) {
                            Ok(()) => {
                                // Make the removal durable before this start
                                // creates the next segment: if a crash kept
                                // that and not this, the next start would
                                // find a headerless segment that isn't the
                                // newest, and refuse.
                                crate::body_store::fsync_dir(&self.dir)?;
                                tracing::info!(
                                    "WAL: removed empty segment {:?} ({} bytes, no header — \
                                     created just before a crash, holds no records)",
                                    path,
                                    data.len(),
                                );
                                self.startup_changes.push(StartupChange {
                                    path: path.clone(),
                                    found: format!(
                                        "is {} bytes, shorter than its header",
                                        data.len()
                                    ),
                                    action: ChangeAction::Removed,
                                    lost: false,
                                    kept: None,
                                });
                            }
                            Err(re) => tracing::warn!(
                                "WAL: failed to remove empty segment {:?}: {}",
                                path,
                                re
                            ),
                        }
                        removed_seqs.push(*seq);
                        continue;
                    }
                    if older && !self.skip_corrupt {
                        return Err(damaged_segment_error(
                            path,
                            &format!("has a bad header ({e})"),
                            older,
                        ));
                    }
                    let damage = format!("has a bad header ({e})");
                    // Read in the version its first record reads in, as
                    // `tuber wal dump` reads it.
                    let kept = match scan::guess_version(&data) {
                        Some(version) => self.keep_dropped_bodies(
                            path,
                            &data,
                            HEADER_SIZE,
                            version,
                            older,
                            &damage,
                        )?,
                        None => None,
                    };
                    self.set_aside_damaged(path, damage, kept);
                    removed_seqs.push(*seq);
                    continue;
                }
            };

            if !older && let Some(lost) = self.job_without_its_body(&data, version) {
                max_id = max_id.max(lost.max_id);
                self.cut_at_lost_body(path, *seq, &mut data, version, lost)?;
            }

            let mut offset = HEADER_SIZE;
            while offset < data.len() {
                match deserialize_record(&data[offset..], version) {
                    Ok((record, consumed)) => {
                        match record {
                            WalRecord::FullJob(mut job) => {
                                if job.id > max_id {
                                    max_id = job.id;
                                }
                                // Track WAL position
                                let record_size = consumed;
                                job.set_wal_ref(*seq, record_size);

                                match tube_names.get(job.tube_name.as_ref()) {
                                    Some(interned) => job.tube_name = Arc::clone(interned),
                                    None => {
                                        tube_names.insert(Arc::clone(&job.tube_name));
                                    }
                                }

                                // Remove old ref if replacing
                                if let Some(old_job) = jobs.get(&job.id)
                                    && let Some(old_seq) = old_job.wal_seq()
                                {
                                    self.decref_file(old_seq, old_job.wal_used as usize);
                                }

                                self.incref_file(*seq, record_size);
                                if let Some(bury) = &mut job.bury {
                                    bury.at = buried_at(bury.at, 0);
                                }
                                // The record already owns a Box<Job>; move it in
                                // whole — no unbox-and-copy into the table slot.
                                jobs.insert(job.id, job);
                            }
                            WalRecord::StateChange(StateChange {
                                job_id,
                                new_state,
                                new_priority,
                                new_delay_nanos,
                                expiry_epoch_secs,
                                reason,
                                change_epoch_secs,
                                buried_at: saved_buried_at,
                                bury_reason,
                                session,
                                joined_group,
                            }) => {
                                if job_id > max_id {
                                    max_id = job_id;
                                }
                                match new_state {
                                    None => {
                                        // Deleted. A pre-v8 delete carries its
                                        // cooldown's expiry; the key comes from
                                        // the job's put record, if that survives.
                                        if expiry_epoch_secs > replay_epoch
                                            && let Some(job) = jobs.get(&job_id)
                                            && let Some((key, _)) = job.idempotency_key()
                                        {
                                            let slot = (job.tube_name.clone(), key.clone());
                                            let legacy = IdpTombstone {
                                                tube_name: job.tube_name.clone(),
                                                key: key.clone(),
                                                job_id,
                                                expires_at: UNIX_EPOCH
                                                    + Duration::from_secs(expiry_epoch_secs),
                                                record: None,
                                            };
                                            if let Some(old) = cooldowns.insert(slot, legacy)
                                                && let Some(r) = old.record
                                            {
                                                self.release_record(r);
                                            }
                                        }
                                        if let Some(old_job) = jobs.remove(&job_id) {
                                            if let Some(old_seq) = old_job.wal_seq() {
                                                self.decref_file(old_seq, old_job.wal_used as usize);
                                            }
                                            if let BodyRef::External(body_id, _) = old_job.body {
                                                orphan_bodies.push(body_id);
                                            }
                                        }
                                    }
                                    Some(state) => {
                                        if let Some(job) = jobs.get_mut(&job_id) {
                                            // Update state
                                            // As in a `FullJob`: only a
                                            // session keeps a job reserved.
                                            let put_back =
                                                state == JobState::Reserved && session.is_none();
                                            let replay_state =
                                                if put_back { JobState::Ready } else { state };
                                            job.state_since = match state {
                                                // By the restart.
                                                _ if put_back => replay_started,
                                                // An `idp:` put only raised its
                                                // priority.
                                                JobState::Ready | JobState::Reserved
                                                    if job.state == state
                                                        && reason == StateChangeReason::None =>
                                                {
                                                    job.state_since
                                                }
                                                _ if change_epoch_secs == 0 => replay_started,
                                                _ => {
                                                    let ago = Duration::from_secs(
                                                        replay_epoch
                                                            .saturating_sub(change_epoch_secs),
                                                    );
                                                    replay_started
                                                        .checked_sub(ago)
                                                        .unwrap_or(replay_started)
                                                }
                                            };
                                            job.state = replay_state;
                                            job.session = session.map(Arc::new);
                                            job.bury = (state == JobState::Buried).then(|| {
                                                let at =
                                                    buried_at(saved_buried_at, change_epoch_secs);
                                                Box::new(Bury {
                                                    at,
                                                    reason: bury_reason,
                                                })
                                            });
                                            job.priority = new_priority;
                                            job.delay = Duration::from_nanos(new_delay_nanos);
                                            if replay_state == JobState::Delayed {
                                                // Replay with the *remaining*
                                                // delay when the change carries a
                                                // v7 timestamp (change_epoch_secs
                                                // = when the delay started), so a
                                                // released/kicked-to-delayed job
                                                // doesn't reset its countdown on
                                                // every restart. Pre-v7 records
                                                // (0) fall back to the full delay.
                                                let deadline = if change_epoch_secs > 0 {
                                                    let now_epoch = SystemTime::now()
                                                        .duration_since(UNIX_EPOCH)
                                                        .map(|d| d.as_secs())
                                                        .unwrap_or(change_epoch_secs);
                                                    let elapsed = Duration::from_secs(
                                                        now_epoch.saturating_sub(change_epoch_secs),
                                                    );
                                                    Instant::now() + job.delay.saturating_sub(elapsed)
                                                } else {
                                                    Instant::now() + job.delay
                                                };
                                                job.deadline_at = Some(deadline);
                                            } else {
                                                job.deadline_at = None;
                                            }
                                            job.reserver_id = None;
                                            if let Some(group) = &joined_group {
                                                job.ext_mut().join(group);
                                            }

                                            job.count_change(replay_state, reason);
                                            // An upgrade mustn't bury a job for
                                            // losses that cost it nothing then.
                                            if version < WAL_VERSION_LOSS_STREAKS {
                                                job.loss_streak = 0;
                                            }

                                            // Do NOT update WAL tracking here.
                                            // The job's wal_file_seq must keep
                                            // pointing at its FullJob record.
                                        }
                                    }
                                }
                            }
                            WalRecord::Tombstone {
                                job_id,
                                tube,
                                key,
                                expires_epoch_secs,
                            } => {
                                max_id = max_id.max(job_id);
                                let tube_name: Arc<str> = match tube_names.get(tube.as_str()) {
                                    Some(interned) => Arc::clone(interned),
                                    None => {
                                        let name: Arc<str> = Arc::from(tube);
                                        tube_names.insert(Arc::clone(&name));
                                        name
                                    }
                                };
                                let slot = (Arc::clone(&tube_name), key.clone());
                                // This record supersedes any earlier one for
                                // the key, live or cleared.
                                if let Some(old) = cooldowns.remove(&slot)
                                    && let Some(r) = old.record
                                {
                                    self.release_record(r);
                                }
                                if expires_epoch_secs > replay_epoch {
                                    let record = self.hold(RecordRef {
                                        seq: *seq,
                                        len: consumed as u32,
                                    });
                                    cooldowns.insert(
                                        slot,
                                        IdpTombstone {
                                            tube_name,
                                            key,
                                            job_id,
                                            expires_at: UNIX_EPOCH
                                                + Duration::from_secs(expires_epoch_secs),
                                            record: Some(record),
                                        },
                                    );
                                }
                            }
                            WalRecord::IdMark { high_water } => {
                                max_id = max_id.max(high_water);
                            }
                            // Read before replay, by `read_toast_mark`.
                            WalRecord::ToastMark(_) => {}
                            WalRecord::ScheduleSet { owner, entries } => {
                                schedules.seen = true;
                                // Supersedes the owner's last set, and the
                                // last fires since: it carries its own.
                                if let Some((_, old)) = schedules.sets.remove(&owner) {
                                    self.release_record(old);
                                }
                                schedules.stamps.retain(|(o, _), (_, r)| {
                                    let keep = *o != owner;
                                    if !keep {
                                        self.release_record(*r);
                                    }
                                    keep
                                });
                                if !entries.is_empty() {
                                    let record = self.hold(RecordRef {
                                        seq: *seq,
                                        len: consumed as u32,
                                    });
                                    schedules.sets.insert(owner, (entries, record));
                                }
                            }
                            WalRecord::ScheduleFired {
                                owner,
                                name,
                                last_fire,
                            } => {
                                schedules.seen = true;
                                // Written only for an entry its owner's set
                                // holds; without the set there's no entry.
                                if schedules.sets.contains_key(&owner) {
                                    let record = self.hold(RecordRef {
                                        seq: *seq,
                                        len: consumed as u32,
                                    });
                                    if let Some((_, old)) =
                                        schedules.stamps.insert((owner, name), (last_fire, record))
                                    {
                                        self.release_record(old);
                                    }
                                }
                            }
                            WalRecord::Setting(setting) => {
                                let record = RecordRef {
                                    seq: *seq,
                                    len: consumed as u32,
                                };
                                self.keep_setting(setting, record, replay_now);
                            }
                        }
                        offset += consumed;
                    }
                    Err(e) => {
                        let damage = format!(
                            "has a corrupt record at offset {offset} of {} bytes ({e})",
                            data.len()
                        );
                        if older && !self.skip_corrupt {
                            return Err(damaged_segment_error(path, &damage, older));
                        }
                        // Preserve the whole segment before truncating so a
                        // mid-segment bit-rot — valid records (including deletes)
                        // after the bad one — is operator-recoverable rather than
                        // physically destroyed (which would resurrect deleted
                        // jobs). Then cut it at the last good offset, so a later
                        // start doesn't need the flag again. An older segment
                        // only once the copy is kept: without one it is the only
                        // place those records are, so stop rather than cut. The
                        // newest regardless: appends continue past a torn tail.
                        // The TOAST bodies the records past the damage name go
                        // with the copy, as the same rule says.
                        let dest = corrupt_sidecar_path(path);
                        let kept = match crate::body_store::copy_durably(path, &dest) {
                            Ok(()) => {
                                tracing::error!(
                                    "WAL: corrupt record in {:?} at offset {}: {}; copy kept as \
                                     {:?}, truncating",
                                    path,
                                    offset,
                                    e,
                                    dest
                                );
                                self.keep_dropped_bodies(
                                    path, &data, offset, version, older, &damage,
                                )?
                            }
                            Err(ce) if older => {
                                return Err(uncopied_segment_error(path, &damage, &ce));
                            }
                            Err(ce) => {
                                tracing::error!(
                                    "WAL: corrupt record in {:?} at offset {}: {}; failed to keep \
                                     a copy ({}), truncating",
                                    path,
                                    offset,
                                    e,
                                    ce
                                );
                                None
                            }
                        };
                        #[cfg(test)]
                        crate::crash_sim::before("cut", path);
                        match OpenOptions::new().write(true).open(path).and_then(|f| {
                            f.set_len(offset as u64)?;
                            crate::body_store::fsync_file(path, || f.sync_data())
                        }) {
                            Ok(()) => {
                                if let Some(f) = self.files.iter_mut().find(|f| f.seq == *seq) {
                                    f.durable = offset as u64;
                                }
                            }
                            Err(te) => {
                                tracing::warn!("WAL: failed to truncate {:?}: {}", path, te)
                            }
                        }
                        // In the newest, what a crash leaves (replay can't
                        // tell a torn tail from damage there).
                        self.startup_changes.push(StartupChange {
                            path: path.clone(),
                            found: damage,
                            action: ChangeAction::Cut {
                                at: offset as u64,
                                dropped: (data.len() - offset) as u64,
                            },
                            lost: older,
                            kept,
                        });
                        break;
                    }
                }
            }

            bytes_done = bytes_done.saturating_add(data.len() as u64);
            let segments_done = idx + 1;
            // Always log the final segment so operators see a clear "done"
            // marker before the post-replay integrity passes start.
            if last_log.elapsed() >= PROGRESS_INTERVAL || segments_done == total_segments {
                tracing::info!(
                    "WAL replay: segment {}/{}, {} / {} ({}%), {} jobs so far",
                    segments_done,
                    total_segments,
                    format_bytes(bytes_done),
                    format_bytes(total_bytes),
                    percent(bytes_done, total_bytes),
                    jobs.len(),
                );
                last_log = Instant::now();
            }
        }

        // Drop quarantined/deleted segments from tracking so GC never tries to unlink
        // the (now renamed) path, and the byte accounting stays accurate.
        if !removed_seqs.is_empty() {
            let removed_bytes: u64 = self
                .files
                .iter()
                .filter(|f| removed_seqs.contains(&f.seq))
                .map(|f| f.bytes_written as u64)
                .sum();
            self.files.retain(|f| !removed_seqs.contains(&f.seq));
            self.total_disk_bytes = self.total_disk_bytes.saturating_sub(removed_bytes);
        }

        // Reserve bytes for each live job's future delete
        self.reserved_bytes = jobs.len() as u64 * STATE_CHANGE_RECORD_SIZE as u64;

        // Create new writable file, opening with the id high-water mark.
        self.max_job_id = self.max_job_id.max(max_id);
        self.create_next_file()?;
        let tombstones: Vec<IdpTombstone> = cooldowns.into_values().collect();

        // Filter orphans against the final job set: a job may have been
        // recreated under the same id within the same WAL, in which case
        // the "orphan" is now live again and must not be deleted.
        let live_body_ids = crate::job::live_external_body_ids(jobs.values().map(Box::as_ref));
        orphan_bodies.retain(|id| !live_body_ids.contains(id));

        self.replayed_schedules = schedules;

        Ok((jobs, max_id + 1, tombstones, orphan_bodies))
    }

    // --- GC and compaction ---

    pub fn gc(&mut self) {
        // Remove head files with refs == 0, but never the current writable
        // file. Two safety gates:
        //
        // - Durability: a file is only unlinked once the records that
        //   superseded its contents (migration FullJobs, delete
        //   StateChanges) are fsynced — `zero_refs_at_op <= synced_ops`.
        //   Unlinking earlier would destroy the only durable copy of a
        //   live job if we crash before the next sync.
        // - Ordering: stop at the first failed unlink. Files behind the
        //   head may hold the delete records for its jobs; removing them
        //   while the head survives would resurrect deleted jobs on
        //   replay. The head is retried on the next tick.
        while self.files.len() > 1 {
            let unlinkable = self
                .files
                .front()
                .map(|f| f.refs == 0 && f.zero_refs_at_op <= self.synced_ops)
                .unwrap_or(false);
            if !unlinkable {
                break;
            }
            let (path, seq, durable) = {
                let f = self.files.front().unwrap();
                (f.path.clone(), f.seq, f.durable)
            };
            // A standby's sender may not have sent it all yet.
            if let Some(hub) = &self.mirror {
                let open = || File::open(&path).map(Arc::new);
                hub.removing(crate::mirror::Store::Wal, seq, durable, open);
            }
            #[cfg(test)]
            crate::crash_sim::before("remove", &path);
            if let Err(e) = fs::remove_file(&path) {
                tracing::warn!("WAL: failed to remove {:?}: {}", path, e);
                break;
            }
            let f = self.files.pop_front().unwrap();
            self.total_disk_bytes = self
                .total_disk_bytes
                .saturating_sub(f.bytes_written as u64);
            // Make the unlink durable before touching the next file, so a
            // crash can't persist a later unlink without this one.
            if let Err(e) = crate::body_store::fsync_dir(&self.dir) {
                tracing::warn!("WAL: dir fsync after GC unlink failed: {}", e);
                break;
            }
        }
    }

    /// Run GC and flush the BufWriter so that GC, stats, and replay see a
    /// consistent view of pending bytes. Tick-driven sync now happens in
    /// the engine task (see `serve()`'s tick branch and `ServerState::
    /// sync_wal`); this method no longer fsyncs.
    pub fn maintain(&mut self) {
        self.gc();
        if let Some(f) = self.files.back_mut()
            && let Some(fd) = f.fd.as_mut()
        {
            // Flush BufWriter into the file so subsequent reads (replay,
            // stats) see a coherent view. fsync is the engine's job.
            let _ = fd.flush();
        }
    }

    /// Last-gasp sync on shutdown. Same body as `sync()`; the wrapper exists
    /// so the engine's shutdown path doesn't need to plumb a `Result`.
    pub fn flush_and_sync(&mut self) {
        if let Err(e) = self.sync() {
            tracing::warn!("WAL flush_and_sync: {}", e);
        }
    }

    /// Test-only: number of `sync_all` calls observed since the WAL was opened.
    #[cfg(test)]
    pub fn sync_count(&self) -> u64 {
        self.sync_count
    }

    /// Close a WAL that has failed without flushing its write buffer.
    /// Dropping it would flush, putting on disk records whose writes were
    /// just reported as failed, and a restart would replay them. What
    /// already reached the kernel can't be called back, so this narrows the
    /// window rather than closing it. Only for a strict-mode WAL, whose
    /// buffer holds nothing acked.
    pub fn abandon(mut self) {
        for f in &mut self.files {
            if let Some(fd) = f.fd.take() {
                let _ = fd.into_parts();
            }
        }
    }

    /// Test-only: make every later write and sync fail, as a full disk would.
    #[cfg(test)]
    pub fn inject_io_failure(&mut self) {
        self.inject_io_failure_after(0);
    }

    /// Test-only: how many records this has written.
    #[cfg(test)]
    pub fn ops_written(&self) -> u64 {
        self.ops_written
    }

    /// Test-only: let `ops` more writes and syncs through (those that do
    /// something), then fail every one after.
    #[cfg(test)]
    pub fn inject_io_failure_after(&mut self, ops: u32) {
        self.fail_io_after = Some(ops);
    }

    #[cfg(test)]
    fn injected_failure(&mut self) -> io::Result<()> {
        match self.fail_io_after {
            None => Ok(()),
            Some(0) => Err(io::Error::other("injected WAL I/O failure")),
            Some(n) => {
                self.fail_io_after = Some(n - 1);
                Ok(())
            }
        }
    }
}

// --- Positioned reading ---

/// Read-only iterator over WAL records from a starting [`Position`].
///
/// A `WalReader` opens segment files independently of any live [`Wal`] —
/// it takes no locks and shares no state with the writer, so it can run
/// against a directory the engine is actively appending to. It exists for
/// consumers that need history before they can follow the live
/// [`WalObserver`] tee: catch-up scans, backups, audit tails.
///
/// The segment list is snapshotted at [`open`](WalReader::open); segments
/// created afterwards are not visible. To follow a growing log, drain the
/// reader, then re-open from [`position`](WalReader::position) — re-opening
/// at a boundary the reader reported is exact (no overlap, no gap), and a
/// consumer that also interleaves a live tee dedupes by comparing each
/// teed record's position against its cursor.
///
/// Two ends are distinguished deliberately:
/// - **The durable frontier.** The writer buffers up to `BUF_CAPACITY`
///   bytes in userland, so the newest segment's tail may be absent or
///   half-present in the file. A truncated parse *there* is not
///   corruption — the reader reports "no more records" and its position
///   stays put, ready to resume once the writer flushes.
/// - **Real corruption.** A truncated or bad record in any *sealed*
///   segment (one a newer segment follows) is an error. Unlike
///   [`Wal::replay`], the reader never quarantines or mutates files —
///   diagnosis belongs to the owning process, not an external scanner.
pub struct WalReader {
    dir: PathBuf,
    /// Segments still to visit, ascending. The last entry is the snapshot's
    /// newest — the only one where a truncated tail is benign.
    seqs: VecDeque<u64>,
    current: Option<SegmentCursor>,
    /// Where the next record will be read from; see [`position`](Self::position).
    pos: Position,
}

/// One loaded segment mid-iteration. Where we *are* in it is `WalReader::pos`
/// — the public resume cursor — so there is only ever one cursor to advance.
struct SegmentCursor {
    version: u32,
    data: Vec<u8>,
}

impl WalReader {
    /// Open a reader over `dir`, positioned at `from`. Records at
    /// positions `>= from` will be yielded; use [`Position::ZERO`] to read
    /// everything. `from` must be a record boundary previously reported by
    /// this module (an observer tee, a reader, or `ZERO`) — an arbitrary
    /// offset lands mid-record and reads garbage.
    pub fn open(dir: impl Into<PathBuf>, from: Position) -> io::Result<WalReader> {
        let dir = dir.into();
        let seqs: VecDeque<u64> = list_segment_seqs(&dir)?
            .into_iter()
            .filter(|&s| s >= from.seg)
            .collect();
        Ok(WalReader {
            dir,
            seqs,
            current: None,
            pos: from,
        })
    }

    /// The resume cursor: the position of the next record this reader
    /// would yield. After `next_record` returns `Ok(None)` this is where a
    /// later reader should [`open`](Self::open) from — it only ever moves
    /// forward, and it never points into the middle of a record.
    pub fn position(&self) -> Position {
        self.pos
    }

    /// Is the segment being read the newest in the snapshot? Only there is
    /// a truncated tail benign (the writer's buffer, not corruption) —
    /// `seqs` holds only the segments still *unvisited*, so an empty one
    /// means nothing follows what we're on.
    fn is_on_newest(&self) -> bool {
        self.seqs.is_empty()
    }

    /// Yield the next record and the position it was read from, or
    /// `Ok(None)` when the snapshot is exhausted (including a buffered
    /// tail not yet flushed by the writer — see the type docs).
    pub fn next_record(&mut self) -> Result<Option<(Position, WalRecord)>, WalError> {
        loop {
            let Some(cur) = self.current.as_mut() else {
                let Some(seq) = self.seqs.pop_front() else {
                    return Ok(None);
                };
                let data = match fs::read(segment_path(&self.dir, seq)) {
                    Ok(d) => d,
                    // Compacted away between listing and read: its live
                    // records were migrated to newer segments we'll visit.
                    Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                    Err(e) => return Err(WalError::Io(e)),
                };
                let version = match read_header(&data) {
                    Ok((v, _generation)) => v,
                    // A sub-header newest segment is the benign artifact of
                    // a crash between creation and the header fsync (replay
                    // removes it quietly for the same reason).
                    Err(WalError::Truncated) if self.is_on_newest() => return Ok(None),
                    Err(e) => return Err(e),
                };
                // First segment resumes at the cursor; later ones start at
                // the top. ZERO's offset clamps up to the header.
                let start = if seq == self.pos.seg {
                    self.pos.offset.max(HEADER_SIZE as u64)
                } else {
                    HEADER_SIZE as u64
                };
                self.pos = Position { seg: seq, offset: start };
                self.current = Some(SegmentCursor { version, data });
                continue;
            };

            // `offset > len` happens when resuming at a boundary the writer
            // has not flushed yet — same answer as an exact-end segment:
            // nothing more to read here. Dropping the cursor and looping
            // re-enters the load branch, which returns `Ok(None)` once
            // `seqs` is empty; no separate last-segment check needed.
            if self.pos.offset as usize >= cur.data.len() {
                self.current = None;
                continue;
            }

            match deserialize_record(&cur.data[self.pos.offset as usize..], cur.version) {
                Ok((record, consumed)) => {
                    let pos = self.pos;
                    self.pos.offset += consumed as u64;
                    return Ok(Some((pos, record)));
                }
                Err(WalError::Truncated) if self.is_on_newest() => return Ok(None),
                Err(e) => return Err(e),
            }
        }
    }
}

// --- Tests ---

#[cfg(test)]
mod tests {
    use super::*;
    use crate::job::BodyId;

    /// Switch a test-built job to a synthetic external `BodyRef`. The WAL's
    /// v5 serializer requires `BodyRef::External`; unit tests don't run a
    /// body store, so we fabricate a deterministic id (the job's own id)
    /// and CRC, and assert on them where roundtripping matters.
    fn external_body(job: &mut Job) {
        job.body = BodyRef::External(BodyId(job.id), Some(0xC0FF_EE00));
    }

    fn make_test_job(id: u64, _body: &[u8]) -> Job {
        let mut job = Job::new(
            id,
            100,
            Duration::from_secs(5),
            Duration::from_secs(30),
            Vec::new(),
            "test-tube".to_string(),
        );
        job.reserve_ct = 3;
        job.timeout_ct = 1;
        job.disconnect_ct = 4;
        job.loss_streak = 2;
        job.release_ct = 2;
        job.bury_ct = 0;
        job.kick_ct = 1;
        job.ext_mut().idempotency_key = Some(("idem-key".to_string(), HeldUntil::Deleted(60)));
        job.ext_mut().group = Some("group1".to_string());
        job.ext_mut().concurrency_key = Some(("conc".to_string(), 3));
        job.ext_mut().rate_key = Some("rate".into());
        external_body(&mut job);
        job
    }

    #[test]
    fn test_serialize_deserialize_full_job() {
        let job = make_test_job(42, b"hello world");
        let record = serialize_full_job(&job, WAL_VERSION);
        let (rec, consumed) = deserialize_record(&record, WAL_VERSION).unwrap();
        assert_eq!(consumed, record.len());

        if let WalRecord::FullJob(j) = rec {
            assert_eq!(j.id, 42);
            assert_eq!(j.priority, 100);
            assert_eq!(j.delay, Duration::from_secs(5));
            assert_eq!(j.ttr, Duration::from_secs(30));
            assert!(matches!(&j.body, BodyRef::External(..)));
            assert_eq!(j.tube_name.as_ref(), "test-tube");
            assert_eq!(j.reserve_ct, 3);
            assert_eq!(j.timeout_ct, 1);
            assert_eq!(j.disconnect_ct, 4);
            assert_eq!(j.loss_streak, 2);
            assert_eq!(j.release_ct, 2);
            assert_eq!(j.bury_ct, 0);
            assert_eq!(j.kick_ct, 1);
            assert_eq!(
                j.idempotency_key().cloned(),
                Some(("idem-key".to_string(), HeldUntil::Deleted(60)))
            );
            assert_eq!(j.group().map(|s| s.as_str()), Some("group1"));
            assert!(j.after_group().is_none());
            assert_eq!(j.concurrency_key().cloned(), Some(("conc".to_string(), 3)));
            assert_eq!(j.rate_key(), Some("rate"));
            // Reserved replays as Ready
            assert_eq!(j.state, JobState::Delayed); // original was delayed (delay > 0)
            // The round-trip preserves the BodyId reference and the body's
            // CRC (v9), not the bytes.
            assert!(matches!(
                j.body,
                BodyRef::External(BodyId(42), Some(0xC0FF_EE00))
            ));
        } else {
            panic!("expected FullJob");
        }
    }

    /// A replayed job's age counts from its put, not from the replay, so
    /// `stats-job`, `stats-tube` and `reserve-meta` give the right age after a
    /// restart. A job still delayed becomes ready `delay` after its put, so on
    /// its first reserve `age - delay` can't be below 0.
    #[test]
    fn test_replayed_job_keeps_its_age() {
        let now_epoch = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        // Ready; delayed past its delay; still delayed (put 500 s ago, 600 s).
        for (delay, put_ago) in [(0, 3600), (60, 3600), (600, 500)] {
            let mut job = Job::new(
                1,
                0,
                Duration::from_secs(delay),
                Duration::from_secs(30),
                Vec::new(),
                "t".to_string(),
            );
            job.body = BodyRef::new_inline(b"x".to_vec());
            job.created_at_epoch = now_epoch - put_ago;
            let record = serialize_full_job(&job, WAL_VERSION);
            let (WalRecord::FullJob(j), _) = deserialize_record(&record, WAL_VERSION).unwrap()
            else {
                panic!("expected FullJob");
            };
            let age = Instant::now().duration_since(j.created_at).as_secs();
            assert!(
                (put_ago - 1..=put_ago + 1).contains(&age),
                "delay {delay}: age {age}, put {put_ago} s ago"
            );
            if put_ago < delay {
                let ready_after_put = j.deadline_at.unwrap().duration_since(j.created_at);
                assert_eq!(ready_after_put, Duration::from_secs(delay));
            }
        }
    }

    #[test]
    fn test_delayed_job_replays_with_remaining_delay() {
        let now_epoch = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();

        // Delay started an hour ago; total delay 60s ⇒ long expired. On replay
        // the remaining delay must collapse to ~0 (deadline now/past), not reset
        // to a fresh 60s each restart.
        let mut expired = Job::new(
            1,
            0,
            Duration::from_secs(60),
            Duration::from_secs(30),
            Vec::new(),
            "t".to_string(),
        );
        expired.body = BodyRef::new_inline(b"x".to_vec());
        expired.created_at_epoch = now_epoch - 3600;
        let record = serialize_full_job(&expired, WAL_VERSION);
        let (rec, _) = deserialize_record(&record, WAL_VERSION).unwrap();
        let WalRecord::FullJob(j) = rec else {
            panic!("expected FullJob");
        };
        assert_eq!(j.state, JobState::Delayed);
        assert!(
            j.deadline_at.unwrap() <= Instant::now(),
            "expired-delay job must replay ready-soon, not reset to the full delay"
        );

        // A freshly-created delayed job keeps essentially all of its delay.
        let mut fresh = Job::new(
            2,
            0,
            Duration::from_secs(60),
            Duration::from_secs(30),
            Vec::new(),
            "t".to_string(),
        );
        fresh.body = BodyRef::new_inline(b"y".to_vec());
        fresh.created_at_epoch = now_epoch;
        let record = serialize_full_job(&fresh, WAL_VERSION);
        let (rec, _) = deserialize_record(&record, WAL_VERSION).unwrap();
        let WalRecord::FullJob(j) = rec else {
            panic!("expected FullJob");
        };
        assert!(
            j.deadline_at.unwrap() > Instant::now() + Duration::from_secs(30),
            "fresh delayed job must keep most of its delay"
        );
    }

    #[test]
    fn test_serialize_deserialize_full_job_tiny_body() {
        let mut job = make_test_job(7, b"");
        job.body = BodyRef::new_inline(b"uuid-like".to_vec());
        assert!(matches!(job.body, BodyRef::Tiny { len: 9, .. }));

        let record = serialize_full_job(&job, WAL_VERSION);
        let (rec, consumed) = deserialize_record(&record, WAL_VERSION).unwrap();
        assert_eq!(consumed, record.len());

        let WalRecord::FullJob(j) = rec else {
            panic!("expected FullJob");
        };
        assert!(matches!(j.body, BodyRef::Tiny { len: 9, .. }));
        assert_eq!(j.body.as_inline_bytes(), Some(&b"uuid-like"[..]));
    }

    #[test]
    fn test_serialize_deserialize_full_job_heap_body() {
        let mut job = make_test_job(8, b"");
        let payload = vec![0xABu8; 64];
        job.body = BodyRef::new_inline(payload.clone());
        assert!(matches!(job.body, BodyRef::Heap(_)));

        let record = serialize_full_job(&job, WAL_VERSION);
        let (rec, consumed) = deserialize_record(&record, WAL_VERSION).unwrap();
        assert_eq!(consumed, record.len());

        let WalRecord::FullJob(j) = rec else {
            panic!("expected FullJob");
        };
        assert!(matches!(j.body, BodyRef::Heap(_)));
        assert_eq!(j.body.as_inline_bytes(), Some(payload.as_slice()));
    }

    #[test]
    fn test_serialize_deserialize_full_job_empty_body() {
        let mut job = make_test_job(9, b"");
        job.body = BodyRef::new_inline(Vec::new());
        assert!(matches!(job.body, BodyRef::Tiny { len: 0, .. }));

        let record = serialize_full_job(&job, WAL_VERSION);
        let (rec, _) = deserialize_record(&record, WAL_VERSION).unwrap();

        let WalRecord::FullJob(j) = rec else {
            panic!("expected FullJob");
        };
        assert!(matches!(j.body, BodyRef::Tiny { len: 0, .. }));
        assert_eq!(j.body.as_inline_bytes(), Some(&[][..]));
    }

    #[test]
    fn test_serialize_deserialize_state_change() {
        let record = serialize_state_change(
            &StateChange {
                job_id: 99,
                new_state: Some(JobState::Buried),
                new_priority: 500,
                reason: StateChangeReason::Bury,
                change_epoch_secs: 1_700_000_000,
                buried_at: 1_700_000_000_123_456_789,
                bury_reason: Some("Net::ReadTimeout".into()),
                ..StateChange::default()
            },
            WAL_VERSION,
        );
        assert_eq!(record.len(), STATE_CHANGE_RECORD_SIZE + 11 + 19);

        let (rec, consumed) = deserialize_record(&record, WAL_VERSION).unwrap();
        assert_eq!(consumed, record.len());

        if let WalRecord::StateChange(StateChange {
            job_id,
            new_state,
            new_priority,
            new_delay_nanos,
            expiry_epoch_secs,
            reason,
            change_epoch_secs,
            buried_at,
            bury_reason,
            session,
            joined_group,
        }) = rec
        {
            assert_eq!(session, None);
            assert_eq!(job_id, 99);
            assert_eq!(new_state, Some(JobState::Buried));
            assert_eq!(new_priority, 500);
            assert_eq!(new_delay_nanos, 0);
            assert_eq!(expiry_epoch_secs, 0);
            assert_eq!(reason, StateChangeReason::Bury);
            assert_eq!(change_epoch_secs, 1_700_000_000);
            assert_eq!(buried_at, 1_700_000_000_123_456_789);
            assert_eq!(bury_reason.as_deref(), Some("Net::ReadTimeout"));
            assert_eq!(joined_group, None);
        } else {
            panic!("expected StateChange");
        }
    }

    /// The groups a job joined, in both records that say so. Their fields'
    /// numbers are for good.
    #[test]
    fn a_job_is_read_back_with_the_groups_it_joined() {
        let change = StateChange {
            job_id: 99,
            new_state: Some(JobState::Ready),
            joined_group: Some("batch-2".into()),
            ..StateChange::default()
        };
        let record = serialize_state_change(&change, WAL_VERSION);
        assert_eq!(record.len(), STATE_CHANGE_RECORD_SIZE + 3 + 7);
        assert_eq!(record[STATE_CHANGE_RECORD_SIZE - 4], 4);
        match deserialize_record(&record, WAL_VERSION).unwrap().0 {
            WalRecord::StateChange(read) => assert_eq!(read, change),
            other => panic!("expected a StateChange, got {other:?}"),
        }

        let mut job = make_test_job(9, b"x");
        job.ext_mut().join("batch-1");
        let plain = serialize_full_job(&job, WAL_VERSION);
        job.ext_mut().join("batch-2");
        job.ext_mut().join("batch-3");
        let record = serialize_full_job(&job, WAL_VERSION);
        let fields = [&[7, 7, 0][..], b"batch-2", &[7, 7, 0], b"batch-3"].concat();
        assert!(record[plain.len() - 4..].starts_with(&fields));
        match deserialize_record(&record, WAL_VERSION).unwrap().0 {
            WalRecord::FullJob(read) => assert_eq!(read.ext, job.ext),
            other => panic!("expected a FullJob, got {other:?}"),
        }
    }

    /// A reserved job's session, in both records that can say it's reserved.
    /// Its fields' numbers are for good.
    #[test]
    fn a_reserved_job_is_read_back_with_its_session() {
        let id = SessionId::new(b"worker-1").unwrap();
        let change = StateChange {
            job_id: 99,
            new_state: Some(JobState::Reserved),
            session: Some(id),
            ..StateChange::default()
        };
        let record = serialize_state_change(&change, WAL_VERSION);
        assert_eq!(record.len(), STATE_CHANGE_RECORD_SIZE + 3 + 8);
        assert_eq!(record[STATE_CHANGE_RECORD_SIZE - 4], 3);
        match deserialize_record(&record, WAL_VERSION).unwrap().0 {
            WalRecord::StateChange(read) => assert_eq!(read, change),
            other => panic!("expected a StateChange, got {other:?}"),
        }

        let read = |job: &Job| match deserialize_record(
            &serialize_full_job(job, WAL_VERSION),
            WAL_VERSION,
        ) {
            Ok((WalRecord::FullJob(job), _)) => (job.state, job.session.as_deref().copied()),
            other => panic!("expected a FullJob, got {other:?}"),
        };
        let mut job = make_test_job(9, b"x");
        job.state = JobState::Reserved;
        assert_eq!(read(&job), (JobState::Ready, None));
        let plain = serialize_full_job(&job, WAL_VERSION);
        job.session = Some(Arc::new(id));
        assert_eq!(read(&job), (JobState::Reserved, Some(id)));
        let field = [&[6, 8, 0][..], b"worker-1"].concat();
        assert!(serialize_full_job(&job, WAL_VERSION)[plain.len() - 4..].starts_with(&field));
        // Nobody holds it any more.
        job.state = JobState::Buried;
        assert_eq!(read(&job), (JobState::Buried, None));
    }

    #[test]
    fn test_serialize_deserialize_state_change_deleted() {
        let record = serialize_state_change(
            &StateChange {
                job_id: 77,
                ..StateChange::default()
            },
            WAL_VERSION,
        );
        let (rec, _) = deserialize_record(&record, WAL_VERSION).unwrap();

        if let WalRecord::StateChange(StateChange { new_state, .. }) = rec {
            assert!(new_state.is_none());
        } else {
            panic!("expected StateChange");
        }
    }

    #[test]
    fn test_crc32_validation() {
        let mut record = serialize_state_change(
            &StateChange {
                job_id: 99,
                new_state: Some(JobState::Ready),
                ..StateChange::default()
            },
            WAL_VERSION,
        );
        // Corrupt a byte in the middle
        record[5] ^= 0xFF;
        let result = deserialize_record(&record, WAL_VERSION);
        assert!(matches!(result, Err(WalError::BadCrc)));
    }

    #[test]
    fn test_file_header_roundtrip() {
        let mut buf = Vec::new();
        write_header(&mut buf, WAL_VERSION, 0).unwrap();
        assert_eq!(buf.len(), HEADER_SIZE);
        read_header(&buf).unwrap();
    }

    #[test]
    fn test_invalid_magic() {
        let buf = b"XXXX\x01\x00\x00\x00\x00\x00\x00\x00";
        assert!(matches!(read_header(buf), Err(WalError::BadMagic)));
    }

    #[test]
    fn test_option_string_encoding() {
        for (s, bytes, back) in [
            (None, &[0, 0][..], None),
            (Some(""), &[0, 0], None), // empty = len 0 = None
            (Some("abc"), &[3, 0, b'a', b'b', b'c'], Some("abc")),
        ] {
            let mut p = Payload(Vec::new(), WAL_VERSION);
            p.opt_str16(s);
            assert_eq!(p.0, bytes);
            let mut r = PayloadReader::new(&p.0, WAL_VERSION);
            assert_eq!(r.opt_str16().unwrap().as_deref(), back);
            r.finish().unwrap();
        }
    }

    #[test]
    fn test_state_encoding_roundtrip() {
        for state in [
            JobState::Ready,
            JobState::Reserved,
            JobState::Delayed,
            JobState::Buried,
        ] {
            let byte = state_to_u8(state);
            assert_eq!(u8_to_state(byte), Some(state));
        }
        assert_eq!(u8_to_state(STATE_DELETED), None);
    }

    /// The estimate is for a new job, which hasn't been lost yet.
    fn new_job(body: &[u8]) -> Job {
        let mut job = make_test_job(1, body);
        job.disconnect_ct = 0;
        job.loss_streak = 0;
        job
    }

    #[test]
    fn test_estimate_full_job_size() {
        let job = new_job(b"data");
        let estimated = estimate_full_job_size(&job);
        let actual = serialize_full_job(&job, WAL_VERSION).len();
        assert_eq!(estimated, actual);
    }

    #[test]
    fn the_size_estimate_counts_a_job_s_tags() {
        let mut job = new_job(b"data");
        job.set_ext(crate::job::JobExt {
            idempotency_key: Some(("order-1234".into(), HeldUntil::Deleted(60))),
            group: Some("batch-7".into()),
            after_group: Some("batch-6".into()),
            concurrency_key: Some(("customer-42".into(), 2)),
            rate_key: Some("shopify".into()),
            joined: None,
        });
        assert_eq!(
            estimate_full_job_size(&job),
            serialize_full_job(&job, WAL_VERSION).len()
        );
        job.ext_mut().idempotency_key = Some(("order-1234".into(), HeldUntil::Reserved));
        job.ext_mut().join("batch-8");
        job.ext_mut().join("batch-19");
        assert_eq!(
            estimate_full_job_size(&job),
            serialize_full_job(&job, WAL_VERSION).len()
        );
    }

    #[test]
    fn a_state_change_record_has_its_v7_layout() {
        let (id, pri, delay, expiry, epoch) = (7u64, 1024u32, 5_000_000_000u64, 0u64, 1_700_000_000u64);
        let mut expected = vec![RECORD_TYPE_STATE_CHANGE];
        expected.extend_from_slice(&id.to_le_bytes());
        expected.extend_from_slice(&30u32.to_le_bytes());
        expected.push(state_to_u8(JobState::Delayed));
        expected.extend_from_slice(&pri.to_le_bytes());
        expected.extend_from_slice(&delay.to_le_bytes());
        expected.extend_from_slice(&expiry.to_le_bytes());
        expected.push(reason_to_u8(StateChangeReason::Release));
        expected.extend_from_slice(&epoch.to_le_bytes());
        let crc = crc32fast::hash(&expected);
        expected.extend_from_slice(&crc.to_le_bytes());

        let record = serialize_state_change(
            &StateChange {
                job_id: id,
                new_state: Some(JobState::Delayed),
                new_priority: pri,
                new_delay_nanos: delay,
                expiry_epoch_secs: expiry,
                reason: StateChangeReason::Release,
                change_epoch_secs: epoch,
                ..StateChange::default()
            },
            WAL_VERSION,
        );
        assert_eq!(record, expected);
    }

    // --- Extension fields (v10) ---

    /// `record` with `fields` added to the end of its payload.
    fn with_fields(record: &[u8], fields: &[u8]) -> Vec<u8> {
        let (job_id, payload, _) = unframe_record(record, WAL_VERSION).unwrap();
        let mut p = Payload::with_capacity(WAL_VERSION, payload.len() + fields.len());
        p.0.extend_from_slice(payload);
        p.0.extend_from_slice(fields);
        p.frame(record[0], job_id)
    }

    /// Two fields no tuber writes, the second empty.
    const UNKNOWN_FIELDS: &[u8] = &[254, 3, 0, b'a', b'b', b'c', 255, 0, 0];

    /// The record is `idp:<key>`'s and an empty field, whose number is for
    /// good. An older v10 tuber skips it, and holds the key until the job is
    /// deleted.
    #[test]
    fn a_key_held_until_reserved_is_read_back_so() {
        let mut job = make_test_job(9, b"x");
        job.ext_mut().idempotency_key = Some(("k".into(), HeldUntil::Deleted(0)));
        let plain = serialize_full_job(&job, WAL_VERSION);
        job.ext_mut().idempotency_key = Some(("k".into(), HeldUntil::Reserved));
        let record = serialize_full_job(&job, WAL_VERSION);
        assert_eq!(record, with_fields(&plain, &[8, 0, 0]));
        match deserialize_record(&record, WAL_VERSION).unwrap().0 {
            WalRecord::FullJob(read) => assert_eq!(read.ext, job.ext),
            other => panic!("expected a FullJob, got {other:?}"),
        }
    }

    /// The field is written only where a reader would have it wrong without:
    /// for a job released since a kick. Its number is for good.
    #[test]
    fn releases_since_a_kick_are_written_only_if_they_must_be() {
        let mut job = make_test_job(9, b"x");
        let read = |record: &[u8]| match deserialize_record(record, WAL_VERSION).unwrap().0 {
            WalRecord::FullJob(job) => job.releases_since_kick,
            other => panic!("expected a FullJob, got {other:?}"),
        };
        (job.release_ct, job.kick_ct) = (5, 1);
        let plain = serialize_full_job(&job, WAL_VERSION);
        assert_eq!(read(&plain), 0);
        job.releases_since_kick = 3;
        let record = serialize_full_job(&job, WAL_VERSION);
        assert_eq!(record, with_fields(&plain, &[9, 4, 0, 3, 0, 0, 0]));
        assert_eq!(read(&record), 3);

        (job.kick_ct, job.releases_since_kick) = (0, 5);
        let record = serialize_full_job(&job, WAL_VERSION);
        assert_eq!(record.len(), plain.len());
        assert_eq!(read(&record), 5);
    }

    fn a_state_change() -> Vec<u8> {
        let reason = StateChangeReason::Release;
        serialize_state_change(
            &StateChange {
                job_id: 7,
                new_state: Some(JobState::Delayed),
                new_priority: 1,
                new_delay_nanos: 2,
                expiry_epoch_secs: 3,
                reason,
                change_epoch_secs: 4,
                ..StateChange::default()
            },
            WAL_VERSION,
        )
    }

    #[test]
    fn a_job_s_unknown_fields_are_skipped() {
        let inline = make_test_job(7, b"data");
        let mut external = make_test_job(8, b"data");
        external_body(&mut external);
        for mut job in [inline, external] {
            let plain = serialize_full_job(&job, WAL_VERSION);
            let record = with_fields(&plain, UNKNOWN_FIELDS);
            let read = |version| match deserialize_record(&record, version).unwrap() {
                (WalRecord::FullJob(job), consumed) => {
                    assert_eq!(consumed, record.len());
                    serialize_full_job(&job, WAL_VERSION)
                }
                other => panic!("expected FullJob, got {other:?}"),
            };
            assert_eq!(read(WAL_VERSION), plain);
            // Before v10 there were none to read, known or not.
            job.ext_mut().rate_key = None;
            job.disconnect_ct = 0;
            job.loss_streak = 0;
            assert_eq!(read(9), serialize_full_job(&job, WAL_VERSION));
        }
    }

    #[test]
    fn a_state_change_s_unknown_fields_are_skipped() {
        let record = with_fields(&a_state_change(), UNKNOWN_FIELDS);
        let (rec, consumed) = deserialize_record(&record, WAL_VERSION).unwrap();
        assert_eq!(consumed, record.len());
        let WalRecord::StateChange(StateChange {
            job_id,
            change_epoch_secs,
            ..
        }) = rec
        else {
            panic!("expected StateChange");
        };
        assert_eq!((job_id, change_epoch_secs), (7, 4));

        // Before v10 the payload had to be one of three lengths.
        assert!(matches!(
            deserialize_record(&record, 9),
            Err(WalError::InvalidData)
        ));
    }

    #[test]
    fn a_field_that_runs_past_its_record_is_damage() {
        let job = serialize_full_job(&make_test_job(7, b"data"), WAL_VERSION);
        for record in [job, a_state_change()] {
            for cut in [&[254][..], &[254, 3], &[254, 3, 0], &[254, 3, 0, b'a']] {
                let record = with_fields(&record, cut);
                assert!(
                    matches!(
                        deserialize_record(&record, WAL_VERSION),
                        Err(WalError::InvalidData)
                    ),
                    "record type {}, {cut:?}",
                    record[0]
                );
            }
        }
    }

    /// A FullJob whose frame and CRC are whole but whose fields end early
    /// was miswritten or damaged, not cut off by a crash, so it's
    /// `InvalidData`. `Truncated` would have a reader on the newest segment
    /// take it for a tail the writer hasn't flushed yet, and stop there
    /// without saying so.
    #[test]
    fn a_full_job_whose_fields_end_early_is_damage() {
        let ttr = Duration::from_secs(60);
        let mut job = Job::new(7, 1, Duration::ZERO, ttr, Vec::new(), "t".to_string());
        external_body(&mut job);
        // No extension fields, so every byte is a fixed field's.
        let record = serialize_full_job(&job, WAL_VERSION);
        let (job_id, payload, _) = unframe_record(&record, WAL_VERSION).unwrap();
        let cut = |len: usize| {
            let mut p = Payload::with_capacity(WAL_VERSION, len);
            p.0.extend_from_slice(&payload[..len]);
            p.frame(RECORD_TYPE_FULL_JOB, job_id)
        };
        for len in 0..payload.len() {
            assert!(
                matches!(
                    deserialize_record(&cut(len), WAL_VERSION),
                    Err(WalError::InvalidData)
                ),
                "cut to {len} of {}",
                payload.len()
            );
        }

        let dir = tempfile::tempdir().unwrap();
        let mut segment = Vec::new();
        write_header(&mut segment, WAL_VERSION, 0).unwrap();
        segment.extend_from_slice(&cut(payload.len() - 1));
        fs::write(segment_path(dir.path(), 1), segment).unwrap();
        let mut reader = WalReader::open(dir.path(), Position::ZERO).unwrap();
        assert!(matches!(reader.next_record(), Err(WalError::InvalidData)));
    }

    /// A FullJob as v3 to v5 wrote it, built by hand: the fixed fields, then
    /// `body`, with no body kind (v6) before it.
    fn pre_v6_full_job(job_id: u64, body: &[u8]) -> Vec<u8> {
        fn str16(payload: &mut Vec<u8>, s: &str) {
            payload.extend_from_slice(&(s.len() as u16).to_le_bytes());
            payload.extend_from_slice(s.as_bytes());
        }
        let mut payload = Vec::new();
        payload.extend_from_slice(&7u32.to_le_bytes()); // priority
        payload.extend_from_slice(&0u64.to_le_bytes()); // delay
        payload.extend_from_slice(&60_000_000_000u64.to_le_bytes()); // TTR
        payload.extend_from_slice(&1_700_000_000u64.to_le_bytes()); // put at
        payload.push(0); // ready
        for count in 1..=5u32 {
            payload.extend_from_slice(&count.to_le_bytes()); // reserves to kicks
        }
        str16(&mut payload, "tube");
        str16(&mut payload, "idp");
        payload.extend_from_slice(&600u32.to_le_bytes()); // its cooldown
        str16(&mut payload, ""); // no grp:
        str16(&mut payload, ""); // no aft:
        str16(&mut payload, "con");
        payload.extend_from_slice(&2u32.to_le_bytes()); // its limit
        payload.extend_from_slice(body);

        let mut record = vec![RECORD_TYPE_FULL_JOB];
        record.extend_from_slice(&job_id.to_le_bytes());
        record.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        record.extend_from_slice(&payload);
        let crc = crc32fast::hash(&record);
        record.extend_from_slice(&crc.to_le_bytes());
        record
    }

    /// v3 and v4 kept a body inline as `len:u32 + bytes`, and v5 its TOAST
    /// id, with no kind before either. No fixture has one.
    #[test]
    fn full_jobs_from_before_v6_are_read() {
        let inline = [&5u32.to_le_bytes()[..], b"hello"].concat();
        let toast = 9u64.to_le_bytes();
        for (version, body) in [(3, &inline[..]), (4, &inline), (5, &toast)] {
            let record = pre_v6_full_job(version.into(), body);
            let (WalRecord::FullJob(job), consumed) = deserialize_record(&record, version).unwrap()
            else {
                panic!("v{version}: expected a FullJob");
            };
            assert_eq!(consumed, record.len());
            assert_eq!(job.id, u64::from(version));
            assert_eq!(job.priority, 7);
            assert_eq!(job.ttr, Duration::from_secs(60));
            assert_eq!(job.created_at_epoch, 1_700_000_000);
            let counts = (job.reserve_ct, job.timeout_ct, job.release_ct);
            assert_eq!((counts, job.bury_ct, job.kick_ct), ((1, 2, 3), 4, 5));
            assert_eq!(&*job.tube_name, "tube");
            let idp = ("idp".to_string(), HeldUntil::Deleted(600));
            assert_eq!(job.idempotency_key(), Some(&idp));
            assert_eq!((job.group(), job.after_group()), (None, None));
            assert_eq!(job.concurrency_key(), Some(&("con".to_string(), 2)));
            match (version, &job.body) {
                (5, BodyRef::External(BodyId(9), None)) => {}
                (3 | 4, body) if body.as_inline_bytes() == Some(b"hello") => {}
                (_, body) => panic!("v{version}: {body:?}"),
            }
        }
    }

    // --- Corruption / edge-case tests ---

    #[test]
    fn test_truncated_full_job_header() {
        // Only 5 bytes — not enough for the 13-byte header
        let data = vec![RECORD_TYPE_FULL_JOB, 1, 2, 3, 4];
        assert!(matches!(
            deserialize_record(&data, WAL_VERSION),
            Err(WalError::Truncated)
        ));
    }

    #[test]
    fn test_truncated_full_job_payload() {
        // Valid header claiming a large payload, but data is short
        let mut data = vec![RECORD_TYPE_FULL_JOB];
        data.extend_from_slice(&42u64.to_le_bytes()); // job_id
        data.extend_from_slice(&1000u32.to_le_bytes()); // payload_len = 1000
        // Only 13 bytes total, nowhere near 1000 + 4 CRC
        assert!(matches!(
            deserialize_record(&data, WAL_VERSION),
            Err(WalError::Truncated)
        ));
    }

    #[test]
    fn test_corrupted_full_job_crc() {
        let job = make_test_job(1, b"hello");
        let mut record = serialize_full_job(&job, WAL_VERSION);
        // Corrupt the last byte (CRC)
        let len = record.len();
        record[len - 1] ^= 0xFF;
        assert!(matches!(deserialize_record(&record, WAL_VERSION), Err(WalError::BadCrc)));
    }

    #[test]
    fn test_corrupted_full_job_body() {
        let job = make_test_job(1, b"hello");
        let mut record = serialize_full_job(&job, WAL_VERSION);
        // Corrupt a payload byte (not the CRC itself)
        record[20] ^= 0xFF;
        assert!(matches!(deserialize_record(&record, WAL_VERSION), Err(WalError::BadCrc)));
    }

    #[test]
    fn test_truncated_state_change() {
        // Too short for STATE_CHANGE_RECORD_SIZE
        let data = vec![RECORD_TYPE_STATE_CHANGE, 0, 0, 0];
        assert!(matches!(
            deserialize_record(&data, WAL_VERSION),
            Err(WalError::Truncated)
        ));
    }

    #[test]
    fn test_corrupted_state_change_crc() {
        let mut record = serialize_state_change(
            &StateChange {
                job_id: 1,
                new_state: Some(JobState::Ready),
                new_priority: 100,
                ..StateChange::default()
            },
            WAL_VERSION,
        );
        let len = record.len();
        record[len - 2] ^= 0xFF;
        assert!(matches!(deserialize_record(&record, WAL_VERSION), Err(WalError::BadCrc)));
    }

    #[test]
    fn test_invalid_state_byte_in_full_job() {
        let job = make_test_job(1, b"x");
        let mut record = serialize_full_job(&job, WAL_VERSION);
        // The state byte is at payload offset 4+8+8+8 = 28 from payload start.
        // Payload starts at byte 13 of the record. So state byte is at 13+28 = 41.
        let state_offset = 13 + 4 + 8 + 8 + 8; // = 41
        record[state_offset] = 0xEE; // invalid state
        // Recompute CRC: everything before last 4 bytes
        let crc_offset = record.len() - 4;
        let crc = crc32fast::hash(&record[..crc_offset]);
        record[crc_offset..].copy_from_slice(&crc.to_le_bytes());
        assert!(matches!(
            deserialize_record(&record, WAL_VERSION),
            Err(WalError::InvalidData)
        ));
    }

    #[test]
    fn test_invalid_state_byte_in_state_change() {
        let mut record = serialize_state_change(
            &StateChange {
                job_id: 1,
                new_state: Some(JobState::Ready),
                ..StateChange::default()
            },
            WAL_VERSION,
        );
        // State byte is at offset 13 in state change record
        record[13] = 0xEE; // invalid state (not 0-3 or 0xFF)
        // Recompute CRC
        let crc_offset = record.len() - 4;
        let crc = crc32fast::hash(&record[..crc_offset]);
        record[crc_offset..].copy_from_slice(&crc.to_le_bytes());
        assert!(matches!(
            deserialize_record(&record, WAL_VERSION),
            Err(WalError::InvalidData)
        ));
    }

    #[test]
    fn test_unknown_record_type() {
        let data = vec![0xFF; STATE_CHANGE_RECORD_SIZE];
        assert!(matches!(
            deserialize_record(&data, WAL_VERSION),
            Err(WalError::UnknownRecordType(0xFF))
        ));
    }

    #[test]
    fn test_empty_data() {
        assert!(matches!(deserialize_record(&[], WAL_VERSION), Err(WalError::Truncated)));
    }

    #[test]
    fn test_bad_version_header() {
        let mut buf = Vec::new();
        buf.extend_from_slice(WAL_MAGIC);
        buf.extend_from_slice(&99u32.to_le_bytes());
        buf.extend_from_slice(&0u32.to_le_bytes()); // flags
        assert!(matches!(read_header(&buf), Err(WalError::BadVersion(99))));
    }

    #[test]
    fn test_open_refuses_a_segment_a_newer_tuber_wrote() {
        let tmp = tempfile::tempdir().unwrap();
        let seg = tmp.path().join("binlog.000007");
        let mut header = Vec::from(*WAL_MAGIC);
        header.extend_from_slice(&(WAL_VERSION_MAX + 1).to_le_bytes());
        header.extend_from_slice(&0u32.to_le_bytes());
        fs::write(&seg, &header).unwrap();

        let err = Wal::open(tmp.path(), WalConfig::default()).err().unwrap();
        let newer = err.get_ref().and_then(|e| e.downcast_ref::<NewerFormat>());
        let expected = NewerFormat {
            store: "WAL",
            segment: seg.clone(),
            version: WAL_VERSION_MAX + 1,
            reads: WAL_VERSION_MIN..=WAL_VERSION_MAX,
        };
        assert_eq!(newer, Some(&expected), "{err}");
        assert_eq!(fs::read(&seg).unwrap(), header);
    }

    #[test]
    fn test_only_versions_a_tuber_could_have_written_count_as_newer() {
        let newest = WAL_VERSION_MAX;
        assert!(!written_by_a_newer_tuber(newest, newest));
        assert!(!written_by_a_newer_tuber(WAL_VERSION_MIN, newest));
        assert!(written_by_a_newer_tuber(newest + 1, newest));
        assert!(written_by_a_newer_tuber(newest + NEWER_FORMAT_SPAN, newest));
        assert!(!written_by_a_newer_tuber(
            newest + NEWER_FORMAT_SPAN + 1,
            newest
        ));
        assert!(!written_by_a_newer_tuber(u32::MAX, newest));

        // Past the span, opening leaves the header to replay, as damage.
        let tmp = tempfile::tempdir().unwrap();
        let mut header = Vec::from(*WAL_MAGIC);
        header.extend_from_slice(&(newest + NEWER_FORMAT_SPAN + 1).to_le_bytes());
        header.extend_from_slice(&0u32.to_le_bytes());
        fs::write(tmp.path().join("binlog.000001"), &header).unwrap();
        assert!(Wal::open(tmp.path(), WalConfig::default()).is_ok());
    }

    #[test]
    fn test_truncated_header() {
        assert!(matches!(
            read_header(b"TW"),
            Err(WalError::Truncated)
        ));
    }

    #[test]
    fn test_replay_skips_corrupted_records() {
        let dir = tempfile::tempdir().unwrap();
        let dir_path = dir.path();

        // Write two valid jobs, then corrupt the file by appending garbage
        {
            let mut wal = Wal::open(dir_path, WalConfig::with_max_file_size(1024 * 1024)).unwrap();

            let mut job1 = Job::new(
                1,
                10,
                Duration::ZERO,
                Duration::from_secs(60),
                b"body1".to_vec(),
                "default".to_string(),
            );
            external_body(&mut job1);
            wal.write_put(&mut job1).unwrap();

            let mut job2 = Job::new(
                2,
                20,
                Duration::ZERO,
                Duration::from_secs(60),
                b"body2".to_vec(),
                "default".to_string(),
            );
            external_body(&mut job2);
            wal.write_put(&mut job2).unwrap();
        }

        // Append garbage to the WAL file to simulate a partial/corrupted write
        let wal_file = fs::read_dir(dir_path)
            .unwrap()
            .filter_map(|e| e.ok())
            .find(|e| e.file_name().to_string_lossy().starts_with(FILE_PREFIX))
            .unwrap();
        {
            let mut f = OpenOptions::new()
                .append(true)
                .open(wal_file.path())
                .unwrap();
            f.write_all(&[0xDE, 0xAD, 0xBE, 0xEF, 0x00, 0x01]).unwrap();
        }

        // Replay should recover both valid jobs, skip the garbage
        let mut wal = Wal::open(dir_path, WalConfig::with_max_file_size(1024 * 1024)).unwrap();
        let (jobs, next_id, ..) = wal.replay().unwrap();
        assert_eq!(jobs.len(), 2);
        assert!(jobs.contains_key(&1));
        assert!(jobs.contains_key(&2));
        assert!(next_id >= 3);
    }

    #[test]
    fn test_replay_quarantines_corrupt_segment() {
        use std::io::Write;
        let dir = tempfile::tempdir().unwrap();
        let dir_path = dir.path();

        // One durable job in a segment.
        {
            let mut wal = Wal::open(dir_path, WalConfig::with_max_file_size(1024 * 1024)).unwrap();
            let mut job = Job::new(
                1,
                10,
                Duration::ZERO,
                Duration::from_secs(60),
                b"body".to_vec(),
                "default".to_string(),
            );
            external_body(&mut job);
            wal.write_put(&mut job).unwrap();
        }

        let seg = fs::read_dir(dir_path)
            .unwrap()
            .filter_map(|e| e.ok())
            .find(|e| e.file_name().to_string_lossy().starts_with(FILE_PREFIX))
            .unwrap()
            .path();

        // Corrupt the segment's magic so its header fails to parse.
        {
            let mut f = OpenOptions::new().write(true).open(&seg).unwrap();
            f.write_all(b"XXXX").unwrap();
        }

        // Replay must quarantine the segment (preserve it), not skip-then-GC it.
        let mut wal = Wal::open(dir_path, WalConfig::with_max_file_size(1024 * 1024)).unwrap();
        let (jobs, ..) = wal.replay().unwrap();
        assert!(jobs.is_empty(), "corrupt segment's jobs are not loaded");
        assert!(!seg.exists(), "corrupt segment must be renamed away");
        assert!(
            corrupt_sidecar_path(&seg).exists(),
            "segment must be preserved as .corrupt for recovery"
        );

        // GC must not choke on the (now untracked) quarantined file.
        wal.gc();
    }

    #[test]
    fn test_replay_removes_headerless_newest_segment_quietly() {
        let dir = tempfile::tempdir().unwrap();
        let dir_path = dir.path();

        // One durable job in segment 1.
        {
            let mut wal = Wal::open(dir_path, WalConfig::with_max_file_size(1024 * 1024)).unwrap();
            let mut job = Job::new(
                1,
                10,
                Duration::ZERO,
                Duration::from_secs(60),
                b"body".to_vec(),
                "default".to_string(),
            );
            external_body(&mut job);
            wal.write_put(&mut job).unwrap();
        }

        // Simulate a crash between segment creation and the header fsync:
        // the newest segment exists but is shorter than the header.
        let stub = dir_path.join(format!("{}{:06}", FILE_PREFIX, 2));
        fs::write(&stub, b"TB").unwrap();

        let mut wal = Wal::open(dir_path, WalConfig::with_max_file_size(1024 * 1024)).unwrap();
        let (jobs, ..) = wal.replay().unwrap();
        assert_eq!(jobs.len(), 1, "jobs from older segments are unaffected");
        assert!(!stub.exists(), "headerless newest segment is removed");
        assert!(
            !corrupt_sidecar_path(&stub).exists(),
            "a benign creation-crash artifact must not mint a .corrupt sidecar"
        );
    }

    #[test]
    fn test_tombstone_and_id_mark_records_round_trip() {
        let record = serialize_tombstone(42, "emails", "nightly", 1_900_000_000, WAL_VERSION);
        match deserialize_record(&record, WAL_VERSION).unwrap() {
            (
                WalRecord::Tombstone {
                    job_id,
                    tube,
                    key,
                    expires_epoch_secs,
                },
                consumed,
            ) => {
                assert_eq!(
                    (job_id, tube.as_str(), key.as_str()),
                    (42, "emails", "nightly")
                );
                assert_eq!(expires_epoch_secs, 1_900_000_000);
                assert_eq!(consumed, record.len());
            }
            other => panic!("expected a tombstone, got {other:?}"),
        }
        let mark = serialize_id_mark(99, WAL_VERSION);
        assert_eq!(mark.len(), ID_MARK_RECORD_SIZE);
        assert!(matches!(
            deserialize_record(&mark, WAL_VERSION).unwrap(),
            (WalRecord::IdMark { high_water: 99 }, ID_MARK_RECORD_SIZE)
        ));
    }

    #[test]
    fn test_v7_segments_do_not_accept_v8_record_types() {
        let record = serialize_tombstone(1, "default", "k", 1_900_000_000, WAL_VERSION);
        assert!(matches!(
            deserialize_record(&record, 7),
            Err(WalError::UnknownRecordType(RECORD_TYPE_TOMBSTONE))
        ));
        assert!(matches!(
            deserialize_record(&serialize_id_mark(1, WAL_VERSION), 7),
            Err(WalError::UnknownRecordType(RECORD_TYPE_ID_MARK))
        ));
    }

    fn epoch_in(secs: i64) -> u64 {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;
        (now + secs) as u64
    }

    #[test]
    fn test_replay_keeps_the_latest_tombstone_for_each_key() {
        let dir = tempfile::tempdir().unwrap();
        {
            let mut wal = Wal::open(dir.path(), WalConfig::default()).unwrap();
            wal.write_tombstone("default", "a", 1, epoch_in(3600))
                .unwrap();
            wal.write_tombstone("default", "a", 2, epoch_in(7200))
                .unwrap();
            wal.write_tombstone("default", "b", 3, epoch_in(3600))
                .unwrap();
            wal.write_tombstone("default", "b", 3, 0).unwrap(); // cleared
            wal.write_tombstone("default", "c", 4, epoch_in(-10))
                .unwrap(); // expired
            wal.write_tombstone("other", "a", 5, epoch_in(3600))
                .unwrap();
            wal.sync().unwrap();
        }
        let mut wal = Wal::open(dir.path(), WalConfig::default()).unwrap();
        let (_, next_id, tombstones, ..) = wal.replay().unwrap();
        let mut got: Vec<(String, String, u64)> = tombstones
            .iter()
            .map(|t| (t.tube_name.to_string(), t.key.clone(), t.job_id))
            .collect();
        got.sort();
        assert_eq!(
            got,
            vec![
                ("default".to_string(), "a".to_string(), 2),
                ("other".to_string(), "a".to_string(), 5)
            ]
        );
        assert!(tombstones.iter().all(|t| t.record.is_some()));
        assert_eq!(
            next_id, 6,
            "tombstone job ids count toward the high-water mark"
        );
    }

    #[test]
    fn test_live_tombstone_pins_its_segment_until_released() {
        let dir = tempfile::tempdir().unwrap();
        let mut wal = Wal::open(dir.path(), WalConfig::with_max_file_size(1)).unwrap();
        let record = wal
            .write_tombstone("default", "k", 1, epoch_in(3600))
            .unwrap()
            .expect("a live tombstone holds a reference");
        let mut job = make_test_job(2, b"x");
        external_body(&mut job);
        wal.write_put(&mut job).unwrap();
        wal.write_state_change(
            &mut job,
            None,
            0,
            Duration::ZERO,
            0,
            StateChangeReason::None,
        )
        .unwrap();
        wal.sync().unwrap();
        wal.gc();
        assert!(
            segment(dir.path(), record.seq).exists(),
            "pinned by the live tombstone"
        );

        wal.release_record(record);
        wal.write_put(&mut make_test_job(3, b"y")).unwrap();
        wal.sync().unwrap();
        wal.gc();
        assert!(
            !segment(dir.path(), record.seq).exists(),
            "collected once released"
        );
    }

    #[test]
    fn test_id_mark_keeps_the_next_id_once_older_segments_are_gone() {
        let dir = tempfile::tempdir().unwrap();
        {
            let mut wal = Wal::open(dir.path(), WalConfig::default()).unwrap();
            let mut job = make_test_job(9, b"x");
            external_body(&mut job);
            wal.write_put(&mut job).unwrap();
            wal.write_state_change(
                &mut job,
                None,
                0,
                Duration::ZERO,
                0,
                StateChangeReason::None,
            )
            .unwrap();
            wal.sync().unwrap();
        }
        {
            // Replay opens a new segment; every older one holds nothing live.
            let mut wal = Wal::open(dir.path(), WalConfig::default()).unwrap();
            let (_, next_id, ..) = wal.replay().unwrap();
            assert_eq!(next_id, 10);
            wal.gc();
            assert_eq!(wal.file_count(), 1, "only the new segment is left");
        }
        let mut wal = Wal::open(dir.path(), WalConfig::default()).unwrap();
        let (_, next_id, ..) = wal.replay().unwrap();
        assert_eq!(next_id, 10, "the id mark carries the high-water mark");
    }

    #[test]
    fn test_v9_records_round_trip_and_v8_segments_refuse_them() {
        let point = DurablePoint {
            seq: 3,
            offset: 4096,
        };
        let mark = serialize_toast_mark(point, WAL_VERSION);
        assert_eq!(mark.len(), TOAST_MARK_RECORD_SIZE);
        assert!(matches!(
            deserialize_record(&mark, WAL_VERSION).unwrap(),
            (WalRecord::ToastMark(p), TOAST_MARK_RECORD_SIZE) if p == point
        ));
        assert!(matches!(
            deserialize_record(&mark, 8),
            Err(WalError::UnknownRecordType(RECORD_TYPE_TOAST_MARK))
        ));
        // A body CRC (kind 2) is v9 only; a v8 record has none (kind 1).
        assert!(matches!(
            deserialize_record(&serialize_full_job(&make_test_job(5, b""), WAL_VERSION), 8),
            Err(WalError::InvalidData)
        ));
        let mut legacy = make_test_job(6, b"");
        legacy.body = BodyRef::External(BodyId(6), None);
        match deserialize_record(&serialize_full_job(&legacy, WAL_VERSION), 8).unwrap() {
            (WalRecord::FullJob(j), _) => {
                assert!(matches!(j.body, BodyRef::External(BodyId(6), None)))
            }
            other => panic!("expected a FullJob, got {other:?}"),
        }
    }

    fn ts(s: &str) -> jiff::Timestamp {
        s.parse().unwrap()
    }

    fn schedule_record(line: &str, last_fire: Option<&str>) -> ScheduleRecord {
        ScheduleRecord {
            line: line.to_string(),
            body: b"{}".to_vec(),
            synced_at: ts("2026-10-11T03:00:30Z"),
            last_fire: last_fire.map(ts),
        }
    }

    #[test]
    fn test_schedule_records_round_trip_and_v8_segments_refuse_them() {
        let entries = vec![
            schedule_record(
                "rollup maint 1024 0 120 2 idp:rollup 5 * * * *",
                Some("2026-10-11T03:05:00.25Z"),
            ),
            schedule_record(
                "retention maint 10 5 60 2 catchup:600 0 2 * * * Australia/Melbourne",
                None,
            ),
        ];
        let set = serialize_schedule_set("splat", &entries, WAL_VERSION);
        match deserialize_record(&set, WAL_VERSION).unwrap() {
            (WalRecord::ScheduleSet { owner, entries: got }, len) => {
                assert_eq!(owner, "splat");
                assert_eq!(got, entries);
                assert_eq!(len, set.len());
            }
            other => panic!("expected a ScheduleSet, got {other:?}"),
        }

        let fired = serialize_schedule_fired(
            "splat",
            "rollup",
            Some(ts("2026-10-11T04:05:00Z")),
            WAL_VERSION,
        );
        match deserialize_record(&fired, WAL_VERSION).unwrap() {
            (
                WalRecord::ScheduleFired {
                    owner,
                    name,
                    last_fire,
                },
                len,
            ) => {
                assert_eq!((owner.as_str(), name.as_str()), ("splat", "rollup"));
                assert_eq!(last_fire, Some(ts("2026-10-11T04:05:00Z")));
                assert_eq!(len, fired.len());
            }
            other => panic!("expected a ScheduleFired, got {other:?}"),
        }
        // A fire put back: the entry hasn't fired.
        let unfired = serialize_schedule_fired("splat", "rollup", None, WAL_VERSION);
        assert!(matches!(
            deserialize_record(&unfired, WAL_VERSION).unwrap(),
            (WalRecord::ScheduleFired { last_fire: None, .. }, _)
        ));

        assert!(matches!(
            deserialize_record(&set, 8),
            Err(WalError::UnknownRecordType(RECORD_TYPE_SCHEDULE_SET))
        ));
        assert!(matches!(
            deserialize_record(&fired, 8),
            Err(WalError::UnknownRecordType(RECORD_TYPE_SCHEDULE_FIRED))
        ));
    }

    #[test]
    fn test_replay_keeps_each_owner_s_latest_schedule_set_and_the_stamps_after_it() {
        let dir = tempfile::tempdir().unwrap();
        let a = schedule_record("a jobs 0 0 60 2 @hourly", None);
        let b = schedule_record("b jobs 0 0 60 2 @daily", None);
        let a_fired = schedule_record("a jobs 0 0 60 2 @hourly", Some("2026-10-11T04:00:00Z"));
        {
            let mut wal = Wal::open(dir.path(), WalConfig::default()).unwrap();
            wal.write_schedule_set("splat", &[a, b.clone()]).unwrap();
            // Superseded by the next set, which carries its own last fires.
            wal.write_schedule_fired("splat", "b", Some(ts("2026-10-11T04:00:00Z")))
                .unwrap();
            wal.write_schedule_set("splat", std::slice::from_ref(&a_fired))
                .unwrap();
            wal.write_schedule_fired("splat", "a", Some(ts("2026-10-11T05:00:00Z")))
                .unwrap();
            wal.write_schedule_set("booko", &[b]).unwrap();
            wal.write_schedule_set::<Vec<u8>>("booko", &[]).unwrap();
            wal.sync().unwrap();
        }
        let mut wal = Wal::open(dir.path(), WalConfig::default()).unwrap();
        wal.replay().unwrap();
        let replayed = wal.take_replayed_schedules();
        assert!(replayed.seen);
        assert_eq!(replayed.sets.len(), 1, "booko removed its entries");
        assert_eq!(replayed.sets["splat"].0, vec![a_fired]);
        assert_eq!(replayed.stamps.len(), 1, "b's stamp went with its set");
        assert_eq!(
            replayed.stamps[&("splat".to_string(), "a".to_string())].0,
            Some(ts("2026-10-11T05:00:00Z"))
        );
    }

    #[test]
    fn test_a_wal_without_schedule_records_says_so() {
        let dir = tempfile::tempdir().unwrap();
        let mut wal = Wal::open(dir.path(), WalConfig::default()).unwrap();
        wal.write_put(&mut make_test_job(1, b"x")).unwrap();
        wal.sync().unwrap();
        drop(wal);
        let mut wal = Wal::open(dir.path(), WalConfig::default()).unwrap();
        wal.replay().unwrap();
        assert!(!wal.take_replayed_schedules().seen);
    }

    #[test]
    fn test_live_schedule_records_pin_their_segments_until_released() {
        let dir = tempfile::tempdir().unwrap();
        let mut wal = Wal::open(dir.path(), WalConfig::with_max_file_size(1)).unwrap();
        let set = wal
            .write_schedule_set("splat", &[schedule_record("a jobs 0 0 60 2 @hourly", None)])
            .unwrap()
            .expect("a set with entries holds a reference");
        let stamp = wal
            .write_schedule_fired("splat", "a", Some(ts("2026-10-11T04:00:00Z")))
            .unwrap();
        let mut job = make_test_job(2, b"x");
        external_body(&mut job);
        wal.write_put(&mut job).unwrap();
        wal.write_state_change(
            &mut job,
            None,
            0,
            Duration::ZERO,
            0,
            StateChangeReason::None,
        )
        .unwrap();
        wal.sync().unwrap();
        wal.gc();
        assert!(segment(dir.path(), set.seq).exists(), "pinned by the set");
        assert!(segment(dir.path(), stamp.seq).exists(), "pinned by the stamp");

        wal.release_record(set);
        wal.release_record(stamp);
        assert!(
            wal.write_schedule_set::<Vec<u8>>("splat", &[]).unwrap().is_none(),
            "an owner's removal holds none"
        );
        wal.write_put(&mut make_test_job(3, b"y")).unwrap();
        wal.sync().unwrap();
        wal.gc();
        assert!(!segment(dir.path(), set.seq).exists(), "collected once released");
        assert!(!segment(dir.path(), stamp.seq).exists(), "collected once released");
    }

    fn con_limit(key: &str, limit: Option<u32>) -> StoredSetting {
        StoredSetting::ConLimit {
            key: key.into(),
            limit,
        }
    }

    fn rate_interval(key: &str, ms: Option<u64>) -> StoredSetting {
        StoredSetting::RateInterval {
            key: key.into(),
            interval: ms.map(Duration::from_millis),
        }
    }

    /// A pause of `tube` for an hour, ending `ends_in` from now.
    fn pause(tube: &str, ends_in: jiff::SignedDuration) -> StoredSetting {
        StoredSetting::TubePause {
            tube: tube.into(),
            pause: Some(StoredPause {
                length: Duration::from_secs(3600),
                ends_at: Timestamp::now() + ends_in,
            }),
        }
    }

    #[test]
    fn setting_records_round_trip_and_v9_segments_refuse_them() {
        for setting in [
            con_limit("shopify", Some(4)),
            con_limit("shopify", Some(0)),
            con_limit("shopify", None),
            rate_interval("shopify", Some(1)),
            rate_interval("shopify", Some(86_400_000)),
            rate_interval("shopify", None),
            pause("emails", jiff::SignedDuration::from_secs(60)),
            StoredSetting::TubePause {
                tube: "emails".into(),
                pause: None,
            },
            StoredSetting::Unknown,
        ] {
            let record = serialize_setting(&setting, WAL_VERSION);
            match deserialize_record(&record, WAL_VERSION).unwrap() {
                (WalRecord::Setting(got), consumed) => {
                    assert_eq!(got, setting);
                    assert_eq!(consumed, record.len());
                }
                other => panic!("expected a Setting, got {other:?}"),
            }
            assert!(matches!(
                deserialize_record(&record, 9),
                Err(WalError::UnknownRecordType(RECORD_TYPE_SETTING))
            ));
        }
    }

    /// A cleared setting is its kind, its key and a 0 flag, the bytes tuber
    /// 0.35.0 wrote for each, which no fixture has. A kind this tuber
    /// doesn't know is written as no kind.
    #[test]
    fn cleared_settings_are_the_bytes_a_release_wrote() {
        let cleared_pause = StoredSetting::TubePause {
            tube: "emails".into(),
            pause: None,
        };
        for (setting, payload) in [
            (
                con_limit("shopify", None),
                [&[1, 7, 0][..], b"shopify", &[0]].concat(),
            ),
            (
                rate_interval("shopify", None),
                [&[3, 7, 0][..], b"shopify", &[0]].concat(),
            ),
            (cleared_pause, [&[2, 6, 0][..], b"emails", &[0]].concat()),
            (StoredSetting::Unknown, vec![0]),
        ] {
            let record = serialize_setting(&setting, WAL_VERSION);
            assert_eq!(
                unframe_record(&record, WAL_VERSION).unwrap().1,
                payload,
                "{setting:?}"
            );
        }
    }

    #[test]
    fn replay_keeps_the_settings_that_still_hold() {
        let dir = tempfile::tempdir().unwrap();
        let hour = jiff::SignedDuration::from_hours(1);
        let paused = pause("emails", hour);
        {
            let mut wal = Wal::open(dir.path(), WalConfig::default()).unwrap();
            for setting in [
                con_limit("shopify", Some(4)),
                con_limit("shopify", Some(2)),
                con_limit("cleared", Some(2)),
                con_limit("cleared", None),
                // A rate: key or tube of the same name is another setting.
                rate_interval("shopify", Some(500)),
                rate_interval("cleared", Some(500)),
                rate_interval("cleared", None),
                pause("shopify", -hour),
                paused.clone(),
            ] {
                wal.write_setting(&setting).unwrap();
            }
            // A kind a later tuber might write.
            let mut p = Payload::with_capacity(WAL_VERSION, 0);
            p.0.extend_from_slice(&[200, 1, 2, 3]);
            let record = p.frame(RECORD_TYPE_SETTING, 0);
            wal.append(&record, WalEvent::Setting(&StoredSetting::Unknown))
                .unwrap();
            wal.write_put(&mut make_test_job(1, b"x")).unwrap();
            wal.sync().unwrap();
        }
        let mut wal = Wal::open(dir.path(), WalConfig::default()).unwrap();
        let (jobs, ..) = wal.replay().unwrap();
        assert_eq!(jobs.len(), 1, "the record after the unknown kind");
        let mut found: Vec<StoredSetting> = wal.settings().cloned().collect();
        found.sort_by_key(StoredSetting::slot);
        let rate = rate_interval("shopify", Some(500));
        assert_eq!(found, [con_limit("shopify", Some(2)), paused, rate]);
    }

    #[test]
    fn a_setting_in_force_pins_its_segment() {
        let dir = tempfile::tempdir().unwrap();
        // A segment for each record.
        let mut wal = Wal::open(dir.path(), WalConfig::with_max_file_size(1)).unwrap();
        let held = |wal: &mut Wal, seq| {
            wal.write_tombstone("t", "pins nothing", 1, 0).unwrap();
            wal.sync().unwrap();
            wal.gc();
            segment(dir.path(), seq).exists()
        };
        wal.write_setting(&con_limit("k", Some(2))).unwrap();
        let first = wal.current_seq();
        // In force already, or nothing to clear, so nothing to write.
        for setting in [
            con_limit("k", Some(2)),
            con_limit("other", None),
            pause("t", jiff::SignedDuration::from_secs(-1)),
        ] {
            wal.write_setting(&setting).unwrap();
        }
        assert_eq!(wal.current_seq(), first);
        assert!(held(&mut wal, first));

        wal.migrate_settings(first, 10).unwrap();
        let second = wal.current_seq();
        assert!(!held(&mut wal, first), "moved out of the first");
        assert!(held(&mut wal, second));

        wal.write_setting(&con_limit("k", None)).unwrap();
        assert_eq!(wal.settings().count(), 0);
        assert!(!held(&mut wal, second));
    }

    /// A WAL with a body store attached, as the server runs it.
    fn wal_with_body_store(dir: &Path) -> (Wal, Arc<BodyStore>) {
        let bs = Arc::new(BodyStore::open(&dir.join("toast"), 4096).unwrap());
        let mut wal = Wal::open(dir, WalConfig::default()).unwrap();
        wal.set_body_store(Arc::clone(&bs));
        (wal, bs)
    }

    /// Put job `id` with a 300-byte TOAST body.
    fn put_with_toast_body(wal: &mut Wal, bs: &BodyStore, id: u64) -> Job {
        let (body_id, crc) = bs.write_body_with_crc(&[id as u8; 300]).unwrap();
        let mut job = make_test_job(id, b"");
        job.body = BodyRef::External(body_id, Some(crc));
        wal.write_put(&mut job).unwrap();
        job
    }

    #[test]
    fn test_sync_records_how_far_toast_was_durable() {
        let dir = tempfile::tempdir().unwrap();
        let (mut wal, bs) = wal_with_body_store(dir.path());
        put_with_toast_body(&mut wal, &bs, 1);
        wal.sync().unwrap();
        let first = bs.synced_point();
        assert!(first.is_some());
        assert_eq!(wal.read_toast_mark(), first);

        put_with_toast_body(&mut wal, &bs, 2);
        wal.sync().unwrap();
        assert!(bs.synced_point() > first);
        assert_eq!(
            wal.read_toast_mark(),
            bs.synced_point(),
            "the latest mark wins"
        );
    }

    #[test]
    fn test_a_restart_keeps_what_was_synced_after_a_rewritten_job() {
        // Compaction rewrites a job's record into the newest segment, naming
        // a body TOAST already has. Without a mark after it, the start took
        // it for a record no sync covered, and once its job was deleted and
        // its body compacted away, cut the segment there, dropping the
        // synced delete and everything after it.
        let dir = tempfile::tempdir().unwrap();
        {
            let (mut wal, bs) = wal_with_body_store(dir.path());
            let mut job = put_with_toast_body(&mut wal, &bs, 1);
            wal.sync().unwrap();
            wal.write_put(&mut job).unwrap();
            wal.write_state_change(&mut job, None, 0, Duration::ZERO, 0, StateChangeReason::None)
                .unwrap();
            wal.sync().unwrap();
            let BodyRef::External(body_id, _) = job.body else { unreachable!() };
            bs.delete(body_id);
            // Enough bodies to seal its segment, which compaction then
            // empties and removes.
            while bs.segment_count() < 2 {
                bs.write_body(&[9; 300]).unwrap();
            }
            bs.compact_segment(0).unwrap();
            assert!(!bs.contains_body(body_id));
        }
        let (mut wal, _bs) = wal_with_body_store(dir.path());
        let (jobs, ..) = wal.replay().unwrap();
        assert!(jobs.is_empty(), "the delete was synced");
        assert!(wal.startup_changes().is_empty(), "{:?}", wal.startup_changes());
    }

    #[test]
    fn test_a_failed_toast_fsync_fails_the_next_wal_sync() {
        // Compaction's fsyncs aren't the WAL's: one that failed stopped
        // TOAST, and an idle WAL wouldn't sync to find out.
        let dir = tempfile::tempdir().unwrap();
        let (mut wal, bs) = wal_with_body_store(dir.path());
        put_with_toast_body(&mut wal, &bs, 1);
        wal.sync().unwrap();
        bs.write_body(&[7; 300]).unwrap();
        bs.inject_faults(crate::body_store::Faults {
            fsyncs: true,
            failures: Some(1),
            ..Default::default()
        });
        assert!(bs.fsync().is_err());
        assert!(!wal.is_dirty());

        wal.note_toast_progress();
        assert!(wal.is_dirty());
        assert!(wal.sync().is_err());
    }

    #[test]
    fn test_toast_fsyncs_without_a_wal_write_still_get_a_mark() {
        // Compaction appends the bodies it moves and fsyncs them, but writes
        // nothing to the WAL, so an idle WAL never synced again and left
        // them past the recovery point.
        let dir = tempfile::tempdir().unwrap();
        let (mut wal, bs) = wal_with_body_store(dir.path());
        put_with_toast_body(&mut wal, &bs, 1);
        wal.sync().unwrap();
        bs.write_body(&[7; 300]).unwrap();
        bs.fsync().unwrap();
        assert!(!wal.is_dirty());

        wal.note_toast_progress();
        assert!(wal.is_dirty());
        wal.sync().unwrap();
        assert_eq!(wal.read_toast_mark(), bs.synced_point());
    }

    #[test]
    fn test_toast_mark_survives_older_segments_being_collected() {
        let dir = tempfile::tempdir().unwrap();
        let point = {
            let (mut wal, bs) = wal_with_body_store(dir.path());
            let mut job = put_with_toast_body(&mut wal, &bs, 1);
            wal.write_state_change(
                &mut job,
                None,
                0,
                Duration::ZERO,
                0,
                StateChangeReason::None,
            )
            .unwrap();
            wal.sync().unwrap();
            bs.synced_point()
        };
        {
            // As startup does: the new segment replay opens repeats the mark.
            let mut wal = Wal::open(dir.path(), WalConfig::default()).unwrap();
            wal.set_toast_mark(wal.read_toast_mark());
            wal.replay().unwrap();
            wal.gc();
            assert_eq!(wal.file_count(), 1, "only the new segment is left");
        }
        let wal = Wal::open(dir.path(), WalConfig::default()).unwrap();
        assert_eq!(wal.read_toast_mark(), point);
    }

    /// Job 1 with a TOAST body, synced so its segment holds a mark; then a
    /// restart whose new segment opens with `opening_mark`. The point the
    /// first sync reached, and the new segment's path.
    fn restart_with_toast_mark(
        dir: &Path,
        opening_mark: impl FnOnce(&Wal) -> Option<DurablePoint>,
    ) -> (Option<DurablePoint>, PathBuf) {
        let point = {
            let (mut wal, bs) = wal_with_body_store(dir);
            put_with_toast_body(&mut wal, &bs, 1);
            wal.sync().unwrap();
            bs.synced_point()
        };
        assert!(point.is_some());
        let mut wal = Wal::open(dir, WalConfig::default()).unwrap();
        wal.set_toast_mark(opening_mark(&wal));
        wal.replay().unwrap();
        wal.sync().unwrap();
        assert_eq!(wal.file_count(), 2, "job 1 keeps the first segment");
        (point, wal.files.back().unwrap().path.clone())
    }

    #[test]
    fn test_read_toast_mark_stops_at_the_newest_segment() {
        // Every segment opens with the mark current when it was made, so a
        // newest segment without one means there is none: as at a start
        // that found the body store empty. Looking further read the whole
        // WAL, and a store whose bodies all stay inline never has a mark.
        let dir = tempfile::tempdir().unwrap();
        restart_with_toast_mark(dir.path(), |_| None);

        let wal = Wal::open(dir.path(), WalConfig::default()).unwrap();
        assert_eq!(wal.read_toast_mark(), None);
    }

    #[test]
    fn test_read_toast_mark_looks_past_a_newest_segment_damaged_at_its_start() {
        // Its opening records don't read, so they can't say there's no mark.
        let dir = tempfile::tempdir().unwrap();
        let (point, newest) = restart_with_toast_mark(dir.path(), |wal| wal.read_toast_mark());
        let mut data = fs::read(&newest).unwrap();
        data[HEADER_SIZE + ID_MARK_RECORD_SIZE - 1] ^= 0xFF;
        fs::write(&newest, &data).unwrap();

        let wal = Wal::open(dir.path(), WalConfig::default()).unwrap();
        assert_eq!(wal.read_toast_mark(), point);
    }

    #[test]
    fn test_replay_refuses_truncated_older_segment() {
        let dir = tempfile::tempdir().unwrap();
        let dir_path = dir.path();

        // One durable job in segment 1.
        {
            let mut wal = Wal::open(dir_path, WalConfig::with_max_file_size(1024 * 1024)).unwrap();
            let mut job = Job::new(
                1,
                10,
                Duration::ZERO,
                Duration::from_secs(60),
                b"body".to_vec(),
                "default".to_string(),
            );
            external_body(&mut job);
            wal.write_put(&mut job).unwrap();
        }

        let seg1 = dir_path.join(format!("{}{:06}", FILE_PREFIX, 1));
        assert!(seg1.exists());

        // A newer segment exists, so segment 1 was once fsynced past its
        // header. Truncate it below HEADER_SIZE to simulate a filesystem
        // fault eating its records.
        let seg2 = dir_path.join(format!("{}{:06}", FILE_PREFIX, 2));
        let mut seg2_header = Vec::new();
        write_header(&mut seg2_header, WAL_VERSION, 0).unwrap();
        fs::write(&seg2, seg2_header).unwrap();
        {
            let f = OpenOptions::new().write(true).open(&seg1).unwrap();
            f.set_len(3).unwrap();
        }

        // The truncated older segment is data loss: replay must stop, and
        // leave it exactly as found.
        let mut wal = Wal::open(dir_path, WalConfig::with_max_file_size(1024 * 1024)).unwrap();
        let msg = replay_refusal(&mut wal);
        assert!(msg.contains("binlog.000001"), "{msg}");
        assert_eq!(
            fs::metadata(&seg1).unwrap().len(),
            3,
            "segment left as found"
        );
        assert!(!corrupt_sidecar_path(&seg1).exists());
    }

    /// Four segments of one record each: put 1, put 2, delete 1, put 3. A
    /// clean replay leaves jobs 2 and 3.
    fn write_one_record_per_segment(dir: &Path) {
        let mut wal = Wal::open(dir, WalConfig::with_max_file_size(1)).unwrap();
        let mut jobs: Vec<Job> = (1..=3)
            .map(|id| {
                let mut job = Job::new(
                    id,
                    10,
                    Duration::ZERO,
                    Duration::from_secs(60),
                    b"body".to_vec(),
                    "default".to_string(),
                );
                external_body(&mut job);
                job
            })
            .collect();
        wal.write_put(&mut jobs[0]).unwrap();
        wal.write_put(&mut jobs[1]).unwrap();
        wal.write_state_change(
            &mut jobs[0],
            None,
            10,
            Duration::ZERO,
            0,
            StateChangeReason::None,
        )
        .unwrap();
        wal.write_put(&mut jobs[2]).unwrap();
        wal.sync().unwrap();
        assert_eq!(wal.file_count(), 4, "one record per segment");
    }

    fn segment(dir: &Path, seq: u64) -> PathBuf {
        dir.join(format!("{}{:06}", FILE_PREFIX, seq))
    }

    /// Replay `wal`, which must refuse; the refusal's message.
    fn replay_refusal(wal: &mut Wal) -> String {
        match wal.replay() {
            Ok((jobs, ..)) => panic!("replay went ahead, with jobs {:?}", jobs.keys()),
            Err(e) => {
                let msg = e.to_string();
                assert!(
                    msg.contains("--wal-skip-corrupt"),
                    "names the way out: {msg}"
                );
                msg
            }
        }
    }

    #[test]
    fn test_replay_refuses_corrupt_record_in_older_segment() {
        // Segment 3 holds job 1's delete. Skipping it would bring job 1
        // back, so replay must stop rather than truncate and carry on.
        let dir = tempfile::tempdir().unwrap();
        write_one_record_per_segment(dir.path());
        let seg3 = segment(dir.path(), 3);
        let mut data = fs::read(&seg3).unwrap();
        let last = data.len() - 1;
        data[last] ^= 0xFF;
        fs::write(&seg3, &data).unwrap();

        let mut wal = Wal::open(dir.path(), WalConfig::default()).unwrap();
        let msg = replay_refusal(&mut wal);
        assert!(msg.contains("binlog.000003"), "{msg}");
        // The record after the segment's opening id mark.
        let offset = HEADER_SIZE + ID_MARK_RECORD_SIZE;
        assert!(msg.contains(&format!("offset {offset}")), "{msg}");
        assert_eq!(fs::read(&seg3).unwrap(), data, "segment left as found");
        assert!(!corrupt_sidecar_path(&seg3).exists());
    }

    #[test]
    fn test_replay_refuses_bad_header_in_older_segment() {
        let dir = tempfile::tempdir().unwrap();
        write_one_record_per_segment(dir.path());
        let seg1 = segment(dir.path(), 1);
        let mut data = fs::read(&seg1).unwrap();
        data[..4].copy_from_slice(b"XXXX");
        fs::write(&seg1, &data).unwrap();

        let mut wal = Wal::open(dir.path(), WalConfig::default()).unwrap();
        let msg = replay_refusal(&mut wal);
        assert!(msg.contains("binlog.000001"), "{msg}");
        assert_eq!(fs::read(&seg1).unwrap(), data, "segment left as found");
        assert!(!corrupt_sidecar_path(&seg1).exists());
    }

    #[test]
    fn test_crash_recovery_then_a_new_segment_does_not_refuse_the_next_restart() {
        // A torn tail in the newest segment is truncated on replay. The next
        // write starts a new segment, so the repaired one becomes an older
        // segment, and the restart after that must not mistake it for damage.
        let dir = tempfile::tempdir().unwrap();
        write_one_record_per_segment(dir.path());
        let seg4 = segment(dir.path(), 4);
        OpenOptions::new()
            .append(true)
            .open(&seg4)
            .unwrap()
            .write_all(&[0xDE, 0xAD, 0xBE])
            .unwrap();

        {
            let mut wal = Wal::open(dir.path(), WalConfig::default()).unwrap();
            let (mut jobs, ..) = wal.replay().unwrap();
            let job = jobs.get_mut(&3).unwrap();
            wal.write_state_change(job, None, 10, Duration::ZERO, 0, StateChangeReason::None)
                .unwrap();
            wal.sync().unwrap();
            assert_eq!(wal.file_count(), 5, "the write started segment 5");
        }

        let mut wal = Wal::open(dir.path(), WalConfig::default()).unwrap();
        let (jobs, ..) = wal.replay().unwrap();
        assert_eq!(jobs.keys().copied().collect::<Vec<_>>(), vec![2]);
    }

    #[test]
    fn test_replay_skip_corrupt_keeps_a_copy_and_truncates_older_segment() {
        // The override restores the old behaviour, with its cost: job 1's
        // delete is lost, so job 1 comes back.
        let dir = tempfile::tempdir().unwrap();
        write_one_record_per_segment(dir.path());
        let seg3 = segment(dir.path(), 3);
        let mut data = fs::read(&seg3).unwrap();
        let last = data.len() - 1;
        data[last] ^= 0xFF;
        fs::write(&seg3, &data).unwrap();

        let config = WalConfig {
            skip_corrupt: true,
            ..WalConfig::default()
        };
        let mut wal = Wal::open(dir.path(), config).unwrap();
        let (jobs, ..) = wal.replay().unwrap();
        let mut ids: Vec<u64> = jobs.keys().copied().collect();
        ids.sort();
        assert_eq!(
            ids,
            vec![1, 2, 3],
            "job 1's delete was in the damaged record"
        );
        assert_eq!(fs::read(corrupt_sidecar_path(&seg3)).unwrap(), data);
        let kept = HEADER_SIZE + ID_MARK_RECORD_SIZE;
        assert_eq!(fs::metadata(&seg3).unwrap().len(), kept as u64);
    }

    #[test]
    fn test_replay_skip_corrupt_refuses_an_older_segment_it_cannot_copy() {
        // Cutting it without a copy would destroy the records past the
        // damage, which may still be recoverable. A directory at the copy's
        // path stands in for a full disk.
        let dir = tempfile::tempdir().unwrap();
        write_one_record_per_segment(dir.path());
        let seg3 = segment(dir.path(), 3);
        let mut data = fs::read(&seg3).unwrap();
        let last = data.len() - 1;
        data[last] ^= 0xFF;
        fs::write(&seg3, &data).unwrap();
        let copy = corrupt_sidecar_path(&seg3);
        fs::create_dir(&copy).unwrap();
        let config = WalConfig {
            skip_corrupt: true,
            ..WalConfig::default()
        };

        let mut wal = Wal::open(dir.path(), config.clone()).unwrap();
        let msg = replay_refusal(&mut wal);
        assert!(msg.contains("binlog.000003"), "{msg}");
        assert!(msg.contains("couldn't keep a copy"), "{msg}");
        assert!(fs::read(&seg3).unwrap() == data, "left whole");
        drop(wal);

        // Once the copy can be written, the same switch gets past it.
        fs::remove_dir(&copy).unwrap();
        let mut wal = Wal::open(dir.path(), config).unwrap();
        wal.replay().unwrap();
        assert!(fs::read(&copy).unwrap() == data, "the copy is whole");
        let kept = HEADER_SIZE + ID_MARK_RECORD_SIZE;
        assert_eq!(fs::metadata(&seg3).unwrap().len(), kept as u64);
    }

    #[test]
    fn test_replay_cuts_a_torn_newest_segment_without_a_copy() {
        // Appends continue past a torn tail, so it is cut whether or not
        // its copy is kept.
        let dir = tempfile::tempdir().unwrap();
        write_one_record_per_segment(dir.path());
        let seg4 = segment(dir.path(), 4);
        let whole = fs::metadata(&seg4).unwrap().len();
        OpenOptions::new()
            .append(true)
            .open(&seg4)
            .unwrap()
            .write_all(&[0xDE, 0xAD, 0xBE])
            .unwrap();
        fs::create_dir(corrupt_sidecar_path(&seg4)).unwrap();

        let mut wal = Wal::open(dir.path(), WalConfig::default()).unwrap();
        wal.replay().unwrap();
        assert_eq!(fs::metadata(&seg4).unwrap().len(), whole);
    }

    #[test]
    fn test_replay_skip_corrupt_quarantines_truncated_older_segment() {
        let dir = tempfile::tempdir().unwrap();
        write_one_record_per_segment(dir.path());
        let seg1 = segment(dir.path(), 1);
        OpenOptions::new()
            .write(true)
            .open(&seg1)
            .unwrap()
            .set_len(3)
            .unwrap();

        let config = WalConfig {
            skip_corrupt: true,
            ..WalConfig::default()
        };
        let mut wal = Wal::open(dir.path(), config).unwrap();
        let (jobs, ..) = wal.replay().unwrap();
        let mut ids: Vec<u64> = jobs.keys().copied().collect();
        ids.sort();
        assert_eq!(ids, vec![2, 3]);
        assert!(!seg1.exists(), "truncated segment must be renamed away");
        assert!(
            corrupt_sidecar_path(&seg1).exists(),
            "truncated older segment must be quarantined, not deleted"
        );
        // GC must not choke on the (now untracked) quarantined file.
        wal.gc();
    }

    #[test]
    fn test_replay_skip_corrupt_records_a_segment_it_could_not_set_aside() {
        // A directory at the `.corrupt` path fails the move. Replay still
        // goes on without the segment, so what it held is lost, and
        // `tuber check` must hear of it.
        let dir = tempfile::tempdir().unwrap();
        write_one_record_per_segment(dir.path());
        let seg1 = segment(dir.path(), 1);
        OpenOptions::new()
            .write(true)
            .open(&seg1)
            .unwrap()
            .set_len(3)
            .unwrap();
        fs::create_dir(corrupt_sidecar_path(&seg1)).unwrap();

        let config = WalConfig {
            skip_corrupt: true,
            ..WalConfig::default()
        };
        let mut wal = Wal::open(dir.path(), config).unwrap();
        let (jobs, ..) = wal.replay().unwrap();
        assert!(!jobs.contains_key(&1));
        assert!(seg1.exists(), "left in place");
        let [change] = wal.startup_changes() else {
            panic!("{:?}", wal.startup_changes());
        };
        assert_eq!(change.path, seg1);
        assert_eq!(change.action, ChangeAction::Skipped);
        assert!(change.lost);
    }

    #[test]
    fn test_replay_refuses_unreadable_segment() {
        // A directory where segment 2 should be fails the read, standing in
        // for EIO or a permissions mistake. Neither is a crash artifact, and
        // setting the segment aside would drop records that are fine.
        let dir = tempfile::tempdir().unwrap();
        write_one_record_per_segment(dir.path());
        let seg2 = segment(dir.path(), 2);
        fs::remove_file(&seg2).unwrap();
        fs::create_dir(&seg2).unwrap();

        let mut wal = Wal::open(dir.path(), WalConfig::default()).unwrap();
        let msg = replay_refusal(&mut wal);
        assert!(msg.contains("binlog.000002"), "{msg}");
        assert!(seg2.is_dir(), "segment left as found");
        assert!(!corrupt_sidecar_path(&seg2).exists());
    }

    #[test]
    fn test_replay_returns_bury_order_not_id_order() {
        let dir = tempfile::tempdir().unwrap();
        let mut wal = Wal::open(dir.path(), WalConfig::with_max_file_size(1024 * 1024)).unwrap();

        // Five ready jobs.
        let mut jobs_by_id: HashMap<u64, Job> = HashMap::new();
        for id in 1u64..=5 {
            let mut job = Job::new(
                id,
                10,
                Duration::ZERO,
                Duration::from_secs(60),
                b"body".to_vec(),
                "default".to_string(),
            );
            external_body(&mut job);
            wal.write_put(&mut job).unwrap();
            jobs_by_id.insert(id, job);
        }

        let bury = |wal: &mut Wal, jobs_by_id: &mut HashMap<u64, Job>, id: u64| {
            wal.write_state_change(
                jobs_by_id.get_mut(&id).unwrap(),
                Some(JobState::Buried),
                10,
                Duration::ZERO,
                0,
                StateChangeReason::Bury,
            )
            .unwrap();
        };

        // Bury in an order distinct from id order: 4, 2, 5, 1. Then kick
        // job 2 back to ready and re-bury it — its final position must be
        // its *last* bury, not its first. Job 3 stays ready.
        for id in [4u64, 2, 5, 1] {
            bury(&mut wal, &mut jobs_by_id, id);
        }
        wal.write_state_change(
            jobs_by_id.get_mut(&2).unwrap(),
            Some(JobState::Ready),
            10,
            Duration::ZERO,
            0,
            StateChangeReason::Kick,
        )
        .unwrap();
        bury(&mut wal, &mut jobs_by_id, 2);
        drop(wal);

        let mut wal = Wal::open(dir.path(), WalConfig::with_max_file_size(1024 * 1024)).unwrap();
        let (jobs, ..) = wal.replay().unwrap();
        assert_eq!(jobs.len(), 5);
        assert_eq!(
            bury_order(&jobs),
            vec![4, 5, 1, 2],
            "buried order must follow the last bury event of each job, in WAL order"
        );
    }

    /// The buried jobs a replay returned, in the order they were buried.
    fn bury_order(jobs: &IdMap<u64, Box<Job>>) -> Vec<u64> {
        let buried = jobs.values().filter(|j| j.state == JobState::Buried);
        let mut order: Vec<(u64, u64)> = buried
            .map(|j| (j.bury.as_ref().unwrap().at, j.id))
            .collect();
        order.sort();
        order.into_iter().map(|(_, id)| id).collect()
    }

    /// Compaction rewrites buried jobs in any order, some after jobs buried
    /// later than them, whose own records it hasn't reached. What each was
    /// buried for goes with it.
    #[test]
    fn bury_order_and_reasons_survive_rewritten_jobs() {
        let dir = tempfile::tempdir().unwrap();
        let config = || WalConfig::with_max_file_size(1024 * 1024);
        let mut wal = Wal::open(dir.path(), config()).unwrap();
        let mut jobs: Vec<Job> = (1..=5).map(|id| make_test_job(id, b"")).collect();
        for job in &mut jobs {
            wal.write_put(job).unwrap();
        }
        let buries = [4, 2, 5, 1, 3];
        for (i, &id) in buries.iter().enumerate() {
            let job = &mut jobs[id as usize - 1];
            job.state = JobState::Buried;
            job.bury = Some(Box::new(Bury {
                at: 1_700_000_000_000_000_000 + i as u64,
                reason: (id % 2 == 0).then(|| format!("Err::N{id}").into()),
            }));
            let reason = StateChangeReason::Bury;
            wal.write_state_change(job, Some(JobState::Buried), 10, Duration::ZERO, 0, reason)
                .unwrap();
        }
        for id in [5, 4] {
            wal.write_put(&mut jobs[id - 1]).unwrap();
        }
        drop(wal);
        let check_reasons = |jobs: &IdMap<u64, Box<Job>>| {
            for id in 1..=5 {
                let want = (id % 2 == 0).then(|| format!("Err::N{id}"));
                assert_eq!(jobs[&id].bury_reason(), want.as_deref(), "job {id}");
            }
        };

        let mut wal = Wal::open(dir.path(), config()).unwrap();
        let (mut jobs, ..) = wal.replay().unwrap();
        assert_eq!(bury_order(&jobs), buries);
        check_reasons(&jobs);

        // And again, rewritten from what that replay read.
        for id in [3, 1, 2, 5, 4] {
            wal.write_put(jobs.get_mut(&id).unwrap()).unwrap();
        }
        drop(wal);
        let mut wal = Wal::open(dir.path(), config()).unwrap();
        let (jobs, ..) = wal.replay().unwrap();
        assert_eq!(bury_order(&jobs), buries);
        check_reasons(&jobs);
    }

    /// Up to 0.31.0 a duplicate `idp:` put raised a buried job's priority and
    /// left it buried; now only one whose body can't be read stays so. The
    /// record says buried, but it isn't another bury: the job keeps its place.
    #[test]
    fn raising_a_buried_jobs_priority_is_not_another_bury() {
        let dir = tempfile::tempdir().unwrap();
        let mut wal = Wal::open(dir.path(), WalConfig::default()).unwrap();
        let mut jobs: Vec<Job> = (1..=2).map(|id| make_test_job(id, b"")).collect();
        for job in &mut jobs {
            wal.write_put(job).unwrap();
        }
        let buried = Some(JobState::Buried);
        for (i, job) in jobs.iter_mut().enumerate() {
            job.state = JobState::Buried;
            job.bury = Some(Box::new(Bury {
                at: 1_700_000_000_000_000_000 + i as u64,
                reason: Some("Oops".into()),
            }));
            wal.write_state_change(job, buried, 10, Duration::ZERO, 0, StateChangeReason::Bury)
                .unwrap();
        }
        wal.write_state_change(&mut jobs[0], buried, 5, Duration::ZERO, 0, StateChangeReason::None)
            .unwrap();
        drop(wal);

        let mut wal = Wal::open(dir.path(), WalConfig::default()).unwrap();
        let (jobs, ..) = wal.replay().unwrap();
        assert_eq!(bury_order(&jobs), [1, 2]);
        assert_eq!((jobs[&1].priority, jobs[&1].bury_ct), (5, 1));
        assert_eq!(jobs[&1].bury_reason(), Some("Oops"));
    }

    /// A job's bury is gone once a later record takes it out of that state.
    #[test]
    fn a_kicked_job_replays_without_its_bury() {
        let dir = tempfile::tempdir().unwrap();
        let mut wal = Wal::open(dir.path(), WalConfig::default()).unwrap();
        let mut job = make_test_job(1, b"");
        job.state = JobState::Buried;
        job.bury = Some(Box::new(Bury {
            at: 1_700_000_000_123_456_789,
            reason: Some("KeyError".into()),
        }));
        wal.write_put(&mut job).unwrap();
        (job.state, job.bury) = (JobState::Ready, None);
        wal.write_state_change(
            &mut job,
            Some(JobState::Ready),
            10,
            Duration::ZERO,
            0,
            StateChangeReason::Kick,
        )
        .unwrap();
        drop(wal);
        let mut wal = Wal::open(dir.path(), WalConfig::default()).unwrap();
        let (jobs, ..) = wal.replay().unwrap();
        assert_eq!((jobs[&1].state, &jobs[&1].bury), (JobState::Ready, &None));
    }

    /// After a restart, a job counts as ready from when the WAL says it became
    /// so, or from the restart when it doesn't say.
    #[test]
    fn replay_restores_when_a_job_became_ready() {
        let dir = tempfile::tempdir().unwrap();
        let config = || WalConfig::with_max_file_size(1024 * 1024);
        let now_epoch = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let mut wal = Wal::open(dir.path(), config()).unwrap();
        for id in 1..=8 {
            let ttr = Duration::from_secs(60);
            let mut job = Job::new(id, 10, Duration::ZERO, ttr, Vec::new(), "t".to_string());
            external_body(&mut job);
            job.created_at_epoch = now_epoch - 1000;
            match id {
                // Rewritten by compaction after a reserve.
                6 => job.reserve_ct = 1,
                // Its delay ended while the server was down.
                7 => (job.state, job.delay) = (JobState::Delayed, Duration::from_secs(60)),
                _ => {}
            }
            wal.write_put(&mut job).unwrap();
        }
        drop(wal);

        let change = |job_id, state, reason, ago| {
            serialize_state_change(
                &StateChange {
                    job_id,
                    new_state: Some(state),
                    reason,
                    change_epoch_secs: if ago == 0 { 0 } else { now_epoch - ago },
                    ..StateChange::default()
                },
                WAL_VERSION,
            )
        };
        use JobState::{Buried, Ready, Reserved};
        use StateChangeReason as Why;
        let records = [
            // 1 has been ready since its put.
            change(2, Reserved, Why::Reserve, 600),
            change(2, Ready, Why::Release, 500),
            // 3 was reserved when the server stopped.
            change(3, Reserved, Why::Reserve, 400),
            change(4, Reserved, Why::Reserve, 600),
            change(4, Buried, Why::Bury, 500),
            change(4, Ready, Why::Kick, 300),
            // A duplicate `idp:` put raised 4's priority, and 8's.
            change(4, Ready, Why::None, 10),
            change(8, Ready, Why::None, 10),
            // A pre-v7 record, with no time.
            change(5, Ready, Why::Release, 0),
        ];
        let segment = fs::read_dir(dir.path())
            .unwrap()
            .filter_map(|e| e.ok())
            .find(|e| e.file_name().to_string_lossy().starts_with(FILE_PREFIX))
            .unwrap();
        let mut f = OpenOptions::new().append(true).open(segment.path()).unwrap();
        f.write_all(&records.concat()).unwrap();

        let mut wal = Wal::open(dir.path(), config()).unwrap();
        let (jobs, ..) = wal.replay().unwrap();
        let now = Instant::now();
        for (id, ready_for) in [(1, 1000), (2, 500), (3, 0), (4, 300), (5, 0), (6, 0), (7, 0), (8, 1000)] {
            let secs = now.duration_since(jobs[&id].state_since).as_secs();
            assert!((ready_for..=ready_for + 2).contains(&secs), "job {id}: {secs} s");
        }
    }

    #[test]
    fn test_state_change_to_delayed_replays_remaining_delay() {
        let dir = tempfile::tempdir().unwrap();
        let dir_path = dir.path();

        // Two ready jobs on disk.
        {
            let mut wal = Wal::open(dir_path, WalConfig::with_max_file_size(1024 * 1024)).unwrap();
            for id in [1u64, 2] {
                let mut job = Job::new(
                    id,
                    10,
                    Duration::ZERO,
                    Duration::from_secs(60),
                    b"body".to_vec(),
                    "default".to_string(),
                );
                external_body(&mut job);
                wal.write_put(&mut job).unwrap();
            }
        }

        // Hand-craft two release-to-delayed records so we control change_epoch
        // (the live API always stamps `now`). Job 1: delay started 2h ago with a
        // 1h delay ⇒ already expired. Job 2: pre-v7 record (epoch 0) ⇒ replays
        // the full delay.
        let now_epoch = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let one_hour_nanos = Duration::from_secs(3600).as_nanos() as u64;
        let expired = serialize_state_change(
            &StateChange {
                job_id: 1,
                new_state: Some(JobState::Delayed),
                new_priority: 10,
                new_delay_nanos: one_hour_nanos,
                reason: StateChangeReason::Release,
                change_epoch_secs: now_epoch - 7200,
                ..StateChange::default()
            },
            WAL_VERSION,
        );
        let no_ts = serialize_state_change(
            &StateChange {
                job_id: 2,
                new_state: Some(JobState::Delayed),
                new_priority: 10,
                new_delay_nanos: one_hour_nanos,
                reason: StateChangeReason::Release,
                ..StateChange::default()
            },
            WAL_VERSION,
        );

        let wal_file = fs::read_dir(dir_path)
            .unwrap()
            .filter_map(|e| e.ok())
            .find(|e| e.file_name().to_string_lossy().starts_with(FILE_PREFIX))
            .unwrap();
        {
            let mut f = OpenOptions::new().append(true).open(wal_file.path()).unwrap();
            f.write_all(&expired).unwrap();
            f.write_all(&no_ts).unwrap();
        }

        let mut wal = Wal::open(dir_path, WalConfig::with_max_file_size(1024 * 1024)).unwrap();
        let (jobs, ..) = wal.replay().unwrap();

        let j1 = jobs.get(&1).unwrap();
        assert_eq!(j1.state, JobState::Delayed);
        assert!(
            j1.deadline_at.unwrap() <= Instant::now(),
            "expired release-delay must replay ready-soon, not the full hour"
        );

        let j2 = jobs.get(&2).unwrap();
        assert_eq!(j2.state, JobState::Delayed);
        assert!(
            j2.deadline_at.unwrap() > Instant::now() + Duration::from_secs(1800),
            "pre-v7 record must fall back to the full delay"
        );
    }

    #[test]
    fn test_replay_skips_file_with_bad_header() {
        let dir = tempfile::tempdir().unwrap();
        let dir_path = dir.path();

        // Write one valid job
        {
            let mut wal = Wal::open(dir_path, WalConfig::with_max_file_size(1024 * 1024)).unwrap();
            let mut job1 = Job::new(
                1,
                10,
                Duration::ZERO,
                Duration::from_secs(60),
                b"body1".to_vec(),
                "default".to_string(),
            );
            external_body(&mut job1);
            wal.write_put(&mut job1).unwrap();
        }

        // Overwrite the WAL file header with garbage
        let wal_file = fs::read_dir(dir_path)
            .unwrap()
            .filter_map(|e| e.ok())
            .find(|e| e.file_name().to_string_lossy().starts_with(FILE_PREFIX))
            .unwrap();
        {
            let mut data = fs::read(wal_file.path()).unwrap();
            data[0..4].copy_from_slice(b"BAAD");
            fs::write(wal_file.path(), &data).unwrap();
        }

        // Replay should skip the bad file, recover nothing
        let mut wal = Wal::open(dir_path, WalConfig::with_max_file_size(1024 * 1024)).unwrap();
        let (jobs, ..) = wal.replay().unwrap();
        assert!(jobs.is_empty());
    }

    #[test]
    fn test_replay_truncated_record_mid_job() {
        let dir = tempfile::tempdir().unwrap();
        let dir_path = dir.path();

        // Write two jobs
        {
            let mut wal = Wal::open(dir_path, WalConfig::with_max_file_size(1024 * 1024)).unwrap();
            let mut job1 = Job::new(
                1,
                10,
                Duration::ZERO,
                Duration::from_secs(60),
                b"body1".to_vec(),
                "default".to_string(),
            );
            external_body(&mut job1);
            wal.write_put(&mut job1).unwrap();
            let mut job2 = Job::new(
                2,
                20,
                Duration::ZERO,
                Duration::from_secs(60),
                b"body2".to_vec(),
                "default".to_string(),
            );
            external_body(&mut job2);
            wal.write_put(&mut job2).unwrap();
        }

        // Truncate file to cut off the second job mid-record
        let wal_file = fs::read_dir(dir_path)
            .unwrap()
            .filter_map(|e| e.ok())
            .find(|e| e.file_name().to_string_lossy().starts_with(FILE_PREFIX))
            .unwrap();
        {
            let data = fs::read(wal_file.path()).unwrap();
            // Keep header + first job + a few bytes of the second
            let truncated_len = data.len() - 10;
            fs::write(wal_file.path(), &data[..truncated_len]).unwrap();
        }

        // Should recover job 1 only
        let mut wal = Wal::open(dir_path, WalConfig::with_max_file_size(1024 * 1024)).unwrap();
        let (jobs, next_id, ..) = wal.replay().unwrap();
        assert_eq!(jobs.len(), 1);
        assert!(jobs.contains_key(&1));
        assert!(next_id >= 2);
    }

    #[test]
    fn test_file_count_and_total_disk_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let dir_path = dir.path();

        let mut wal = Wal::open(dir_path, WalConfig::with_max_file_size(1024 * 1024)).unwrap();

        // Before any writes, no files
        assert_eq!(wal.file_count(), 0);
        assert_eq!(wal.total_disk_bytes(), 0);

        // Write a job — triggers file creation
        let mut job1 = Job::new(
            1,
            10,
            Duration::ZERO,
            Duration::from_secs(60),
            b"body1".to_vec(),
            "default".to_string(),
        );
        external_body(&mut job1);
        wal.write_put(&mut job1).unwrap();

        assert_eq!(wal.file_count(), 1);
        assert!(
            wal.total_disk_bytes() > 0,
            "should have bytes after a write"
        );

        let bytes_after_one = wal.total_disk_bytes();

        // Write another job — same file
        let mut job2 = Job::new(
            2,
            20,
            Duration::ZERO,
            Duration::from_secs(60),
            b"body2".to_vec(),
            "default".to_string(),
        );
        external_body(&mut job2);
        wal.write_put(&mut job2).unwrap();

        assert_eq!(wal.file_count(), 1);
        assert!(
            wal.total_disk_bytes() > bytes_after_one,
            "total bytes should increase after second write"
        );
    }

    #[test]
    fn test_file_count_after_rotation() {
        let dir = tempfile::tempdir().unwrap();
        let dir_path = dir.path();

        // Very small max file size to force rotation
        let mut wal = Wal::open(dir_path, WalConfig::with_max_file_size(64)).unwrap();

        let mut job1 = Job::new(
            1,
            10,
            Duration::ZERO,
            Duration::from_secs(60),
            b"body1".to_vec(),
            "default".to_string(),
        );
        external_body(&mut job1);
        wal.write_put(&mut job1).unwrap();

        let mut job2 = Job::new(
            2,
            20,
            Duration::ZERO,
            Duration::from_secs(60),
            b"body2".to_vec(),
            "default".to_string(),
        );
        external_body(&mut job2);
        wal.write_put(&mut job2).unwrap();

        assert!(
            wal.file_count() >= 2,
            "should have multiple files after rotation, got {}",
            wal.file_count()
        );

        // total_disk_bytes should cover all files
        let total = wal.total_disk_bytes();
        assert!(total > 0);
    }

    #[test]
    fn test_wal_write_and_replay() {
        let dir = tempfile::tempdir().unwrap();
        let dir_path = dir.path();

        // Write some records
        {
            let mut wal = Wal::open(dir_path, WalConfig::with_max_file_size(1024 * 1024)).unwrap();

            let mut job1 = Job::new(
                1,
                10,
                Duration::ZERO,
                Duration::from_secs(60),
                b"body1".to_vec(),
                "default".to_string(),
            );
            external_body(&mut job1);
            wal.write_put(&mut job1).unwrap();

            let mut job2 = Job::new(
                2,
                20,
                Duration::from_secs(10),
                Duration::from_secs(60),
                b"body2".to_vec(),
                "other".to_string(),
            );
            external_body(&mut job2);
            wal.write_put(&mut job2).unwrap();

            // Delete job 1
            wal.write_state_change(
                &mut job1,
                None,
                0,
                Duration::ZERO,
                0,
                StateChangeReason::None,
            )
            .unwrap();
        }

        // Replay
        {
            let mut wal = Wal::open(dir_path, WalConfig::with_max_file_size(1024 * 1024)).unwrap();
            let (jobs, next_id, ..) = wal.replay().unwrap();

            // Job 1 was deleted
            assert!(!jobs.contains_key(&1));
            // Job 2 should exist
            assert!(jobs.contains_key(&2));
            let j2 = &jobs[&2];
            assert_eq!(j2.priority, 20);
            assert!(matches!(&j2.body, BodyRef::External(..)));
            assert_eq!(j2.tube_name.as_ref(), "other");
            assert_eq!(j2.state, JobState::Delayed);
            assert!(next_id >= 3);
        }
    }

    #[test]
    fn test_compaction_target_none_when_single_file() {
        let dir = tempfile::tempdir().unwrap();
        let mut wal = Wal::open(dir.path(), WalConfig::with_max_file_size(1024 * 1024)).unwrap();

        let mut job = Job::new(
            1,
            10,
            Duration::ZERO,
            Duration::from_secs(60),
            b"body".to_vec(),
            "default".to_string(),
        );
        external_body(&mut job);
        wal.write_put(&mut job).unwrap();

        // Only one file — no compaction target
        assert!(wal.compaction_target().is_none());
    }

    #[test]
    fn test_compaction_target_none_when_low_waste() {
        let dir = tempfile::tempdir().unwrap();
        // Use a large file size so all jobs fit in two files with low waste
        let mut wal = Wal::open(dir.path(), WalConfig::with_max_file_size(4096)).unwrap();

        // Write jobs that span exactly 2 files
        for i in 1..=50 {
            let mut job = Job::new(
                i,
                10,
                Duration::ZERO,
                Duration::from_secs(60),
                b"body".to_vec(),
                "default".to_string(),
            );
            external_body(&mut job);
            wal.write_put(&mut job).unwrap();
        }

        assert!(wal.file_count() > 1, "should have multiple files");
        // All jobs alive — alive_bytes is substantial relative to total space,
        // so waste / live_bytes < 2 and no compaction should trigger
        assert!(
            wal.compaction_target().is_none(),
            "should not trigger compaction when all jobs are alive"
        );
    }

    #[test]
    fn test_compaction_target_some_when_high_waste() {
        let dir = tempfile::tempdir().unwrap();
        // Small file size to force many files
        let mut wal = Wal::open(dir.path(), WalConfig::with_max_file_size(128)).unwrap();

        // Write many jobs then delete them all except one
        let mut jobs: Vec<Job> = Vec::new();
        for i in 1..=20 {
            let mut job = Job::new(
                i,
                10,
                Duration::ZERO,
                Duration::from_secs(60),
                b"body".to_vec(),
                "default".to_string(),
            );
            external_body(&mut job);
            wal.write_put(&mut job).unwrap();
            jobs.push(job);
        }

        assert!(wal.file_count() > 1, "should have multiple files");

        // Delete all but the last job
        for job in jobs.iter_mut().take(19) {
            wal.write_state_change(job, None, 0, Duration::ZERO, 0, StateChangeReason::None)
                .unwrap();
        }

        // Now most files have dead data — waste ratio should be high
        let target = wal.compaction_target();
        assert!(
            target.is_some(),
            "should have a compaction target with high waste"
        );
        let (seq, count) = target.unwrap();
        assert_eq!(seq, wal.oldest_seq());
        assert!(count >= 2, "ratio should be >= 2, got {}", count);
    }

    #[test]
    fn test_gc_after_all_refs_removed() {
        let dir = tempfile::tempdir().unwrap();
        // Very small file size to force each job into its own file
        let mut wal = Wal::open(dir.path(), WalConfig::with_max_file_size(64)).unwrap();

        let mut job1 = Job::new(
            1,
            10,
            Duration::ZERO,
            Duration::from_secs(60),
            b"body1".to_vec(),
            "default".to_string(),
        );
        external_body(&mut job1);
        wal.write_put(&mut job1).unwrap();

        let mut job2 = Job::new(
            2,
            10,
            Duration::ZERO,
            Duration::from_secs(60),
            b"body2".to_vec(),
            "default".to_string(),
        );
        external_body(&mut job2);
        wal.write_put(&mut job2).unwrap();

        let mut job3 = Job::new(
            3,
            10,
            Duration::ZERO,
            Duration::from_secs(60),
            b"body3".to_vec(),
            "default".to_string(),
        );
        external_body(&mut job3);
        wal.write_put(&mut job3).unwrap();

        let count_before_gc = wal.file_count();
        assert!(count_before_gc > 1, "should have multiple files");

        // Delete all jobs so all files become reclaimable except current
        wal.write_state_change(
            &mut job1,
            None,
            0,
            Duration::ZERO,
            0,
            StateChangeReason::None,
        )
        .unwrap();
        wal.write_state_change(
            &mut job2,
            None,
            0,
            Duration::ZERO,
            0,
            StateChangeReason::None,
        )
        .unwrap();
        wal.write_state_change(
            &mut job3,
            None,
            0,
            Duration::ZERO,
            0,
            StateChangeReason::None,
        )
        .unwrap();

        // GC only unlinks once the superseding delete records are durable.
        wal.sync().unwrap();
        wal.gc();
        assert!(
            wal.file_count() < count_before_gc,
            "gc should remove files with 0 refs: before={}, after={}",
            count_before_gc,
            wal.file_count()
        );
    }

    fn deleted_job(wal: &mut Wal, id: u64) {
        let mut job = make_test_job(id, b"body");
        external_body(&mut job);
        wal.write_put(&mut job).unwrap();
        let reason = StateChangeReason::None;
        (wal.write_state_change(&mut job, None, 0, Duration::ZERO, 0, reason)).unwrap();
    }

    /// A standby's manifest names only fsynced bytes: a new segment's
    /// opening records until a sync, then as far as the sync reached, and a
    /// sealed one whole.
    #[test]
    fn test_durable_segments_name_only_fsynced_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let mut wal = Wal::open(dir.path(), WalConfig::with_max_file_size(300)).unwrap();
        let on_disk = |seq| fs::metadata(segment_path(dir.path(), seq)).unwrap().len();
        let mut job = make_test_job(1, b"body");
        external_body(&mut job);
        wal.write_put(&mut job).unwrap();
        let [first] = wal.durable_segments()[..] else {
            panic!("one segment")
        };
        assert!(first.len >= HEADER_SIZE as u64);
        let unsynced = wal.files[0].bytes_written as u64;
        assert!(first.len < unsynced, "the put isn't synced");

        wal.sync().unwrap();
        assert_eq!(wal.durable_segments()[0].len, on_disk(first.seq));
        while wal.file_count() < 3 {
            deleted_job(&mut wal, 2);
        }
        let segments = wal.durable_segments();
        for sealed in &segments[..2] {
            assert_eq!(sealed.len, on_disk(sealed.seq), "rotation fsyncs it whole");
        }
        let newest = segments[2];
        assert!(newest.len <= wal.files[2].bytes_written as u64);
        wal.sync().unwrap();
        assert_eq!(wal.durable_segments()[2].len, on_disk(newest.seq));
    }

    /// GC gives a standby's sender each segment before removing it, so one
    /// whose standby doesn't have it whole can still send it.
    #[test]
    fn test_gc_hands_each_segment_it_removes_to_a_standby() {
        let dir = tempfile::tempdir().unwrap();
        let mut wal = Wal::open(dir.path(), WalConfig::with_max_file_size(64)).unwrap();
        let hub = crate::mirror::Hub::new();
        let tap = hub.tap();
        wal.set_mirror(Arc::clone(&hub));
        for id in 1..=3 {
            deleted_job(&mut wal, id);
        }
        wal.sync().unwrap();
        let read = |seq| fs::read(segment_path(dir.path(), seq)).unwrap();
        let before: HashMap<u64, (u64, Vec<u8>)> = (wal.durable_segments().iter())
            .map(|d| (d.seq, (d.len, read(d.seq))))
            .collect();
        wal.gc();
        let removed = tap.take_removed();
        assert!(!removed.is_empty());
        for r in removed {
            assert_eq!(r.store, crate::mirror::Store::Wal);
            assert!(!segment_path(dir.path(), r.seq).exists());
            let (len, bytes) = &before[&r.seq];
            assert_eq!(r.len, *len);
            let mut read = vec![0; r.len as usize];
            std::os::unix::fs::FileExt::read_exact_at(&*r.file, &mut read, 0).unwrap();
            assert_eq!(&read, bytes);
        }
    }

    /// GC must not unlink a file whose superseding records (compaction
    /// migrations, deletes) are still buffered. Regression test: gc() ran
    /// at tick start, before the tick's migration writes were fsynced —
    /// power loss in that window destroyed the only durable copy of
    /// migrated jobs.
    #[test]
    fn test_gc_waits_for_sync_of_superseding_records() {
        let dir = tempfile::tempdir().unwrap();
        // Tiny file size: every record rotates into its own file.
        let mut wal = Wal::open(dir.path(), WalConfig::with_max_file_size(64)).unwrap();

        let mut job1 = Job::new(
            1,
            10,
            Duration::ZERO,
            Duration::from_secs(60),
            b"body1".to_vec(),
            "default".to_string(),
        );
        external_body(&mut job1);
        wal.write_put(&mut job1).unwrap();

        let mut job2 = Job::new(
            2,
            10,
            Duration::ZERO,
            Duration::from_secs(60),
            b"body2".to_vec(),
            "default".to_string(),
        );
        external_body(&mut job2);
        wal.write_put(&mut job2).unwrap();
        wal.sync().unwrap();

        assert!(wal.file_count() > 1, "need a sealed file to GC");

        // Compaction-style migration: rewrite job1 into the current file.
        // Its old file's refs drop to zero, but the migration record is
        // only buffered.
        wal.write_put(&mut job1).unwrap();
        assert_eq!(
            wal.files.front().unwrap().refs,
            0,
            "old file fully superseded by the migration"
        );

        let count_before_gc = wal.file_count();
        wal.gc();
        assert_eq!(
            wal.file_count(),
            count_before_gc,
            "gc must not unlink a file whose superseding record is unsynced"
        );

        wal.sync().unwrap();
        wal.gc();
        assert!(
            wal.file_count() < count_before_gc,
            "after sync the superseded file is reclaimable: before={}, after={}",
            count_before_gc,
            wal.file_count()
        );
    }

    #[test]
    fn test_compaction_end_to_end() {
        let dir = tempfile::tempdir().unwrap();
        let mut wal = Wal::open(dir.path(), WalConfig::with_max_file_size(128)).unwrap();

        // Create jobs spanning multiple files
        let mut jobs: Vec<Job> = Vec::new();
        for i in 1..=20 {
            let mut job = Job::new(
                i,
                10,
                Duration::ZERO,
                Duration::from_secs(60),
                b"data".to_vec(),
                "default".to_string(),
            );
            external_body(&mut job);
            wal.write_put(&mut job).unwrap();
            jobs.push(job);
        }

        let files_before = wal.file_count();

        // Delete most jobs (keep only job 20 in the last file)
        for job in jobs.iter_mut().take(19) {
            wal.write_state_change(job, None, 0, Duration::ZERO, 0, StateChangeReason::None)
                .unwrap();
        }

        // Run gc — should remove leading files with 0 refs
        wal.maintain();
        let files_after = wal.file_count();
        assert!(
            files_after <= files_before,
            "gc should remove files: before={}, after={}",
            files_before,
            files_after
        );

        // The remaining live job (20) may still pin one old file.
        // Simulate compaction: re-write job 20 to move it to the current file.
        let job20 = &mut jobs[19];
        if let Some(old_seq) = job20.wal_seq() {
            let current_seq = wal.current_seq();
            if old_seq != current_seq {
                // Re-write to current file (this is what the server does)
                external_body(job20);
                wal.write_put(job20).unwrap();
                wal.record_migration();
                wal.maintain(); // gc again
                // Should have fewer files now
                assert!(
                    wal.file_count() < files_before,
                    "compaction should reduce file count"
                );
            }
        }
    }

    #[test]
    fn test_state_change_does_not_lose_job_after_gc() {
        let dir = tempfile::tempdir().unwrap();

        // Use a tiny max file size so the put and state change land in different files
        {
            let mut wal = Wal::open(dir.path(), WalConfig::with_max_file_size(64)).unwrap();

            let mut job = Job::new(
                1,
                10,
                Duration::ZERO,
                Duration::from_secs(60),
                b"important-data".to_vec(),
                "default".to_string(),
            );
            external_body(&mut job);
            wal.write_put(&mut job).unwrap();

            // State change goes to a new file due to small max_file_size
            let pri = job.priority;
            wal.write_state_change(
                &mut job,
                Some(JobState::Buried),
                pri,
                Duration::ZERO,
                0,
                StateChangeReason::Bury,
            )
            .unwrap();

            assert!(
                wal.file_count() >= 2,
                "expected multiple WAL files, got {}",
                wal.file_count()
            );

            // GC should NOT remove the file containing the FullJob
            wal.gc();
            assert!(
                wal.file_count() >= 2,
                "GC must not delete the FullJob's file"
            );
        }

        // Reopen and replay — job must survive
        {
            let mut wal = Wal::open(dir.path(), WalConfig::with_max_file_size(64)).unwrap();
            let (jobs, ..) = wal.replay().unwrap();

            assert!(jobs.contains_key(&1), "job 1 must survive replay after GC");
            let job = jobs.get(&1).unwrap();
            assert_eq!(job.state, JobState::Buried);
            assert!(matches!(&job.body, BodyRef::External(..)));
        }
    }

    #[test]
    fn test_compaction_migration_does_not_leak_reserved_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let mut wal = Wal::open(dir.path(), WalConfig::with_max_file_size(512)).unwrap();

        let mut job = Job::new(
            1,
            10,
            Duration::ZERO,
            Duration::from_secs(60),
            b"hello".to_vec(),
            "default".to_string(),
        );

        // Initial put — should add one reservation
        external_body(&mut job);
        wal.write_put(&mut job).unwrap();
        let after_put = wal.reserved_bytes;
        assert_eq!(after_put, STATE_CHANGE_RECORD_SIZE as u64);

        // Simulate compaction migration — should NOT add another reservation
        external_body(&mut job);
        wal.write_put(&mut job).unwrap();
        assert_eq!(
            wal.reserved_bytes, after_put,
            "compaction migration must not increase reserved_bytes"
        );

        // A third migration — still no increase
        external_body(&mut job);
        wal.write_put(&mut job).unwrap();
        assert_eq!(
            wal.reserved_bytes, after_put,
            "repeated migrations must not leak reserved_bytes"
        );

        // State change (delete) should consume the single reservation
        wal.write_state_change(
            &mut job,
            None,
            10,
            Duration::ZERO,
            0,
            StateChangeReason::None,
        )
        .unwrap();
        assert_eq!(wal.reserved_bytes, 0, "delete should consume reservation");
    }

    #[test]
    fn test_reserve_put_rejects_oversized_record() {
        let dir = tempfile::tempdir().unwrap();
        let wal = Wal::open(dir.path(), WalConfig::with_max_file_size(512)).unwrap();

        // A record that fits
        assert!(wal.reserve_put(100));

        // A record larger than max_file_size
        assert!(!wal.reserve_put(1024));
    }

    #[test]
    fn test_replay_restores_counters_from_reason() {
        // Verifies that state change reason bytes allow replay to reconstruct
        // per-job counters. Simulates: put → reserve → release → reserve →
        // timeout → reserve → bury → kick → bury (final state: Buried).
        let dir = tempfile::tempdir().unwrap();
        let dir_path = dir.path();

        {
            let mut wal = Wal::open(dir_path, WalConfig::with_max_file_size(1024 * 1024)).unwrap();

            let mut job = Job::new(
                1,
                10,
                Duration::ZERO,
                Duration::from_secs(60),
                b"test-body".to_vec(),
                "default".to_string(),
            );
            external_body(&mut job);
            wal.write_put(&mut job).unwrap();

            // reserve #1
            job.reserve_ct += 1;
            wal.write_state_change(
                &mut job,
                Some(JobState::Reserved),
                10,
                Duration::ZERO,
                0,
                StateChangeReason::Reserve,
            )
            .unwrap();
            // release #1
            job.release_ct += 1;
            wal.write_state_change(
                &mut job,
                Some(JobState::Ready),
                10,
                Duration::ZERO,
                0,
                StateChangeReason::Release,
            )
            .unwrap();
            // reserve #2
            job.reserve_ct += 1;
            wal.write_state_change(
                &mut job,
                Some(JobState::Reserved),
                10,
                Duration::ZERO,
                0,
                StateChangeReason::Reserve,
            )
            .unwrap();
            // timeout #1
            job.timeout_ct += 1;
            wal.write_state_change(
                &mut job,
                Some(JobState::Ready),
                10,
                Duration::ZERO,
                0,
                StateChangeReason::Timeout,
            )
            .unwrap();
            // reserve #3, lost to a disconnect
            for (state, reason) in [
                (JobState::Reserved, StateChangeReason::Reserve),
                (JobState::Ready, StateChangeReason::Disconnect),
            ] {
                wal.write_state_change(&mut job, Some(state), 10, Duration::ZERO, 0, reason)
                    .unwrap();
            }
            // reserve #4
            job.reserve_ct += 1;
            wal.write_state_change(
                &mut job,
                Some(JobState::Reserved),
                10,
                Duration::ZERO,
                0,
                StateChangeReason::Reserve,
            )
            .unwrap();
            // bury #1
            job.bury_ct += 1;
            wal.write_state_change(
                &mut job,
                Some(JobState::Buried),
                10,
                Duration::ZERO,
                0,
                StateChangeReason::Bury,
            )
            .unwrap();
            // kick #1
            job.kick_ct += 1;
            wal.write_state_change(
                &mut job,
                Some(JobState::Ready),
                10,
                Duration::ZERO,
                0,
                StateChangeReason::Kick,
            )
            .unwrap();
            // reserve #5 (to bury again)
            job.reserve_ct += 1;
            wal.write_state_change(
                &mut job,
                Some(JobState::Reserved),
                10,
                Duration::ZERO,
                0,
                StateChangeReason::Reserve,
            )
            .unwrap();
            // bury #2
            job.bury_ct += 1;
            wal.write_state_change(
                &mut job,
                Some(JobState::Buried),
                10,
                Duration::ZERO,
                0,
                StateChangeReason::Bury,
            )
            .unwrap();
        }

        // Replay and verify all counters
        {
            let mut wal = Wal::open(dir_path, WalConfig::with_max_file_size(1024 * 1024)).unwrap();
            let (jobs, ..) = wal.replay().unwrap();

            let job = jobs.get(&1).expect("job 1 should exist after replay");
            assert_eq!(job.state, JobState::Buried);
            assert_eq!(job.reserve_ct, 5, "reserve_ct: 5 reserves");
            assert_eq!(job.release_ct, 1, "release_ct: 1 release");
            assert_eq!(job.timeout_ct, 1, "timeout_ct: 1 timeout");
            assert_eq!(job.disconnect_ct, 1, "disconnect_ct: 1 disconnect");
            assert_eq!(job.bury_ct, 2, "bury_ct: 2 buries");
            assert_eq!(job.kick_ct, 1, "kick_ct: 1 kick");
        }
    }

    /// A job's losses in a row are counted from its state changes, and kept in
    /// the record compaction rewrites it in. One too many buries it, counting
    /// as a bury too, and a kick starts again from none.
    #[test]
    fn replay_counts_a_job_s_losses_in_a_row() {
        let dir = tempfile::tempdir().unwrap();
        let config = || WalConfig::with_max_file_size(1024 * 1024);
        let change = |wal: &mut Wal, job: &mut Job, state, reason| {
            wal.write_state_change(job, Some(state), 10, Duration::ZERO, 0, reason)
                .unwrap();
        };
        let mut wal = Wal::open(dir.path(), config()).unwrap();
        let mut job = make_test_job(1, b"");
        (job.timeout_ct, job.disconnect_ct, job.loss_streak) = (0, 0, 0);
        wal.write_put(&mut job).unwrap();
        for (state, reason) in [
            (JobState::Ready, StateChangeReason::Timeout),
            (JobState::Ready, StateChangeReason::Release),
            (JobState::Ready, StateChangeReason::Timeout),
            (JobState::Delayed, StateChangeReason::Disconnect),
            (JobState::Buried, StateChangeReason::Timeout),
        ] {
            change(&mut wal, &mut job, state, reason);
        }
        drop(wal);

        for _ in 0..2 {
            let mut wal = Wal::open(dir.path(), config()).unwrap();
            let (mut jobs, ..) = wal.replay().unwrap();
            let job = jobs.get_mut(&1).unwrap();
            assert_eq!(job.state, JobState::Buried);
            assert_eq!((job.timeout_ct, job.disconnect_ct), (3, 1));
            assert_eq!((job.loss_streak, job.bury_ct), (3, 1));
            wal.write_put(job).unwrap();
        }

        let mut wal = Wal::open(dir.path(), config()).unwrap();
        let (mut jobs, ..) = wal.replay().unwrap();
        let job = jobs.get_mut(&1).unwrap();
        change(&mut wal, job, JobState::Ready, StateChangeReason::Kick);
        drop(wal);
        let mut wal = Wal::open(dir.path(), config()).unwrap();
        let (jobs, ..) = wal.replay().unwrap();
        assert_eq!(jobs[&1].loss_streak, 0);
    }

    /// Before v10 a lost job just went back to ready, so an upgrade doesn't
    /// count those losses: a job with several would be buried at its next.
    #[test]
    fn losses_before_v10_don_t_count_towards_a_streak() {
        let dir = tempfile::tempdir().unwrap();
        let config = || WalConfig::with_max_file_size(1024 * 1024);
        let lose = |wal: &mut Wal, job: &mut Job| {
            let (state, reason) = (JobState::Ready, StateChangeReason::Timeout);
            wal.write_state_change(job, Some(state), 10, Duration::ZERO, 0, reason)
                .unwrap();
        };
        let mut wal = Wal::open(dir.path(), config()).unwrap();
        let mut job = make_test_job(1, b"");
        (job.timeout_ct, job.loss_streak) = (0, 0);
        wal.write_put(&mut job).unwrap();
        for _ in 0..6 {
            lose(&mut wal, &mut job);
        }
        drop(wal);
        let segment = dir.path().join("binlog.000001");
        let mut bytes = std::fs::read(&segment).unwrap();
        bytes[4..8].copy_from_slice(&9u32.to_le_bytes());
        std::fs::write(&segment, bytes).unwrap();

        // Two more, in this version's segment.
        let mut wal = Wal::open(dir.path(), config()).unwrap();
        let (mut jobs, ..) = wal.replay().unwrap();
        let job = jobs.get_mut(&1).unwrap();
        assert_eq!((job.timeout_ct, job.loss_streak), (6, 0));
        lose(&mut wal, job);
        lose(&mut wal, job);
        drop(wal);

        let mut wal = Wal::open(dir.path(), config()).unwrap();
        let (jobs, ..) = wal.replay().unwrap();
        assert_eq!((jobs[&1].timeout_ct, jobs[&1].loss_streak), (8, 2));
    }

    #[test]
    fn test_replay_v3_state_change_no_counter_update() {
        // Verify that v3 StateChange records (payload_len=21, no reason byte)
        // are still readable — counters just stay at 0 (backward compatible).
        let v3_record = {
            // Manually build a v3 state change record (payload_len=21, no reason byte)
            let mut record = Vec::new();
            record.push(RECORD_TYPE_STATE_CHANGE);
            record.extend_from_slice(&1u64.to_le_bytes()); // job_id
            record.extend_from_slice(&STATE_CHANGE_PAYLOAD_LEN_V3.to_le_bytes());
            record.push(state_to_u8(JobState::Buried)); // state
            record.extend_from_slice(&10u32.to_le_bytes()); // priority
            record.extend_from_slice(&0u64.to_le_bytes()); // delay_nanos
            record.extend_from_slice(&0u64.to_le_bytes()); // expiry_epoch_secs
            let crc = crc32fast::hash(&record);
            record.extend_from_slice(&crc.to_le_bytes());
            record
        };
        assert_eq!(v3_record.len(), 38); // old size

        let (rec, consumed) = deserialize_record(&v3_record, WAL_VERSION).unwrap();
        assert_eq!(consumed, 38);
        if let WalRecord::StateChange(StateChange {
            reason, new_state, ..
        }) = rec
        {
            assert_eq!(reason, StateChangeReason::None);
            assert_eq!(new_state, Some(JobState::Buried));
        } else {
            panic!("expected StateChange");
        }
    }

    // --- Sync-mode / buffering tests ---

    fn config_with_interval(max: usize, interval: Duration) -> WalConfig {
        WalConfig {
            max_file_size: Some(max),
            sync_interval: interval,
            ..WalConfig::default()
        }
    }

    #[test]
    fn test_writes_set_dirty_and_sync_clears_it() {
        // Group commit invariant: writes buffer + set dirty; explicit
        // sync() does the fsync and clears dirty. Multiple writes between
        // syncs share a single fsync.
        let dir = tempfile::tempdir().unwrap();
        let mut wal = Wal::open(
            dir.path(),
            config_with_interval(1024 * 1024, Duration::ZERO),
        )
        .unwrap();

        assert!(!wal.is_dirty(), "fresh WAL is clean");
        let baseline = wal.sync_count();

        let mut job1 = Job::new(
            1,
            10,
            Duration::ZERO,
            Duration::from_secs(60),
            b"a".to_vec(),
            "default".to_string(),
        );
        external_body(&mut job1);
        wal.write_put(&mut job1).unwrap();
        let mut job2 = Job::new(
            2,
            10,
            Duration::ZERO,
            Duration::from_secs(60),
            b"b".to_vec(),
            "default".to_string(),
        );
        external_body(&mut job2);
        wal.write_put(&mut job2).unwrap();
        wal.write_state_change(
            &mut job1,
            None,
            10,
            Duration::ZERO,
            0,
            StateChangeReason::None,
        )
        .unwrap();

        // Writes do not fsync — dirty flag is the only signal.
        assert!(wal.is_dirty(), "writes must mark WAL dirty");
        assert_eq!(
            wal.sync_count() - baseline,
            0,
            "writes must not trigger fsync"
        );

        // One sync covers all three writes.
        wal.sync().unwrap();
        assert!(!wal.is_dirty(), "sync() clears dirty");
        assert_eq!(
            wal.sync_count() - baseline,
            1,
            "one sync covers the whole batch"
        );

        // Calling sync() when clean is a no-op.
        wal.sync().unwrap();
        assert_eq!(
            wal.sync_count() - baseline,
            1,
            "sync() on clean WAL must not fsync"
        );
    }

    #[test]
    fn test_maintain_no_longer_fsyncs() {
        // Tick-driven sync moved to the engine; maintain() just runs GC and
        // flushes the BufWriter. Keep this test as a regression guard so
        // future refactors don't accidentally re-introduce a fsync here.
        let dir = tempfile::tempdir().unwrap();
        let mut wal = Wal::open(
            dir.path(),
            config_with_interval(1024 * 1024, Duration::from_millis(500)),
        )
        .unwrap();

        let mut job = Job::new(
            1,
            10,
            Duration::ZERO,
            Duration::from_secs(60),
            b"body".to_vec(),
            "default".to_string(),
        );
        external_body(&mut job);
        wal.write_put(&mut job).unwrap();
        let baseline = wal.sync_count();

        for _ in 0..5 {
            wal.maintain();
        }
        assert_eq!(
            wal.sync_count(),
            baseline,
            "maintain must not fsync (engine owns sync now)"
        );

        // Even past the interval, maintain doesn't sync.
        std::thread::sleep(Duration::from_millis(550));
        wal.maintain();
        assert_eq!(wal.sync_count(), baseline);

        // The engine's job: an explicit sync() is the only way bytes hit disk.
        wal.sync().unwrap();
        assert_eq!(wal.sync_count(), baseline + 1);
    }

    #[test]
    fn test_buffered_write_replays_after_maintain() {
        // Guards the invariant that maintain()'s flush makes buffered data
        // visible to a subsequent replay on a fresh Wal instance.
        let dir = tempfile::tempdir().unwrap();

        {
            let mut wal = Wal::open(
                dir.path(),
                config_with_interval(1024 * 1024, Duration::from_secs(3600)),
            )
            .unwrap();
            let mut job = Job::new(
                1,
                10,
                Duration::ZERO,
                Duration::from_secs(60),
                b"buffered".to_vec(),
                "default".to_string(),
            );
            external_body(&mut job);
            wal.write_put(&mut job).unwrap();
            // Force a flush through maintain (the interval is far in the future,
            // so no fsync, but the BufWriter flush must still run).
            wal.maintain();
            // Drop without calling flush_and_sync — relying on maintain's flush.
        }

        let mut wal = Wal::open(
            dir.path(),
            config_with_interval(1024 * 1024, Duration::from_secs(3600)),
        )
        .unwrap();
        let (jobs, ..) = wal.replay().unwrap();
        assert!(jobs.contains_key(&1), "job should survive buffered replay");
        assert!(matches!(&jobs[&1].body, BodyRef::External(..)));
    }

    #[test]
    fn test_flush_and_sync_makes_data_durable() {
        let dir = tempfile::tempdir().unwrap();

        {
            let mut wal = Wal::open(
                dir.path(),
                config_with_interval(1024 * 1024, Duration::from_secs(3600)),
            )
            .unwrap();
            let before = wal.sync_count();
            let mut job = Job::new(
                1,
                10,
                Duration::ZERO,
                Duration::from_secs(60),
                b"shutdown".to_vec(),
                "default".to_string(),
            );
            external_body(&mut job);
            wal.write_put(&mut job).unwrap();
            wal.flush_and_sync();
            assert!(wal.sync_count() > before, "flush_and_sync must always sync");
        }

        let mut wal = Wal::open(
            dir.path(),
            config_with_interval(1024 * 1024, Duration::from_secs(3600)),
        )
        .unwrap();
        let (jobs, ..) = wal.replay().unwrap();
        assert!(jobs.contains_key(&1));
    }

    /// A job that's `put` and then `delete`d in the same WAL must surface
    /// its `BodyId` in the orphan list returned from `replay`. Without
    /// this, a server that crashes between WAL fsync and the runtime
    /// `BodyStore::delete` call leaks the body on disk forever.
    #[test]
    fn test_replay_returns_orphan_body_ids_for_deleted_jobs() {
        let dir = tempfile::TempDir::new().unwrap();
        {
            let mut wal = Wal::open(dir.path(), config_with_interval(1024 * 1024, Duration::from_secs(3600))).unwrap();
            let mut job = Job::new(
                42,
                100,
                Duration::from_secs(5),
                Duration::from_secs(60),
                b"orphan-me".to_vec(),
                "default".to_string(),
            );
            external_body(&mut job);
            wal.write_put(&mut job).unwrap();
            wal.write_state_change(
                &mut job,
                None,
                0,
                Duration::ZERO,
                0,
                StateChangeReason::None,
            )
            .unwrap();
            wal.flush_and_sync();
        }

        let mut wal = Wal::open(dir.path(), config_with_interval(1024 * 1024, Duration::from_secs(3600))).unwrap();
        let (jobs, _, _, orphans) = wal.replay().unwrap();
        assert!(jobs.is_empty(), "deleted job must not survive replay");
        assert_eq!(orphans, vec![BodyId(42)]);
    }

    /// A job that's deleted and then re-put under the same id within the
    /// same WAL must NOT appear as an orphan — its body is live.
    #[test]
    fn test_replay_orphan_filter_keeps_recreated_jobs() {
        let dir = tempfile::TempDir::new().unwrap();
        {
            let mut wal = Wal::open(dir.path(), config_with_interval(1024 * 1024, Duration::from_secs(3600))).unwrap();
            let mut job = Job::new(
                7,
                100,
                Duration::from_secs(5),
                Duration::from_secs(60),
                b"v1".to_vec(),
                "default".to_string(),
            );
            external_body(&mut job);
            wal.write_put(&mut job).unwrap();
            wal.write_state_change(
                &mut job,
                None,
                0,
                Duration::ZERO,
                0,
                StateChangeReason::None,
            )
            .unwrap();
            // Re-put job id 7 with the same BodyId (deterministic id == job.id).
            external_body(&mut job);
            wal.write_put(&mut job).unwrap();
            wal.flush_and_sync();
        }

        let mut wal = Wal::open(dir.path(), config_with_interval(1024 * 1024, Duration::from_secs(3600))).unwrap();
        let (jobs, _, _, orphans) = wal.replay().unwrap();
        assert!(jobs.contains_key(&7), "re-put job must survive replay");
        assert!(
            orphans.is_empty(),
            "live body must not be reported as orphan: {:?}",
            orphans
        );
    }

    // --- Generations ---

    /// Lineage stamped on one segment file, read straight off disk rather
    /// than asked of the `Wal` — the point of these tests is that the
    /// bytes carry it.
    fn segment_generation(dir: &Path, seq: u64) -> u32 {
        let data = fs::read(segment_path(dir, seq)).unwrap();
        read_header(&data).unwrap().1
    }

    #[test]
    fn test_fresh_wal_is_generation_zero() {
        let dir = tempfile::tempdir().unwrap();
        let wal = Wal::open(dir.path(), WalConfig::default()).unwrap();
        assert_eq!(wal.generation(), 0);
    }

    #[test]
    fn test_promote_stamps_new_lineage_and_survives_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let mut wal = Wal::open(dir.path(), WalConfig::default()).unwrap();
        let mut job1 = make_test_job(1, b"before");
        wal.write_put(&mut job1).unwrap();
        let before_seq = wal.current_seq();

        assert_eq!(wal.promote().unwrap(), 1);
        assert_eq!(wal.generation(), 1);
        assert!(
            wal.current_seq() > before_seq,
            "promotion must roll onto a fresh segment — the stamp is per-file"
        );

        let mut job2 = make_test_job(2, b"after");
        wal.write_put(&mut job2).unwrap();
        wal.sync().unwrap();

        // The pre-promotion segment keeps its old lineage, so the gen
        // boundary on disk is exactly the segment boundary.
        assert_eq!(segment_generation(dir.path(), before_seq), 0);
        assert_eq!(segment_generation(dir.path(), wal.current_seq()), 1);

        drop(wal);
        let reopened = Wal::open(dir.path(), WalConfig::default()).unwrap();
        assert_eq!(
            reopened.generation(),
            1,
            "lineage must come back from the headers, not from config"
        );
    }

    #[test]
    fn test_generation_does_not_regress_on_a_stale_segment() {
        // A binary unaware of promotions appends to a promoted directory
        // and writes a zero in the word it still thinks is reserved. That
        // is exactly the anomaly not bumping WAL_VERSION accepts, so the
        // directory must still open, still replay, and must not adopt the
        // stale lineage and start minting gen-0 segments again.
        let dir = tempfile::tempdir().unwrap();
        let mut wal = Wal::open(dir.path(), WalConfig::default()).unwrap();
        wal.promote().unwrap();
        wal.promote().unwrap();
        assert_eq!(wal.generation(), 2);
        let stale_seq = wal.current_seq() + 1;
        drop(wal);

        let mut stale = Vec::new();
        write_header(&mut stale, WAL_VERSION, 0).unwrap();
        fs::write(segment_path(dir.path(), stale_seq), &stale).unwrap();

        let mut wal = Wal::open(dir.path(), WalConfig::default()).unwrap();
        assert_eq!(
            wal.generation(),
            2,
            "newest segment says 0, but lineage only moves forward"
        );
        // Records under a regressed lineage are still valid records.
        wal.replay().unwrap();

        let mut job = make_test_job(1, b"x");
        wal.write_put(&mut job).unwrap();
        assert_eq!(
            segment_generation(dir.path(), wal.current_seq()),
            2,
            "segments minted after the anomaly must carry the real lineage"
        );
    }

    // --- WalObserver seam ---

    #[test]
    fn test_position_round_trips_through_string() {
        // The only way an external consumer may persist a cursor, so it has
        // to survive the trip exactly — an off-by-one here silently reships
        // or skips a record after a restart.
        for pos in [
            Position::ZERO,
            Position {
                seg: 1,
                offset: HEADER_SIZE as u64,
            },
            Position {
                seg: u64::MAX,
                offset: u64::MAX,
            },
        ] {
            let text = pos.to_string();
            assert_eq!(text.parse::<Position>().unwrap(), pos, "{text}");
        }
    }

    #[test]
    fn test_position_rejects_junk() {
        for s in ["", "1", "1:", ":2", "1:2:3", "a:2", "1:-2", "1 : 2"] {
            assert!(s.parse::<Position>().is_err(), "{s:?} parsed");
        }
    }

    /// What a [`RecordingObserver`] keeps per event: enough to identify the
    /// record without borrowing from the WAL.
    #[derive(Debug, Clone, PartialEq)]
    enum SeenRecord {
        Put {
            job_id: u64,
        },
        StateChange {
            job_id: u64,
            new_state: Option<JobState>,
            reason: StateChangeReason,
        },
        Tombstone {
            job_id: u64,
            tube: String,
            key: String,
            expires_epoch_secs: u64,
        },
        IdMark {
            high_water: u64,
        },
        ToastMark(DurablePoint),
        ScheduleSet {
            owner: String,
            entries: Vec<ScheduleRecord>,
        },
        ScheduleFired {
            owner: String,
            name: String,
            last_fire: Option<jiff::Timestamp>,
        },
        Setting(StoredSetting),
    }

    /// Observer that records everything it sees behind shared handles the
    /// test keeps, since the Box itself is owned by the Wal.
    struct RecordingObserver {
        events: std::sync::Arc<std::sync::Mutex<Vec<(Position, SeenRecord)>>>,
        syncs: std::sync::Arc<std::sync::Mutex<Vec<Position>>>,
    }

    impl SeenRecord {
        /// The one adapter both the tee and the reader go through — the
        /// reader reaches it via [`WalRecord::as_event`], which is the point
        /// of that method.
        fn of(event: WalEvent<'_>) -> SeenRecord {
            match event {
                WalEvent::Put { job } => SeenRecord::Put { job_id: job.id },
                WalEvent::StateChange(StateChange {
                    job_id,
                    new_state,
                    reason,
                    ..
                }) => SeenRecord::StateChange {
                    job_id,
                    new_state,
                    reason,
                },
                WalEvent::Tombstone {
                    job_id,
                    tube,
                    key,
                    expires_epoch_secs,
                } => SeenRecord::Tombstone {
                    job_id,
                    tube: tube.to_string(),
                    key: key.to_string(),
                    expires_epoch_secs,
                },
                WalEvent::IdMark { high_water } => SeenRecord::IdMark { high_water },
                WalEvent::ToastMark(point) => SeenRecord::ToastMark(point),
                WalEvent::ScheduleSet { owner, entries } => SeenRecord::ScheduleSet {
                    owner: owner.to_string(),
                    entries: entries
                        .iter()
                        .map(|e| ScheduleRecord {
                            line: e.line.to_string(),
                            body: e.body.to_vec(),
                            synced_at: e.synced_at,
                            last_fire: e.last_fire,
                        })
                        .collect(),
                },
                WalEvent::ScheduleFired {
                    owner,
                    name,
                    last_fire,
                } => SeenRecord::ScheduleFired {
                    owner: owner.to_string(),
                    name: name.to_string(),
                    last_fire,
                },
                WalEvent::Setting(setting) => SeenRecord::Setting(setting.clone()),
            }
        }
    }

    impl WalObserver for RecordingObserver {
        fn on_record(&mut self, pos: Position, event: WalEvent<'_>) {
            let seen = SeenRecord::of(event);
            self.events.lock().unwrap().push((pos, seen));
        }

        fn on_sync(&mut self, end: Position) {
            self.syncs.lock().unwrap().push(end);
        }
    }

    type SharedEvents = std::sync::Arc<std::sync::Mutex<Vec<(Position, SeenRecord)>>>;
    type SharedSyncs = std::sync::Arc<std::sync::Mutex<Vec<Position>>>;

    fn attach_recording_observer(wal: &mut Wal) -> (SharedEvents, SharedSyncs) {
        let events: SharedEvents = Default::default();
        let syncs: SharedSyncs = Default::default();
        wal.set_observer(Box::new(RecordingObserver {
            events: events.clone(),
            syncs: syncs.clone(),
        }));
        (events, syncs)
    }

    #[test]
    fn test_observer_positions_are_record_boundaries() {
        let dir = tempfile::tempdir().unwrap();
        let mut wal = Wal::open(dir.path(), WalConfig::with_max_file_size(1024 * 1024)).unwrap();
        let (events, _syncs) = attach_recording_observer(&mut wal);

        let mut job1 = make_test_job(1, b"one");
        let mut job2 = make_test_job(2, b"two");
        wal.write_put(&mut job1).unwrap();
        wal.write_put(&mut job2).unwrap();
        wal.write_state_change(
            &mut job1,
            Some(JobState::Buried),
            5,
            Duration::ZERO,
            0,
            StateChangeReason::Bury,
        )
        .unwrap();
        wal.write_state_change(&mut job2, None, 0, Duration::ZERO, 0, StateChangeReason::None)
            .unwrap();
        wal.sync().unwrap(); // flush the BufWriter so the file scan below sees every byte

        let events = events.lock().unwrap();
        assert_eq!(
            events
                .iter()
                .map(|(_, e)| e.clone())
                .collect::<Vec<_>>(),
            vec![
                // The put that opens the segment counts in its mark.
                SeenRecord::IdMark { high_water: 1 },
                SeenRecord::Put { job_id: 1 },
                SeenRecord::Put { job_id: 2 },
                SeenRecord::StateChange {
                    job_id: 1,
                    new_state: Some(JobState::Buried),
                    reason: StateChangeReason::Bury,
                },
                SeenRecord::StateChange {
                    job_id: 2,
                    new_state: None,
                    reason: StateChangeReason::None,
                },
            ],
        );

        // Positions: the segment's id mark starts right after the header,
        // the first put right after that, strictly increasing thereafter.
        assert_eq!(events[0].0, Position { seg: 1, offset: HEADER_SIZE as u64 });
        assert_eq!(
            events[1].0,
            Position { seg: 1, offset: (HEADER_SIZE + ID_MARK_RECORD_SIZE) as u64 }
        );
        for w in events.windows(2) {
            assert!(w[0].0 < w[1].0, "positions must increase: {:?}", *events);
        }

        // Every observed position must be a parseable record boundary in
        // the segment file, and parse to the same record the tee reported.
        let seg_path = wal.file_path(1);
        let data = fs::read(&seg_path).unwrap();
        let (version, _) = read_header(&data).unwrap();
        for (pos, seen) in events.iter() {
            let (rec, _consumed) =
                deserialize_record(&data[pos.offset as usize..], version).unwrap_or_else(|e| {
                    panic!("offset {} is not a record boundary: {:?}", pos.offset, e)
                });
            assert_eq!(&SeenRecord::of(rec.as_event()), seen, "tee/file record mismatch at {pos:?}");
        }
    }

    #[test]
    fn test_observer_position_tracks_rotation() {
        let dir = tempfile::tempdir().unwrap();
        // Force rotation after every record: any bytes_written past the
        // header exceeds this max on the next write's rotate check.
        let mut wal =
            Wal::open(dir.path(), WalConfig::with_max_file_size(HEADER_SIZE + 1)).unwrap();
        let (events, syncs) = attach_recording_observer(&mut wal);

        let mut job1 = make_test_job(1, b"one");
        let mut job2 = make_test_job(2, b"two");
        wal.write_put(&mut job1).unwrap();
        wal.write_put(&mut job2).unwrap();

        // Each segment opens with its id mark; the put follows it.
        let first_record = (HEADER_SIZE + ID_MARK_RECORD_SIZE) as u64;
        let puts: Vec<Position> = events
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, e)| matches!(e, SeenRecord::Put { .. }))
            .map(|(pos, _)| *pos)
            .collect();
        assert_eq!(puts[0], Position { seg: 1, offset: first_record });
        assert_eq!(
            puts[1],
            Position { seg: 2, offset: first_record },
            "second put must land at the top of the rotated segment"
        );

        // Rotation fsyncs the outgoing segment, so the durable frontier
        // advances past the first record without any sync() call — the
        // reason on_sync hangs off record_sync rather than off sync().
        let syncs = syncs.lock().unwrap();
        assert!(
            syncs.iter().any(|end| *end > puts[0]),
            "rotation's fsync must report a frontier covering seg 1: {syncs:?}"
        );
    }

    #[test]
    fn test_observer_sync_covers_all_records() {
        let dir = tempfile::tempdir().unwrap();
        let mut wal = Wal::open(dir.path(), WalConfig::with_max_file_size(1024 * 1024)).unwrap();
        let (events, syncs) = attach_recording_observer(&mut wal);

        let mut job = make_test_job(9, b"nine");
        wal.write_put(&mut job).unwrap();
        wal.sync().unwrap();

        {
            let events = events.lock().unwrap();
            let syncs = syncs.lock().unwrap();
            assert_eq!(syncs.len(), 1, "one fsync, one on_sync");
            let end = syncs[0];
            assert!(
                events.iter().all(|(pos, _)| *pos < end),
                "every record must sit strictly below the synced end: {:?} !< {:?}",
                events,
                end
            );
            assert_eq!(end, wal.end_position());
        }

        // A clean sync (nothing dirty) must not report again.
        wal.sync().unwrap();
        assert_eq!(syncs.lock().unwrap().len(), 1);
    }

    /// The tee reports every record the segment files hold, at the position
    /// it holds it — not just puts and state changes, but tombstones,
    /// schedule records, and the marks a segment opens with or a sync
    /// appends. A record the tee missed would be invisible to a consumer
    /// that follows it past the attach.
    #[test]
    fn test_observer_tees_every_record_in_the_file() {
        let dir = tempfile::tempdir().unwrap();
        let bs = Arc::new(BodyStore::open(&dir.path().join("toast"), 4096).unwrap());
        let mut wal = Wal::open(dir.path(), WalConfig::with_max_file_size(512)).unwrap();
        wal.set_body_store(Arc::clone(&bs));
        let (events, _syncs) = attach_recording_observer(&mut wal);

        for id in 1..=6 {
            let mut job = put_with_toast_body(&mut wal, &bs, id);
            wal.write_tombstone("test-tube", &format!("k{id}"), id, 1_900_000_000)
                .unwrap();
            wal.write_state_change(&mut job, None, 0, Duration::ZERO, 0, StateChangeReason::None)
                .unwrap();
            wal.write_tombstone("test-tube", &format!("k{id}"), id, 0).unwrap();
            // A set as the server writes one, its bodies borrowed.
            let body = format!("{{\"n\":{id}}}");
            let set = [ScheduleRecord {
                line: format!("s{id} jobs 0 0 60 {} @hourly", body.len()),
                body: body.as_bytes(),
                synced_at: ts("2026-10-11T03:00:30Z"),
                last_fire: None,
            }];
            wal.write_schedule_set("app", &set).unwrap();
            wal.write_schedule_fired("app", &format!("s{id}"), Some(ts("2026-10-11T04:00:00Z")))
                .unwrap();
            wal.write_setting(&con_limit("shopify", Some(id as u32)))
                .unwrap();
            wal.sync().unwrap();
        }
        // The owner's removal: a set with no entries.
        wal.write_schedule_set::<&[u8]>("app", &[]).unwrap();
        wal.sync().unwrap();
        assert!(wal.file_count() > 1, "the test needs a rotation");

        let mut in_files = Vec::new();
        for seq in wal.oldest_seq()..=wal.current_seq() {
            let data = fs::read(wal.file_path(seq)).unwrap();
            let (version, _) = read_header(&data).unwrap();
            let mut offset = HEADER_SIZE;
            while offset < data.len() {
                let (rec, consumed) = deserialize_record(&data[offset..], version).unwrap();
                let pos = Position { seg: seq, offset: offset as u64 };
                in_files.push((pos, SeenRecord::of(rec.as_event())));
                offset += consumed;
            }
        }
        let teed = events.lock().unwrap().clone();
        for kind in [
            "Tombstone",
            "IdMark",
            "ToastMark",
            "ScheduleSet",
            "ScheduleFired",
            "Setting",
        ] {
            assert!(
                in_files
                    .iter()
                    .any(|(_, r)| format!("{r:?}").starts_with(kind)),
                "the test should write a {kind}"
            );
        }
        let removal = SeenRecord::ScheduleSet {
            owner: "app".into(),
            entries: vec![],
        };
        assert!(
            in_files.iter().any(|(_, r)| *r == removal),
            "the test should write an empty set"
        );
        assert_eq!(teed, in_files);
    }

    #[test]
    fn test_observer_attach_context() {
        struct CtxObserver {
            got: std::sync::Arc<std::sync::Mutex<Option<(bool, PathBuf, Position)>>>,
        }
        impl WalObserver for CtxObserver {
            fn on_attach(&mut self, ctx: ObserverContext) {
                *self.got.lock().unwrap() =
                    Some((ctx.body_store.is_some(), ctx.dir, ctx.attach_position));
            }
            fn on_record(&mut self, _pos: Position, _event: WalEvent<'_>) {}
        }

        let dir = tempfile::tempdir().unwrap();
        let mut wal = Wal::open(dir.path(), WalConfig::with_max_file_size(1024 * 1024)).unwrap();
        // Pre-attach history: the context must point one past it.
        let mut job = make_test_job(1, b"history");
        wal.write_put(&mut job).unwrap();
        let expected = wal.end_position();

        let got = std::sync::Arc::new(std::sync::Mutex::new(None));
        wal.set_observer(Box::new(CtxObserver {
            got: std::sync::Arc::clone(&got),
        }));

        let (has_body_store, ctx_dir, attach_pos) =
            got.lock().unwrap().take().expect("on_attach must fire");
        assert!(!has_body_store, "no body store was attached to this Wal");
        assert_eq!(ctx_dir, dir.path());
        assert_eq!(
            attach_pos, expected,
            "attach position must be one past existing history"
        );
    }

    // --- WalReader ---

    /// Drain a reader into `(Position, SeenRecord)` pairs — the same shape
    /// the observer tee records, so tests can compare the two directly.
    fn drain_reader(reader: &mut WalReader) -> Vec<(Position, SeenRecord)> {
        let mut out = Vec::new();
        while let Some((pos, record)) = reader.next_record().unwrap() {
            out.push((pos, SeenRecord::of(record.as_event())));
        }
        out
    }

    #[test]
    fn test_reader_yields_what_the_tee_saw() {
        let dir = tempfile::tempdir().unwrap();
        // Tiny max segment size so the log spans several segments — the
        // reader must walk rotations exactly as the tee positioned them.
        let mut wal =
            Wal::open(dir.path(), WalConfig::with_max_file_size(HEADER_SIZE + 1)).unwrap();
        let (events, _syncs) = attach_recording_observer(&mut wal);

        let mut job1 = make_test_job(1, b"one");
        let mut job2 = make_test_job(2, b"two");
        let mut job3 = make_test_job(3, b"three");
        wal.write_put(&mut job1).unwrap();
        wal.write_put(&mut job2).unwrap();
        wal.write_state_change(
            &mut job1,
            Some(JobState::Buried),
            5,
            Duration::ZERO,
            0,
            StateChangeReason::Bury,
        )
        .unwrap();
        wal.write_put(&mut job3).unwrap();
        wal.write_state_change(&mut job2, None, 0, Duration::ZERO, 0, StateChangeReason::None)
            .unwrap();
        wal.sync().unwrap(); // flush so the reader can see every byte

        let mut reader = WalReader::open(dir.path(), Position::ZERO).unwrap();
        let read = drain_reader(&mut reader);
        assert_eq!(read, *events.lock().unwrap());
        assert_eq!(
            reader.position(),
            wal.end_position(),
            "a drained reader's cursor is the log's end"
        );
    }

    #[test]
    fn test_reader_resumes_from_mid_log_position() {
        let dir = tempfile::tempdir().unwrap();
        let mut wal =
            Wal::open(dir.path(), WalConfig::with_max_file_size(HEADER_SIZE + 1)).unwrap();
        let (events, _syncs) = attach_recording_observer(&mut wal);

        for id in 1..=5 {
            let mut job = make_test_job(id, b"x");
            wal.write_put(&mut job).unwrap();
        }
        wal.sync().unwrap();
        let events = events.lock().unwrap();

        // Read two records, capture the cursor, then resume with a fresh
        // reader — exactly the drain/re-open loop a follower runs.
        let mut first = WalReader::open(dir.path(), Position::ZERO).unwrap();
        first.next_record().unwrap().unwrap();
        first.next_record().unwrap().unwrap();
        let cursor = first.position();
        drop(first);

        let mut resumed = WalReader::open(dir.path(), cursor).unwrap();
        let rest = drain_reader(&mut resumed);
        assert_eq!(
            rest, events[2..],
            "resume must yield exactly the records after the cursor"
        );

        // Resuming from the tee's own positions works identically: open at
        // the 4th record's teed position, get it and everything after.
        let mut from_tee = WalReader::open(dir.path(), events[3].0).unwrap();
        assert_eq!(drain_reader(&mut from_tee), events[3..]);
    }

    #[test]
    fn test_reader_stops_at_buffered_tail_then_sees_it_after_flush() {
        let dir = tempfile::tempdir().unwrap();
        let mut wal = Wal::open(dir.path(), WalConfig::with_max_file_size(1024 * 1024)).unwrap();

        // Unsynced: the record sits in the BufWriter, invisible to a file
        // read — only the id mark the segment opened with is on disk. The
        // reader must report a clean end after it, not an error, and hold
        // its cursor at the unflushed boundary.
        let mut job = make_test_job(1, b"buffered");
        wal.write_put(&mut job).unwrap();

        let mut reader = WalReader::open(dir.path(), Position::ZERO).unwrap();
        assert_eq!(
            drain_reader(&mut reader),
            vec![(
                Position { seg: 1, offset: HEADER_SIZE as u64 },
                // The put that opens the segment counts in its mark.
                SeenRecord::IdMark { high_water: 1 }
            )]
        );
        let cursor = reader.position();
        assert_eq!(
            cursor,
            Position { seg: 1, offset: (HEADER_SIZE + ID_MARK_RECORD_SIZE) as u64 }
        );

        // After the flush, resuming from that cursor yields the record.
        wal.sync().unwrap();
        let mut resumed = WalReader::open(dir.path(), cursor).unwrap();
        assert_eq!(
            drain_reader(&mut resumed),
            vec![(cursor, SeenRecord::Put { job_id: 1 })]
        );
    }

    /// `record` as the serializers write it.
    pub(crate) fn serialize_record(record: &WalRecord, version: u32) -> Vec<u8> {
        match record {
            WalRecord::FullJob(job) => serialize_full_job(job, version),
            WalRecord::StateChange(change) => serialize_state_change(change, version),
            WalRecord::Tombstone {
                job_id,
                tube,
                key,
                expires_epoch_secs,
            } => serialize_tombstone(*job_id, tube, key, *expires_epoch_secs, version),
            WalRecord::IdMark { high_water } => serialize_id_mark(*high_water, version),
            WalRecord::ToastMark(point) => serialize_toast_mark(*point, version),
            WalRecord::ScheduleSet { owner, entries } => {
                serialize_schedule_set(owner, entries, version)
            }
            WalRecord::ScheduleFired {
                owner,
                name,
                last_fire,
            } => serialize_schedule_fired(owner, name, *last_fire, version),
            WalRecord::Setting(setting) => serialize_setting(setting, version),
        }
    }

    /// Each record a released tuber wrote (`tests/fixtures`) is written again
    /// byte for byte: v9 and v10 records differ only in v10's extension
    /// fields, and a v9 record has nothing for one to say.
    #[test]
    fn released_records_serialize_to_the_same_bytes() {
        let fixtures = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures");
        let mut seen = HashMap::<u8, usize>::new();
        for segment in ["wal-v9/binlog.000001", "wal-v10/binlog.000002"] {
            let data = fs::read(fixtures.join(segment)).unwrap();
            let (version, _) = read_header(&data).unwrap();
            let mut offset = HEADER_SIZE;
            while offset < data.len() {
                let (record, len) = deserialize_record(&data[offset..], version).unwrap();
                let bytes = &data[offset..offset + len];
                assert_eq!(
                    serialize_record(&record, 10),
                    bytes,
                    "{segment} at {offset}: {record:?}"
                );
                *seen.entry(bytes[0]).or_default() += 1;
                offset += len;
            }
        }
        // Every record type, so none goes unchecked.
        let mut types: Vec<u8> = seen.into_keys().collect();
        types.sort();
        assert_eq!(
            types,
            (RECORD_TYPE_FULL_JOB..=RECORD_TYPE_SETTING).collect::<Vec<_>>()
        );
    }

    // --- v11 ---

    const V11: u32 = WAL_VERSION_VARINTS;

    #[test]
    fn a_varint_takes_seven_bits_a_byte() {
        let cases: [(u64, usize); 10] = [
            (0, 1),
            (1, 1),
            (127, 1),
            (128, 2),
            (16_383, 2),
            (16_384, 3),
            (u32::MAX.into(), 5),
            ((1 << 63) - 1, 9),
            (1 << 63, 10),
            (u64::MAX, 10),
        ];
        for (v, len) in cases {
            let (bytes, n) = varint(v);
            assert_eq!(n, len, "{v}");
            assert_eq!(read_varint(&bytes[..n]).unwrap(), (v, n), "{v}");
            // What follows isn't read.
            let mut more = bytes[..n].to_vec();
            more.push(0xFF);
            assert_eq!(read_varint(&more).unwrap(), (v, n), "{v}");
            // Cut short, it's a write not yet whole.
            for cut in 0..n {
                assert!(
                    matches!(read_varint(&bytes[..cut]), Err(WalError::Truncated)),
                    "{v} cut to {cut}"
                );
            }
        }
    }

    #[test]
    fn a_varint_longer_than_it_need_be_is_damage() {
        let damaged: [&[u8]; 5] = [
            // 0 in two bytes, and 1 in three.
            &[0x80, 0x00],
            &[0x81, 0x80, 0x00],
            // u64::MAX with a tenth byte of 0 after it.
            &[
                0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x80, 0x00,
            ],
            // 65 bits, and a tenth byte that says there's an eleventh.
            &[0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x02],
            &[
                0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x81, 0x00,
            ],
        ];
        for bytes in damaged {
            assert!(
                matches!(read_varint(bytes), Err(WalError::InvalidData)),
                "{bytes:02x?}"
            );
        }
    }

    #[test]
    fn zigzag_keeps_small_values_small_either_side_of_0() {
        for (v, z) in [
            (0, 0),
            (-1, 1),
            (1, 2),
            (-2, 3),
            (i64::MAX, u64::MAX - 1),
            (i64::MIN, u64::MAX),
        ] {
            assert_eq!(zigzag(v), z, "{v}");
            assert_eq!(unzigzag(z), v, "{v}");
        }
    }

    /// When the bury in [`a_job_with_every_flag`] and its record was.
    const BURIED_AT: u64 = 1_766_308_720_440_790_000;

    /// A job with every flag a v11 `FullJob` has set: a delay, a TTR that
    /// isn't whole seconds, counters, every key, a TOAST body with its CRC,
    /// and a bury.
    fn a_job_with_every_flag() -> Job {
        let mut job = Job::new(
            300,
            0,
            Duration::from_millis(1500),
            Duration::from_millis(1250),
            Vec::new(),
            "q",
        );
        job.created_at_epoch = 1_700_000_000;
        job.state = JobState::Buried;
        (job.reserve_ct, job.release_ct, job.bury_ct) = (1, 2, 1);
        job.releases_since_kick = 2;
        job.disconnect_ct = 1;
        job.set_ext(crate::job::JobExt {
            idempotency_key: Some(("k".into(), HeldUntil::Deleted(600))),
            group: Some("g".into()),
            after_group: Some("a".into()),
            concurrency_key: Some(("c".into(), 3)),
            rate_key: None,
            joined: None,
        });
        job.body = BodyRef::External(BodyId(300), Some(0xDEAD_BEEF));
        job.bury = Some(Box::new(crate::job::Bury {
            at: BURIED_AT,
            reason: Some("r".into()),
        }));
        job
    }

    fn a_plain_job() -> Job {
        let mut job = Job::new(
            7,
            1024,
            Duration::ZERO,
            Duration::from_secs(60),
            b"hi".to_vec(),
            "t",
        );
        job.created_at_epoch = 1_700_000_000;
        job
    }

    // Encoded by hand from the layout posted on #99 (`golden11.py` in the
    // PR that added them), not by the code they test.
    const PLAIN_JOB_V11: &[u8] = &[
        0x01, 0x07, 0x10, 0x80, 0x08, 0x00, 0x00, 0x3c, 0x80, 0xe2, 0xcf, 0xaa, 0x06, 0x01, 0x74,
        0x00, 0x02, 0x68, 0x69, 0x7b, 0x13, 0xd7, 0x5f,
    ];
    const RICH_JOB_V11: &[u8] = &[
        0x01, 0xac, 0x02, 0x3b, 0x00, 0x03, 0x7f, 0x80, 0xde, 0xa0, 0xcb, 0x05, 0x80, 0xf9, 0x85,
        0xd4, 0x04, 0x80, 0xe2, 0xcf, 0xaa, 0x06, 0x01, 0x00, 0x02, 0x01, 0x00, 0x01, 0x71, 0x01,
        0x6b, 0xd8, 0x04, 0x01, 0x67, 0x01, 0x61, 0x01, 0x63, 0x03, 0x02, 0xac, 0x02, 0xef, 0xbe,
        0xad, 0xde, 0x02, 0x08, 0xf0, 0x4b, 0x8c, 0x45, 0x6c, 0x30, 0x83, 0x18, 0x05, 0x01, 0x72,
        0x03, 0x01, 0x01, 0xf2, 0x52, 0xa8, 0x0b,
    ];
    const BURY_V11: &[u8] = &[
        0x02, 0xac, 0x02, 0x15, 0x1b, 0x80, 0x08, 0x80, 0xe2, 0xcf, 0xaa, 0x06, 0x01, 0x08, 0xf0,
        0x4b, 0x8c, 0x45, 0x6c, 0x30, 0x83, 0x18, 0x02, 0x01, 0x72, 0x29, 0x2f, 0xa9, 0x45,
    ];
    const RELEASE_V11: &[u8] = &[
        0x02, 0x07, 0x0e, 0x12, 0x01, 0x80, 0xe2, 0xcf, 0xaa, 0x06, 0x05, 0x05, 0x80, 0xe4, 0x97,
        0xd0, 0x12, 0xaa, 0x43, 0x0f, 0x16,
    ];
    const DELETE_V11: &[u8] = &[
        0x02, 0x07, 0x07, 0x07, 0x00, 0x80, 0xe2, 0xcf, 0xaa, 0x06, 0x1f, 0xfb, 0x94, 0xa6,
    ];

    /// Each kind of v11 record is the bytes its layout gives, and reads back
    /// as them. A release that reads v11 must read these for good.
    #[test]
    fn v11_records_are_the_bytes_their_layout_gives() {
        let time = |secs, nanos| Timestamp::new(secs, nanos).unwrap();
        let cases: Vec<(&str, Vec<u8>, &[u8])> = vec![
            (
                "a plain put",
                serialize_full_job(&a_plain_job(), V11),
                PLAIN_JOB_V11,
            ),
            (
                "every flag",
                serialize_full_job(&a_job_with_every_flag(), V11),
                RICH_JOB_V11,
            ),
            (
                "a bury",
                serialize_state_change(
                    &StateChange {
                        job_id: 300,
                        new_state: Some(JobState::Buried),
                        new_priority: 1024,
                        reason: StateChangeReason::Bury,
                        change_epoch_secs: 1_700_000_000,
                        buried_at: BURIED_AT,
                        bury_reason: Some("r".into()),
                        ..StateChange::default()
                    },
                    V11,
                ),
                BURY_V11,
            ),
            (
                "a release with a delay",
                serialize_state_change(
                    &StateChange {
                        job_id: 7,
                        new_state: Some(JobState::Delayed),
                        new_priority: 1,
                        new_delay_nanos: 5_000_000_000,
                        reason: StateChangeReason::Release,
                        change_epoch_secs: 1_700_000_000,
                        ..StateChange::default()
                    },
                    V11,
                ),
                RELEASE_V11,
            ),
            (
                "a delete",
                serialize_state_change(
                    &StateChange {
                        job_id: 7,
                        change_epoch_secs: 1_700_000_000,
                        ..StateChange::default()
                    },
                    V11,
                ),
                DELETE_V11,
            ),
            (
                "a tombstone",
                serialize_tombstone(9, "t", "k", 1_700_003_600, V11),
                &[
                    0x03, 0x09, 0x09, 0x90, 0xfe, 0xcf, 0xaa, 0x06, 0x01, 0x74, 0x01, 0x6b, 0xa4,
                    0x43, 0xca, 0x8e,
                ],
            ),
            (
                "an id mark",
                serialize_id_mark(300, V11),
                &[0x04, 0xac, 0x02, 0x00, 0xcd, 0x8e, 0x72, 0x4c],
            ),
            (
                "a TOAST mark",
                serialize_toast_mark(
                    DurablePoint {
                        seq: 2,
                        offset: 1 << 20,
                    },
                    V11,
                ),
                &[0x05, 0x02, 0x03, 0x80, 0x80, 0x40, 0xc5, 0x0e, 0x10, 0x25],
            ),
            (
                "a fire",
                serialize_schedule_fired("o", "n", Some(time(1_700_000_000, 500)), V11),
                &[
                    0x07, 0x00, 0x0c, 0x01, 0x6f, 0x01, 0x6e, 0x01, 0x80, 0xc4, 0x9f, 0xd5, 0x0c,
                    0xe8, 0x07, 0x18, 0xf0, 0x42, 0x78,
                ],
            ),
            (
                "a fire before 1970",
                serialize_schedule_fired("o", "n", Some(time(-1, -1)), V11),
                &[
                    0x07, 0x00, 0x07, 0x01, 0x6f, 0x01, 0x6e, 0x01, 0x01, 0x01, 0x4d, 0x0e, 0x01,
                    0xdd,
                ],
            ),
            (
                "a schedule set",
                serialize_schedule_set(
                    "o",
                    &[ScheduleRecord {
                        line: "n * * * * * t".into(),
                        body: b"hi".to_vec(),
                        synced_at: time(1_700_000_000, 0),
                        last_fire: None,
                    }],
                    V11,
                ),
                &[
                    0x06, 0x00, 0x1b, 0x01, 0x6f, 0x01, 0x0d, 0x6e, 0x20, 0x2a, 0x20, 0x2a, 0x20,
                    0x2a, 0x20, 0x2a, 0x20, 0x2a, 0x20, 0x74, 0x02, 0x68, 0x69, 0x80, 0xc4, 0x9f,
                    0xd5, 0x0c, 0x00, 0x00, 0x3f, 0x1d, 0x04, 0x11,
                ],
            ),
            (
                "a setting",
                serialize_setting(
                    &StoredSetting::ConLimit {
                        key: "shopify".into(),
                        limit: Some(4),
                    },
                    V11,
                ),
                &[
                    0x08, 0x00, 0x0b, 0x01, 0x07, 0x73, 0x68, 0x6f, 0x70, 0x69, 0x66, 0x79, 0x01,
                    0x04, 0xf1, 0x69, 0xe7, 0xc3,
                ],
            ),
        ];
        for (name, record, golden) in cases {
            assert_eq!(record, golden, "{name}");
            let (read, len) = deserialize_record(golden, V11).unwrap();
            assert_eq!(len, golden.len(), "{name}");
            assert_eq!(serialize_record(&read, V11), golden, "{name}, read back");
        }
    }

    /// A v11 record of `record_type` whose payload is `payload`, its CRC
    /// good.
    fn v11_record(record_type: u8, job_id: u64, payload: &[u8]) -> Vec<u8> {
        let mut p = Payload::with_capacity(V11, payload.len());
        p.raw(payload);
        p.frame(record_type, job_id)
    }

    #[test]
    fn a_v11_record_cut_short_is_a_write_not_yet_whole() {
        for golden in [
            PLAIN_JOB_V11,
            RICH_JOB_V11,
            BURY_V11,
            RELEASE_V11,
            DELETE_V11,
        ] {
            for cut in 0..golden.len() {
                assert!(
                    matches!(
                        deserialize_record(&golden[..cut], V11),
                        Err(WalError::Truncated)
                    ),
                    "{golden:02x?} cut to {cut}"
                );
            }
        }
    }

    #[test]
    fn a_v11_record_that_breaks_its_layout_is_damage() {
        let damaged = |what: &str, record: &[u8]| {
            assert!(
                matches!(deserialize_record(record, V11), Err(WalError::InvalidData)),
                "{what}: {record:02x?}"
            )
        };
        // The plain job's payload: priority (2 bytes), state, flags, TTR
        // (1 byte), and on from the time it was put.
        let plain = &PLAIN_JOB_V11[3..PLAIN_JOB_V11.len() - 4];
        assert!(deserialize_record(&v11_record(RECORD_TYPE_FULL_JOB, 7, plain), V11).is_ok());
        let job = |priority: &[u8], flags: u8, ttr: &[u8]| {
            let payload = [priority, &[0, flags], ttr, &plain[5..]].concat();
            v11_record(RECORD_TYPE_FULL_JOB, 7, &payload)
        };
        let (priority, ttr) = (&plain[..2], &plain[4..5]);
        damaged("a flag no tuber sets", &job(priority, FLAG_UNUSED, ttr));
        damaged(
            "a priority in more bytes than it needs",
            &job(&[0x80, 0x88, 0x00], 0, ttr),
        );
        damaged(
            "a priority past a u32",
            &job(&[0x80, 0x80, 0x80, 0x80, 0x10], 0, ttr),
        );
        let too_long = varint(u64::MAX / NANOS_PER_SEC + 1);
        damaged(
            "a TTR in seconds past a u64 of nanoseconds",
            &job(priority, 0, &too_long.0[..too_long.1]),
        );
        damaged(
            "fields that end early",
            &v11_record(RECORD_TYPE_FULL_JOB, 7, &plain[..4]),
        );
        damaged(
            "a byte past the body",
            &v11_record(RECORD_TYPE_FULL_JOB, 7, &[plain, &[0]].concat()),
        );

        // A state change's state is three bits, of which 4 to 6 are none.
        for state in 4..=6 {
            damaged(
                "a state no tuber has",
                &v11_record(RECORD_TYPE_STATE_CHANGE, 7, &[state, 0, 0]),
            );
        }
        // An extension field whose length runs past the payload.
        let delete = &DELETE_V11[3..DELETE_V11.len() - 4];
        assert!(deserialize_record(&v11_record(RECORD_TYPE_STATE_CHANGE, 7, delete), V11).is_ok());
        damaged(
            "a field longer than what's left",
            &v11_record(
                RECORD_TYPE_STATE_CHANGE,
                7,
                &[delete, &[STATE_CHANGE_EXT_DELAY, 2, 1]].concat(),
            ),
        );
        damaged(
            "a delay that isn't all of its field",
            &v11_record(
                RECORD_TYPE_STATE_CHANGE,
                7,
                &[delete, &[STATE_CHANGE_EXT_DELAY, 2, 1, 0]].concat(),
            ),
        );

        // The envelope: a job id in more bytes than it needs, and a length
        // past a u32. Neither is a write cut short, which ends early.
        damaged(
            "an overlong job id",
            &[RECORD_TYPE_ID_MARK, 0x80, 0x00, 0x00, 0, 0, 0, 0],
        );
        damaged(
            "a length past a u32",
            &[RECORD_TYPE_ID_MARK, 0x01, 0x80, 0x80, 0x80, 0x80, 0x10],
        );
    }

    /// Every record a released tuber wrote reads back from v11 as it did:
    /// written again in v10, it's the bytes it was. And v11's are smaller.
    #[test]
    fn released_records_read_back_the_same_from_v11() {
        let fixtures = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures");
        let (mut v10, mut v11) = (0, 0);
        for segment in ["wal-v9/binlog.000001", "wal-v10/binlog.000002"] {
            let data = fs::read(fixtures.join(segment)).unwrap();
            let (version, _) = read_header(&data).unwrap();
            let mut offset = HEADER_SIZE;
            while offset < data.len() {
                let (record, len) = deserialize_record(&data[offset..], version).unwrap();
                let bytes = &data[offset..offset + len];
                let record_v11 = serialize_record(&record, V11);
                let (back, back_len) = deserialize_record(&record_v11, V11).unwrap();
                assert_eq!(back_len, record_v11.len(), "{segment} at {offset}");
                assert_eq!(
                    serialize_record(&back, 10),
                    bytes,
                    "{segment} at {offset}: {back:?}"
                );
                assert!(record_v11.len() < len, "{segment} at {offset}: {record:?}");
                (v10, v11) = (v10 + len, v11 + record_v11.len());
                offset += len;
            }
        }
        // 4,823 bytes in v10 and 1,885 in v11.
        assert_eq!((v10, v11), (4823, 1885));
    }

    /// Random jobs, state changes and fires, of every size and with every
    /// part or without, read back from v11 as they do from v10.
    #[test]
    fn what_v11_reads_back_is_what_v10_does() {
        use crate::crash_sim::Rng;
        let mut rng = Rng::new(11);
        // A number of any size up to 64 bits, small ones as often as large.
        let any = |rng: &mut Rng| match rng.below(65) {
            0 => 0,
            bits => rng.next() >> (64 - bits),
        };
        let word = |rng: &mut Rng| -> String {
            let longest = if rng.below(8) == 0 { 300 } else { 5 };
            let len = 1 + rng.below(longest);
            (0..len)
                .map(|_| char::from(b'a' + rng.below(26) as u8))
                .collect()
        };
        let read = |record: &[u8], version| deserialize_record(record, version).unwrap().0;
        for _ in 0..5000 {
            let mut job = Job::new(
                any(&mut rng),
                any(&mut rng) as u32,
                Duration::from_nanos(if rng.below(2) == 0 { 0 } else { any(&mut rng) }),
                match rng.below(3) {
                    0 => Duration::from_nanos(any(&mut rng)),
                    _ => Duration::from_secs(any(&mut rng) / NANOS_PER_SEC),
                },
                (0..rng.below(4)).map(|_| rng.next() as u8).collect(),
                word(&mut rng),
            );
            job.created_at_epoch = any(&mut rng);
            job.state = [
                JobState::Ready,
                JobState::Reserved,
                JobState::Delayed,
                JobState::Buried,
            ][rng.below(4)];
            if rng.below(2) == 0 {
                job.reserve_ct = any(&mut rng) as u32;
                job.timeout_ct = any(&mut rng) as u32;
                job.release_ct = any(&mut rng) as u32;
                job.bury_ct = any(&mut rng) as u32;
                job.kick_ct = any(&mut rng) as u32;
            }
            job.releases_since_kick = any(&mut rng) as u32;
            job.disconnect_ct = any(&mut rng) as u32;
            job.loss_streak = any(&mut rng) as u32;
            if rng.below(2) == 0 {
                let held = match rng.below(2) {
                    0 => HeldUntil::Deleted(any(&mut rng) as u32),
                    _ => HeldUntil::Reserved,
                };
                job.ext_mut().idempotency_key = Some((word(&mut rng), held));
            }
            if rng.below(2) == 0 {
                job.ext_mut().group = Some(word(&mut rng));
            }
            if rng.below(2) == 0 {
                job.ext_mut().after_group = Some(word(&mut rng).into());
            }
            if rng.below(2) == 0 {
                job.ext_mut().concurrency_key =
                    Some((word(&mut rng), 1 + any(&mut rng) as u32 / 2));
            }
            if rng.below(2) == 0 {
                job.ext_mut().rate_key = Some(word(&mut rng).into());
            }
            for _ in 0..rng.below(3) {
                job.ext_mut().join(&word(&mut rng));
            }
            match rng.below(3) {
                0 => {}
                1 => job.body = BodyRef::External(BodyId(any(&mut rng)), None),
                _ => job.body = BodyRef::External(BodyId(any(&mut rng)), Some(rng.next() as u32)),
            }
            if job.state == JobState::Buried {
                job.bury = Some(Box::new(crate::job::Bury {
                    at: any(&mut rng),
                    reason: (rng.below(2) == 0).then(|| word(&mut rng).into()),
                }));
            }
            if job.state == JobState::Reserved && rng.below(2) == 0 {
                job.session = SessionId::new(&word(&mut rng).as_bytes()[..1]).map(Arc::new);
            }
            let (record_v10, record_v11) =
                (serialize_full_job(&job, 10), serialize_full_job(&job, V11));
            let (WalRecord::FullJob(from_v10), WalRecord::FullJob(from_v11)) =
                (read(&record_v10, 10), read(&record_v11, V11))
            else {
                panic!("expected FullJobs: {job:?}");
            };
            // Read back as the same job, which (a reserved job out of a
            // session being ready) needn't be the one written.
            for version in [10, V11] {
                assert_eq!(
                    serialize_full_job(&from_v11, version),
                    serialize_full_job(&from_v10, version),
                    "{job:?}"
                );
            }

            let change = StateChange {
                job_id: any(&mut rng),
                new_state: [
                    None,
                    Some(JobState::Ready),
                    Some(JobState::Reserved),
                    Some(JobState::Delayed),
                    Some(JobState::Buried),
                ][rng.below(5)],
                new_priority: any(&mut rng) as u32,
                new_delay_nanos: if rng.below(2) == 0 { 0 } else { any(&mut rng) },
                reason: u8_to_reason(rng.below(7) as u8),
                change_epoch_secs: any(&mut rng),
                buried_at: if rng.below(2) == 0 { 0 } else { any(&mut rng) },
                bury_reason: (rng.below(2) == 0).then(|| word(&mut rng).into()),
                session: (rng.below(2) == 0).then(|| SessionId::new(b"s").unwrap()),
                joined_group: (rng.below(2) == 0).then(|| word(&mut rng).into()),
                ..StateChange::default()
            };
            for version in [10, V11] {
                match read(&serialize_state_change(&change, version), version) {
                    WalRecord::StateChange(read) => assert_eq!(read, change, "v{version}"),
                    other => panic!("expected a StateChange, got {other:?}"),
                }
            }

            // Any time jiff has, before 1970 too: a second past its first,
            // which the nanoseconds take back past, and before its last.
            let (min, max) = (Timestamp::MIN.as_second() + 1, Timestamp::MAX.as_second());
            let secs = min + (any(&mut rng) % (max - min) as u64) as i64;
            let nanos = (any(&mut rng) % NANOS_PER_SEC) as i32;
            let fire = Timestamp::new(secs, if secs < 0 { -nanos } else { nanos }).unwrap();
            for version in [10, V11] {
                match read(
                    &serialize_schedule_fired("o", "n", Some(fire), version),
                    version,
                ) {
                    WalRecord::ScheduleFired { last_fire, .. } => {
                        assert_eq!(last_fire, Some(fire), "v{version}")
                    }
                    other => panic!("expected a ScheduleFired, got {other:?}"),
                }
            }
        }
    }

    #[test]
    fn a_wal_refuses_to_write_a_format_it_has_no_encoder_for() {
        let dir = tempfile::tempdir().unwrap();
        for format in [WAL_VERSION_MIN, 9, WAL_VERSION_MAX + 1] {
            let config = WalConfig {
                format,
                ..WalConfig::default()
            };
            let err = Wal::open(dir.path(), config).err().expect("refused");
            assert_eq!(err.kind(), io::ErrorKind::InvalidInput, "v{format}: {err}");
        }
    }

    /// The version of each WAL segment in `dir`, oldest first.
    fn segment_versions(dir: &Path) -> Vec<u32> {
        let mut names: Vec<_> = fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .filter(|n| n.starts_with(FILE_PREFIX) && !n.ends_with(".corrupt"))
            .collect();
        names.sort();
        names
            .iter()
            .map(|n| read_header(&fs::read(dir.join(n)).unwrap()).unwrap().0)
            .collect()
    }

    /// A WAL written in v11, then v10, then v11 again: each start writes a
    /// segment of its own in its own version, and a start in either reads
    /// them all.
    #[test]
    fn a_wal_whose_segments_change_version_replays_whole() {
        let dir = tempfile::tempdir().unwrap();
        let open = |format| {
            let mut wal = Wal::open(
                dir.path(),
                WalConfig {
                    format,
                    ..WalConfig::default()
                },
            )
            .unwrap();
            let (jobs, ..) = wal.replay().unwrap();
            assert_eq!(wal.format(), format);
            (wal, jobs)
        };
        let fired = Timestamp::new(1_700_000_000, 250).unwrap();
        let schedule = schedule_record("n jobs 0 0 60 2 @hourly", Some("2026-10-11T04:00:00Z"));
        let mut rich = a_job_with_every_flag();
        {
            let (mut wal, _) = open(V11);
            for id in 1..=3 {
                let mut job = make_test_job(id, b"");
                external_body(&mut job);
                wal.write_put(&mut job).unwrap();
            }
            wal.write_put(&mut rich).unwrap();
            wal.write_tombstone("t", "k", 9, u64::MAX / 2).unwrap();
            wal.write_setting(&StoredSetting::ConLimit {
                key: "shopify".into(),
                limit: Some(4),
            })
            .unwrap();
            wal.write_schedule_set("o", std::slice::from_ref(&schedule))
                .unwrap();
            wal.sync().unwrap();
        }
        {
            let (mut wal, mut jobs) = open(10);
            assert_eq!(jobs.len(), 4);
            let job = jobs.get_mut(&1).unwrap();
            wal.write_state_change(
                job,
                Some(JobState::Delayed),
                9,
                Duration::from_secs(3600),
                0,
                StateChangeReason::Release,
            )
            .unwrap();
            wal.write_state_change(
                jobs.get_mut(&2).unwrap(),
                None,
                0,
                Duration::ZERO,
                0,
                StateChangeReason::None,
            )
            .unwrap();
            wal.write_schedule_fired("o", "n", Some(fired)).unwrap();
            wal.sync().unwrap();
        }
        {
            let (mut wal, mut jobs) = open(V11);
            assert_eq!(jobs.len(), 3);
            let job = jobs.get_mut(&3).unwrap();
            job.bury = Some(Box::new(crate::job::Bury {
                at: BURIED_AT + 1,
                reason: Some("later".into()),
            }));
            let change = StateChange {
                new_state: Some(JobState::Buried),
                new_priority: 5,
                reason: StateChangeReason::Bury,
                ..StateChange::default()
            };
            wal.write_change(job, change).unwrap();
            let mut job = make_test_job(4, b"");
            external_body(&mut job);
            wal.write_put(&mut job).unwrap();
            wal.sync().unwrap();
        }
        assert_eq!(segment_versions(dir.path()), [V11, 10, V11]);

        for format in [10, V11] {
            let (mut wal, jobs) = open(format);
            let mut ids: Vec<_> = jobs.keys().copied().collect();
            ids.sort();
            assert_eq!(ids, [1, 3, 4, 300]);
            let job = &jobs[&1];
            assert_eq!((job.state, job.priority), (JobState::Delayed, 9));
            let job = &jobs[&3];
            assert_eq!((job.state, job.priority), (JobState::Buried, 5));
            let bury = job.bury.as_ref().unwrap();
            assert_eq!(
                (bury.at, bury.reason.as_deref()),
                (BURIED_AT + 1, Some("later"))
            );
            // The job with every flag as it was put, all but where it is.
            assert_eq!(
                serialize_full_job(&jobs[&300], V11),
                serialize_full_job(&rich, V11)
            );
            assert_eq!(
                wal.settings().collect::<Vec<_>>(),
                [&StoredSetting::ConLimit {
                    key: "shopify".into(),
                    limit: Some(4)
                }]
            );
            let schedules = wal.take_replayed_schedules();
            assert_eq!(schedules.sets["o"].0, std::slice::from_ref(&schedule));
            assert_eq!(
                schedules.stamps[&("o".to_string(), "n".to_string())].0,
                Some(fired)
            );
        }
    }
}
