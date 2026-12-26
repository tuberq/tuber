// External body store ("TOAST"): append-only segments holding raw job
// payloads, addressed by `BodyId`. Used when persistence is enabled so the
// WAL only needs to reference bodies by id rather than carry their bytes.
//
// On-disk format
// --------------
// Each segment file (`body.NNNNNN`) starts with a 16-byte file header:
//   magic(4) "TBOD" | version(4) u32 LE | reserved(8) u64
// followed by a sequence of body records:
//   header(20) = body_id(8) u64 LE | len(4) u32 LE | crc32(4) u32 LE | header_crc32(4) u32 LE
//   body bytes (len)
// All multi-byte integers are little-endian. `crc32` covers the body bytes
// and is checked on every read. `header_crc32` covers the 16 header bytes
// before it and is checked by the startup scan, so a damaged id or length
// is caught rather than misread (version 2; version 1 left those 4 bytes
// zero, and its segments are still read without the check).
//
// In-RAM state
// ------------
// The store keeps a `HashMap<BodyId, BodyLocation>` so reads can issue a
// single positioned read against the right segment. Index entries are
// reconstructed on startup by walking each segment's headers; body bytes
// are skipped, so recovery cost is bounded by job count, not body volume.

use std::collections::{BTreeMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::id_hash::IdMap;
use crate::job::BodyId;
use crate::progress::{Progress, percent};
use crate::wal::{
    ChangeAction, KeptBodies, NewerFormat, StartupChange, format_bytes, written_by_a_newer_tuber,
};

// --- Constants ---

pub const TOAST_MAGIC: &[u8; 4] = b"TBOD";
/// The TOAST version this binary writes.
pub const TOAST_VERSION: u32 = 2;
/// The first format, without `header_crc32`. Still read; new segments are
/// always written as `TOAST_VERSION`.
pub const TOAST_VERSION_NO_HEADER_CRC: u32 = 1;
/// Bytes occupied at the head of every segment file: magic(4) + version(4) + reserved(8).
pub const FILE_HEADER_SIZE: usize = 16;
/// Bytes occupied by each body's record header: body_id(8) + len(4) + crc32(4) + header_crc32(4).
pub const BODY_HEADER_SIZE: usize = 20;
const TOAST_FILE_PREFIX: &str = "body.";

/// Default segment size (64 MiB). Operator-tunable via the eventual
/// `--toast-segment-size` flag.
pub const DEFAULT_SEGMENT_SIZE: u64 = 64 * 1024 * 1024;

/// Live-bytes ratio below which a sealed segment becomes a compaction
/// candidate. At 0.5, half-empty segments get rewritten — small enough
/// that the rewrite cost is bounded, large enough that fragmentation
/// stays in check.
pub const COMPACTION_LIVE_RATIO_THRESHOLD: f64 = 0.5;

/// How much is written ahead of the bodies in strict mode ([`Fill`]).
pub const DEFAULT_FILL: Fill = Fill {
    zeros: 1024 * 1024,
    most: 128 * 1024,
};

// --- Errors ---

#[derive(Debug)]
pub enum BodyStoreError {
    Io(io::Error),
    BadMagic,
    /// A segment a newer tuber wrote, refused before any segment is scanned.
    Newer(NewerFormat),
    BadCrc { expected: u32, found: u32, body_id: BodyId },
    /// The record is intact but its CRC isn't the one the WAL recorded for
    /// this body: TOAST holds other bytes under its id.
    NotTheWalsBody { body_id: BodyId, wal_crc: u32, toast_crc: u32 },
    NotFound(BodyId),
    /// A segment is damaged in a way a crash can't explain; the message
    /// names it and the way forward.
    Damaged(String),
}

impl From<io::Error> for BodyStoreError {
    fn from(e: io::Error) -> Self {
        BodyStoreError::Io(e)
    }
}

impl std::fmt::Display for BodyStoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            BodyStoreError::Io(e) => write!(f, "TOAST I/O: {}", e),
            BodyStoreError::BadMagic => write!(f, "TOAST bad magic"),
            BodyStoreError::Newer(e) => e.fmt(f),
            BodyStoreError::BadCrc { expected, found, body_id } => write!(
                f,
                "TOAST CRC mismatch for body {}: expected {:08x}, got {:08x}",
                body_id.0, expected, found
            ),
            BodyStoreError::NotTheWalsBody {
                body_id,
                wal_crc,
                toast_crc,
            } => write!(
                f,
                "TOAST body {} is not the one the WAL wrote: WAL CRC {:08x}, TOAST CRC {:08x}",
                body_id.0, wal_crc, toast_crc
            ),
            BodyStoreError::NotFound(id) => write!(f, "TOAST body {} not found", id.0),
            BodyStoreError::Damaged(msg) => f.write_str(msg),
        }
    }
}

impl std::error::Error for BodyStoreError {}

impl From<BodyStoreError> for io::Error {
    fn from(e: BodyStoreError) -> Self {
        match e {
            BodyStoreError::Io(io_err) => io_err,
            BodyStoreError::Newer(e) => e.into(),
            BodyStoreError::Damaged(message) => crate::wal::Damaged(message).into(),
            other => io::Error::other(other.to_string()),
        }
    }
}

// --- Types ---

/// Where a body lives on disk. Stable across restarts (the index is
/// rebuilt by scanning segment headers on open).
#[derive(Debug, Clone, Copy)]
pub struct BodyLocation {
    pub seq: u64,
    pub offset: u64, // offset of the body bytes (after the body header)
    pub len: u32,
    /// The body's CRC32, as its record header holds it. Fills what would
    /// otherwise be padding.
    pub crc: u32,
}

/// What a body takes in memory: its entry in the index.
pub(crate) const IN_INDEX: u64 =
    crate::memory::in_table(std::mem::size_of::<(BodyId, BodyLocation)>());

/// How far TOAST is known durable: every segment before `seq`, and `seq`
/// up to `offset`. The WAL records one after each TOAST fsync (its
/// `ToastMark`), so startup can tell a write cut short by a crash, which
/// can only lie past it, from damage to bodies that were fsynced. See
/// `docs/toast-recovery-point.md`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct DurablePoint {
    pub seq: u64,
    pub offset: u64,
}

impl DurablePoint {
    /// Before the first segment: nothing is known durable.
    pub const START: DurablePoint = DurablePoint { seq: 0, offset: 0 };
}

/// Zeros written ahead of the bodies in the current segment, for strict mode:
/// an fsync of blocks the file already has needn't wait for the filesystem's
/// journal (`docs/future/preallocated-segments.md`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Fill {
    /// How many at a time. 0 for none.
    pub zeros: u64,
    /// The most bytes an fsync can have to write and still be followed by
    /// zeros for the next. Every byte that goes over zeros is written twice,
    /// so past some size growing the file costs less.
    pub most: u64,
}

impl Fill {
    pub const NONE: Fill = Fill { zeros: 0, most: 0 };
}

struct Segment {
    file: Arc<File>,
    /// Total bytes used in the file (including file header and all body
    /// headers). Equal to the next-write offset for the current segment.
    total_bytes: u64,
    /// Where the zeros written ahead of its bodies end ([`Segment::fill`]).
    /// It has none if this isn't past `total_bytes`.
    filled: u64,
    /// Zeros couldn't be written (a full disk): not to try again until the
    /// bodies get this far.
    no_fill_before: u64,
    /// Bytes still referenced by live `BodyId`s. Counts body bytes only,
    /// not headers — drives the eventual compaction trigger.
    live_bytes: u64,
}

impl Segment {
    /// How many bytes of the file hold no body yet.
    fn unused(&self) -> u64 {
        self.filled.saturating_sub(self.total_bytes)
    }

    /// Write `zeros` zeros after the bodies, up to `max`, the segment's size,
    /// if there are none left from last time. The next fsync covers them, and
    /// is one the journal has to be waited for anyway, as the file has grown.
    ///
    /// Zeros that can't be written are gone without: the file then grows with
    /// its bodies. `fails` is for tests ([`Inner::failing_write`]).
    fn fill(&mut self, zeros: u64, max: u64, path: &Path, fails: Option<usize>) {
        let from = self.total_bytes;
        let to = (from + zeros).min(max);
        if self.unused() > 0 || from < self.no_fill_before || from >= to {
            return;
        }
        let written = match fails {
            Some(cut) => {
                write_zeros(&self.file, from, from + cut as u64).and(Err(injected()))
            }
            None => write_zeros(&self.file, from, to),
        };
        self.filled = to;
        if let Err(e) = written {
            tracing::warn!("TOAST: couldn't write zeros ahead in {path:?}: {e}");
            self.no_fill_before = to;
            // Give back what they took of a full disk. If that fails too,
            // they're cut off with the rest.
            if self.file.set_len(from).is_ok() {
                self.filled = from;
            }
        }
    }

    /// Cut the file to its bodies, dropping unused zeros and whatever a write
    /// that failed left. For the caller to fsync.
    fn cut_to_bodies(&mut self, _path: &Path) -> io::Result<()> {
        #[cfg(test)]
        crate::crash_sim::before("cut", _path);
        self.file.set_len(self.total_bytes)?;
        self.filled = self.total_bytes;
        Ok(())
    }
}

/// Write zeros over bytes `from` to `to` of `file`.
fn write_zeros(file: &File, from: u64, to: u64) -> io::Result<()> {
    static ZEROS: [u8; 64 * 1024] = [0; 64 * 1024];
    let mut at = from;
    while at < to {
        let n = (ZEROS.len() as u64).min(to - at);
        file.write_all_at(&ZEROS[..n as usize], at)?;
        at += n;
    }
    Ok(())
}

struct Inner {
    /// All segments, keyed by seq.
    segments: BTreeMap<u64, Segment>,
    /// The seq of the segment we're currently appending to. `None` until the
    /// first body is written.
    current_seq: Option<u64>,
    next_seq: u64,
    index: IdMap<BodyId, BodyLocation>,
    /// The furthest point a completed fsync covered (`BodyStore::fsync`).
    synced: Option<DurablePoint>,
    /// An fsync failed. The kernel may have dropped the pages it couldn't
    /// write and report the next fsync done, so nothing is trusted to reach
    /// the disk again: every fsync, write and compaction is refused until a
    /// restart, as the WAL is dropped (`ServerState::fail_wal`). The WAL's
    /// next sync then fails too ([`crate::wal::Wal::note_toast_progress`]).
    failed: bool,
    /// Test-only: I/O to fail on cue ([`BodyStore::inject_faults`]).
    #[cfg(test)]
    faults: Faults,
}

/// A kind of TOAST I/O that can be made to fail in tests ([`Faults`]).
#[derive(Clone, Copy)]
enum Op {
    Write,
    Fsync,
}

/// Test-only: TOAST I/O that fails on cue, as a full or failing disk's
/// would ([`BodyStore::inject_faults`]). The WAL's equivalent is
/// `Wal::inject_io_failure_after`.
#[cfg(test)]
#[derive(Clone, Debug, Default)]
pub(crate) struct Faults {
    /// Operations of the kinds chosen to let through before one fails.
    pub after: u32,
    /// How many fail before the disk works again. `None`: every one after.
    pub failures: Option<u32>,
    /// Fail writes, a segment's creation included. A failed write leaves
    /// part of what it was writing, as a disk that fills partway through
    /// does: how much is drawn from `seed`.
    pub writes: bool,
    /// Fail fsyncs, of a segment or of the directory.
    pub fsyncs: bool,
    pub seed: u64,
    /// How many have failed.
    pub injected: u32,
}

#[cfg(test)]
impl Faults {
    fn fails(&mut self, op: Op) -> bool {
        let chosen = match op {
            Op::Write => self.writes,
            Op::Fsync => self.fsyncs,
        };
        if !chosen || self.failures == Some(0) {
            return false;
        }
        if self.after > 0 {
            self.after -= 1;
            return false;
        }
        if let Some(n) = self.failures.as_mut() {
            *n -= 1;
        }
        self.injected += 1;
        true
    }

    /// How much of a failed write of `len` bytes reaches the file: any part
    /// of it, short of all.
    fn cut(&mut self, len: usize) -> usize {
        self.seed = self.seed.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.seed;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        ((z ^ (z >> 31)) % len.max(1) as u64) as usize
    }
}

fn injected() -> io::Error {
    io::Error::other("injected TOAST I/O failure")
}

/// What everything is refused with once an fsync has failed
/// (`Inner::failed`).
fn stopped() -> BodyStoreError {
    io::Error::other("TOAST stopped after an fsync failed; restart tuber").into()
}

pub struct BodyStore {
    dir: PathBuf,
    /// What opening did to segments beyond reading them.
    startup_changes: Vec<StartupChange>,
    segment_size: u64,
    /// [`Fill::NONE`] unless [`BodyStore::with_fill`] says otherwise.
    fill: Fill,
    next_body_id: AtomicU64,
    /// Sum of `Segment.total_bytes` across all segments. Mirrors per-segment
    /// state but is read lock-free from the put hot path's storage-budget
    /// check, where the inner mutex would otherwise serialize against
    /// concurrent writes.
    total_bytes: AtomicU64,
    /// Sum of body bytes still referenced. Compaction trigger.
    live_bytes: AtomicU64,
    /// Count of segment files currently on disk. Mirrors `Inner.segments.len()`
    /// but readable lock-free so the stats / Prometheus paths don't acquire
    /// the inner mutex on every poll.
    segment_count: AtomicUsize,
    /// Number of `compact_segment` calls that ran to completion (including
    /// no-op compactions of empty segments). Surfaced via `stats`.
    compactions_total: AtomicU64,
    /// Number of bodies physically rewritten across all compactions.
    /// Useful for spotting churn that's costing IO without freeing much
    /// disk.
    bodies_migrated_total: AtomicU64,
    /// Number of bodies dropped during compaction because their CRC failed
    /// to verify against the on-disk record. Bumped per-body, not per-
    /// compaction. Every increment indicates real bit-rot — alert on
    /// `rate(...) > 0`. The corresponding `BodyId` becomes unreadable
    /// (subsequent reserve/peek returns NotFound, surfaced as
    /// INTERNAL_ERROR by the server).
    bodies_dropped_corrupted: AtomicU64,
    /// Set once the fd-pressure warning has been emitted, so it fires at most
    /// once per process instead of on every rotation past the threshold.
    fd_warning_emitted: AtomicBool,
    inner: Mutex<Inner>,
}

/// Process soft limit on open file descriptors (`RLIMIT_NOFILE`), if readable.
pub(crate) fn fd_soft_limit() -> Option<u64> {
    let mut lim = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: getrlimit fills `lim`; RLIMIT_NOFILE is always a valid resource.
    let rc = unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut lim) };
    (rc == 0).then_some(lim.rlim_cur)
}

/// Emit a one-shot warning when the number of open segment files (one fd each)
/// is a large fraction of the process fd limit. Stopgap for the fd-per-segment
/// design: at ~64 MiB per segment this bites around 16 GiB of bodies on a
/// 256-fd limit, after which `accept()` and reads start failing with EMFILE.
/// The real fix is an LRU'd open-file cache; this just turns the cliff into a
/// signpost.
fn warn_if_fd_pressure(segment_count: usize, warned: &AtomicBool) {
    let Some(limit) = fd_soft_limit() else { return };
    let threshold = limit.saturating_mul(3) / 4; // 75%
    if threshold > 0 && segment_count as u64 >= threshold && !warned.swap(true, Ordering::Relaxed) {
        tracing::warn!(
            "TOAST: {} open segment files vs fd soft-limit {} — approaching EMFILE; \
             raise the limit (ulimit -n) or reduce body volume (segments are ~64 MiB each)",
            segment_count,
            limit,
        );
    }
}

// --- Public API ---

impl BodyStore {
    /// Open a `BodyStore` rooted at `dir`. Creates the directory if missing.
    /// Existing segments are scanned to rebuild the in-memory index. The
    /// next assigned `BodyId` is one greater than the highest id seen on
    /// disk, so ids remain monotonic across restarts.
    ///
    /// A damaged segment is refused; see [`BodyStore::open_with_skip_corrupt`].
    pub fn open(dir: &Path, segment_size: u64) -> Result<Self, BodyStoreError> {
        Self::open_with_skip_corrupt(dir, segment_size, false)
    }

    /// [`BodyStore::open`], choosing what to do with a damaged segment. A
    /// crash can only cut the newest segment's last write short, and the
    /// scan truncates that quietly. Any other damage, such as a body header
    /// failing its CRC or a length running past the end of an older segment,
    /// is an error unless `skip_corrupt` (`--wal-skip-corrupt`) is set. Then
    /// the bodies before the damage are used, a copy of the segment is kept
    /// as `.corrupt` and the segment is cut at the damage, or a segment with
    /// no usable file header is moved there. Either way a later start
    /// doesn't need the flag again. If the copy can't be written, it is an
    /// error still, and the segment is left whole.
    pub fn open_with_skip_corrupt(
        dir: &Path,
        segment_size: u64,
        skip_corrupt: bool,
    ) -> Result<Self, BodyStoreError> {
        Self::open_with_recovery_point(dir, segment_size, skip_corrupt, None)
    }

    /// [`BodyStore::open_with_skip_corrupt`], judging the newest segment by
    /// the WAL's recovery point (`Wal::read_toast_mark`). Only bytes past it
    /// can be a write cut short by a crash; damage before it is handled as
    /// in an older segment, and so is a segment that ends before it. Without one, all of the newest segment counts as
    /// possibly torn, as before WAL v9. Everything indexed is fsynced before
    /// this returns, so [`BodyStore::synced_point`] is the end of the store.
    pub fn open_with_recovery_point(
        dir: &Path,
        segment_size: u64,
        skip_corrupt: bool,
        recovery_point: Option<DurablePoint>,
    ) -> Result<Self, BodyStoreError> {
        let progress = Progress::default();
        Self::open_with_progress(dir, segment_size, skip_corrupt, recovery_point, &progress)
    }

    /// [`BodyStore::open_with_recovery_point`], saying how far the scan has
    /// got in `progress`.
    pub fn open_with_progress(
        dir: &Path,
        segment_size: u64,
        skip_corrupt: bool,
        recovery_point: Option<DurablePoint>,
        progress: &Progress,
    ) -> Result<Self, BodyStoreError> {
        fs::create_dir_all(dir)?;
        // Read the segments from the disk, not from pages a failed write left
        // in the cache.
        crate::page_cache::drop_cached(dir, TOAST_FILE_PREFIX)?;

        let seqs = list_segment_seqs(dir)?;

        // The scan below can cut a segment or move it aside, so a segment a
        // newer tuber wrote is refused before any is scanned. It isn't damage,
        // so --wal-skip-corrupt doesn't apply.
        for seq in &seqs {
            refuse_newer(&segment_path(dir, *seq))?;
        }

        let mut segments: BTreeMap<u64, Segment> = BTreeMap::new();
        let mut index: IdMap<BodyId, BodyLocation> = IdMap::default();
        let mut startup_changes = Vec::new();
        let mut max_body_id: u64 = 0;
        let mut total_bytes_acc: u64 = 0;
        let mut live_bytes_acc: u64 = 0;

        // Total on-disk size up-front so the progress log can show a
        // percentage. One stat per segment is cheap relative to the
        // header walk that follows.
        let total_disk: u64 = seqs
            .iter()
            .filter_map(|seq| fs::metadata(segment_path(dir, *seq)).ok())
            .map(|m| m.len())
            .sum();
        let total_segments = seqs.len();
        let mut last_log = Instant::now();
        const PROGRESS_INTERVAL: Duration = Duration::from_secs(5);
        let newest_seq = seqs.last().copied();
        // Appends go to the newest segment only if it is in the current
        // format; otherwise the first write starts a new one.
        let mut current_seq = None;

        for (idx, seq) in seqs.iter().enumerate() {
            progress.set_fraction("reading TOAST", total_bytes_acc, total_disk);
            let path = segment_path(dir, *seq);
            let newest = Some(*seq) == newest_seq;
            // Where a crash could have cut this segment short: nowhere in an
            // older one, and in the newest from the recovery point on — all
            // of it when there is none, or the point is in an older segment.
            // Nowhere either when the point is in a later segment, since
            // deleted: an old-format newest segment takes no new bodies, so
            // the compactor deletes it once its own are dead, and the one
            // left newest was sealed before it.
            let torn_from = match recovery_point {
                _ if !newest => None,
                Some(p) if p.seq > *seq => None,
                Some(p) if p.seq == *seq => Some(p.offset),
                _ => Some(0),
            };
            let mut file = OpenOptions::new().read(true).write(true).open(&path)?;
            let check_from = recovery_point.and(torn_from);
            let scan = scan_segment(&mut file, &path, torn_from, check_from)?;
            if let Some((found, action)) = &scan.repaired {
                startup_changes.push(StartupChange {
                    path: path.clone(),
                    found: found.clone(),
                    action: *action,
                    lost: false,
                    kept: None,
                });
            }
            if let Some(damage) = &scan.damage {
                if !skip_corrupt {
                    let why = if !newest {
                        "It is not the newest segment, so this is not a write cut short by a \
                         crash: its bodies were fsynced. "
                    } else if torn_from.is_none_or(|t| t > 0) {
                        "It is before the TOAST recovery point the WAL recorded, so this is \
                         not a write cut short by a crash: those bodies were fsynced. "
                    } else {
                        ""
                    };
                    return Err(damaged_segment_error(&path, &damage.what, why));
                }
                let aside = crate::wal::free_sidecar_path(&path);
                if damage.unusable {
                    drop(file);
                    #[cfg(test)]
                    crate::crash_sim::before("rename", &path);
                    match fs::rename(&path, &aside) {
                        Ok(()) => {
                            #[cfg(test)]
                            crate::crash_sim::renamed(&path, &aside);
                            tracing::error!(
                                "TOAST: segment {:?} {}; moved to {:?} (--wal-skip-corrupt)",
                                path,
                                damage.what,
                                aside,
                            );
                            startup_changes.push(StartupChange {
                                path: path.clone(),
                                found: damage.what.clone(),
                                action: ChangeAction::SetAside,
                                lost: true,
                                kept: None,
                            });
                        }
                        Err(e) => tracing::error!(
                            "TOAST: segment {:?} {}; failed to move it aside: {}",
                            path,
                            damage.what,
                            e,
                        ),
                    }
                    continue;
                }
                // Without a copy the segment is the only place the bodies
                // past the damage are, and they may still be recoverable,
                // so stop rather than cut it.
                if let Err(e) = copy_durably(&path, &aside) {
                    return Err(uncopied_segment_error(&path, &aside, &damage.what, &e));
                }
                tracing::error!(
                    "TOAST: segment {:?} {}; using the bodies before it, copy kept as {:?} \
                     (--wal-skip-corrupt)",
                    path,
                    damage.what,
                    aside,
                );
                // Cut the segment at the damage, so a later start finds it
                // whole and doesn't need the flag again. In the newest, where
                // appends continue, this also keeps stray bytes from being
                // left past a new record, where they could scan as a phantom
                // body.
                let file_len = file.metadata()?.len();
                #[cfg(test)]
                crate::crash_sim::before("cut", &path);
                file.set_len(scan.consumed)?;
                fsync_file(&path, || file.sync_data())?;
                startup_changes.push(StartupChange {
                    path: path.clone(),
                    found: damage.what.clone(),
                    action: ChangeAction::Cut {
                        at: scan.consumed,
                        dropped: file_len - scan.consumed,
                    },
                    lost: true,
                    kept: None,
                });
            } else if let Some(t) = torn_from
                && scan.consumed < t
            {
                // Nothing left is damaged, but the segment ends before the
                // recovery point, so bodies that were fsynced are gone. Once
                // started, the WAL's next mark is this end, so a later start
                // doesn't need the flag again.
                if !skip_corrupt {
                    return Err(short_segment_error(&path, scan.consumed, t));
                }
                tracing::error!(
                    "TOAST: segment {:?} ends at byte {}, before the TOAST recovery point at \
                     byte {}; starting without the bodies that were past its end \
                     (--wal-skip-corrupt)",
                    path,
                    scan.consumed,
                    t,
                );
                startup_changes.push(StartupChange {
                    path: path.clone(),
                    found: format!(
                        "ends at byte {}, before the TOAST recovery point at byte {t}",
                        scan.consumed
                    ),
                    action: ChangeAction::EndsEarly,
                    lost: true,
                    kept: None,
                });
            }
            if newest && scan.version == TOAST_VERSION {
                current_seq = Some(*seq);
            }
            let mut live_bytes: u64 = 0;
            for entry in scan.entries {
                max_body_id = max_body_id.max(entry.body_id.0 + 1);
                live_bytes += entry.len as u64;
                let earlier = index.insert(
                    entry.body_id,
                    BodyLocation {
                        seq: *seq,
                        offset: entry.body_offset,
                        len: entry.len,
                        crc: entry.crc,
                    },
                );
                // The same body again: compaction copied it here, and a crash
                // came before the segment it copied from was unlinked. Only
                // this copy is indexed, so only it is live; counting the
                // other too would keep that segment from ever compacting.
                if let Some(earlier) = earlier {
                    let len = earlier.len as u64;
                    if earlier.seq == *seq {
                        live_bytes = live_bytes.saturating_sub(len);
                    } else if let Some(seg) = segments.get_mut(&earlier.seq) {
                        seg.live_bytes = seg.live_bytes.saturating_sub(len);
                        live_bytes_acc = live_bytes_acc.saturating_sub(len);
                    }
                }
            }
            total_bytes_acc += scan.consumed;
            live_bytes_acc += live_bytes;
            segments.insert(
                *seq,
                Segment {
                    file: Arc::new(file),
                    total_bytes: scan.consumed,
                    filled: 0,
                    no_fill_before: 0,
                    live_bytes,
                },
            );

            let segments_done = idx + 1;
            if last_log.elapsed() >= PROGRESS_INTERVAL || segments_done == total_segments {
                tracing::info!(
                    "TOAST scan: segment {}/{}, {} / {} ({}%), {} bodies indexed",
                    segments_done,
                    total_segments,
                    format_bytes(total_bytes_acc),
                    format_bytes(total_disk),
                    percent(total_bytes_acc, total_disk),
                    index.len(),
                );
                last_log = Instant::now();
            }
        }

        let next_seq = seqs.last().map(|s| s + 1).unwrap_or(0);

        // Make what was scanned durable. A previous process killed before
        // its fsync can leave bodies only in the page cache, and the
        // recovery point the WAL records next must not vouch for them
        // until they're on disk. Older segments were fsynced at rotation.
        let synced = match segments.last_key_value() {
            Some((seq, seg)) => {
                fsync_file(&segment_path(dir, *seq), || seg.file.sync_data())?;
                Some(DurablePoint {
                    seq: *seq,
                    offset: seg.total_bytes,
                })
            }
            None => None,
        };

        let segment_count = segments.len();
        let store = BodyStore {
            dir: dir.to_path_buf(),
            startup_changes,
            segment_size,
            fill: Fill::NONE,
            next_body_id: AtomicU64::new(max_body_id),
            total_bytes: AtomicU64::new(total_bytes_acc),
            live_bytes: AtomicU64::new(live_bytes_acc),
            segment_count: AtomicUsize::new(segment_count),
            compactions_total: AtomicU64::new(0),
            bodies_migrated_total: AtomicU64::new(0),
            bodies_dropped_corrupted: AtomicU64::new(0),
            fd_warning_emitted: AtomicBool::new(false),
            inner: Mutex::new(Inner {
                segments,
                current_seq,
                next_seq,
                index,
                synced,
                failed: false,
                #[cfg(test)]
                faults: Faults::default(),
            }),
        };
        // A restart with many existing segments can already be near the fd
        // limit before serving a single request.
        warn_if_fd_pressure(segment_count, &store.fd_warning_emitted);
        Ok(store)
    }

    /// Write zeros ahead of the bodies as `fill` says, which a strict-mode
    /// server wants, as it fsyncs for every few puts. With few fsyncs there's
    /// little to save.
    pub fn with_fill(mut self, fill: Fill) -> Self {
        self.fill = fill;
        self
    }

    /// Append `bytes` to the current segment (rotating first if it would
    /// exceed `segment_size`). Returns the assigned `BodyId`.
    ///
    /// Bytes hit the kernel via `pwrite`, but durability requires a
    /// subsequent [`BodyStore::fsync`].
    pub fn write_body(&self, bytes: &[u8]) -> Result<BodyId, BodyStoreError> {
        self.write_body_with_crc(bytes).map(|(id, _)| id)
    }

    /// [`BodyStore::write_body`], also returning the body's CRC32 — the one
    /// its record header holds, which the WAL records beside the `BodyId`.
    pub fn write_body_with_crc(&self, bytes: &[u8]) -> Result<(BodyId, u32), BodyStoreError> {
        let body_id = BodyId(self.next_body_id.fetch_add(1, Ordering::SeqCst));
        let crc = crc32fast::hash(bytes);
        let mut inner = self.inner.lock().unwrap();
        let location = self.append_body_locked(&mut inner, body_id, bytes, crc)?;
        inner.index.insert(body_id, location);
        self.live_bytes
            .fetch_add(bytes.len() as u64, Ordering::Relaxed);
        Ok((body_id, crc))
    }

    /// Append a body to the current segment under the lock, rotating
    /// first if needed. Updates per-segment counters and the global
    /// `total_bytes` atomic but does **not** insert into the index or
    /// touch `live_bytes` — callers handle those, since `write_body`
    /// adds a new live entry while `migrate_body` only relocates.
    fn append_body_locked(
        &self,
        inner: &mut Inner,
        body_id: BodyId,
        bytes: &[u8],
        crc: u32,
    ) -> Result<BodyLocation, BodyStoreError> {
        if inner.failed {
            return Err(stopped());
        }
        let needs_rotation = match inner.current_seq {
            None => true,
            Some(seq) => {
                let seg = inner.segments.get(&seq).expect("current segment present");
                seg.total_bytes + (BODY_HEADER_SIZE as u64) + (bytes.len() as u64)
                    > self.segment_size
            }
        };
        if needs_rotation {
            inner.rotate(&self.dir)?;
            self.total_bytes
                .fetch_add(FILE_HEADER_SIZE as u64, Ordering::Relaxed);
            let count = self.segment_count.fetch_add(1, Ordering::Relaxed) + 1;
            // Runtime growth can cross the fd-pressure threshold long after
            // startup; warn (once) as new segments are opened.
            warn_if_fd_pressure(count, &self.fd_warning_emitted);
        }

        let current_seq = inner.current_seq.expect("rotation populates current_seq");
        let header = encode_body_header(body_id, bytes.len() as u32, crc);
        let fails = inner.failing_write(BODY_HEADER_SIZE + bytes.len());
        let seg = inner
            .segments
            .get_mut(&current_seq)
            .expect("current segment present");
        let header_offset = seg.total_bytes;
        let body_offset = header_offset + BODY_HEADER_SIZE as u64;

        let written = match fails {
            // Test-only: a full disk takes part of the record.
            Some(cut) => {
                let record = [&header[..], bytes].concat();
                (seg.file.write_all_at(&record[..cut], header_offset)).and(Err(injected()))
            }
            None => (seg.file.write_all_at(&header, header_offset))
                .and_then(|()| seg.file.write_all_at(bytes, body_offset)),
        };
        if let Err(e) = written {
            // Part of the record may be on disk past the segment's end, where
            // the next write starts. Cut it off: should the next record be
            // shorter, the rest would stay, and a start finds it as damage
            // once the segment is sealed. Rotation cuts it too, should this
            // fail.
            if seg.file.set_len(header_offset).is_ok() {
                seg.filled = header_offset;
            }
            return Err(e.into());
        }

        seg.total_bytes = body_offset + bytes.len() as u64;
        seg.live_bytes += bytes.len() as u64;
        let added = (BODY_HEADER_SIZE as u64) + bytes.len() as u64;
        self.total_bytes.fetch_add(added, Ordering::Relaxed);

        Ok(BodyLocation {
            seq: current_seq,
            offset: body_offset,
            len: bytes.len() as u32,
            crc,
        })
    }

    /// Read the body bytes for `id`. Verifies the body's CRC against the
    /// header recorded at write time. The inner lock is released before
    /// disk IO, so reads can proceed concurrently.
    pub fn read_body(&self, id: BodyId) -> Result<Vec<u8>, BodyStoreError> {
        self.read_body_checked(id, None)
    }

    /// [`BodyStore::read_body`], given the CRC the WAL recorded for the
    /// body, if it did, first checking that the record is the body the WAL
    /// wrote: its header's CRC must be `wal_crc`. A record whose own CRCs
    /// agree but name other bytes — a misdirected write, a segment from
    /// another backup — fails with [`BodyStoreError::NotTheWalsBody`].
    pub fn read_body_checked(
        &self,
        id: BodyId,
        wal_crc: Option<u32>,
    ) -> Result<Vec<u8>, BodyStoreError> {
        let (file, location) = {
            let inner = self.inner.lock().unwrap();
            let location = inner
                .index
                .get(&id)
                .copied()
                .ok_or(BodyStoreError::NotFound(id))?;
            let seg = inner
                .segments
                .get(&location.seq)
                .expect("indexed body's segment must exist");
            (Arc::clone(&seg.file), location)
        };

        let mut header = [0u8; BODY_HEADER_SIZE];
        file.read_exact_at(&mut header, location.offset - BODY_HEADER_SIZE as u64)?;
        let (_, _, expected_crc) = decode_body_header(&header);
        if let Some(wal_crc) = wal_crc
            && wal_crc != expected_crc
        {
            return Err(BodyStoreError::NotTheWalsBody {
                body_id: id,
                wal_crc,
                toast_crc: expected_crc,
            });
        }

        let mut buf = vec![0u8; location.len as usize];
        file.read_exact_at(&mut buf, location.offset)?;

        let found_crc = crc32fast::hash(&buf);
        if found_crc != expected_crc {
            return Err(BodyStoreError::BadCrc {
                expected: expected_crc,
                found: found_crc,
                body_id: id,
            });
        }

        Ok(buf)
    }

    /// Mark `id` as no longer referenced. Decrements the host segment's
    /// live-bytes counter. Bytes on disk are reclaimed by future
    /// compaction; deleting an unknown id is a silent no-op.
    pub fn delete(&self, id: BodyId) {
        let mut inner = self.inner.lock().unwrap();
        let freed = Self::delete_locked(&mut inner, id);
        drop(inner);
        if freed > 0 {
            self.live_bytes.fetch_sub(freed, Ordering::Relaxed);
        }
    }

    /// Bulk delete that takes the inner lock once. Hot for `flush-tube`
    /// and replay-time orphan cleanup.
    pub fn delete_many(&self, ids: &[BodyId]) {
        if ids.is_empty() {
            return;
        }
        let mut total_freed: u64 = 0;
        {
            let mut inner = self.inner.lock().unwrap();
            for id in ids {
                total_freed += Self::delete_locked(&mut inner, *id);
            }
        }
        if total_freed > 0 {
            self.live_bytes.fetch_sub(total_freed, Ordering::Relaxed);
        }
    }

    /// `delete_many` that also reports how many of `ids` it found, and so
    /// dropped, and which segments lost them. Ids not in the index don't
    /// count: compaction has already removed their bodies.
    /// Startup-only: the returned set feeds [`BodyStore::reclaim_stranded`]
    /// so bytes dropped here are considered by the same compaction step,
    /// instead of lingering until the segment happens to seal. The hot
    /// `delete_many` path stays allocation-free.
    pub fn delete_many_tracking_segments(&self, ids: &[BodyId]) -> (u64, HashSet<u64>) {
        let mut dropped = 0;
        let mut segs = HashSet::new();
        if ids.is_empty() {
            return (dropped, segs);
        }
        let mut total_freed: u64 = 0;
        {
            let mut inner = self.inner.lock().unwrap();
            for id in ids {
                if let Some(seq) = inner.index.get(id).map(|loc| loc.seq) {
                    dropped += 1;
                    segs.insert(seq);
                }
                total_freed += Self::delete_locked(&mut inner, *id);
            }
        }
        if total_freed > 0 {
            self.live_bytes.fetch_sub(total_freed, Ordering::Relaxed);
        }
        (dropped, segs)
    }

    fn delete_locked(inner: &mut Inner, id: BodyId) -> u64 {
        if let Some(loc) = inner.index.remove(&id)
            && let Some(seg) = inner.segments.get_mut(&loc.seq)
        {
            let len = loc.len as u64;
            seg.live_bytes = seg.live_bytes.saturating_sub(len);
            return len;
        }
        0
    }

    /// `fsync` the current segment file. Sealed segments are synced before
    /// rotation, so they don't need re-syncing here. Returns the point now
    /// known durable ([`BodyStore::synced_point`]), for the WAL to record.
    ///
    /// With a [`Fill`], zeros go in here for the fsyncs after this one, and
    /// not as a body is appended: how much there was to fsync says whether
    /// they'd be worth it. So a segment has none until a first fsync of it.
    pub fn fsync(&self) -> Result<Option<DurablePoint>, BodyStoreError> {
        // Take the point before the fsync: bytes appended after it may or
        // may not make this one, so only what was written before counts.
        let (file, point) = {
            let mut inner = self.inner.lock().unwrap();
            if inner.failed {
                return Err(stopped());
            }
            let Some((seq, seg)) = inner
                .current_seq
                .and_then(|seq| inner.segments.get(&seq).map(|seg| (seq, seg)))
            else {
                return Ok(inner.synced);
            };
            let point = DurablePoint {
                seq,
                offset: seg.total_bytes,
            };
            // Nothing appended since a completed fsync covered it: every
            // append, compaction's included, moves the point.
            if inner.synced == Some(point) {
                return Ok(inner.synced);
            }
            let file = Arc::clone(&seg.file);
            let synced = match inner.synced {
                Some(p) if p.seq == seq => p.offset,
                _ => FILE_HEADER_SIZE as u64,
            };
            let full = seg.total_bytes >= seg.filled;
            if self.fill.zeros > 0 && full && point.offset - synced <= self.fill.most {
                let fails = inner.failing_write(self.fill.zeros as usize);
                let path = segment_path(&self.dir, seq);
                let seg = inner.segments.get_mut(&seq).expect("current segment present");
                seg.fill(self.fill.zeros, self.segment_size, &path, fails);
            }
            if inner.fails(Op::Fsync) {
                inner.fail(&injected());
                return Err(injected().into());
            }
            (file, point)
        };
        if let Err(e) = fsync_file(&segment_path(&self.dir, point.seq), || file.sync_data()) {
            self.inner.lock().unwrap().fail(&e);
            return Err(e.into());
        }
        let mut inner = self.inner.lock().unwrap();
        inner.synced = inner.synced.max(Some(point));
        Ok(inner.synced)
    }

    /// Cut the unused zeros off the current segment and fsync it, at a clean
    /// stop. A rotation cuts them itself.
    pub fn cut_unused(&self) -> Result<(), BodyStoreError> {
        let mut inner = self.inner.lock().unwrap();
        if inner.failed {
            return Err(stopped());
        }
        let Some(seq) = inner.current_seq else {
            return Ok(());
        };
        let seg = inner.segments.get_mut(&seq).expect("current segment present");
        if seg.unused() == 0 {
            return Ok(());
        }
        let path = segment_path(&self.dir, seq);
        seg.cut_to_bodies(&path)?;
        let file = Arc::clone(&seg.file);
        inner.sync(|| fsync_file(&path, || file.sync_all()))?;
        Ok(())
    }

    /// Bytes on disk that hold no body yet: the zeros written ahead in the
    /// current segment ([`Fill`]). Not in [`BodyStore::total_bytes`].
    pub fn unused_bytes(&self) -> u64 {
        let inner = self.inner.lock().unwrap();
        (inner.current_seq)
            .and_then(|seq| inner.segments.get(&seq))
            .map_or(0, Segment::unused)
    }

    /// Test-only: make TOAST's I/O fail as `faults` says, from now on.
    #[cfg(test)]
    pub(crate) fn inject_faults(&self, faults: Faults) {
        self.inner.lock().unwrap().faults = faults;
    }

    /// Test-only: how many operations have failed since [`inject_faults`].
    ///
    /// [`inject_faults`]: BodyStore::inject_faults
    #[cfg(test)]
    pub(crate) fn faults_injected(&self) -> u32 {
        self.inner.lock().unwrap().faults.injected
    }

    /// Give back the index room a burst of bodies left behind
    /// ([`crate::shrink`]).
    pub fn shrink_index_if_sparse(&self) {
        crate::shrink::shrink_if_sparse(&mut self.inner.lock().unwrap().index);
    }

    /// Bodies the index has room for without growing.
    #[cfg(test)]
    pub fn index_capacity(&self) -> usize {
        self.inner.lock().unwrap().index.capacity()
    }

    /// What opening did to segments beyond reading them: each one it cut,
    /// set aside or repaired, in order.
    pub fn startup_changes(&self) -> &[StartupChange] {
        &self.startup_changes
    }

    /// The furthest point a completed fsync covered: the end of the store
    /// at open, then advanced by every [`BodyStore::fsync`], compaction's
    /// included.
    pub fn synced_point(&self) -> Option<DurablePoint> {
        self.inner.lock().unwrap().synced
    }

    /// Each segment, oldest first, and how far it's fsynced: TOAST's part of
    /// a standby's manifest ([`crate::mirror::Manifest`]). A sealed segment
    /// is fsynced whole: rotation sealed it with an fsync, or opening found
    /// and fsynced it. The current one is, as far as the synced point if
    /// that's in it, or else as far as the header rotation wrote. Not by the
    /// synced point alone: a rotation that seals a segment and then fails to
    /// make the next leaves no current segment to fsync, so the point stays
    /// short of the sealed segment's end while the WAL syncs records naming
    /// bodies past it.
    pub fn durable_segments(&self) -> Vec<crate::mirror::Durable> {
        let inner = self.inner.lock().unwrap();
        (inner.segments.iter())
            .map(|(&seq, seg)| {
                let len = if Some(seq) != inner.current_seq {
                    seg.total_bytes
                } else {
                    match inner.synced {
                        Some(p) if p.seq == seq => p.offset,
                        _ => FILE_HEADER_SIZE as u64,
                    }
                };
                crate::mirror::Durable { seq, len }
            })
            .collect()
    }

    /// Whether an fsync failed, which stops the store until a restart.
    pub fn has_failed(&self) -> bool {
        self.inner.lock().unwrap().failed
    }

    /// Sum of bytes used across all segment files (file headers + body
    /// records). Drives the disk-budget calculation. Lock-free read.
    pub fn total_bytes(&self) -> u64 {
        self.total_bytes.load(Ordering::Relaxed)
    }

    /// Sum of body bytes still referenced by live ids. The ratio
    /// `live_bytes / total_bytes` per segment drives compaction.
    pub fn live_bytes(&self) -> u64 {
        self.live_bytes.load(Ordering::Relaxed)
    }

    /// Number of segments currently on disk. Lock-free read.
    pub fn segment_count(&self) -> usize {
        self.segment_count.load(Ordering::Relaxed)
    }

    /// Number of `compact_segment` calls completed since startup.
    pub fn compactions_total(&self) -> u64 {
        self.compactions_total.load(Ordering::Relaxed)
    }

    /// Number of bodies physically rewritten by compaction since startup.
    pub fn bodies_migrated_total(&self) -> u64 {
        self.bodies_migrated_total.load(Ordering::Relaxed)
    }

    /// Bit-rot counter — see the `bodies_dropped_corrupted` field doc.
    pub fn bodies_dropped_corrupted(&self) -> u64 {
        self.bodies_dropped_corrupted.load(Ordering::Relaxed)
    }

    /// Whether the given `BodyId` is known to the in-memory index. Cheap:
    /// a single HashMap lookup, no IO and no CRC verification. Used by
    /// the startup integrity check to detect WAL records referencing
    /// bodies that no longer exist in TOAST (silent bit-rot in a segment
    /// header, manual file removal, the corruption-drop path in
    /// `compact_segment`, etc.).
    #[cfg(test)]
    pub fn contains_body(&self, id: BodyId) -> bool {
        self.inner.lock().unwrap().index.contains_key(&id)
    }

    /// The CRC32 that `id`'s record header holds, if the body is indexed.
    /// From the index, so no IO: startup compares it with the WAL's for
    /// every job without reading a body.
    pub fn body_crc(&self, id: BodyId) -> Option<u32> {
        self.inner.lock().unwrap().index.get(&id).map(|loc| loc.crc)
    }

    /// How long a body is, from the index: nothing is read from disk.
    pub fn body_len(&self, id: BodyId) -> Option<u32> {
        self.inner.lock().unwrap().index.get(&id).map(|loc| loc.len)
    }

    /// Drop every TOAST body whose `BodyId` is not in `live_ids`, then
    /// compact the segments that lost enough bytes to be worth
    /// rewriting. Returns the number of bodies dropped by *this* call.
    ///
    /// `extra_segments` names segments already emptied out by a caller's
    /// own `delete_many_tracking_segments` — the startup orphan pass.
    /// Those ids are gone from the index by the time this runs, so the
    /// scan below can't rediscover their segments; folding them in here
    /// is what lets one compaction step cover both passes. They don't
    /// count toward the return value.
    ///
    /// Compaction is what makes reclamation stick: without it the bytes
    /// stay in the segment file and `BodyStore::open` re-indexes them on
    /// the next restart. It is deliberately *not* unconditional, though
    /// — see the threshold filter below. Compaction errors are
    /// non-fatal; the index drop already succeeded and the next regular
    /// tick will catch up.
    pub fn reclaim_stranded(
        &self,
        live_ids: &std::collections::HashSet<BodyId>,
        extra_segments: &HashSet<u64>,
    ) -> u64 {
        // Snapshot stranded ids and the segments they live in under one
        // lock; release before doing per-segment compaction (which
        // takes the lock itself).
        let (stranded, mut affected_segs): (Vec<BodyId>, HashSet<u64>) = {
            let inner = self.inner.lock().unwrap();
            let mut stranded = Vec::new();
            let mut segs = extra_segments.clone();
            for (id, loc) in inner.index.iter() {
                if !live_ids.contains(id) {
                    stranded.push(*id);
                    segs.insert(loc.seq);
                }
            }
            (stranded, segs)
        };

        let count = stranded.len() as u64;
        if !stranded.is_empty() {
            self.delete_many(&stranded);
        }
        if affected_segs.is_empty() {
            return count;
        }

        // Only rewrite segments that have actually gone sparse. Compaction
        // copies every *live* body out before unlinking, so a segment
        // that's still mostly live costs a full rewrite to reclaim a
        // sliver — the same trade `compaction_candidate` declines to make
        // on the background tick, and startup is the worst moment to pay
        // it, since the server isn't accepting connections yet. The cost
        // of declining: those bytes stay on disk and get re-counted on
        // every restart until enough deletes push the segment under the
        // threshold.
        {
            let inner = self.inner.lock().unwrap();
            affected_segs.retain(|seq| match inner.segments.get(seq) {
                Some(seg) if seg.total_bytes > 0 => {
                    (seg.live_bytes as f64 / seg.total_bytes as f64)
                        < COMPACTION_LIVE_RATIO_THRESHOLD
                }
                _ => false,
            });
        }
        if affected_segs.is_empty() {
            return count;
        }

        // A qualifying segment that is still the *current* write target
        // can't be compacted in place — `compact_segment` no-ops on it
        // (it can still accept appends, and unlinking it would lose the
        // next-write target) and the background tick skips it for the
        // same reason, so its garbage would sit there until the segment
        // fills. Force a rotation to seal it. Cost: a fresh 16-byte
        // segment file that the next put appends into. Gated on the
        // threshold check above, so a restart loop doesn't mint a new
        // segment on every boot.
        let current = self.inner.lock().unwrap().current_seq;
        if let Some(cur) = current
            && affected_segs.contains(&cur)
        {
            let mut inner = self.inner.lock().unwrap();
            if let Err(e) = inner.rotate(&self.dir) {
                tracing::warn!(
                    "TOAST reclamation: rotation failed: {} (the current \
                     segment's dead bodies will linger until it fills)",
                    e,
                );
                // Still the write target — compacting it would no-op.
                affected_segs.remove(&cur);
            } else {
                self.total_bytes
                    .fetch_add(FILE_HEADER_SIZE as u64, Ordering::Relaxed);
                self.segment_count.fetch_add(1, Ordering::Relaxed);
            }
        }

        // Compact each qualifying segment so the bytes physically leave
        // disk. compact_segment skips the (new) current segment.
        for seq in affected_segs {
            if let Err(e) = self.compact_segment(seq) {
                tracing::warn!(
                    "TOAST reclamation: compaction failed for segment {}: {} \
                     (bytes will linger until the next compaction tick)",
                    seq,
                    e,
                );
            }
        }

        count
    }

    /// Copy the bodies `ids` names out of TOAST into a new file at `to`,
    /// in a segment's format, and fsync it, for a start that is about to
    /// cut the WAL records naming them (#100). Once those records are gone
    /// nothing points at the bodies, and [`BodyStore::reclaim_stranded`]
    /// drops them. Each id comes with the CRC its WAL record holds, if it
    /// does: a body TOAST doesn't have, has other bytes for, or can't read
    /// is left out and counted. Nothing is written if TOAST has none.
    pub fn keep(&self, ids: &[(BodyId, Option<u32>)], to: &Path) -> io::Result<KeptBodies> {
        let held: Vec<(BodyId, Option<u32>)> = ids
            .iter()
            .copied()
            .filter(|&(id, wal_crc)| {
                self.body_crc(id)
                    .is_some_and(|crc| wal_crc.is_none_or(|w| w == crc))
            })
            .collect();
        let mut kept = KeptBodies {
            path: to.to_path_buf(),
            bodies: 0,
            gone: (ids.len() - held.len()) as u64,
        };
        if held.is_empty() {
            return Ok(kept);
        }
        // A start that kept them and then failed to cut the segment has
        // dropped them from TOAST since, so it may have some this one can't
        // get.
        if let Ok(before) = KeptFile::open(to)
            && before.len() > held.len()
        {
            kept.bodies = before.len() as u64;
            kept.gone = (ids.len() as u64).saturating_sub(kept.bodies);
            return Ok(kept);
        }
        write_durably(to, |tmp| {
            use std::io::Write;
            let mut out = io::BufWriter::new(File::create(tmp)?);
            out.write_all(&file_header())?;
            for &(id, wal_crc) in &held {
                match self.read_body_checked(id, wal_crc) {
                    Ok(body) => {
                        let crc = crc32fast::hash(&body);
                        out.write_all(&encode_body_header(id, body.len() as u32, crc))?;
                        out.write_all(&body)?;
                        kept.bodies += 1;
                    }
                    Err(e) => {
                        tracing::warn!("TOAST: body {} not kept: {e}", id.0);
                        kept.gone += 1;
                    }
                }
            }
            out.flush()
        })?;
        Ok(kept)
    }

    /// Pick a sealed segment (i.e. not the one currently being appended to)
    /// whose live ratio has dropped below `threshold` (in [0.0, 1.0]). The
    /// most-wasted segment wins; ties go to the lowest seq. Returns `None`
    /// when nothing qualifies.
    ///
    /// A segment with `total_bytes == 0` is impossible (file header is
    /// always written), but a segment with `live_bytes == 0` is the
    /// natural happy case — every body got deleted, so the entire file
    /// is reclaimable.
    pub fn compaction_candidate(&self, threshold: f64) -> Option<u64> {
        let threshold = threshold.clamp(0.0, 1.0);
        let inner = self.inner.lock().unwrap();
        if inner.failed {
            return None;
        }
        let current = inner.current_seq;
        let mut best: Option<(u64, f64)> = None;
        for (seq, seg) in inner.segments.iter() {
            if Some(*seq) == current {
                continue;
            }
            if seg.total_bytes == 0 {
                continue;
            }
            let ratio = seg.live_bytes as f64 / seg.total_bytes as f64;
            if ratio < threshold
                && best.as_ref().is_none_or(|(_, best_ratio)| ratio < *best_ratio)
            {
                best = Some((*seq, ratio));
            }
        }
        best.map(|(seq, _)| seq)
    }

    /// Compact a single segment: walk every live body still pointing at it,
    /// copy each into the current write segment, atomically swap the index
    /// entry, and unlink the old file. Returns the number of bodies migrated.
    ///
    /// Concurrency model: each per-body migration takes the inner lock for
    /// the index swap, with a stale-entry guard — if a delete or another
    /// compactor already moved the body, we skip and treat the freshly
    /// written copy as garbage that the next compaction will reclaim. A
    /// no-op for a non-existent or current segment.
    ///
    /// Corruption handling: when a body's on-disk CRC fails to verify, we
    /// log loudly, drop the entry from the index, and continue — one
    /// bit-rotted body must not block reclamation of an entire segment.
    /// The dropped `BodyId` becomes unreadable (`reserve`/`peek` will
    /// surface `INTERNAL_ERROR` to the client). Counted in
    /// [`BodyStore::bodies_dropped_corrupted`].
    pub fn compact_segment(&self, seq: u64) -> Result<u64, BodyStoreError> {
        // Snapshot live bodies in this segment under the lock. The list is
        // immutable from here on; concurrent puts/deletes touch the index,
        // not this snapshot.
        let (seg_file, body_ids, segment_total): (Arc<File>, Vec<(BodyId, BodyLocation)>, u64) = {
            let inner = self.inner.lock().unwrap();
            // Moving bodies needs fsyncs a failed one leaves untrusted.
            if inner.failed {
                return Err(stopped());
            }
            // Refuse to compact the current write segment — it can still
            // accept appends, and unlinking it would lose data.
            if Some(seq) == inner.current_seq {
                return Ok(0);
            }
            let seg = match inner.segments.get(&seq) {
                Some(s) => s,
                None => return Ok(0),
            };
            let file = Arc::clone(&seg.file);
            let total = seg.total_bytes;
            let bodies: Vec<(BodyId, BodyLocation)> = inner
                .index
                .iter()
                .filter(|(_, loc)| loc.seq == seq)
                .map(|(id, loc)| (*id, *loc))
                .collect();
            (file, bodies, total)
        };

        let mut migrated = 0u64;
        // Bit-rotted bodies discovered during this compaction. We collect
        // and delete them in one batch at the end of the loop instead of
        // calling self.delete() per body — a single delete_many takes the
        // inner mutex once instead of once per corrupt body.
        let mut corrupted: Vec<BodyId> = Vec::new();
        for (body_id, old_loc) in body_ids {
            // Read body + its existing record header from the old segment
            // outside the lock. Pulling the header lets us reuse the
            // original CRC instead of re-hashing the body, and validates
            // the move source against silent disk corruption.
            let mut header = [0u8; BODY_HEADER_SIZE];
            seg_file.read_exact_at(&mut header, old_loc.offset - BODY_HEADER_SIZE as u64)?;
            let (_, _, expected_crc) = decode_body_header(&header);
            let mut buf = vec![0u8; old_loc.len as usize];
            seg_file.read_exact_at(&mut buf, old_loc.offset)?;
            let found_crc = crc32fast::hash(&buf);
            if found_crc != expected_crc {
                // Bit-rot on disk. Drop this body from the index and keep
                // going — failing the whole compaction would pin the
                // entire segment indefinitely. Future reads of this
                // BodyId will hit NotFound (surfaced as INTERNAL_ERROR).
                tracing::error!(
                    body_id = body_id.0,
                    seq = old_loc.seq,
                    offset = old_loc.offset,
                    expected_crc = format!("{:08x}", expected_crc),
                    found_crc = format!("{:08x}", found_crc),
                    "TOAST corruption: dropping body during compaction",
                );
                corrupted.push(body_id);
                continue;
            }

            if self.migrate_body(body_id, &buf, expected_crc, old_loc)? {
                migrated += 1;
            }
        }
        if !corrupted.is_empty() {
            self.bodies_dropped_corrupted
                .fetch_add(corrupted.len() as u64, Ordering::Relaxed);
            self.delete_many(&corrupted);
        }

        // Force migrated bytes to disk before unlinking the old segment.
        // Without this, a crash after `remove_file` but before the kernel
        // writes the new segment through would lose every body we just
        // migrated. Rotation mid-migration already fsyncs sealed
        // segments (`Inner::rotate`), so only the current write segment
        // needs syncing here. Even when this pass moved nothing: an earlier
        // one that failed after moving bodies left the index pointing at
        // copies it hadn't fsynced. `fsync` skips the syscall when nothing
        // was written since the last one.
        self.fsync()?;

        // Tear down the old segment: drop from map, account, unlink. Any
        // outstanding read holding `Arc<File>` keeps its FD valid through
        // the unlink (POSIX semantics) — that's what makes this safe.
        let path = {
            let mut inner = self.inner.lock().unwrap();
            inner.segments.remove(&seq);
            segment_path(&self.dir, seq)
        };
        self.total_bytes
            .fetch_sub(segment_total, Ordering::Relaxed);
        self.segment_count.fetch_sub(1, Ordering::Relaxed);
        #[cfg(test)]
        crate::crash_sim::before("remove", &path);
        if std::fs::remove_file(&path).is_ok() {
            // Persist the unlink; a resurrected segment after a crash
            // double-counts its bodies against the storage budget.
            let _ = fsync_dir(&self.dir);
        }

        self.compactions_total.fetch_add(1, Ordering::Relaxed);
        self.bodies_migrated_total
            .fetch_add(migrated, Ordering::Relaxed);

        Ok(migrated)
    }

    /// Append a single migrated body to the current segment and atomically
    /// flip the index entry. Returns `Ok(true)` if migrated, `Ok(false)` if
    /// the index no longer points at `expected_old` (deleted or already
    /// migrated by a concurrent path). The caller passes the CRC from the
    /// original record so we don't re-hash bytes the read just verified.
    fn migrate_body(
        &self,
        body_id: BodyId,
        bytes: &[u8],
        crc: u32,
        expected_old: BodyLocation,
    ) -> Result<bool, BodyStoreError> {
        let mut inner = self.inner.lock().unwrap();

        // Stale-entry guard: only proceed if the index still points at the
        // exact (seq, offset) we just read from. Anything else means a
        // delete or a concurrent migration won the race.
        match inner.index.get(&body_id) {
            Some(loc) if loc.seq == expected_old.seq && loc.offset == expected_old.offset => {}
            _ => return Ok(false),
        }

        let new_location = self.append_body_locked(&mut inner, body_id, bytes, crc)?;
        inner.index.insert(body_id, new_location);

        // Live bytes are conserved across the move — the global atomic is
        // untouched. The old segment's per-segment live_bytes drops; the
        // bytes still occupy disk until the segment is unlinked.
        if let Some(old_seg) = inner.segments.get_mut(&expected_old.seq) {
            old_seg.live_bytes = old_seg.live_bytes.saturating_sub(bytes.len() as u64);
        }

        Ok(true)
    }
}

impl Inner {
    /// Run one of the rotation's fsyncs. One that fails (or is made to, in a
    /// test) stops the store ([`Inner::fail`]).
    fn sync(&mut self, fsync: impl FnOnce() -> io::Result<()>) -> io::Result<()> {
        let result = if self.fails(Op::Fsync) {
            Err(injected())
        } else {
            fsync()
        };
        if let Err(e) = &result {
            self.fail(e);
        }
        result
    }

    /// Stop the store after a failed fsync (`failed`).
    fn fail(&mut self, e: &io::Error) {
        if !self.failed {
            tracing::error!(
                "TOAST fsync error: {e}; refusing TOAST writes and syncs until restart"
            );
        }
        self.failed = true;
    }

    /// Whether this `op` is to fail: only ever in tests ([`Faults`]).
    #[cfg(test)]
    fn fails(&mut self, op: Op) -> bool {
        self.faults.fails(op)
    }

    #[cfg(not(test))]
    fn fails(&mut self, _op: Op) -> bool {
        false
    }

    /// Whether a write of `len` bytes is to fail, and if so how many of
    /// them reach the file first: only ever in tests ([`Faults`]).
    #[cfg(test)]
    fn failing_write(&mut self, len: usize) -> Option<usize> {
        self.fails(Op::Write).then(|| self.faults.cut(len))
    }

    #[cfg(not(test))]
    fn failing_write(&mut self, _len: usize) -> Option<usize> {
        None
    }

    fn rotate(&mut self, dir: &Path) -> Result<(), BodyStoreError> {
        if self.failed {
            return Err(stopped());
        }
        // Seal the previous segment durably before flipping current_seq —
        // otherwise its tail bytes may not survive a crash.
        if let Some(prev_seq) = self.current_seq
            && let Some(prev) = self.segments.get_mut(&prev_seq)
        {
            let path = segment_path(dir, prev_seq);
            // It may end in zeros no body used, or in part of a record whose
            // write failed. Sealed, a start would find either as damage.
            prev.cut_to_bodies(&path)?;
            let file = Arc::clone(&prev.file);
            self.sync(|| fsync_file(&path, || file.sync_all()))?;
            // Sealed: nothing more goes in it, even if the rest of this
            // fails. A start takes every segment but the newest as fsynced,
            // so writing on in it while a newer file is there would have its
            // unsynced tail refused as damage after a crash.
            self.current_seq = None;
        }

        // The seq is taken only once its segment is made: a rotation that
        // fails leaves at most this file, the newest, which the next one
        // makes again and a start repairs.
        let seq = self.next_seq;
        let path = segment_path(dir, seq);
        if self.fails(Op::Write) {
            return Err(injected().into());
        }
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&path)?;
        if let Some(cut) = self.failing_write(FILE_HEADER_SIZE) {
            file.write_all_at(&file_header()[..cut], 0)?;
            return Err(injected().into());
        }
        write_file_header(&mut file)?;
        self.sync(|| fsync_file(&path, || file.sync_data()))?;
        // Persist the dirent — an fsynced segment that vanishes from the
        // directory after a crash loses every acked body in it.
        self.sync(|| fsync_dir(dir))?;
        self.next_seq += 1;

        self.segments.insert(
            seq,
            Segment {
                file: Arc::new(file),
                total_bytes: FILE_HEADER_SIZE as u64,
                filled: 0,
                no_fill_before: 0,
                live_bytes: 0,
            },
        );
        self.current_seq = Some(seq);
        Ok(())
    }
}

// --- File-level helpers ---

pub(crate) fn segment_path(dir: &Path, seq: u64) -> PathBuf {
    dir.join(format!("{}{:06}", TOAST_FILE_PREFIX, seq))
}

/// The numbers of the segments in `dir`, oldest first.
pub(crate) fn list_segment_seqs(dir: &Path) -> io::Result<Vec<u64>> {
    crate::wal::list_seqs(dir, TOAST_FILE_PREFIX)
}

/// fsync a directory so file creations/unlinks inside it survive a crash.
/// POSIX only persists dirents when the directory itself is synced; an
/// fsynced file can still vanish wholesale if its dirent never lands.
pub fn fsync_dir(dir: &Path) -> io::Result<()> {
    #[cfg(test)]
    return crate::crash_sim::fsync_dir(dir, || File::open(dir)?.sync_all());
    #[cfg(not(test))]
    File::open(dir)?.sync_all()
}

/// Run `fsync`, an fsync of `path`. A test's crash recorder sees each one
/// ([`crate::crash_sim`]).
pub fn fsync_file(path: &Path, fsync: impl FnOnce() -> io::Result<()>) -> io::Result<()> {
    #[cfg(test)]
    return crate::crash_sim::fsync_file(path, fsync);
    #[cfg(not(test))]
    {
        let _ = path;
        fsync()
    }
}

/// Copy `from` to `to`, fsyncing the copy and its directory, so `from` can
/// then be cut short without a crash leaving the cut but not the copy. The
/// copy is written beside `to` and renamed into place once whole, so one
/// that fails partway (a full disk) leaves nothing that looks like a copy.
pub(crate) fn copy_durably(from: &Path, to: &Path) -> io::Result<()> {
    write_durably(to, |tmp| fs::copy(from, tmp).map(drop))
}

/// Make `to` with `write`, which writes the file it's given, and fsync it
/// and its directory, as [`copy_durably`] does a copy: what `write` makes is
/// renamed to `to` only once whole.
pub(crate) fn write_durably(
    to: &Path,
    write: impl FnOnce(&Path) -> io::Result<()>,
) -> io::Result<()> {
    let mut os = to.as_os_str().to_os_string();
    os.push(".tmp");
    let tmp = PathBuf::from(os);
    let written = write(&tmp).and_then(|()| {
        fsync_file(&tmp, || File::open(&tmp)?.sync_all())?;
        #[cfg(test)]
        crate::crash_sim::before("rename", &tmp);
        fs::rename(&tmp, to)?;
        #[cfg(test)]
        crate::crash_sim::renamed(&tmp, to);
        Ok(())
    });
    if let Err(e) = written {
        let _ = fs::remove_file(&tmp);
        return Err(e);
    }
    match to.parent() {
        Some(dir) if !dir.as_os_str().is_empty() => fsync_dir(dir),
        _ => fsync_dir(Path::new(".")),
    }
}

fn encode_body_header(body_id: BodyId, len: u32, crc: u32) -> [u8; BODY_HEADER_SIZE] {
    let mut h = [0u8; BODY_HEADER_SIZE];
    h[0..8].copy_from_slice(&body_id.0.to_le_bytes());
    h[8..12].copy_from_slice(&len.to_le_bytes());
    h[12..16].copy_from_slice(&crc.to_le_bytes());
    let header_crc = crc32fast::hash(&h[0..16]);
    h[16..20].copy_from_slice(&header_crc.to_le_bytes());
    h
}

/// Whether a version 2 body header's `header_crc32` matches its other bytes.
fn body_header_crc_ok(h: &[u8; BODY_HEADER_SIZE]) -> bool {
    crc32fast::hash(&h[0..16]) == u32::from_le_bytes([h[16], h[17], h[18], h[19]])
}

/// A body header's id, body length and body CRC.
fn decode_body_header(h: &[u8; BODY_HEADER_SIZE]) -> (BodyId, u32, u32) {
    let body_id = BodyId(u64::from_le_bytes([
        h[0], h[1], h[2], h[3], h[4], h[5], h[6], h[7],
    ]));
    let len = u32::from_le_bytes([h[8], h[9], h[10], h[11]]);
    let crc = u32::from_le_bytes([h[12], h[13], h[14], h[15]]);
    (body_id, len, crc)
}

fn file_header() -> [u8; FILE_HEADER_SIZE] {
    let mut buf = [0u8; FILE_HEADER_SIZE];
    buf[0..4].copy_from_slice(TOAST_MAGIC);
    buf[4..8].copy_from_slice(&TOAST_VERSION.to_le_bytes());
    buf
}

/// A file of bodies a start kept ([`BodyStore::keep`]), read for `tuber wal
/// dump`: the record headers are read when it's opened, a body when asked.
pub(crate) struct KeptFile {
    file: File,
    /// Each body's offset, length and CRC.
    index: IdMap<BodyId, (u64, u32, u32)>,
    damaged_at: Option<u64>,
}

impl KeptFile {
    pub(crate) fn open(path: &Path) -> io::Result<KeptFile> {
        let file = File::open(path)?;
        let len = file.metadata()?.len();
        let mut header = [0u8; FILE_HEADER_SIZE];
        let readable = file.read_exact_at(&mut header, 0).is_ok();
        if !readable || header[..8] != file_header()[..8] {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "not a file of kept bodies: its header isn't TOAST v2's",
            ));
        }
        let mut index = IdMap::default();
        let mut at = FILE_HEADER_SIZE as u64;
        let mut damaged_at = None;
        while at < len {
            let mut h = [0u8; BODY_HEADER_SIZE];
            let read = file.read_exact_at(&mut h, at).is_ok() && body_header_crc_ok(&h);
            let (id, body_len, crc) = decode_body_header(&h);
            let body_at = at + BODY_HEADER_SIZE as u64;
            if !read || body_at + u64::from(body_len) > len {
                damaged_at = Some(at);
                break;
            }
            index.insert(id, (body_at, body_len, crc));
            at = body_at + u64::from(body_len);
        }
        Ok(KeptFile {
            file,
            index,
            damaged_at,
        })
    }

    /// How many bodies it holds.
    pub(crate) fn len(&self) -> usize {
        self.index.len()
    }

    /// Where a record that doesn't read starts, if one does: the bodies
    /// from there on aren't read.
    pub(crate) fn damaged_at(&self) -> Option<u64> {
        self.damaged_at
    }

    /// Body `id`, if the file has it. `wal_crc` is the CRC the WAL's record
    /// holds for it, if it does. A body whose CRC isn't its record's, or
    /// the WAL's, is an `InvalidData` error.
    pub(crate) fn read(&self, id: BodyId, wal_crc: Option<u32>) -> io::Result<Option<Vec<u8>>> {
        let Some(&(at, len, crc)) = self.index.get(&id) else {
            return Ok(None);
        };
        let mut body = vec![0u8; len as usize];
        self.file.read_exact_at(&mut body, at)?;
        let found = crc32fast::hash(&body);
        if found != crc || wal_crc.is_some_and(|w| w != crc) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "body {} has CRC {found:08x}, its record {crc:08x}{}",
                    id.0,
                    wal_crc.map_or(String::new(), |w| format!(" and the WAL's {w:08x}")),
                ),
            ));
        }
        Ok(Some(body))
    }
}

fn write_file_header(file: &mut File) -> io::Result<()> {
    use std::io::Write;
    file.write_all(&file_header())?;
    Ok(())
}

struct ScanEntry {
    body_id: BodyId,
    body_offset: u64,
    len: u32,
    crc: u32,
}

/// An error if a newer tuber wrote the segment at `path`. One with no header to
/// say so is the scan's business.
fn refuse_newer(path: &Path) -> Result<(), BodyStoreError> {
    let mut hbuf = [0u8; FILE_HEADER_SIZE];
    if File::open(path)?.read_exact(&mut hbuf).is_err() || &hbuf[0..4] != TOAST_MAGIC {
        return Ok(());
    }
    let version = u32::from_le_bytes([hbuf[4], hbuf[5], hbuf[6], hbuf[7]]);
    if written_by_a_newer_tuber(version, TOAST_VERSION) {
        return Err(BodyStoreError::Newer(NewerFormat {
            store: "TOAST",
            segment: path.to_path_buf(),
            version,
            reads: TOAST_VERSION_NO_HEADER_CRC..=TOAST_VERSION,
        }));
    }
    Ok(())
}

/// What's wrong with the TOAST segment at `path`, all of which was fsynced, so
/// that none of it is a write a crash cut short. Changes nothing.
pub(crate) fn damage_in(path: &Path) -> Result<Option<String>, BodyStoreError> {
    refuse_newer(path)?;
    let mut file = File::open(path)?;
    let _ = crate::page_cache::forget(&file);
    let scan = scan_segment(&mut file, path, None, None)?;
    Ok(scan.damage.map(|damage| damage.what))
}

struct SegmentScan {
    entries: Vec<ScanEntry>,
    /// Bytes consumed by the file header plus all complete body records.
    /// A truncated tail is treated as not-present and the segment will be
    /// re-appended past `consumed` on next write.
    consumed: u64,
    version: u32,
    /// Damage a crash can't explain. `entries` holds the bodies before it.
    damage: Option<Damage>,
    /// What the scan repaired of what a crash leaves: what it found and
    /// what it did.
    repaired: Option<(String, ChangeAction)>,
}

struct Damage {
    /// Completes "TOAST segment <path> ...".
    what: String,
    /// No usable file header, so no bodies at all.
    unusable: bool,
}

impl SegmentScan {
    fn unusable(what: String) -> Self {
        SegmentScan {
            entries: Vec::new(),
            consumed: 0,
            version: 0,
            damage: Some(Damage {
                what,
                unusable: true,
            }),
            repaired: None,
        }
    }
}

/// The error that stops startup at a damaged segment. `why` says how we know
/// a crash can't explain it (ending in a space), or is empty.
fn damaged_segment_error(path: &Path, damage: &str, why: &str) -> BodyStoreError {
    BodyStoreError::Damaged(format!(
        "TOAST segment {} {damage}. {why}Starting without the bodies from there on would \
         drop the jobs they belong to. Restore the WAL directory from a backup, or start \
         with --wal-skip-corrupt (env TUBER_WAL_SKIP_CORRUPT) to start without them, \
         keeping the damaged segment as {}.",
        path.display(),
        crate::wal::free_sidecar_path(path).display(),
    ))
}

/// The error that stops a `--wal-skip-corrupt` start at a damaged segment it
/// can't keep a copy of. Cutting the segment without one would destroy the
/// bodies past the damage, which may still be recoverable.
fn uncopied_segment_error(
    path: &Path,
    aside: &Path,
    damage: &str,
    err: &io::Error,
) -> BodyStoreError {
    BodyStoreError::Damaged(format!(
        "TOAST segment {} {damage}. --wal-skip-corrupt starts with the bodies before the \
         damage and cuts the segment there, but couldn't keep a copy of it as {} first \
         ({err}), and cutting it without one would destroy the bodies past the damage. \
         Free some disk space, or fix whatever stopped the copy, and start again with \
         --wal-skip-corrupt, or restore the WAL directory from a backup.",
        path.display(),
        aside.display(),
    ))
}

fn short_segment_error(path: &Path, len: u64, recovery_point: u64) -> BodyStoreError {
    BodyStoreError::Damaged(format!(
        "TOAST segment {} ends at byte {len}, before the TOAST recovery point the WAL recorded \
         at byte {recovery_point}: bodies that were fsynced are gone, which a crash can't \
         explain. Starting without them would drop the jobs they belong to. Restore the WAL \
         directory from a backup, or start with --wal-skip-corrupt (env \
         TUBER_WAL_SKIP_CORRUPT) to start without them.",
        path.display(),
    ))
}

/// Walk a segment's body headers. `torn_from` is where a crash could have
/// cut the segment short: `None` for an older segment, and for the newest
/// the WAL's recovery point (0 without one). Damage from there on is a
/// write cut short and is truncated here. Damage anywhere else is reported
/// in `damage`, with the file left untouched.
///
/// `check_from` is where bodies are read and their CRCs checked from: the
/// same, but nowhere if the WAL can't say (one from before v9), as then all
/// of the newest segment might have been fsynced, and cutting it at a body
/// that has gone bad since would take the good ones after it.
fn scan_segment(
    file: &mut File,
    path: &Path,
    torn_from: Option<u64>,
    check_from: Option<u64>,
) -> Result<SegmentScan, BodyStoreError> {
    file.seek(SeekFrom::Start(0))?;
    let file_len = file.metadata()?.len();
    let tearable = |offset: u64| torn_from.is_some_and(|t| offset >= t);

    if file_len < FILE_HEADER_SIZE as u64 {
        if !tearable(0) {
            // rotate() fsyncs a segment's header before the next segment
            // exists or a recovery point names it, so one this short there
            // was cut down afterwards.
            return Ok(SegmentScan::unusable(format!(
                "is {file_len} bytes, shorter than its file header"
            )));
        }
        // Crash artifact: rotate() creates the segment and writes its
        // header non-atomically, so a crash can leave 0..FILE_HEADER_SIZE
        // bytes behind. No complete body record fits in such a file, so
        // repair the header in place. Adopting the file bare would let
        // appends start at offset 0 — producing a headerless segment that
        // fails the scan (BadMagic) on the *next* restart.
        let repaired = (file_len > 0).then(|| {
            tracing::warn!(
                "TOAST: segment with torn file header ({} bytes), rewriting header",
                file_len,
            );
            (
                format!("is {file_len} bytes, shorter than its file header"),
                ChangeAction::HeaderRewritten,
            )
        });
        #[cfg(test)]
        crate::crash_sim::before("cut", path);
        file.set_len(0)?;
        file.seek(SeekFrom::Start(0))?;
        write_file_header(file)?;
        fsync_file(path, || file.sync_data())?;
        return Ok(SegmentScan {
            entries: Vec::new(),
            consumed: FILE_HEADER_SIZE as u64,
            version: TOAST_VERSION,
            damage: None,
            repaired,
        });
    }

    let mut hbuf = [0u8; FILE_HEADER_SIZE];
    file.read_exact(&mut hbuf)?;
    if &hbuf[0..4] != TOAST_MAGIC {
        return Ok(SegmentScan::unusable("has a bad file header".to_string()));
    }
    let version = u32::from_le_bytes([hbuf[4], hbuf[5], hbuf[6], hbuf[7]]);
    if version != TOAST_VERSION && version != TOAST_VERSION_NO_HEADER_CRC {
        // No version a tuber could have written: `BodyStore::open` refused a
        // newer tuber's before the scan. So it's damage, like a bad magic.
        return Ok(SegmentScan::unusable(format!(
            "has a bad file header (version {version})"
        )));
    }
    let check_header_crc = version == TOAST_VERSION;

    let mut entries = Vec::new();
    let mut offset = FILE_HEADER_SIZE as u64;
    let mut damage = None;
    let mut repaired = None;
    let mut body = Vec::new();

    while offset < file_len {
        if offset + BODY_HEADER_SIZE as u64 > file_len {
            damage = Some(format!("ends in a partial body header at offset {offset}"));
            break;
        }
        let mut bh = [0u8; BODY_HEADER_SIZE];
        read_scanned(file, &mut bh, offset).map_err(|e| {
            let what = format!("{path:?}: can't read the body header at offset {offset}: {e}");
            io::Error::new(e.kind(), what)
        })?;
        if check_header_crc && !body_header_crc_ok(&bh) {
            damage = Some(format!("has a corrupt body header at offset {offset}"));
            break;
        }
        let (body_id, len, crc) = decode_body_header(&bh);
        let body_offset = offset + BODY_HEADER_SIZE as u64;
        let next_offset = body_offset + len as u64;
        if next_offset > file_len {
            damage = Some(format!(
                "has a body at offset {offset} running {} bytes past the end of the file",
                next_offset - file_len
            ));
            break;
        }
        // A body's CRC is checked when it's read, not here, as reading every
        // body would make a start slow. But past the recovery point no fsync
        // is known to have covered it, and if it went over zeros the file
        // already had, a crash can have kept its header and lost some of it.
        if check_from.is_some_and(|c| offset >= c) {
            body.resize(len as usize, 0);
            if let Err(e) = read_scanned(file, &mut body, body_offset) {
                // A bad sector, not a write cut short. Cutting here would
                // take the good bodies after it, and compaction may have left
                // the only copy of an old one there. So it stays, as one
                // before the recovery point does, whose bytes aren't read
                // here: a reserve that can't read it buries its job.
                tracing::error!(
                    "TOAST: {path:?}: can't read body {} at offset {offset}: {e}; keeping it and \
                     going on. Its job is buried if it still can't be read when it's reserved",
                    body_id.0,
                );
            } else if crc32fast::hash(&body) != crc {
                damage = Some(format!(
                    "has a body at offset {offset}, past the TOAST recovery point, that fails \
                     its CRC"
                ));
                break;
            }
        }
        entries.push(ScanEntry { body_id, body_offset, len, crc });
        offset = next_offset;
    }

    // What can't be read isn't known to be zeros, so it's cut as a torn tail is,
    // with a warning: the damage at `offset` ends the bodies either way.
    let unused =
        damage.is_some() && tearable(offset) && all_zeros_from(file, offset).unwrap_or(false);
    if unused {
        // What a strict-mode server hadn't used when it was killed ([`Fill`]).
        // A header of zeros fails its CRC, so they can't be bodies. They have
        // to be cut, or the start fails: the segment may stop being the
        // newest, and in an older one they're damage.
        tracing::info!(
            "TOAST: {path:?} ends in {} it hadn't used when its server stopped; cutting them off",
            format_bytes(file_len - offset),
        );
        #[cfg(test)]
        crate::crash_sim::before("cut", path);
        file.set_len(offset)?;
        fsync_file(path, || file.sync_all())?;
        damage = None;
    } else if damage.is_some() && tearable(offset) {
        // A torn tail: a partial record after the last complete one. Drop
        // it now. If left in place, a later append writes at `offset` but the
        // older stray bytes beyond the new record survive, where a subsequent
        // scan could parse them as a phantom body record — worst case
        // advancing next_body_id toward u64::MAX permanently.
        tracing::warn!(
            "TOAST: truncating torn tail ({} stray bytes) at offset {}",
            file_len - offset,
            offset,
        );
        #[cfg(test)]
        crate::crash_sim::before("cut", path);
        file.set_len(offset)?;
        fsync_file(path, || file.sync_data())?;
        repaired = damage.take().map(|what| {
            let dropped = file_len - offset;
            (
                what,
                ChangeAction::Cut {
                    at: offset,
                    dropped,
                },
            )
        });
    }

    Ok(SegmentScan {
        entries,
        consumed: offset,
        version,
        damage: damage.map(|what| Damage {
            what,
            unusable: false,
        }),
        repaired,
    })
}

/// Fill `buf` from `offset` of a segment being scanned.
fn read_scanned(file: &File, buf: &mut [u8], offset: u64) -> io::Result<()> {
    #[cfg(test)]
    bad_sector::check(offset, buf.len())?;
    file.read_exact_at(buf, offset)
}

/// A byte the scan can't read, for tests.
#[cfg(test)]
mod bad_sector {
    use std::cell::Cell;
    use std::io;

    thread_local!(static AT: Cell<Option<u64>> = const { Cell::new(None) });

    pub fn set(at: Option<u64>) {
        AT.set(at);
    }

    pub fn check(from: u64, len: usize) -> io::Result<()> {
        match AT.get() {
            Some(at) if (from..from + len as u64).contains(&at) => {
                Err(io::Error::from_raw_os_error(libc::EIO))
            }
            _ => Ok(()),
        }
    }
}

/// Whether `file` holds nothing but zeros from `offset` on.
fn all_zeros_from(file: &File, offset: u64) -> io::Result<bool> {
    let mut buf = vec![0u8; 64 * 1024];
    let mut at = offset;
    loop {
        #[cfg(test)]
        bad_sector::check(at, buf.len())?;
        match file.read_at(&mut buf, at)? {
            0 => return Ok(true),
            n if !crate::wal::all_zeros(&buf[..n]) => return Ok(false),
            n => at += n as u64,
        }
    }
}

/// Where the unused zeros at the end of the segment `data` start, if it ends
/// in some, for the crash tests.
#[cfg(test)]
pub(crate) fn unused_zeros(data: &[u8]) -> Option<usize> {
    let mut at = FILE_HEADER_SIZE;
    while let Some(h) = data.get(at..at + BODY_HEADER_SIZE) {
        let h: &[u8; BODY_HEADER_SIZE] = h.try_into().unwrap();
        let next = at + BODY_HEADER_SIZE + decode_body_header(h).1 as usize;
        if !body_header_crc_ok(h) || next > data.len() {
            break;
        }
        at = next;
    }
    let rest = data.get(at..)?;
    (!rest.is_empty() && crate::wal::all_zeros(rest)).then_some(at)
}

// --- Tests ---

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    const FILL: Fill = Fill {
        zeros: 4096,
        most: 1024,
    };

    fn strict(dir: &Path, segment_size: u64) -> BodyStore {
        BodyStore::open(dir, segment_size).unwrap().with_fill(FILL)
    }

    fn file_len(dir: &Path, seq: u64) -> u64 {
        fs::metadata(segment_path(dir, seq)).unwrap().len()
    }

    #[test]
    fn an_fsync_writes_zeros_ahead_and_the_bodies_go_over_them() {
        let dir = tempfile::tempdir().unwrap();
        let bs = strict(dir.path(), 1024 * 1024);
        let mut ids = vec![bs.write_body(&[1; 500]).unwrap()];
        assert_eq!(bs.unused_bytes(), 0, "none before the first fsync");
        let point = bs.fsync().unwrap().unwrap();
        assert_eq!(point.offset, bs.total_bytes(), "zeros aren't bodies");
        assert_eq!(bs.unused_bytes(), FILL.zeros);
        let len = file_len(dir.path(), 0);
        assert_eq!(len, bs.total_bytes() + FILL.zeros);
        for n in 2..9 {
            ids.push(bs.write_body(&[n; 500]).unwrap());
            bs.fsync().unwrap();
            assert_eq!(file_len(dir.path(), 0), len, "body {n} grew the file");
        }
        // The next goes past them, and its fsync writes more.
        ids.push(bs.write_body(&[9; 500]).unwrap());
        bs.fsync().unwrap();
        assert_eq!(bs.unused_bytes(), FILL.zeros);
        assert_eq!(bs.durable_segments()[0].len, bs.total_bytes());
        for (i, &id) in ids.iter().enumerate() {
            assert_eq!(bs.read_body(id).unwrap(), [i as u8 + 1; 500]);
        }
    }

    #[test]
    fn an_fsync_with_a_lot_to_write_adds_no_zeros() {
        let dir = tempfile::tempdir().unwrap();
        let bs = strict(dir.path(), 1024 * 1024);
        bs.write_body(&[1; 2000]).unwrap();
        bs.fsync().unwrap();
        assert_eq!(bs.unused_bytes(), 0);
        for _ in 0..4 {
            bs.write_body(&[1; 500]).unwrap();
        }
        bs.fsync().unwrap();
        assert_eq!(bs.unused_bytes(), 0, "four bodies, more than `most` together");
    }

    #[test]
    fn a_store_with_no_fill_adds_no_zeros() {
        let dir = tempfile::tempdir().unwrap();
        let bs = open(dir.path());
        bs.write_body(&[1; 500]).unwrap();
        bs.fsync().unwrap();
        assert_eq!(bs.unused_bytes(), 0);
        assert_eq!(file_len(dir.path(), 0), bs.total_bytes());
    }

    #[test]
    fn a_kill_leaves_zeros_and_a_start_cuts_them_quietly() {
        let dir = tempfile::tempdir().unwrap();
        let bs = strict(dir.path(), 1024 * 1024);
        // One that ends in zeros itself keeps them.
        let id = bs.write_body(&[0; 500]).unwrap();
        let point = bs.fsync().unwrap();
        let used = bs.total_bytes();
        drop(bs);
        assert!(file_len(dir.path(), 0) > used);
        let bs =
            BodyStore::open_with_recovery_point(dir.path(), 1024 * 1024, false, point).unwrap();
        assert!(bs.startup_changes().is_empty(), "{:?}", bs.startup_changes());
        assert_eq!(file_len(dir.path(), 0), used);
        assert_eq!(bs.synced_point(), point);
        assert_eq!(bs.read_body(id).unwrap(), [0; 500]);
    }

    #[test]
    fn a_rotation_and_a_clean_stop_leave_no_zeros() {
        let dir = tempfile::tempdir().unwrap();
        let bs = strict(dir.path(), 4096);
        while bs.segment_count() < 3 {
            bs.write_body(&[1; 500]).unwrap();
            bs.fsync().unwrap();
        }
        assert!(bs.unused_bytes() > 0);
        assert!(file_len(dir.path(), 2) <= 4096, "zeros past a segment's size");
        bs.cut_unused().unwrap();
        assert_eq!(bs.unused_bytes(), 0);
        let lens: u64 = (0..3).map(|seq| file_len(dir.path(), seq)).sum();
        assert_eq!(lens, bs.total_bytes());
        // And it goes on from there, should anything more be written.
        let id = bs.write_body(&[7; 500]).unwrap();
        bs.fsync().unwrap();
        assert_eq!(bs.read_body(id).unwrap(), [7; 500]);
    }

    #[test]
    fn zeros_at_the_end_of_an_older_segment_are_damage() {
        let dir = tempfile::tempdir().unwrap();
        let bs = strict(dir.path(), 1024);
        while bs.segment_count() < 2 {
            bs.write_body(&[1; 500]).unwrap();
        }
        drop(bs);
        let f = OpenOptions::new().write(true).open(segment_path(dir.path(), 0)).unwrap();
        f.set_len(f.metadata().unwrap().len() + 100).unwrap();
        let err = BodyStore::open(dir.path(), 1024).err().expect("refused");
        assert!(matches!(err, BodyStoreError::Damaged(_)), "{err}");
    }

    /// Three 500-byte bodies, the first fsynced, with some bytes of the second
    /// zeros still, as a power cut can leave them.
    fn with_a_hole(dir: &Path) -> (Option<DurablePoint>, [BodyId; 3]) {
        let bs = strict(dir, 1024 * 1024);
        let a = bs.write_body(&[1; 500]).unwrap();
        let point = bs.fsync().unwrap();
        let b = bs.write_body(&[2; 500]).unwrap();
        let c = bs.write_body(&[3; 500]).unwrap();
        let at = point.unwrap().offset + BODY_HEADER_SIZE as u64 + 200;
        let f = OpenOptions::new().write(true).open(segment_path(dir, 0)).unwrap();
        f.write_all_at(&[0; 100], at).unwrap();
        (point, [a, b, c])
    }

    #[test]
    fn a_body_a_crash_left_a_hole_in_is_cut_past_the_recovery_point() {
        let dir = tempfile::tempdir().unwrap();
        let (point, [a, b, c]) = with_a_hole(dir.path());
        let bs =
            BodyStore::open_with_recovery_point(dir.path(), 1024 * 1024, false, point).unwrap();
        assert_eq!(bs.read_body(a).unwrap(), [1; 500]);
        assert!(!bs.contains_body(b) && !bs.contains_body(c));
        assert_eq!(file_len(dir.path(), 0), point.unwrap().offset);
        assert!(matches!(
            bs.startup_changes(),
            [StartupChange { lost: false, action: ChangeAction::Cut { .. }, .. }]
        ));
    }

    #[test]
    fn a_bad_body_no_crash_explains_does_not_take_the_ones_after_it() {
        // Fsynced, or for all the WAL says it was: it's refused when it's
        // read, as ever.
        for know in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let (point, [_, b, c]) = with_a_hole(dir.path());
            let end = DurablePoint {
                seq: 0,
                offset: point.unwrap().offset + 2 * (BODY_HEADER_SIZE as u64 + 500),
            };
            let bs = BodyStore::open_with_recovery_point(
                dir.path(),
                1024 * 1024,
                false,
                know.then_some(end),
            )
            .unwrap();
            assert!(matches!(bs.read_body(b), Err(BodyStoreError::BadCrc { .. })));
            assert_eq!(bs.read_body(c).unwrap(), [3; 500]);
        }
    }

    #[test]
    fn a_body_the_disk_cannot_read_takes_no_others_with_it() {
        let dir = tempfile::tempdir().unwrap();
        let bs = strict(dir.path(), 1024 * 1024);
        let ids: Vec<BodyId> = (1..=5).map(|n| bs.write_body(&[n; 500]).unwrap()).collect();
        let len = bs.total_bytes();
        drop(bs);
        let record = BODY_HEADER_SIZE as u64 + 500;
        let third = FILE_HEADER_SIZE as u64 + 2 * record;
        let open = |bad| {
            bad_sector::set(Some(bad));
            let start = Some(DurablePoint::START);
            let bs = BodyStore::open_with_recovery_point(dir.path(), 1024 * 1024, false, start);
            bad_sector::set(None);
            bs
        };
        let bs = open(third + 200).unwrap();
        assert!(bs.startup_changes().is_empty(), "{:?}", bs.startup_changes());
        assert_eq!(file_len(dir.path(), 0), len);
        for (n, &id) in (1..).zip(&ids) {
            assert_eq!(bs.read_body(id).unwrap(), [n; 500]);
        }
        drop(bs);
        // Without a header there's no telling where the next body is.
        let err = open(third + 4).err().expect("refused").to_string();
        assert!(err.contains("body.000000") && err.contains(&third.to_string()), "{err}");
        assert_eq!(file_len(dir.path(), 0), len, "left as it was");
    }

    #[test]
    fn zeros_the_disk_cannot_read_are_cut_off() {
        let dir = tempfile::tempdir().unwrap();
        let bs = strict(dir.path(), 1024 * 1024);
        let id = bs.write_body(&[1; 500]).unwrap();
        let point = bs.fsync().unwrap();
        let used = bs.total_bytes();
        drop(bs);
        bad_sector::set(Some(used + 1000));
        let bs = BodyStore::open_with_recovery_point(dir.path(), 1024 * 1024, false, point);
        bad_sector::set(None);
        let bs = bs.unwrap();
        assert_eq!(file_len(dir.path(), 0), used);
        assert_eq!(bs.read_body(id).unwrap(), [1; 500]);
    }

    #[test]
    fn zeros_that_do_not_fit_on_the_disk_are_gone_without() {
        let dir = tempfile::tempdir().unwrap();
        let bs = strict(dir.path(), 1024 * 1024);
        let a = bs.write_body(&[1; 500]).unwrap();
        bs.inject_faults(Faults {
            writes: true,
            failures: Some(1),
            ..Faults::default()
        });
        bs.fsync().expect("the bodies are synced all the same");
        assert_eq!(bs.faults_injected(), 1);
        assert_eq!(bs.unused_bytes(), 0);
        assert_eq!(file_len(dir.path(), 0), bs.total_bytes(), "gives the room back");
        // Not tried again at every fsync.
        let b = bs.write_body(&[2; 500]).unwrap();
        bs.fsync().unwrap();
        assert_eq!(bs.unused_bytes(), 0);
        assert_eq!(bs.read_body(a).unwrap(), [1; 500]);
        assert_eq!(bs.read_body(b).unwrap(), [2; 500]);
    }

    fn open(dir: &Path) -> BodyStore {
        BodyStore::open(dir, 1024 * 1024).expect("open body store")
    }

    #[test]
    fn a_write_that_fails_partway_leaves_nothing_a_start_refuses() {
        // A full disk can take part of a record. The next write starts where
        // it did, so if that next body rotates, the part is left behind the
        // end of a sealed segment.
        for seed in 0..20 {
            let dir = tempfile::tempdir().unwrap();
            let bs = BodyStore::open(dir.path(), 1024).unwrap();
            bs.write_body(&[1; 500]).unwrap();
            bs.inject_faults(Faults {
                writes: true,
                failures: Some(1),
                seed,
                ..Faults::default()
            });
            assert!(bs.write_body(&[2; 400]).is_err());
            assert_eq!(bs.faults_injected(), 1);
            let id = bs.write_body(&[3; 600]).unwrap();
            bs.fsync().unwrap();
            drop(bs);
            let bs = BodyStore::open(dir.path(), 1024)
                .unwrap_or_else(|e| panic!("seed {seed}: {e}"));
            assert_eq!(bs.read_body(id).unwrap(), [3; 600]);
        }
    }

    #[test]
    fn after_a_failed_fsync_nothing_more_is_trusted_to_the_disk() {
        // Linux can drop the pages a failed fsync couldn't write and report
        // the next fsync of the file done. A compaction tried again after
        // one failed found nothing left to move, fsynced, and removed the
        // segment, though the copies it had moved might never be written.
        let dir = tempfile::tempdir().unwrap();
        let bs = BodyStore::open(dir.path(), 2048).unwrap();
        let kept = bs.write_body(&[1; 300]).unwrap();
        let dead = bs.write_body(&[2; 1600]).unwrap();
        bs.write_body(&[3; 300]).unwrap();
        assert_eq!(bs.segment_count(), 2);
        bs.fsync().unwrap();
        bs.delete(dead);
        bs.inject_faults(Faults {
            fsyncs: true,
            failures: Some(1),
            ..Faults::default()
        });
        assert!(bs.compact_segment(0).is_err());
        assert!(bs.has_failed());

        // The disk works again, but the store stays stopped.
        assert!(bs.compact_segment(0).is_err());
        assert!(segment_path(dir.path(), 0).exists(), "the old copies stay");
        assert_eq!(bs.compaction_candidate(COMPACTION_LIVE_RATIO_THRESHOLD), None);
        assert!(bs.fsync().is_err());
        assert!(bs.write_body(&[4; 300]).is_err());

        drop(bs);
        let bs = BodyStore::open(dir.path(), 2048).unwrap();
        assert!(!bs.has_failed());
        assert_eq!(bs.read_body(kept).unwrap(), [1; 300]);
    }

    #[test]
    fn a_rotation_that_fails_leaves_nothing_a_start_refuses() {
        // Each write a rotation makes, then each fsync: the segment's
        // creation, its header, the old segment's fsync, the new one's, and
        // the directory's.
        for (writes, after) in [(true, 0), (true, 1), (false, 0), (false, 1), (false, 2)] {
            for seed in 0..5 {
                let dir = tempfile::tempdir().unwrap();
                let bs = BodyStore::open(dir.path(), 1024).unwrap();
                let first = bs.write_body(&[1; 500]).unwrap();
                bs.inject_faults(Faults {
                    writes,
                    fsyncs: !writes,
                    after,
                    failures: Some(1),
                    seed,
                    ..Faults::default()
                });
                assert!(bs.write_body(&[2; 600]).is_err(), "{writes} {after}");
                let next = if writes {
                    let id = bs.write_body(&[3; 600]).unwrap();
                    bs.fsync().unwrap();
                    Some(id)
                } else {
                    // A failed fsync stops the store until a restart.
                    assert!(bs.write_body(&[3; 600]).is_err());
                    None
                };
                drop(bs);
                let bs = BodyStore::open(dir.path(), 1024)
                    .unwrap_or_else(|e| panic!("writes {writes}, after {after}, seed {seed}: {e}"));
                assert_eq!(bs.read_body(first).unwrap(), [1; 500]);
                if let Some(id) = next {
                    assert_eq!(bs.read_body(id).unwrap(), [3; 600]);
                }
            }
        }
    }

    /// A crash between rotate()'s file create and its header write leaves
    /// a zero-byte segment. Regression test: open() adopted it bare, so
    /// appends started at offset 0, the segment never got its TBOD header,
    /// and the restart *after that* failed with BadMagic — the server
    /// refused to start until the file was removed by hand.
    #[test]
    fn test_open_repairs_crash_artifact_empty_segment() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path();

        // Run 1: one durable body in segment 0.
        let store = open(dir);
        let id1 = store.write_body(b"first body").unwrap();
        store.fsync().unwrap();
        drop(store);

        // Crash artifact: segment 1 created but headerless.
        File::create(segment_path(dir, 1)).unwrap();

        // Run 2: adopt the segment, repair its header, append normally.
        let store = open(dir);
        assert_eq!(store.read_body(id1).unwrap(), b"first body");
        let id2 = store.write_body(b"second body").unwrap();
        store.fsync().unwrap();
        drop(store);

        // Run 3: before the fix this failed with BadMagic.
        let store = open(dir);
        assert_eq!(store.read_body(id1).unwrap(), b"first body");
        assert_eq!(store.read_body(id2).unwrap(), b"second body");
    }

    /// A crash mid-append leaves a partial (torn) body record after the last
    /// complete one. open() must physically truncate it at scan time, so a
    /// later append can't strand older stray bytes beyond the new record where
    /// a subsequent scan would parse them as a phantom body.
    #[test]
    fn test_open_truncates_torn_tail() {
        use std::io::Write;
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path();

        let store = open(dir);
        let id = store.write_body(b"good body").unwrap();
        store.fsync().unwrap();
        drop(store);

        let path = segment_path(dir, 0);
        let len_before = fs::metadata(&path).unwrap().len();

        // Stray partial header (< BODY_HEADER_SIZE) as if a write was torn.
        {
            let mut f = OpenOptions::new().append(true).open(&path).unwrap();
            f.write_all(&[0xAB; 8]).unwrap();
            f.sync_data().unwrap();
        }
        assert!(fs::metadata(&path).unwrap().len() > len_before);

        // Reopen: the torn tail is truncated back to the last complete record.
        let store = open(dir);
        assert_eq!(store.read_body(id).unwrap(), b"good body");
        drop(store);
        assert_eq!(
            fs::metadata(&path).unwrap().len(),
            len_before,
            "torn tail must be truncated at scan"
        );

        // A subsequent restart is clean — no phantom record resurrected.
        let store = open(dir);
        assert_eq!(store.read_body(id).unwrap(), b"good body");
    }

    /// Same crash window, but some of the file header made it to disk.
    #[test]
    fn test_open_repairs_torn_segment_header() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path();

        let store = open(dir);
        let id1 = store.write_body(b"alpha").unwrap();
        store.fsync().unwrap();
        drop(store);

        // 4 of FILE_HEADER_SIZE bytes survived the crash.
        fs::write(segment_path(dir, 1), b"TBOD").unwrap();

        let store = open(dir);
        let id2 = store.write_body(b"beta").unwrap();
        store.fsync().unwrap();
        drop(store);

        let store = open(dir);
        assert_eq!(store.read_body(id1).unwrap(), b"alpha");
        assert_eq!(store.read_body(id2).unwrap(), b"beta");
    }

    /// Deterministic xorshift PRNG, in tests only. Avoids pulling in `rand`
    /// for a few lines of fuzz-coverage.
    struct Xorshift(u64);
    impl Xorshift {
        fn new(seed: u64) -> Self {
            Self(seed.max(1))
        }
        fn next_u64(&mut self) -> u64 {
            let mut x = self.0;
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            self.0 = x;
            x
        }
        fn gen_range(&mut self, lo: usize, hi_inclusive: usize) -> usize {
            lo + (self.next_u64() as usize % (hi_inclusive - lo + 1))
        }
        fn fill(&mut self, buf: &mut [u8]) {
            for b in buf.iter_mut() {
                *b = (self.next_u64() & 0xFF) as u8;
            }
        }
    }

    #[test]
    fn write_then_read_round_trip() {
        let tmp = TempDir::new().unwrap();
        let bs = open(tmp.path());
        let id = bs.write_body(b"hello world").unwrap();
        assert_eq!(bs.read_body(id).unwrap(), b"hello world");
    }

    #[test]
    fn many_random_bodies_round_trip() {
        let tmp = TempDir::new().unwrap();
        // Small segment size to force several rotations.
        let bs = BodyStore::open(tmp.path(), 32 * 1024).unwrap();
        let mut rng = Xorshift::new(42);

        let mut written: Vec<(BodyId, Vec<u8>)> = Vec::new();
        for _ in 0..1000 {
            let len = rng.gen_range(1, 512);
            let mut body = vec![0u8; len];
            rng.fill(&mut body);
            let id = bs.write_body(&body).unwrap();
            written.push((id, body));
        }

        // Multiple segments must have been created.
        assert!(bs.segment_count() > 1);

        for (id, expected) in &written {
            assert_eq!(&bs.read_body(*id).unwrap(), expected);
        }
    }

    #[test]
    fn restart_rebuilds_index_from_headers() {
        let tmp = TempDir::new().unwrap();
        let mut written: Vec<(BodyId, Vec<u8>)> = Vec::new();
        {
            let bs = BodyStore::open(tmp.path(), 8 * 1024).unwrap();
            let mut rng = Xorshift::new(1);
            for _ in 0..50 {
                let len = rng.gen_range(64, 256);
                let mut body = vec![0u8; len];
                rng.fill(&mut body);
                let id = bs.write_body(&body).unwrap();
                written.push((id, body));
            }
            bs.fsync().unwrap();
        }

        // Reopen — index is reconstructed by scanning segment headers.
        let bs2 = BodyStore::open(tmp.path(), 8 * 1024).unwrap();
        for (id, expected) in &written {
            assert_eq!(&bs2.read_body(*id).unwrap(), expected);
        }

        // New writes get fresh, monotonically-greater ids.
        let next_id = bs2.write_body(b"after-restart").unwrap();
        assert!(next_id.0 > written.last().unwrap().0.0);
    }

    #[test]
    fn delete_decrements_live_bytes() {
        let tmp = TempDir::new().unwrap();
        let bs = open(tmp.path());
        let id1 = bs.write_body(&[0u8; 100]).unwrap();
        let id2 = bs.write_body(&[0u8; 200]).unwrap();
        assert_eq!(bs.live_bytes(), 300);

        bs.delete(id1);
        assert_eq!(bs.live_bytes(), 200);

        // The bytes are still on disk (no compaction yet), but the id is gone.
        match bs.read_body(id1) {
            Err(BodyStoreError::NotFound(_)) => {}
            other => panic!("expected NotFound after delete, got {:?}", other),
        }

        // The other body is still readable.
        assert_eq!(bs.read_body(id2).unwrap(), &[0u8; 200]);
    }

    #[test]
    fn truncated_tail_is_recoverable() {
        let tmp = TempDir::new().unwrap();
        let id1;
        let id2;
        {
            let bs = open(tmp.path());
            id1 = bs.write_body(b"first").unwrap();
            id2 = bs.write_body(b"second").unwrap();
            bs.fsync().unwrap();
        }

        // Lop off the last few bytes of the most recent segment, simulating
        // a crash mid-write.
        let mut entries: Vec<_> = fs::read_dir(tmp.path()).unwrap().collect();
        entries.sort_by_key(|e| e.as_ref().unwrap().file_name());
        let last = entries.last().unwrap().as_ref().unwrap().path();
        let len = fs::metadata(&last).unwrap().len();
        let f = OpenOptions::new().write(true).open(&last).unwrap();
        f.set_len(len - 3).unwrap();

        let bs2 = open(tmp.path());
        // First body still present.
        assert_eq!(bs2.read_body(id1).unwrap(), b"first");
        // Second body got truncated and should not be present.
        assert!(matches!(bs2.read_body(id2), Err(BodyStoreError::NotFound(_))));

        // Subsequent writes succeed and land at the truncation point, not
        // past the corrupted record.
        let id3 = bs2.write_body(b"third").unwrap();
        assert_eq!(bs2.read_body(id3).unwrap(), b"third");
    }

    #[test]
    fn corrupted_body_bytes_detected_via_crc() {
        let tmp = TempDir::new().unwrap();
        let id;
        let path;
        let body_offset;
        {
            let bs = open(tmp.path());
            id = bs.write_body(b"verify-me").unwrap();
            bs.fsync().unwrap();
            let inner = bs.inner.lock().unwrap();
            let loc = inner.index.get(&id).copied().unwrap();
            body_offset = loc.offset;
            path = segment_path(&bs.dir, loc.seq);
        }

        // Flip a byte in the body region.
        let f = OpenOptions::new().read(true).write(true).open(&path).unwrap();
        let mut byte = [0u8; 1];
        f.read_exact_at(&mut byte, body_offset).unwrap();
        byte[0] ^= 0xFF;
        f.write_all_at(&byte, body_offset).unwrap();

        let bs2 = open(tmp.path());
        match bs2.read_body(id) {
            Err(BodyStoreError::BadCrc { body_id, .. }) => assert_eq!(body_id.0, id.0),
            other => panic!("expected BadCrc, got {:?}", other),
        }
    }

    #[test]
    fn segment_rotation_at_size_threshold() {
        let tmp = TempDir::new().unwrap();
        // Tiny segment: file header + one ~512-byte record fills it.
        let bs = BodyStore::open(tmp.path(), 600).unwrap();
        let body = vec![0xAB; 500];
        let id1 = bs.write_body(&body).unwrap();
        let id2 = bs.write_body(&body).unwrap();
        assert!(bs.segment_count() >= 2);
        assert_eq!(bs.read_body(id1).unwrap(), body);
        assert_eq!(bs.read_body(id2).unwrap(), body);
    }

    #[test]
    fn compaction_candidate_picks_most_wasted_sealed_segment() {
        let tmp = TempDir::new().unwrap();
        let bs = BodyStore::open(tmp.path(), 600).unwrap();

        // Each 500-byte body fills its segment (file_header + body_header + body > 600).
        let id_a = bs.write_body(&vec![0xAA; 500]).unwrap(); // segment 0
        let _id_b = bs.write_body(&vec![0xBB; 500]).unwrap(); // segment 1
        let _id_c = bs.write_body(&vec![0xCC; 500]).unwrap(); // segment 2 (current)

        // Delete the body in segment 0 — it's now 0% live.
        bs.delete(id_a);

        // Threshold of 0.5 should pick segment 0; segments 1 and 2 are 100% live
        // (segment 2 is the current write segment anyway).
        assert_eq!(bs.compaction_candidate(0.5), Some(0));
        // A high threshold (above 1.0) still won't pick the current segment.
        assert_ne!(bs.compaction_candidate(2.0), Some(2));
    }

    #[test]
    fn compaction_candidate_clamps_threshold_to_unit_range() {
        let tmp = TempDir::new().unwrap();
        let bs = BodyStore::open(tmp.path(), 600).unwrap();
        let id_a = bs.write_body(&vec![0xAA; 500]).unwrap(); // seg 0
        let _id_b = bs.write_body(&vec![0xBB; 500]).unwrap(); // seg 1 (current)
        bs.delete(id_a);

        // 5.0 collapses to 1.0 — picks seg 0 (live ratio 0.0 < 1.0).
        assert_eq!(bs.compaction_candidate(5.0), Some(0));
        // -1.0 collapses to 0.0 — no segment has a ratio below zero.
        assert_eq!(bs.compaction_candidate(-1.0), None);
    }

    #[test]
    fn compaction_candidate_returns_none_when_nothing_qualifies() {
        let tmp = TempDir::new().unwrap();
        let bs = open(tmp.path());
        let _ = bs.write_body(b"alpha").unwrap();
        let _ = bs.write_body(b"beta").unwrap();
        assert_eq!(bs.compaction_candidate(0.5), None);
    }

    /// The orphan pass deletes its ids straight out of the index, so the
    /// stranded scan can't rediscover their segments — they arrive via
    /// `extra_segments` instead. Without that hand-off the bytes sit on
    /// disk until the segment happens to seal and the background tick
    /// picks it up.
    #[test]
    fn reclaim_stranded_compacts_segments_named_by_extra_segments() {
        let tmp = TempDir::new().unwrap();
        // 600-byte segments: each 500-byte body gets its own.
        let bs = BodyStore::open(tmp.path(), 600).unwrap();
        let id_a = bs.write_body(&vec![0xAA; 500]).unwrap(); // seg 0
        let id_b = bs.write_body(&vec![0xBB; 500]).unwrap(); // seg 1
        let id_c = bs.write_body(&vec![0xCC; 500]).unwrap(); // seg 2 (current)

        // Stand in for the startup orphan pass: index-only delete, but
        // remember which segment lost the body.
        let (dropped, orphan_segs) = bs.delete_many_tracking_segments(&[id_a]);
        assert_eq!(dropped, 1);
        assert_eq!(orphan_segs, HashSet::from([0]));
        assert!(segment_path(tmp.path(), 0).exists());

        let live: HashSet<BodyId> = HashSet::from([id_b, id_c]);

        // Without the hand-off, nothing links seg 0 to the reclamation:
        // id_a is already out of the index, so the scan finds nothing.
        assert_eq!(bs.reclaim_stranded(&live, &HashSet::new()), 0);
        assert!(
            segment_path(tmp.path(), 0).exists(),
            "seg 0 should still be on disk when its orphan isn't declared",
        );

        // With it, seg 0 is 0% live and gets compacted away.
        assert_eq!(bs.reclaim_stranded(&live, &orphan_segs), 0);
        assert!(
            !segment_path(tmp.path(), 0).exists(),
            "seg 0 should be unlinked once its orphan is declared",
        );
        // The live bodies are untouched.
        assert_eq!(bs.read_body(id_b).unwrap(), vec![0xBB; 500]);
        assert_eq!(bs.read_body(id_c).unwrap(), vec![0xCC; 500]);
    }

    /// Compaction copies every live body out, so a segment that's still
    /// mostly live isn't worth rewriting — least of all at startup, before
    /// the server accepts connections. The bodies still leave the index;
    /// only the on-disk rewrite is declined.
    #[test]
    fn reclaim_stranded_leaves_mostly_live_segment_alone() {
        let tmp = TempDir::new().unwrap();
        let bs = BodyStore::open(tmp.path(), 64 * 1024).unwrap();
        let id1 = bs.write_body(&vec![0x11; 1000]).unwrap();
        let id2 = bs.write_body(&vec![0x22; 1000]).unwrap();
        let id3 = bs.write_body(&vec![0x33; 1000]).unwrap();
        let bytes_before = bs.total_bytes();

        // Dropping one of three leaves the segment ~65% live.
        let live: HashSet<BodyId> = HashSet::from([id1, id2]);
        assert_eq!(bs.reclaim_stranded(&live, &HashSet::new()), 1);

        assert!(!bs.contains_body(id3), "stranded body leaves the index");
        assert_eq!(
            bs.total_bytes(),
            bytes_before,
            "segment above the live-ratio threshold is not rewritten",
        );
        assert_eq!(
            bs.segment_count(),
            1,
            "no rotation when the current segment doesn't qualify",
        );
    }

    /// The counterpart: once the current segment goes sparse, reclamation
    /// force-rotates it (the background tick never touches the write
    /// target) and compacts it away in the same pass.
    #[test]
    fn reclaim_stranded_rotates_and_compacts_sparse_current_segment() {
        let tmp = TempDir::new().unwrap();
        let bs = BodyStore::open(tmp.path(), 64 * 1024).unwrap();
        let id1 = bs.write_body(&vec![0x11; 1000]).unwrap();
        let _id2 = bs.write_body(&vec![0x22; 1000]).unwrap();
        let _id3 = bs.write_body(&vec![0x33; 1000]).unwrap();

        // One of three live — 33%, under the 0.5 threshold.
        let live: HashSet<BodyId> = HashSet::from([id1]);
        assert_eq!(bs.reclaim_stranded(&live, &HashSet::new()), 2);

        assert!(
            !segment_path(tmp.path(), 0).exists(),
            "seg 0 compacted away"
        );
        assert_eq!(
            bs.segment_count(),
            1,
            "only the fresh current segment remains"
        );
        assert_eq!(bs.read_body(id1).unwrap(), vec![0x11; 1000]);
    }

    #[test]
    fn keep_copies_the_bodies_toast_has_into_a_file_that_reads_back() {
        let tmp = TempDir::new().unwrap();
        let bs = BodyStore::open(&tmp.path().join("toast"), 64 * 1024).unwrap();
        let (a, a_crc) = bs.write_body_with_crc(&[1; 300]).unwrap();
        let b = bs.write_body(&[2; 3000]).unwrap();
        let deleted = bs.write_body(&[3; 300]).unwrap();
        bs.delete(deleted);
        let (other, other_crc) = bs.write_body_with_crc(&[4; 300]).unwrap();

        // `other`'s record isn't the body the WAL wrote, by its CRC.
        let to = tmp.path().join("binlog.000001.corrupt.bodies");
        let asked = [
            (a, Some(a_crc)),
            (b, None),
            (deleted, None),
            (other, Some(!other_crc)),
        ];
        let kept = bs.keep(&asked, &to).unwrap();
        assert_eq!(
            kept,
            KeptBodies {
                path: to.clone(),
                bodies: 2,
                gone: 2
            }
        );
        assert_eq!(
            kept.to_string(),
            format!(
                "kept 2 of the 4 TOAST bodies the dropped records name as {} (2 had gone)",
                to.display()
            )
        );
        let mut tmp_name = to.clone().into_os_string();
        tmp_name.push(".tmp");
        assert!(!Path::new(&tmp_name).exists());

        // A start that kept them and couldn't cut the segment drops them, and
        // the next finds fewer.
        bs.delete(b);
        assert_eq!(bs.keep(&asked, &to).unwrap(), kept);

        let file = KeptFile::open(&to).unwrap();
        assert_eq!((file.len(), file.damaged_at()), (2, None));
        assert_eq!(file.read(a, Some(a_crc)).unwrap(), Some(vec![1; 300]));
        assert_eq!(file.read(b, None).unwrap(), Some(vec![2; 3000]));
        assert_eq!(file.read(deleted, None).unwrap(), None);
        let err = file.read(a, Some(!a_crc)).unwrap_err();
        assert_eq!(
            err.kind(),
            io::ErrorKind::InvalidData,
            "not the WAL's: {err}"
        );

        // A body whose bytes changed doesn't read, and a file cut short
        // reads up to the record it cuts.
        let mut bytes = fs::read(&to).unwrap();
        bytes[FILE_HEADER_SIZE + BODY_HEADER_SIZE] ^= 0xFF;
        bytes.truncate(bytes.len() - 1);
        fs::write(&to, &bytes).unwrap();
        let file = KeptFile::open(&to).unwrap();
        let second = (FILE_HEADER_SIZE + BODY_HEADER_SIZE + 300) as u64;
        assert_eq!((file.len(), file.damaged_at()), (1, Some(second)));
        assert_eq!(
            file.read(a, None).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );

        // None held: nothing is written.
        let none = tmp.path().join("none.bodies");
        let kept = bs.keep(&[(deleted, None)], &none).unwrap();
        assert_eq!((kept.bodies, kept.gone), (0, 1));
        assert!(!none.exists());
        assert_eq!(
            kept.to_string(),
            "the 1 TOAST body the dropped records name had gone"
        );

        // Nor is a file that isn't one read as one.
        let err = KeptFile::open(&segment_path(&tmp.path().join("toast"), 99))
            .err()
            .unwrap();
        assert_eq!(err.kind(), io::ErrorKind::NotFound);
        fs::write(&none, b"TWAL").unwrap();
        let err = KeptFile::open(&none).err().unwrap();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn compact_segment_unlinks_old_file_and_preserves_live_bodies() {
        let tmp = TempDir::new().unwrap();
        // Segment size 80 means each ~40-byte body gets its own segment.
        let bs = BodyStore::open(tmp.path(), 80).unwrap();

        let _empty = bs.write_body(&[0xAA; 40]).unwrap(); // seg 0
        let alive = bs.write_body(&[0xBB; 40]).unwrap(); // seg 1
        let _filler = bs.write_body(&[0xCC; 40]).unwrap(); // seg 2 (current)

        // Delete the body in segment 0 — it goes to 0% live and qualifies.
        bs.delete(_empty);

        let target = bs.compaction_candidate(0.5).expect("a candidate exists");
        assert_eq!(target, 0, "the empty sealed segment is the candidate");

        let segs_before = bs.segment_count();
        let migrated = bs.compact_segment(target).unwrap();
        assert_eq!(migrated, 0, "segment was empty — nothing to migrate");
        assert_eq!(bs.segment_count(), segs_before - 1);

        // Segment file is gone from disk.
        let path = tmp.path().join(format!("body.{:06}", target));
        assert!(!path.exists(), "compacted segment file should be unlinked");

        // Bodies in other segments still readable.
        assert_eq!(bs.read_body(alive).unwrap(), vec![0xBB; 40]);
    }

    /// A standby's manifest names only fsynced bytes: a new segment's header
    /// until an fsync reaches into it, and a sealed one whole once an fsync
    /// has gone past it.
    #[test]
    fn durable_segments_name_only_fsynced_bytes() {
        let tmp = TempDir::new().unwrap();
        // Each 40-byte body gets its own segment.
        let bs = BodyStore::open(tmp.path(), 80).unwrap();
        let header = FILE_HEADER_SIZE as u64;
        let lens = |bs: &BodyStore| -> Vec<(u64, u64)> {
            (bs.durable_segments().iter())
                .map(|d| (d.seq, d.len))
                .collect()
        };
        let on_disk = |seq| fs::metadata(segment_path(tmp.path(), seq)).unwrap().len();

        bs.write_body(&[1; 40]).unwrap();
        assert_eq!(lens(&bs), [(0, header)]);
        bs.fsync().unwrap();
        assert!(on_disk(0) > header);
        assert_eq!(lens(&bs), [(0, on_disk(0))]);

        bs.write_body(&[2; 40]).unwrap();
        assert_eq!(lens(&bs), [(0, on_disk(0)), (1, header)]);
        bs.fsync().unwrap();
        assert_eq!(lens(&bs), [(0, on_disk(0)), (1, on_disk(1))]);
    }

    /// A body past the synced point, then a rotation that seals its segment
    /// and fails to make the next: sealing fsynced the segment whole, though
    /// with no current segment left, no fsync moves the point. The WAL syncs
    /// records naming that body all the same.
    #[test]
    fn a_segment_sealed_by_a_failed_rotation_is_durable_whole() {
        let tmp = TempDir::new().unwrap();
        // Two 40-byte bodies fit in a segment; a 100-byte one doesn't.
        let bs = BodyStore::open(tmp.path(), 200).unwrap();
        bs.write_body(&[1; 40]).unwrap();
        bs.fsync().unwrap();
        bs.write_body(&[2; 40]).unwrap();
        bs.inject_faults(Faults {
            writes: true,
            failures: Some(1),
            ..Faults::default()
        });
        assert!(bs.write_body(&[3; 100]).is_err());
        let on_disk = fs::metadata(segment_path(tmp.path(), 0)).unwrap().len();
        let end = DurablePoint {
            seq: 0,
            offset: on_disk,
        };
        assert!(bs.synced_point().unwrap() < end);
        assert_eq!(bs.fsync().unwrap(), bs.synced_point(), "nothing to fsync");
        let [seg] = bs.durable_segments()[..] else {
            panic!("one segment")
        };
        assert_eq!((seg.seq, seg.len), (0, on_disk));
    }

    #[test]
    fn compact_segment_migrates_live_bodies_into_current_segment() {
        let tmp = TempDir::new().unwrap();
        // Segment ~120 bytes: file_header(16) + body_header(20) + body(64) = 100,
        // next body would push it past 120 → rotation.
        let bs = BodyStore::open(tmp.path(), 120).unwrap();

        // Fill three segments with one body each.
        let id0 = bs.write_body(&[1u8; 64]).unwrap(); // seg 0
        let id1 = bs.write_body(&[2u8; 64]).unwrap(); // seg 1
        let _id2 = bs.write_body(&[3u8; 64]).unwrap(); // seg 2 (current)
        assert_eq!(bs.segment_count(), 3);

        // Compacting segment 0 (1 live body) migrates it. With segment size 120,
        // a fresh segment must be allocated to hold the migrated body.
        let migrated = bs.compact_segment(0).unwrap();
        assert_eq!(migrated, 1);

        // Segment 0's file is gone; segment 1 untouched; a new segment ≥ 3
        // exists holding the migrated body.
        let p0 = tmp.path().join("body.000000");
        let p1 = tmp.path().join("body.000001");
        assert!(!p0.exists(), "segment 0 must be unlinked");
        assert!(p1.exists(), "segment 1 must remain");

        // The migrated body is still readable via its original BodyId.
        assert_eq!(bs.read_body(id0).unwrap(), vec![1u8; 64]);
        // Other bodies untouched.
        assert_eq!(bs.read_body(id1).unwrap(), vec![2u8; 64]);
    }

    #[test]
    fn compact_segment_respects_concurrent_delete() {
        // Stale-entry guard: if a body gets deleted between snapshot and
        // migration, the index update is skipped and the body is not
        // resurrected.
        let tmp = TempDir::new().unwrap();
        let bs = BodyStore::open(tmp.path(), 200).unwrap();

        let id_a = bs.write_body(&[1u8; 40]).unwrap(); // seg 0
        let _id_b = bs.write_body(&[2u8; 40]).unwrap(); // seg 1 (current)

        // Delete `id_a` before compaction starts, then run compaction.
        // The pre-snapshot index lookup finds nothing; nothing migrates.
        bs.delete(id_a);
        let migrated = bs.compact_segment(0).unwrap();
        assert_eq!(migrated, 0, "deleted body must not be migrated");
        assert!(matches!(bs.read_body(id_a), Err(BodyStoreError::NotFound(_))));
    }

    #[test]
    fn compact_current_segment_is_a_noop() {
        let tmp = TempDir::new().unwrap();
        let bs = open(tmp.path());
        let id = bs.write_body(b"alive").unwrap();
        let inner = bs.inner.lock().unwrap();
        let current = inner.current_seq.unwrap();
        drop(inner);
        assert_eq!(bs.compact_segment(current).unwrap(), 0);
        assert_eq!(bs.read_body(id).unwrap(), b"alive");
    }

    /// Three 40-byte bodies in segment 0 and one in segment 1, so segment 0
    /// is an older segment. Returns the ids in order.
    fn store_with_older_segment(dir: &Path) -> Vec<BodyId> {
        // header(16) + 3×(20 + 40) = 196 fits three; the fourth rotates.
        let bs = BodyStore::open(dir, 200).unwrap();
        let ids = (0..4u8).map(|i| bs.write_body(&[i; 40]).unwrap()).collect();
        bs.fsync().unwrap();
        ids
    }

    /// Offset of the `n`th body's header in a segment of 40-byte bodies.
    fn header_offset(n: u64) -> u64 {
        FILE_HEADER_SIZE as u64 + n * (BODY_HEADER_SIZE as u64 + 40)
    }

    /// Open `dir`, which must refuse; the refusal's message.
    fn open_refusal(dir: &Path) -> String {
        match BodyStore::open(dir, 200) {
            Ok(bs) => panic!(
                "open went ahead, indexing {} bodies",
                bs.inner.lock().unwrap().index.len()
            ),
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

    /// Overwrite `bytes` at `offset` in segment `seq`; the file's new contents.
    fn patch_segment(dir: &Path, seq: u64, offset: u64, bytes: &[u8]) -> Vec<u8> {
        let path = segment_path(dir, seq);
        let f = OpenOptions::new().write(true).open(&path).unwrap();
        f.write_all_at(bytes, offset).unwrap();
        fs::read(&path).unwrap()
    }

    #[test]
    fn test_open_counts_a_body_found_twice_as_live_only_where_it_is_indexed() {
        // Compaction copies a segment's live bodies into the newest one, then
        // unlinks it. A crash before the unlink reaches disk leaves bodies in
        // both. The later copy is the one indexed, but the old segment counted
        // its copy as live too, and a delete uncounts only the indexed one, so
        // the old segment never went sparse enough to compact.
        let tmp = TempDir::new().unwrap();
        let ids = store_with_older_segment(tmp.path());
        let seg0 = segment_path(tmp.path(), 0);
        let uncompacted = fs::read(&seg0).unwrap();
        let bs = BodyStore::open(tmp.path(), 200).unwrap();
        assert_eq!(bs.compact_segment(0).unwrap(), 3);
        drop(bs);
        fs::write(&seg0, &uncompacted).unwrap();

        let bs = BodyStore::open(tmp.path(), 200).unwrap();
        assert_eq!(bs.read_body(ids[0]).unwrap(), vec![0; 40]);
        assert_eq!(bs.live_bytes(), 4 * 40);
        assert_eq!(
            bs.compaction_candidate(COMPACTION_LIVE_RATIO_THRESHOLD),
            Some(0),
            "nothing in segment 0 is live"
        );
    }

    #[test]
    fn test_open_refuses_overlong_body_in_older_segment() {
        // The review's case: a corrupt length runs past the end of a sealed
        // segment. The scan took it for a torn tail and truncated the file
        // there, losing every body after it.
        let tmp = TempDir::new().unwrap();
        store_with_older_segment(tmp.path());
        let damaged = patch_segment(tmp.path(), 0, header_offset(1) + 8, &u32::MAX.to_le_bytes());

        let msg = open_refusal(tmp.path());
        assert!(msg.contains("body.000000"), "{msg}");
        assert!(
            msg.contains(&format!("offset {}", header_offset(1))),
            "{msg}"
        );
        let seg0 = segment_path(tmp.path(), 0);
        assert_eq!(fs::read(&seg0).unwrap(), damaged, "segment left as found");
        assert!(!crate::wal::corrupt_sidecar_path(&seg0).exists());
    }

    #[test]
    fn test_open_refuses_corrupt_body_header_in_older_segment() {
        // A flipped bit in a body id stays inside the file, so nothing
        // looked wrong: the body was indexed under the wrong id, and its job
        // found no body at startup.
        let tmp = TempDir::new().unwrap();
        let ids = store_with_older_segment(tmp.path());
        let wrong_id = ids[1].0 ^ 0x40;
        let damaged = patch_segment(tmp.path(), 0, header_offset(1), &wrong_id.to_le_bytes());

        let msg = open_refusal(tmp.path());
        assert!(msg.contains("body.000000"), "{msg}");
        assert_eq!(fs::read(segment_path(tmp.path(), 0)).unwrap(), damaged);
    }

    #[test]
    fn test_open_refuses_older_segment_shorter_than_its_header() {
        // Only a crash right after creating the newest segment leaves it
        // shorter than its header. In an older segment, it is damage, and
        // rewriting the header threw its bodies away.
        let tmp = TempDir::new().unwrap();
        store_with_older_segment(tmp.path());
        let seg0 = segment_path(tmp.path(), 0);
        OpenOptions::new()
            .write(true)
            .open(&seg0)
            .unwrap()
            .set_len(5)
            .unwrap();

        let msg = open_refusal(tmp.path());
        assert!(msg.contains("body.000000"), "{msg}");
        assert_eq!(
            fs::metadata(&seg0).unwrap().len(),
            5,
            "segment left as found"
        );
    }

    #[test]
    fn test_open_refuses_bad_magic_and_names_the_way_out() {
        let tmp = TempDir::new().unwrap();
        store_with_older_segment(tmp.path());
        patch_segment(tmp.path(), 0, 0, b"XXXX");

        let msg = open_refusal(tmp.path());
        assert!(msg.contains("body.000000"), "{msg}");
    }

    #[test]
    fn test_open_skip_corrupt_uses_the_bodies_before_the_damage() {
        let tmp = TempDir::new().unwrap();
        let ids = store_with_older_segment(tmp.path());
        let damaged = patch_segment(tmp.path(), 0, header_offset(1) + 8, &u32::MAX.to_le_bytes());

        let bs = BodyStore::open_with_skip_corrupt(tmp.path(), 200, true).unwrap();
        assert_eq!(bs.read_body(ids[0]).unwrap(), vec![0; 40]);
        assert!(matches!(
            bs.read_body(ids[1]),
            Err(BodyStoreError::NotFound(_))
        ));
        assert!(matches!(
            bs.read_body(ids[2]),
            Err(BodyStoreError::NotFound(_))
        ));
        assert_eq!(bs.read_body(ids[3]).unwrap(), vec![3; 40]);
        drop(bs);

        // A later start doesn't need the flag.
        let bs = BodyStore::open(tmp.path(), 200).unwrap();
        assert_eq!(bs.read_body(ids[0]).unwrap(), vec![0; 40]);
        assert_eq!(bs.read_body(ids[3]).unwrap(), vec![3; 40]);
        let seg0 = segment_path(tmp.path(), 0);
        assert!(
            fs::read(&seg0).unwrap() == damaged[..header_offset(1) as usize],
            "cut at the damage"
        );
        assert!(
            fs::read(crate::wal::corrupt_sidecar_path(&seg0)).unwrap() == damaged,
            "the copy is whole"
        );

        // Damaged again, in what's left, it has a copy of its own.
        let again = patch_segment(tmp.path(), 0, header_offset(0) + 8, &u32::MAX.to_le_bytes());
        drop(BodyStore::open_with_skip_corrupt(tmp.path(), 200, true).unwrap());
        assert!(
            fs::read(crate::wal::corrupt_sidecar_path(&seg0)).unwrap() == damaged,
            "the first copy is as it was"
        );
        let second = tmp.path().join("body.000000.corrupt.1");
        assert!(fs::read(second).unwrap() == again);
    }

    #[test]
    fn test_open_skip_corrupt_refuses_an_older_segment_it_cannot_copy() {
        // Cutting it without a copy would destroy the bodies past the
        // damage, which may still be recoverable. A directory at the copy's
        // path stands in for a full disk.
        let tmp = TempDir::new().unwrap();
        let ids = store_with_older_segment(tmp.path());
        let damaged = patch_segment(tmp.path(), 0, header_offset(1) + 8, &u32::MAX.to_le_bytes());
        let seg0 = segment_path(tmp.path(), 0);
        let copy = crate::wal::corrupt_sidecar_path(&seg0);
        fs::create_dir(&copy).unwrap();

        let msg = match BodyStore::open_with_skip_corrupt(tmp.path(), 200, true) {
            Ok(_) => panic!("open went ahead without keeping a copy"),
            Err(e) => e.to_string(),
        };
        assert!(msg.contains("body.000000"), "{msg}");
        assert!(msg.contains("couldn't keep a copy"), "{msg}");
        assert!(msg.contains("--wal-skip-corrupt"), "{msg}");
        assert!(fs::read(&seg0).unwrap() == damaged, "left whole");

        // Once the copy can be written, the same switch gets past it.
        fs::remove_dir(&copy).unwrap();
        let bs = BodyStore::open_with_skip_corrupt(tmp.path(), 200, true).unwrap();
        assert_eq!(bs.read_body(ids[0]).unwrap(), vec![0; 40]);
        assert!(fs::read(&copy).unwrap() == damaged, "the copy is whole");
    }

    #[test]
    fn test_open_skip_corrupt_moves_aside_a_segment_with_no_file_header() {
        let tmp = TempDir::new().unwrap();
        let ids = store_with_older_segment(tmp.path());
        patch_segment(tmp.path(), 0, 0, b"XXXX");

        let bs = BodyStore::open_with_skip_corrupt(tmp.path(), 200, true).unwrap();
        assert!(matches!(
            bs.read_body(ids[0]),
            Err(BodyStoreError::NotFound(_))
        ));
        assert_eq!(bs.read_body(ids[3]).unwrap(), vec![3; 40]);
        let seg0 = segment_path(tmp.path(), 0);
        assert!(!seg0.exists());
        assert!(crate::wal::corrupt_sidecar_path(&seg0).exists());
        // New bodies still get fresh ids and land in a new segment.
        let id = bs.write_body(b"after").unwrap();
        assert!(id.0 > ids[3].0);
        assert_eq!(bs.read_body(id).unwrap(), b"after");
    }

    /// Three 40-byte bodies in one segment, fsynced; their ids and the
    /// point the fsync reached.
    fn store_synced(dir: &Path) -> (Vec<BodyId>, DurablePoint) {
        let bs = BodyStore::open(dir, 4096).unwrap();
        let ids = (0..3u8).map(|n| bs.write_body(&[n; 40]).unwrap()).collect();
        let point = bs.fsync().unwrap().expect("a write was fsynced");
        (ids, point)
    }

    fn open_at(dir: &Path, point: Option<DurablePoint>) -> Result<BodyStore, BodyStoreError> {
        BodyStore::open_with_recovery_point(dir, 4096, false, point)
    }

    #[test]
    fn test_open_refuses_damage_before_the_recovery_point_in_the_newest_segment() {
        // The review's H4 repro had one segment, so the newest. Its bodies
        // were fsynced, so damage there is not a write cut short by a crash.
        let tmp = TempDir::new().unwrap();
        let (_, point) = store_synced(tmp.path());
        let damaged = patch_segment(tmp.path(), 0, header_offset(1) + 8, &u32::MAX.to_le_bytes());

        let msg = match open_at(tmp.path(), Some(point)) {
            Ok(_) => panic!("open went ahead on damage before the recovery point"),
            Err(e) => e.to_string(),
        };
        assert!(msg.contains("recovery point"), "{msg}");
        assert!(msg.contains("--wal-skip-corrupt"), "{msg}");
        assert_eq!(fs::read(segment_path(tmp.path(), 0)).unwrap(), damaged);
    }

    #[test]
    fn test_open_skip_corrupt_refuses_damage_before_the_recovery_point_it_cannot_copy() {
        // The newest segment's bodies before the recovery point were fsynced
        // too, so cutting there without a copy would destroy them the same.
        let tmp = TempDir::new().unwrap();
        let (_, point) = store_synced(tmp.path());
        let damaged = patch_segment(tmp.path(), 0, header_offset(1) + 8, &u32::MAX.to_le_bytes());
        let seg0 = segment_path(tmp.path(), 0);
        fs::create_dir(crate::wal::corrupt_sidecar_path(&seg0)).unwrap();

        let msg = match BodyStore::open_with_recovery_point(tmp.path(), 4096, true, Some(point)) {
            Ok(_) => panic!("open went ahead without keeping a copy"),
            Err(e) => e.to_string(),
        };
        assert!(msg.contains("couldn't keep a copy"), "{msg}");
        assert!(fs::read(&seg0).unwrap() == damaged, "left whole");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn test_a_copy_that_fails_partway_leaves_nothing_behind() {
        // A full disk failed the copy after creating it, leaving an empty
        // `.corrupt` that looked like a copy. /proc/self/mem opens as a
        // regular file and then fails its first read, so it fails the same way.
        let tmp = TempDir::new().unwrap();
        let to = tmp.path().join("body.000000.corrupt");
        assert!(copy_durably(Path::new("/proc/self/mem"), &to).is_err());
        let left: Vec<_> = fs::read_dir(tmp.path())
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert!(left.is_empty(), "left behind: {left:?}");
    }

    #[test]
    fn test_open_refuses_damage_in_a_newest_segment_sealed_before_the_recovery_point() {
        // The segment holding the recovery point is gone: an old-format
        // newest segment takes no new bodies, so the compactor deletes it
        // once its own are dead. The one left newest was sealed before it.
        let tmp = TempDir::new().unwrap();
        store_with_older_segment(tmp.path());
        fs::remove_file(segment_path(tmp.path(), 1)).unwrap();
        let damaged = patch_segment(tmp.path(), 0, header_offset(1) + 8, &u32::MAX.to_le_bytes());
        let point = DurablePoint {
            seq: 1,
            offset: header_offset(1),
        };

        let msg = match open_at(tmp.path(), Some(point)) {
            Ok(_) => panic!("open took damage in a sealed segment for a torn write"),
            Err(e) => e.to_string(),
        };
        assert!(msg.contains("recovery point"), "{msg}");
        assert!(
            fs::read(segment_path(tmp.path(), 0)).unwrap() == damaged,
            "left as found"
        );
    }

    #[test]
    fn test_open_truncates_damage_from_the_recovery_point_on() {
        // A crash can tear only what was written after the last fsync.
        let tmp = TempDir::new().unwrap();
        let (ids, _) = store_synced(tmp.path());
        patch_segment(tmp.path(), 0, header_offset(2) + 8, &u32::MAX.to_le_bytes());
        let point = DurablePoint {
            seq: 0,
            offset: header_offset(2),
        };

        let bs = open_at(tmp.path(), Some(point)).unwrap();
        assert_eq!(
            fs::metadata(segment_path(tmp.path(), 0)).unwrap().len(),
            header_offset(2)
        );
        assert_eq!(bs.read_body(ids[1]).unwrap(), vec![1; 40]);
        assert!(!bs.contains_body(ids[2]));
    }

    /// Cut segment 0 of `store_synced` short at a body boundary, before its
    /// recovery point.
    fn store_synced_then_cut_short(dir: &Path) -> (Vec<BodyId>, DurablePoint) {
        let (ids, point) = store_synced(dir);
        let file = OpenOptions::new()
            .write(true)
            .open(segment_path(dir, 0))
            .unwrap();
        file.set_len(header_offset(2)).unwrap();
        assert!(header_offset(2) < point.offset);
        (ids, point)
    }

    #[test]
    fn test_open_refuses_a_newest_segment_shorter_than_the_recovery_point() {
        // Nothing left is damaged, but bodies the WAL was told were fsynced
        // are gone, and a crash can't take those.
        let tmp = TempDir::new().unwrap();
        let (_, point) = store_synced_then_cut_short(tmp.path());

        let msg = match open_at(tmp.path(), Some(point)) {
            Ok(_) => panic!("open went ahead without bodies before the recovery point"),
            Err(e) => e.to_string(),
        };
        assert!(msg.contains("recovery point"), "{msg}");
        assert!(msg.contains("--wal-skip-corrupt"), "{msg}");
        assert_eq!(
            fs::metadata(segment_path(tmp.path(), 0)).unwrap().len(),
            header_offset(2)
        );
    }

    #[test]
    fn test_open_skip_corrupt_carries_on_past_a_newest_segment_cut_short() {
        // Replay reaps the jobs whose bodies are gone.
        let tmp = TempDir::new().unwrap();
        let (ids, point) = store_synced_then_cut_short(tmp.path());

        let bs = BodyStore::open_with_recovery_point(tmp.path(), 4096, true, Some(point)).unwrap();
        assert_eq!(bs.read_body(ids[1]).unwrap(), vec![1; 40]);
        assert!(!bs.contains_body(ids[2]));
        assert_eq!(
            bs.synced_point(),
            Some(DurablePoint {
                seq: 0,
                offset: header_offset(2)
            }),
            "the WAL's next mark is the store's end, so a later start doesn't need the flag"
        );
    }

    #[test]
    fn test_open_without_a_recovery_point_truncates_the_newest_segment_as_before() {
        // A WAL from before v9 has no mark: all of the newest segment counts
        // as possibly torn.
        let tmp = TempDir::new().unwrap();
        store_synced(tmp.path());
        patch_segment(tmp.path(), 0, header_offset(1) + 8, &u32::MAX.to_le_bytes());

        open_at(tmp.path(), None).unwrap();
        assert_eq!(
            fs::metadata(segment_path(tmp.path(), 0)).unwrap().len(),
            header_offset(1)
        );
    }

    #[test]
    fn test_index_keeps_each_body_crc_and_reads_check_the_wals() {
        let tmp = TempDir::new().unwrap();
        let bs = BodyStore::open(tmp.path(), 4096).unwrap();
        let (id, crc) = bs.write_body_with_crc(b"the body the WAL wrote").unwrap();
        assert_eq!(crc, crc32fast::hash(b"the body the WAL wrote"));
        assert_eq!(bs.body_crc(id), Some(crc));
        assert_eq!(
            bs.read_body_checked(id, Some(crc)).unwrap(),
            b"the body the WAL wrote"
        );
        assert!(matches!(
            bs.read_body_checked(id, Some(crc ^ 1)),
            Err(BodyStoreError::NotTheWalsBody { .. })
        ));
        drop(bs);
        // The scan at open takes the CRC from the record header.
        assert_eq!(
            BodyStore::open(tmp.path(), 4096).unwrap().body_crc(id),
            Some(crc)
        );
    }

    #[test]
    fn test_synced_point_starts_at_the_end_of_the_store_and_follows_fsyncs() {
        let tmp = TempDir::new().unwrap();
        let (_, point) = store_synced(tmp.path());
        let bs = BodyStore::open(tmp.path(), 4096).unwrap();
        assert_eq!(
            bs.synced_point(),
            Some(point),
            "open fsyncs what it scanned"
        );
        bs.write_body(&[9; 40]).unwrap();
        assert_eq!(
            bs.synced_point(),
            Some(point),
            "a write alone isn't durable"
        );
        let after = bs.fsync().unwrap();
        assert!(after > Some(point));
        assert_eq!(bs.synced_point(), after);
    }

    #[test]
    fn test_open_truncates_a_garbage_header_at_the_end_of_the_newest_segment() {
        use std::io::Write;
        // A crash can leave zeros where the last header should be. It fails
        // its CRC like damage would, but in the newest segment it is a torn
        // tail, and is truncated.
        let tmp = TempDir::new().unwrap();
        let ids = store_with_older_segment(tmp.path());
        let seg1 = segment_path(tmp.path(), 1);
        let good_len = fs::metadata(&seg1).unwrap().len();
        OpenOptions::new()
            .append(true)
            .open(&seg1)
            .unwrap()
            .write_all(&[0u8; BODY_HEADER_SIZE + 8])
            .unwrap();

        let bs = BodyStore::open(tmp.path(), 200).unwrap();
        assert_eq!(fs::metadata(&seg1).unwrap().len(), good_len);
        assert_eq!(bs.read_body(ids[3]).unwrap(), vec![3; 40]);
    }

    #[test]
    fn test_open_refuses_a_segment_a_newer_tuber_wrote() {
        // Segment 1 is newer. Segment 0 ends in a partial record, damage the
        // scan would stop at, or with skip_corrupt cut away.
        let tmp = TempDir::new().unwrap();
        let seg0 = segment_path(tmp.path(), 0);
        let mut old = Vec::from(*TOAST_MAGIC);
        old.extend_from_slice(&TOAST_VERSION.to_le_bytes());
        old.extend_from_slice(&[0; 8]);
        old.extend_from_slice(&[0xAB; 7]);
        fs::write(&seg0, &old).unwrap();
        let seg1 = segment_path(tmp.path(), 1);
        let mut newer = Vec::from(*TOAST_MAGIC);
        newer.extend_from_slice(&(TOAST_VERSION + 1).to_le_bytes());
        newer.extend_from_slice(&[0; 8]);
        fs::write(&seg1, &newer).unwrap();

        for skip_corrupt in [false, true] {
            let err = match BodyStore::open_with_skip_corrupt(tmp.path(), 200, skip_corrupt) {
                Ok(_) => panic!("opened a segment a newer tuber wrote"),
                Err(e) => io::Error::from(e),
            };
            let found = err.get_ref().and_then(|e| e.downcast_ref::<NewerFormat>());
            let expected = NewerFormat {
                store: "TOAST",
                segment: seg1.clone(),
                version: TOAST_VERSION + 1,
                reads: TOAST_VERSION_NO_HEADER_CRC..=TOAST_VERSION,
            };
            assert_eq!(found, Some(&expected), "{err}");
            assert_eq!(fs::read(&seg0).unwrap(), old);
            assert_eq!(fs::read(&seg1).unwrap(), newer);
        }
    }

    #[test]
    fn test_open_reads_version_1_segments_and_writes_on_in_a_new_one() {
        // A version 1 segment, as an earlier tuber wrote it: no header CRC.
        let tmp = TempDir::new().unwrap();
        let body = b"from version 1";
        let mut seg = Vec::from(*TOAST_MAGIC);
        seg.extend_from_slice(&TOAST_VERSION_NO_HEADER_CRC.to_le_bytes());
        seg.extend_from_slice(&0u64.to_le_bytes());
        seg.extend_from_slice(&7u64.to_le_bytes());
        seg.extend_from_slice(&(body.len() as u32).to_le_bytes());
        seg.extend_from_slice(&crc32fast::hash(body).to_le_bytes());
        seg.extend_from_slice(&0u32.to_le_bytes());
        seg.extend_from_slice(body);
        let seg0 = segment_path(tmp.path(), 0);
        fs::write(&seg0, &seg).unwrap();

        let bs = BodyStore::open(tmp.path(), 1024 * 1024).unwrap();
        assert_eq!(bs.read_body(BodyId(7)).unwrap(), body);
        let id = bs.write_body(b"new").unwrap();
        bs.fsync().unwrap();
        assert_eq!(
            fs::read(&seg0).unwrap(),
            seg,
            "the version 1 segment is not appended to"
        );
        let seg1 = fs::read(segment_path(tmp.path(), 1)).unwrap();
        assert_eq!(seg1[4..8], TOAST_VERSION.to_le_bytes());
        drop(bs);

        let bs = BodyStore::open(tmp.path(), 1024 * 1024).unwrap();
        assert_eq!(bs.read_body(BodyId(7)).unwrap(), body);
        assert_eq!(bs.read_body(id).unwrap(), b"new");
    }

    #[test]
    fn compact_segment_skips_corrupted_bodies_and_continues() {
        // One bit-rotted body must not block reclamation of the rest of
        // the segment. The corrupted id becomes unreadable; healthy
        // bodies in the same segment migrate normally; the counter is
        // bumped exactly once per dropped body.
        let tmp = TempDir::new().unwrap();
        // 140-byte segment: header(16) + 2×(body_header(20) + body(40)) = 136
        // fits two 40-byte bodies in seg 0; third (136 + 60 = 196 > 140)
        // forces rotation into seg 1, which becomes the current segment.
        let bs = BodyStore::open(tmp.path(), 140).unwrap();

        let id_corrupt = bs.write_body(&[0xAA; 40]).unwrap(); // seg 0
        let id_healthy = bs.write_body(&[0xBB; 40]).unwrap(); // seg 0
        let _id_filler = bs.write_body(&[0xCC; 40]).unwrap(); // seg 1 (current)
        bs.fsync().unwrap();

        // Snapshot the corrupt body's location, then flip a byte in its
        // payload to invalidate the CRC.
        let (path, body_offset) = {
            let inner = bs.inner.lock().unwrap();
            let loc = inner.index.get(&id_corrupt).copied().unwrap();
            (segment_path(&bs.dir, loc.seq), loc.offset)
        };
        let f = OpenOptions::new().read(true).write(true).open(&path).unwrap();
        let mut byte = [0u8; 1];
        f.read_exact_at(&mut byte, body_offset).unwrap();
        byte[0] ^= 0xFF;
        f.write_all_at(&byte, body_offset).unwrap();
        drop(f);

        // Compact segment 0. Should skip the corrupt body, migrate the
        // healthy one, and unlink the segment.
        let migrated = bs.compact_segment(0).unwrap();
        assert_eq!(migrated, 1, "healthy body must still migrate");
        assert_eq!(
            bs.bodies_dropped_corrupted(),
            1,
            "corrupted body must be counted exactly once"
        );

        // Old segment file is gone — compaction completed despite the corruption.
        assert!(!path.exists(), "old segment must be unlinked");

        // The healthy body is still readable; the corrupt one is now NotFound.
        assert_eq!(bs.read_body(id_healthy).unwrap(), vec![0xBB; 40]);
        match bs.read_body(id_corrupt) {
            Err(BodyStoreError::NotFound(_)) => {}
            other => panic!("expected NotFound for dropped body, got {:?}", other),
        }
    }
}
