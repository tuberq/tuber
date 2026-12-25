//! What a crash could leave on disk, for tests (#14).
//!
//! The WAL and TOAST call this module's hooks wherever a crash's outcome
//! changes: just before an fsync of a file or a directory, and just after,
//! and just before a file is removed, renamed or cut short. While a
//! [`Recorder`] on this thread is recording a directory, each hook under it
//! keeps a [`CrashPoint`]: every file's bytes as the kernel has them, what
//! the last fsync of each file made durable, and which names the last fsync
//! of each directory made durable. [`CrashPoint::images`] gives the
//! directories a crash there could leave:
//!
//! - A file holds what an fsync made durable, and any prefix of what was
//!   written after it: the kernel writes pages back in any order, so the tail
//!   can end anywhere, mid-record included. A file cut short since its last
//!   fsync may still have its old bytes.
//! - A WAL or TOAST segment's records can go over zeros written ahead of
//!   them, in bytes the file already had. Each 512-byte sector of those is, by itself,
//!   as it was at the last fsync or as it is now, so a good record can follow
//!   a hole ([`overwritten`]).
//! - A file or directory created since its directory's last fsync may be
//!   missing, and one removed since may still be there, as its last fsync
//!   left it. A name a rename has put another file under since may still be
//!   the old file's.
//!
//! Not modelled: a tail of garbage, pages of one file written back out of
//! order past what an fsync made durable (every cut there is a prefix, or in
//! a segment one with zeros after it), and a rename seen half done (its two names
//! are taken as independent entries).
//!
//! A hook costs other tests one thread-local lookup.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ffi::OsString;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

type Bytes = Arc<[u8]>;

thread_local! {
    static RECORDING: RefCell<Option<Recording>> = const { RefCell::new(None) };
    static SKIPPING_FSYNCS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Skip the fsync syscalls on this thread until the guard is dropped: a
/// crash test's crashes are simulated, and on macOS each one is a full
/// flush of the drive's cache. What they would make durable is still
/// recorded.
pub fn skip_fsyncs() -> SkippingFsyncs {
    SKIPPING_FSYNCS.with(|s| s.set(true));
    SkippingFsyncs(std::marker::PhantomData)
}

pub struct SkippingFsyncs(std::marker::PhantomData<*const ()>);

impl Drop for SkippingFsyncs {
    fn drop(&mut self) {
        SKIPPING_FSYNCS.with(|s| s.set(false));
    }
}

fn run_fsync(fsync: impl FnOnce() -> io::Result<()>) -> io::Result<()> {
    if SKIPPING_FSYNCS.with(|s| s.get()) {
        Ok(())
    } else {
        fsync()
    }
}

/// Which of a workload's steps a crash point falls in: steps `1..=durable`
/// must survive a crash there, and steps up to `begun` may.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Steps {
    pub durable: usize,
    pub begun: usize,
}

/// Records crash points under a directory, on this thread, until dropped.
pub struct Recorder {
    _not_send: std::marker::PhantomData<*const ()>,
}

struct Recording {
    root: PathBuf,
    /// Each file's bytes as its last fsync left them, or as they were when
    /// recording began. A file with no entry has had none made durable.
    durable: HashMap<PathBuf, Bytes>,
    /// Each directory's names as its last fsync left them, or as they were
    /// when recording began. A directory with no entry has none durable.
    durable_names: HashMap<PathBuf, BTreeSet<OsString>>,
    /// What each name a rename has put another file under held before, until
    /// its directory is fsynced.
    replaced: HashMap<PathBuf, Bytes>,
    /// Which paths were directories, for one removed since.
    dirs: BTreeSet<PathBuf>,
    steps: Steps,
    points: Vec<CrashPoint>,
}

impl Recorder {
    /// Start recording under `root`, taking everything in it now as
    /// durable. Panics if this thread is recording already.
    pub fn start(root: &Path) -> Recorder {
        let root = root.to_path_buf();
        let mut recording = Recording::of(&root);
        let mut found = BTreeMap::new();
        walk(&root, &mut found);
        recording.durable_names.insert(root.clone(), names_in(&root));
        for (path, node) in found {
            match node {
                Found::Dir => {
                    recording.durable_names.insert(path.clone(), names_in(&path));
                    recording.dirs.insert(path);
                }
                Found::File(bytes) => {
                    recording.durable.insert(path, bytes);
                }
            }
        }
        Recorder::of(recording)
    }

    /// Put back in `root`, which must be empty, what a process killed at
    /// `point` left, and record from there. The kernel still has all the
    /// process wrote, so that's what's there to read, but no more of it is
    /// durable than was. A power cut can then still undo what the next
    /// process goes by.
    pub fn after_kill(root: &Path, point: &CrashPoint) -> Recorder {
        let mut recording = Recording::of(root);
        recording
            .durable_names
            .insert(root.to_path_buf(), BTreeSet::new());
        for (relative, node) in &point.nodes {
            let path = root.join(relative);
            if node.entry_durable {
                let dir = path.parent().unwrap().to_path_buf();
                let names = recording.durable_names.entry(dir).or_default();
                names.insert(path.file_name().unwrap().to_os_string());
            }
            match &node.kind {
                Kind::Dir => {
                    if node.present {
                        fs::create_dir(&path).unwrap();
                    }
                    recording.durable_names.entry(path.clone()).or_default();
                    recording.dirs.insert(path.clone());
                }
                Kind::File { now, durable } => {
                    if let Some(now) = now {
                        fs::write(&path, now).unwrap();
                    }
                    recording.durable.insert(path.clone(), durable.clone());
                }
            }
            if let Some(old) = &node.replaced {
                recording.replaced.insert(path, old.clone());
            }
        }
        Recorder::of(recording)
    }

    fn of(recording: Recording) -> Recorder {
        RECORDING.with(|r| {
            let mut r = r.borrow_mut();
            assert!(r.is_none(), "this thread is recording already");
            *r = Some(recording);
        });
        Recorder {
            _not_send: std::marker::PhantomData,
        }
    }

    /// Say which steps the crash points from here on fall in.
    pub fn set_steps(&self, steps: Steps) {
        with_recording(|r| r.steps = steps);
    }

    /// Keep a crash point now, as a hook would: for the end of a workload.
    pub fn point(&self, what: &str) {
        with_recording(|r| r.take_point(what.to_string()));
    }

    /// Stop recording and return the crash points kept.
    pub fn finish(self) -> Vec<CrashPoint> {
        RECORDING.with(|r| r.borrow_mut().take().map(|r| r.points).unwrap_or_default())
    }
}

impl Drop for Recorder {
    fn drop(&mut self) {
        RECORDING.with(|r| r.borrow_mut().take());
    }
}

fn with_recording(f: impl FnOnce(&mut Recording)) {
    RECORDING.with(|r| {
        if let Some(r) = r.borrow_mut().as_mut() {
            f(r)
        }
    });
}

/// Run `f` if this thread is recording under a directory holding `path`.
fn covering(path: &Path, f: impl FnOnce(&mut Recording, PathBuf)) {
    with_recording(|r| {
        let path = absolute(path);
        if path.starts_with(&r.root) {
            f(r, path)
        }
    });
}

fn absolute(path: &Path) -> PathBuf {
    if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir().map(|d| d.join(path)).unwrap_or_else(|_| path.to_path_buf())
    }
}

// --- Hooks ---

/// `path` is about to be fsynced, removed, renamed or cut short: keep a crash
/// point. `what` says which, for a failure's message.
pub fn before(what: &str, path: &Path) {
    covering(path, |r, path| {
        let name = path.strip_prefix(&r.root).unwrap_or(&path).display().to_string();
        r.take_point(format!("{what} {name}"));
    });
}

/// Run `fsync`, an fsync of the file `path`: once it returns, what the file
/// holds is durable.
pub fn fsync_file(path: &Path, fsync: impl FnOnce() -> io::Result<()>) -> io::Result<()> {
    before("fsync", path);
    run_fsync(fsync)?;
    covering(path, |r, path| {
        let bytes: Bytes = fs::read(&path).unwrap_or_default().into();
        r.durable.insert(path, bytes);
    });
    Ok(())
}

/// Run `fsync`, an fsync of the directory `dir`: once it returns, the names
/// in it are durable.
pub fn fsync_dir(dir: &Path, fsync: impl FnOnce() -> io::Result<()>) -> io::Result<()> {
    before("fsync", dir);
    run_fsync(fsync)?;
    covering(dir, |r, dir| {
        let names = names_in(&dir);
        // A file whose removal is durable is gone for good: another of its
        // name starts with nothing durable.
        r.durable.retain(|path, _| {
            path.parent() != Some(&*dir) || path.file_name().is_some_and(|n| names.contains(n))
        });
        r.replaced.retain(|path, _| path.parent() != Some(&*dir));
        r.durable_names.insert(dir, names);
    });
    Ok(())
}

/// `from` was renamed to `to`: what was durable of the file goes with it.
/// `from` keeps it too, in case the rename doesn't survive.
pub fn renamed(from: &Path, to: &Path) {
    covering(to, |r, to| {
        if r.entry_durable(&to)
            && let Some(old) = r.durable.get(&to).cloned()
        {
            r.replaced.entry(to.clone()).or_insert(old);
        }
        if let Some(bytes) = r.durable.get(&absolute(from)).cloned() {
            r.durable.insert(to, bytes);
        }
    });
}

impl Recording {
    /// One of `root` with nothing known of it yet.
    fn of(root: &Path) -> Recording {
        Recording {
            root: root.to_path_buf(),
            durable: HashMap::new(),
            durable_names: HashMap::new(),
            replaced: HashMap::new(),
            dirs: BTreeSet::new(),
            steps: Steps::default(),
            points: Vec::new(),
        }
    }

    fn take_point(&mut self, what: String) {
        let mut found = BTreeMap::new();
        walk(&self.root, &mut found);
        // Every path that is there now, or in a directory's durable names.
        let mut paths: BTreeSet<PathBuf> = found.keys().cloned().collect();
        for (dir, names) in &self.durable_names {
            if dir == &self.root || found.contains_key(dir) || self.durable_names_reach(dir) {
                paths.extend(names.iter().map(|n| dir.join(n)));
            }
        }
        let mut nodes = BTreeMap::new();
        for path in paths {
            let entry_durable = self.entry_durable(&path);
            let kind = match found.get(&path) {
                Some(Found::Dir) => {
                    self.dirs.insert(path.clone());
                    Kind::Dir
                }
                Some(Found::File(now)) => Kind::File {
                    now: Some(now.clone()),
                    durable: self.durable.get(&path).cloned().unwrap_or_else(empty),
                },
                None if self.dirs.contains(&path) => Kind::Dir,
                None => Kind::File {
                    now: None,
                    durable: self.durable.get(&path).cloned().unwrap_or_else(empty),
                },
            };
            let relative = path.strip_prefix(&self.root).unwrap().to_path_buf();
            nodes.insert(
                relative,
                Node {
                    kind,
                    present: found.contains_key(&path),
                    entry_durable,
                    replaced: self.replaced.get(&path).cloned(),
                },
            );
        }
        let point = CrashPoint {
            what,
            steps: self.steps,
            nodes,
        };
        // A hook that changed nothing since the last point adds no image.
        if self
            .points
            .last()
            .is_some_and(|last| last.steps == point.steps && last.nodes == point.nodes)
        {
            return;
        }
        self.points.push(point);
    }

    /// Whether `path`'s name was there at its directory's last fsync.
    fn entry_durable(&self, path: &Path) -> bool {
        match (path.parent(), path.file_name()) {
            (Some(dir), Some(name)) => {
                self.durable_names.get(dir).is_some_and(|names| names.contains(name))
            }
            _ => false,
        }
    }

    /// Whether a directory no longer there could reappear: its own name is
    /// durable in a directory that could.
    fn durable_names_reach(&self, dir: &Path) -> bool {
        match (dir.parent(), dir.file_name()) {
            _ if dir == self.root => true,
            (Some(parent), Some(name)) => {
                self.durable_names.get(parent).is_some_and(|n| n.contains(name))
                    && self.durable_names_reach(parent)
            }
            _ => false,
        }
    }
}

fn empty() -> Bytes {
    Arc::from(Vec::new())
}

enum Found {
    Dir,
    File(Bytes),
}

/// Everything under `dir`, by absolute path.
fn walk(dir: &Path, found: &mut BTreeMap<PathBuf, Found>) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        match entry.file_type() {
            Ok(t) if t.is_dir() => {
                found.insert(path.clone(), Found::Dir);
                walk(&path, found);
            }
            Ok(_) => {
                // A file removed between listing and reading is just gone.
                if let Ok(bytes) = fs::read(&path) {
                    found.insert(path, Found::File(bytes.into()));
                }
            }
            Err(_) => {}
        }
    }
}

fn names_in(dir: &Path) -> BTreeSet<OsString> {
    fs::read_dir(dir)
        .map(|entries| entries.flatten().map(|e| e.file_name()).collect())
        .unwrap_or_default()
}

// --- Crash points and images ---

/// One moment a crash could come, and what it could leave.
#[derive(Debug)]
pub struct CrashPoint {
    /// What was about to happen, as "fsync binlog.000002".
    pub what: String,
    pub steps: Steps,
    /// Each path under the root, relative to it.
    nodes: BTreeMap<PathBuf, Node>,
}

#[derive(Debug, PartialEq)]
struct Node {
    kind: Kind,
    /// There now.
    present: bool,
    /// Its name is durable in its directory.
    entry_durable: bool,
    /// What the file whose name this was held, if a rename took the name
    /// since its directory's last fsync.
    replaced: Option<Bytes>,
}

#[derive(Debug, PartialEq)]
enum Kind {
    Dir,
    File {
        /// What the kernel has now, if it's there.
        now: Option<Bytes>,
        durable: Bytes,
    },
}

/// What a crash leaves of one path.
#[derive(Clone, Debug, PartialEq)]
enum Left {
    Missing,
    Dir,
    File(Bytes),
}

/// A directory a crash could leave: its paths, relative to it, and what each
/// holds.
#[derive(Clone, Debug, PartialEq)]
pub struct Image {
    paths: BTreeMap<PathBuf, Left>,
}

impl Image {
    /// An image of these files and nothing else, as a standby's sender
    /// leaves one.
    pub fn of_files(files: impl IntoIterator<Item = (PathBuf, Vec<u8>)>) -> Image {
        let paths = files.into_iter();
        Image {
            paths: paths
                .map(|(path, bytes)| (path, Left::File(bytes.into())))
                .collect(),
        }
    }

    /// Write the image into `dir`, which must be empty.
    pub fn write_to(&self, dir: &Path) {
        for (path, left) in &self.paths {
            match left {
                Left::Missing => {}
                Left::Dir => fs::create_dir_all(dir.join(path)).unwrap(),
                Left::File(bytes) => {
                    let path = dir.join(path);
                    fs::create_dir_all(path.parent().unwrap()).unwrap();
                    fs::write(path, bytes).unwrap();
                }
            }
        }
    }

    /// A key for telling images apart: equal images, equal keys.
    pub fn key(&self) -> u64 {
        use std::hash::{Hash, Hasher};
        let mut h = std::collections::hash_map::DefaultHasher::new();
        for (path, left) in &self.paths {
            path.hash(&mut h);
            match left {
                Left::Missing => 0u8.hash(&mut h),
                Left::Dir => 1u8.hash(&mut h),
                Left::File(bytes) => {
                    2u8.hash(&mut h);
                    bytes.hash(&mut h);
                }
            }
        }
        h.finish()
    }

    /// Each path and its length, or that it's missing, for a failure's
    /// message.
    pub fn describe(&self) -> String {
        let mut out = String::new();
        for (path, left) in &self.paths {
            let what = match left {
                Left::Missing => "missing".to_string(),
                Left::Dir => "dir".to_string(),
                Left::File(b) => format!("{} bytes", b.len()),
            };
            out.push_str(&format!("  {}: {what}\n", path.display()));
        }
        out
    }
}

impl CrashPoint {
    /// Up to `max` of the images a crash here could leave. The first is what
    /// fsyncs made durable and nothing else (a power cut with nothing more
    /// written back), the second everything written (a killed process),
    /// and the rest are drawn with `rng`. All of them if there are no more
    /// than `max`.
    pub fn images(&self, max: usize, rng: &mut Rng) -> Vec<Image> {
        let choices: Vec<(PathBuf, Vec<Left>)> = self
            .nodes
            .iter()
            .map(|(path, node)| (path.clone(), node.choices(path)))
            .collect();
        let total = choices
            .iter()
            .try_fold(1usize, |n, (_, c)| n.checked_mul(c.len()))
            .unwrap_or(usize::MAX);
        let pick = |index: &dyn Fn(usize, usize) -> usize| -> Image {
            let mut paths = BTreeMap::new();
            for (i, (path, options)) in choices.iter().enumerate() {
                let mut left = options[index(i, options.len())].clone();
                // Nothing survives in a directory that doesn't.
                if path
                    .ancestors()
                    .skip(1)
                    .any(|a| paths.get(a).is_some_and(|l| *l == Left::Missing))
                {
                    left = Left::Missing;
                }
                paths.insert(path.clone(), left);
            }
            Image { paths }
        };
        let mut images: Vec<Image> = Vec::new();
        let mut keys = BTreeSet::new();
        let mut add = |image: Image, images: &mut Vec<Image>| {
            if keys.insert(image.key()) {
                images.push(image);
            }
        };
        if total <= max {
            for n in 0..total {
                // Count in mixed radix: path i's digit is its option.
                let digits: Vec<usize> = {
                    let mut rest = n;
                    choices
                        .iter()
                        .map(|(_, o)| {
                            let d = rest % o.len();
                            rest /= o.len();
                            d
                        })
                        .collect()
                };
                add(pick(&|i, _| digits[i]), &mut images);
            }
            return images;
        }
        add(pick(&|_, _| 0), &mut images);
        add(pick(&|_, len| len - 1), &mut images);
        let mut tries = 0;
        while images.len() < max && tries < max * 8 {
            tries += 1;
            let digits: Vec<usize> =
                choices.iter().map(|(_, o)| rng.below(o.len())).collect();
            add(pick(&|i, _| digits[i]), &mut images);
        }
        images
    }
}

impl Node {
    /// What a crash could leave of this path, from what only fsyncs made
    /// durable to what is there now.
    fn choices(&self, path: &Path) -> Vec<Left> {
        let there = match &self.kind {
            Kind::Dir => vec![Left::Dir],
            Kind::File { now: Some(now), durable } => contents(path, durable, now),
            Kind::File { now: None, durable } => vec![Left::File(durable.clone())],
        };
        let old = self.replaced.iter().map(|old| Left::File(old.clone()));
        match (self.present, self.entry_durable) {
            (true, true) => old.chain(there).collect(),
            // Created since its directory's last fsync.
            (true, false) => std::iter::once(Left::Missing).chain(there).collect(),
            // Removed since.
            (false, true) => there.into_iter().take(1).chain([Left::Missing]).collect(),
            (false, false) => vec![Left::Missing],
        }
    }
}

/// What a crash could leave in a file that holds `now`, of which an fsync
/// made `durable` durable: `durable`, then prefixes of `now` from the
/// longest it shares with `durable` up.
fn contents(path: &Path, durable: &Bytes, now: &Bytes) -> Vec<Left> {
    if durable == now {
        return vec![Left::File(now.clone())];
    }
    let shared = durable.iter().zip(now.iter()).take_while(|(a, b)| a == b).count();
    let mut out = Vec::new();
    // Cut short or written over since: neither may have reached the disk.
    if shared < durable.len() {
        out.push(Left::File(durable.clone()));
    }
    let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
    let mut from = shared;
    if is_segment(name, "binlog.") || is_segment(name, "body.") {
        // What the file already had can't be missing, only old.
        from = shared.max(durable.len().min(now.len()));
        out.extend(
            overwritten(name, durable, now, shared)
                .into_iter()
                .map(|b| Left::File(b.into())),
        );
    }
    for cut in cut_points(name, now, from) {
        out.push(Left::File(Arc::from(&now[..cut])));
    }
    out
}

/// What a disk writes whole or not at all.
const SECTOR: usize = 512;

/// What a crash could leave of a WAL or TOAST segment whose bytes from `shared` on
/// were written over since its last fsync: with the old bytes past each point
/// a prefix could end, with one sector lost and the rest there, and with
/// sectors lost at random. Each at the length it was and, if it's been cut
/// short since, at the length it is.
///
/// The bytes written over are those it had at its last fsync, or if it ends
/// in unused zeros now, those too: they reached the file before the records
/// that went over them, and may have reached the disk without them.
fn overwritten(name: &str, durable: &[u8], now: &[u8], shared: usize) -> Vec<Vec<u8>> {
    let mut bases = Vec::new();
    if shared < durable.len() {
        bases.push(durable.to_vec());
    }
    let zeros = if is_segment(name, "body.") {
        crate::body_store::unused_zeros(now)
    } else {
        crate::wal::unused_zeros(now)
    };
    if now.len() > durable.len() && zeros.is_some() {
        let mut filled = durable.to_vec();
        filled.resize(now.len(), 0);
        bases.push(filled);
    }
    let mut out = Vec::new();
    for base in bases {
        let end = base.len().min(now.len());
        // `base`, with `now`'s bytes where `new` says so.
        let mix = |new: &dyn Fn(usize) -> bool| -> Vec<u8> {
            let mut bytes = base.clone();
            for at in (shared..end).filter(|&at| new(at)) {
                bytes[at] = now[at];
            }
            bytes
        };
        let mut mixes: Vec<Vec<u8>> = cut_points(name, now, shared)
            .into_iter()
            .map(|cut| mix(&|at| at < cut))
            .collect();
        let changed: BTreeSet<usize> = (shared..end)
            .filter(|&at| base[at] != now[at])
            .map(|at| at / SECTOR)
            .collect();
        for &lost in &changed {
            mixes.push(mix(&|at| at / SECTOR != lost));
        }
        if changed.len() > 2 {
            let mut rng = Rng::new((now.len() * 31 + shared) as u64);
            for _ in 0..4 {
                let kept: BTreeSet<usize> = changed
                    .iter()
                    .copied()
                    .filter(|_| rng.below(2) == 0)
                    .collect();
                mixes.push(mix(&|at| kept.contains(&(at / SECTOR))));
            }
        }
        for bytes in mixes {
            if now.len() < bytes.len() {
                out.push(bytes[..now.len()].to_vec());
            }
            out.push(bytes);
        }
    }
    let mut seen = BTreeSet::new();
    out.retain(|bytes| bytes != durable && bytes != now && seen.insert(bytes.clone()));
    out
}

/// Where a crash could end a file that holds `bytes`, at or after `from`:
/// each record's start, a byte into it and halfway through it, and the end.
/// A WAL or TOAST segment is read record by record; another file is cut
/// only at `from` and at its end.
fn cut_points(name: &str, bytes: &[u8], from: usize) -> Vec<usize> {
    let mut starts = Vec::new();
    if is_segment(name, "binlog.") {
        starts = wal_record_starts(bytes);
    } else if is_segment(name, "body.") {
        starts = toast_record_starts(bytes);
    }
    let mut cuts = BTreeSet::from([from, bytes.len()]);
    for (i, &start) in starts.iter().enumerate() {
        let end = starts.get(i + 1).copied().unwrap_or(bytes.len());
        cuts.extend([start, start + 1, start + (end - start) / 2]);
    }
    cuts.into_iter().filter(|&c| c >= from && c <= bytes.len()).collect()
}

fn is_segment(name: &str, prefix: &str) -> bool {
    name.strip_prefix(prefix)
        .is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
}

/// The header's start, then each whole record's.
fn wal_record_starts(bytes: &[u8]) -> Vec<usize> {
    const HEADER: usize = 12;
    let mut starts = vec![0];
    if bytes.len() < HEADER {
        return starts;
    }
    let version = u32::from_le_bytes(bytes[4..8].try_into().unwrap());
    let mut offset = HEADER;
    while offset < bytes.len() {
        starts.push(offset);
        match crate::wal::deserialize_record(&bytes[offset..], version) {
            Ok((_, consumed)) => offset += consumed,
            Err(_) => break,
        }
    }
    starts
}

/// The header's start, then each body record's.
fn toast_record_starts(bytes: &[u8]) -> Vec<usize> {
    use crate::body_store::{BODY_HEADER_SIZE, FILE_HEADER_SIZE};
    let mut starts = vec![0];
    let mut offset = FILE_HEADER_SIZE;
    while offset < bytes.len() {
        starts.push(offset);
        let Some(header) = bytes.get(offset..offset + BODY_HEADER_SIZE) else {
            break;
        };
        if crate::wal::all_zeros(header) {
            break; // Not used yet.
        }
        let len = u32::from_le_bytes(header[8..12].try_into().unwrap()) as usize;
        offset += BODY_HEADER_SIZE + len;
    }
    starts
}

/// A small seeded generator (splitmix64): the same seed draws the same
/// images, so a failure can be run again.
pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Rng {
        Rng(seed)
    }

    pub fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// A number below `n`, which must be positive.
    pub fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn file(dir: &Path, name: &str, bytes: &[u8]) {
        fs::write(dir.join(name), bytes).unwrap();
    }

    fn sync_file(path: &Path) {
        fsync_file(path, || fs::File::open(path)?.sync_all()).unwrap();
    }

    fn sync_dir(dir: &Path) {
        fsync_dir(dir, || fs::File::open(dir)?.sync_all()).unwrap();
    }

    fn all_images(point: &CrashPoint) -> Vec<BTreeMap<String, Option<Vec<u8>>>> {
        point
            .images(1000, &mut Rng::new(1))
            .into_iter()
            .map(|image| {
                image
                    .paths
                    .into_iter()
                    .map(|(p, l)| {
                        let left = match l {
                            Left::File(b) => Some(b.to_vec()),
                            Left::Missing => None,
                            Left::Dir => Some(b"<dir>".to_vec()),
                        };
                        (p.display().to_string(), left)
                    })
                    .collect()
            })
            .collect()
    }

    #[test]
    fn a_file_keeps_what_was_synced_and_any_prefix_written_since() {
        let dir = tempfile::tempdir().unwrap();
        file(dir.path(), "f", b"ab");
        let rec = Recorder::start(dir.path());
        file(dir.path(), "f", b"abcd");
        rec.point("end");
        let points = rec.finish();
        let images = all_images(&points[0]);
        let contents: Vec<Option<Vec<u8>>> = images.iter().map(|i| i["f"].clone()).collect();
        assert_eq!(
            contents,
            [Some(b"ab".to_vec()), Some(b"abcd".to_vec())],
            "a file other than a segment is cut where it was synced, or not at all"
        );
    }

    #[test]
    fn a_name_renamed_onto_may_still_be_the_old_files_until_its_directory_is_synced() {
        let dir = tempfile::tempdir().unwrap();
        file(dir.path(), "f", b"old");
        let rec = Recorder::start(dir.path());
        let (tmp, f) = (dir.path().join("f.tmp"), dir.path().join("f"));
        file(dir.path(), "f.tmp", b"new");
        sync_file(&tmp);
        fs::rename(&tmp, &f).unwrap();
        renamed(&tmp, &f);
        rec.point("renamed");
        sync_dir(dir.path());
        rec.point("synced");
        let points = rec.finish();
        let of_f = |i: usize| -> BTreeSet<Option<Vec<u8>>> {
            all_images(&points[i])
                .into_iter()
                .map(|image| image["f"].clone())
                .collect()
        };
        let (old, new) = (Some(b"old".to_vec()), Some(b"new".to_vec()));
        assert_eq!(of_f(1), BTreeSet::from([old, new.clone()]));
        assert_eq!(of_f(points.len() - 1), BTreeSet::from([new]));
    }

    #[test]
    fn a_name_used_again_once_its_removal_is_synced_holds_nothing_of_the_old_file() {
        let dir = tempfile::tempdir().unwrap();
        file(dir.path(), "f", b"old");
        let rec = Recorder::start(dir.path());
        fs::remove_file(dir.path().join("f")).unwrap();
        sync_dir(dir.path());
        file(dir.path(), "f", b"new");
        rec.point("created");
        let points = rec.finish();
        let left: Vec<_> = (all_images(points.last().unwrap()).into_iter())
            .map(|image| image["f"].clone())
            .collect();
        assert_eq!(left, [None, Some(vec![]), Some(b"new".to_vec())]);
    }

    #[test]
    fn a_kill_leaves_all_that_was_written_and_a_power_cut_after_it_may_not() {
        let dir = tempfile::tempdir().unwrap();
        file(dir.path(), "f", b"ab");
        file(dir.path(), "gone", b"x");
        let rec = Recorder::start(dir.path());
        file(dir.path(), "f", b"abcd");
        fs::remove_file(dir.path().join("gone")).unwrap();
        rec.point("killed");
        let points = rec.finish();

        let next = tempfile::tempdir().unwrap();
        let rec = Recorder::after_kill(next.path(), &points[0]);
        assert_eq!(fs::read(next.path().join("f")).unwrap(), b"abcd");
        assert!(!next.path().join("gone").exists());
        rec.point("the next process changed nothing");
        let f = next.path().join("f");
        sync_file(&f);
        sync_dir(next.path());
        rec.point("it synced both");
        let points = rec.finish();
        // What's in each image, as "f gone", with - for a file that isn't there.
        let images = |i: usize| -> BTreeSet<String> {
            let left = |image: &BTreeMap<String, Option<Vec<u8>>>, name: &str| {
                let bytes = image.get(name).cloned().flatten();
                bytes.map_or("-".into(), |b| String::from_utf8(b).unwrap())
            };
            all_images(&points[i])
                .iter()
                .map(|image| format!("{} {}", left(image, "f"), left(image, "gone")))
                .collect()
        };
        let set = |images: &[&str]| images.iter().map(|s| s.to_string()).collect();
        assert_eq!(images(0), set(&["ab -", "ab x", "abcd -", "abcd x"]));
        assert_eq!(images(points.len() - 1), set(&["abcd -"]));
    }

    #[test]
    fn a_file_created_since_its_directory_was_synced_may_be_missing() {
        let dir = tempfile::tempdir().unwrap();
        let rec = Recorder::start(dir.path());
        let f = dir.path().join("new");
        file(dir.path(), "new", b"x");
        sync_file(&f);
        rec.point("before the directory's fsync");
        sync_dir(dir.path());
        rec.point("after");
        let points = rec.finish();
        let before: Vec<_> = all_images(&points[1]).into_iter().map(|i| i["new"].clone()).collect();
        assert_eq!(before, [None, Some(b"x".to_vec())]);
        let after: Vec<_> = all_images(&points[2]).into_iter().map(|i| i["new"].clone()).collect();
        assert_eq!(after, [Some(b"x".to_vec())]);
    }

    #[test]
    fn a_file_removed_since_its_directory_was_synced_may_come_back() {
        let dir = tempfile::tempdir().unwrap();
        file(dir.path(), "old", b"kept");
        let rec = Recorder::start(dir.path());
        fs::remove_file(dir.path().join("old")).unwrap();
        rec.point("removed");
        sync_dir(dir.path());
        rec.point("synced");
        let points = rec.finish();
        let removed: Vec<_> = all_images(&points[0]).into_iter().map(|i| i["old"].clone()).collect();
        assert_eq!(removed, [Some(b"kept".to_vec()), None]);
        assert!(all_images(&points[1]).iter().all(|i| !i.contains_key("old")));
    }

    #[test]
    fn nothing_survives_in_a_directory_that_does_not() {
        let dir = tempfile::tempdir().unwrap();
        let rec = Recorder::start(dir.path());
        let sub = dir.path().join("sub");
        fs::create_dir(&sub).unwrap();
        file(&sub, "f", b"x");
        sync_file(&sub.join("f"));
        sync_dir(&sub);
        rec.point("end");
        let points = rec.finish();
        let images = all_images(points.last().unwrap());
        assert_eq!(images.len(), 2, "{images:?}");
        assert!(images.contains(&BTreeMap::from([("sub".into(), None), ("sub/f".into(), None)])));
    }

    #[test]
    fn a_segment_written_over_keeps_any_of_its_sectors_and_its_length() {
        let durable = vec![0u8; 4 * SECTOR];
        let mut now = durable.clone();
        now[..3 * SECTOR].fill(7); // No header, so cut only where it's synced.
        let left = contents(
            Path::new("binlog.000001"),
            &durable.clone().into(),
            &now.clone().into(),
        );
        let files: Vec<&[u8]> = (left.iter())
            .map(|l| match l {
                Left::File(b) => &b[..],
                _ => panic!("{l:?}"),
            })
            .collect();
        assert_eq!(
            files.first(),
            Some(&&durable[..]),
            "first, only what was synced"
        );
        assert_eq!(files.last(), Some(&&now[..]), "last, all that was written");
        assert!(
            files.iter().all(|f| f.len() == now.len()),
            "the file was this long already"
        );
        // Sector 0 lost, with the two after it there.
        let mut hole = now.clone();
        hole[..SECTOR].fill(0);
        assert!(files.contains(&&hole[..]));

        // The same bytes in a file that isn't a WAL segment: prefixes only.
        let left = contents(Path::new("f"), &durable.into(), &now.into());
        assert_eq!(left.len(), 3, "{}", left.len());
    }

    #[test]
    fn a_segment_cut_to_its_records_may_have_its_zeros_still() {
        let (mut durable, mut now) = (vec![1u8; 10], vec![1u8; 10]);
        durable.resize(100, 0);
        now.extend([2; 20]);
        let left = contents(Path::new("binlog.000001"), &durable.into(), &now.into());
        let mut whole = vec![1u8; 10];
        whole.extend([2; 20]);
        let cut = Left::File(whole.clone().into());
        whole.resize(100, 0);
        assert!(
            left.contains(&Left::File(whole.into())),
            "the records, and not the cut"
        );
        assert_eq!(left.last(), Some(&cut), "both");
    }

    #[test]
    fn a_segment_is_cut_at_its_records() {
        let dir = tempfile::tempdir().unwrap();
        let mut wal = crate::wal::Wal::open(dir.path(), Default::default()).unwrap();
        let mut job = crate::job::Job::new(
            1,
            0,
            std::time::Duration::ZERO,
            std::time::Duration::from_secs(60),
            b"body".to_vec(),
            Arc::from("default"),
        );
        wal.write_put(&mut job).unwrap();
        wal.sync().unwrap();
        let bytes = fs::read(dir.path().join("binlog.000001")).unwrap();
        let starts = wal_record_starts(&bytes);
        // Header, id mark, job.
        assert_eq!(starts.len(), 3, "{starts:?}");
        let cuts = cut_points("binlog.000001", &bytes, starts[2]);
        assert_eq!(cuts.first(), Some(&starts[2]));
        assert_eq!(cuts.last(), Some(&bytes.len()));
        assert!(cuts.contains(&(starts[2] + 1)));
    }
}
