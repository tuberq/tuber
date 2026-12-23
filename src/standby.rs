//! What a WAL directory says of the server it's for, when there are two
//! (design: `ee/docs/replication.md`): a primary, and a standby that copies its
//! files. Three small files, beside `lock`:
//!
//! - **`mirror`** ([`MirrorFile`]) is there unless the directory is a primary's.
//!   It says the directory is a standby's copy, and of what; or that it was a
//!   primary's until another server replaced it; or that it's being promoted.
//! - **`request`** ([`Request`]) is what `tuber promote` or `tuber resync` asked
//!   for, until it's done.
//! - **`id`** ([`DirId`]) is the same in both servers' directories, and in no
//!   others.
//!
//! **A start on a directory with a `mirror` file is refused** unless `tuber
//! promote` has asked for it: a server that isn't the primary mustn't hand out
//! old jobs. Then the start makes it a primary's, and raises the WAL's
//! generation before anything is answered ([`Promotion`]).
//!
//! **A standby's copy.** Once it has every byte a manifest names
//! ([`crate::mirror::Manifest`]), fsynced, the standby writes down in `mirror`
//! which segments those are and how long each is ([`Held`]), and only then
//! removes the ones the manifest leaves out. So wherever it was stopped,
//! [`settle`] can make the directory exactly what the file says, and that's one
//! a crash of the primary could have left:
//!
//! - stopped before the file was written, what was appended since the last
//!   manifest is cut off again;
//! - stopped after, the removals are finished.
//!
//! Each file is text, replaced whole by a rename. Its last line is a CRC32 of
//! the lines before it, since what it says decides what gets cut, and which
//! server serves:
//!
//! ```text
//! tuber-mirror 1
//! from primary:11310
//! updated 2026-12-15T16:37:14Z
//! wal 12 4096
//! toast 3 67108864
//! crc 1c291ca3
//! ```

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};

use jiff::{SignedDuration, Timestamp};

use crate::body_store::{fsync_dir, fsync_file};
use crate::mirror::{Durable, Manifest, Store};
use crate::wal::{ChangeAction, Damaged, DirLock, StartupChange, Wal, scan, unused_zeros};

/// The file's name, in the WAL directory.
pub const FILE: &str = "mirror";

/// The folder in the WAL directory where a standby's receiver starts on a copy
/// now and then, to check one can.
pub const CHECK_FOLDER: &str = "mirror-check";

const FIRST_LINE: &str = "tuber-mirror 1";

/// `text`, and a last line with its CRC.
fn with_crc(text: String) -> String {
    let crc = crc32fast::hash(text.as_bytes());
    format!("{text}crc {crc:08x}\n")
}

/// Replace `dir`'s file `name` with `text` and its CRC, durably.
fn write_checked(dir: &Path, name: &str, text: String) -> io::Result<()> {
    let text = with_crc(text);
    let path = dir.join(name);
    let tmp = dir.join(format!("{name}.tmp"));
    let written = File::create(&tmp)
        .and_then(|mut f| {
            f.write_all(text.as_bytes())?;
            fsync_file(&tmp, || f.sync_all())
        })
        .and_then(|()| {
            #[cfg(test)]
            crate::crash_sim::before("rename", &tmp);
            fs::rename(&tmp, &path)
        });
    if let Err(e) = written {
        let _ = fs::remove_file(&tmp);
        return Err(e);
    }
    #[cfg(test)]
    crate::crash_sim::renamed(&tmp, &path);
    fsync_dir(dir)
}

/// The lines [`write_checked`] was given for a file that now holds `text`, or
/// what's wrong with it. They have to start with `first`, a name and a version.
fn checked<'a>(text: &'a [u8], first: &str) -> Result<&'a str, String> {
    let text = std::str::from_utf8(text).map_err(|_| "it isn't text")?;
    let (name, _) = first.split_once(' ').expect("a name and a version");
    // First, so another tuber's format isn't taken for damage.
    match text.lines().next() {
        Some(line) if line == first => {}
        Some(line) if line.split(' ').next() == Some(name) => {
            return Err(format!("another version of tuber wrote it: {line:?}"));
        }
        _ => return Err(format!("it isn't a {name} file")),
    }
    let (rest, crc) = (text.strip_suffix('\n'))
        .and_then(|t| t.rsplit_once("\ncrc "))
        .ok_or("it ends early")?;
    let lines = &text[..rest.len() + 1];
    if u32::from_str_radix(crc, 16) != Ok(crc32fast::hash(lines.as_bytes())) {
        return Err("its CRC is wrong".into());
    }
    Ok(lines)
}

/// Read the file at `path`, if there is one.
fn read_if_there(path: &Path) -> io::Result<Option<Vec<u8>>> {
    match fs::read(path) {
        Ok(text) => Ok(Some(text)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

/// What a directory's `mirror` file says.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MirrorFile {
    /// The other server, as this one was given it: the primary this is a copy
    /// of, or that replaced it.
    pub from: String,
    pub state: State,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum State {
    /// The standby's receiver has the directory.
    Following(Held),
    /// A start has begun to make it a primary's, which changes it, so it isn't
    /// the other's copy any more. Done once the WAL's generation is this.
    Promoting { generation: u32 },
    /// It was a primary's until another server was found to be of this
    /// generation, a newer one.
    Replaced { generation: u32 },
}

/// The segments a standby holds, oldest first, each to where it's fsynced.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Held {
    /// When they last became what a manifest named. `None` until the first
    /// copy is whole: till then they're part of one, and no start is safe.
    pub updated: Option<Timestamp>,
    pub wal: Vec<Durable>,
    pub toast: Vec<Durable>,
}

impl Held {
    /// All that `manifest` names.
    pub fn all_of(manifest: &Manifest, updated: Timestamp) -> Held {
        Held {
            updated: Some(updated),
            wal: manifest.wal.clone(),
            toast: manifest.toast.clone(),
        }
    }

    pub fn segments(&self, store: Store) -> &[Durable] {
        match store {
            Store::Wal => &self.wal,
            Store::Toast => &self.toast,
        }
    }
}

/// Why a start won't run on a directory that isn't a primary's. Nothing is lost
/// by it, as nothing was changed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Refused(pub String);

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Refused {}

impl From<Refused> for io::Error {
    fn from(e: Refused) -> Self {
        io::Error::other(e)
    }
}

/// Whether `dir` isn't a primary's, which is whether it has a `mirror` file,
/// readable or not: a standby's, or one whose server was replaced.
pub fn is_standbys(dir: &Path) -> io::Result<bool> {
    match fs::symlink_metadata(dir.join(FILE)) {
        Ok(_) => Ok(true),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e),
    }
}

/// Whose a directory is.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Whose {
    /// Nobody's yet: it has no segments, or isn't there.
    Nobodys,
    Primarys,
    /// Not a primary's, by its `mirror` file.
    Standbys(MirrorFile),
}

impl Whose {
    /// Whose `dir` is. [`Refused`] if it has a `mirror` file that can't be
    /// read.
    pub fn is(dir: &Path) -> io::Result<Whose> {
        if is_standbys(dir)? {
            return Ok(Whose::Standbys(MirrorFile::read(dir)?));
        }
        for store in [Store::Wal, Store::Toast] {
            if !store.segments(dir)?.is_empty() {
                return Ok(Whose::Primarys);
            }
        }
        Ok(Whose::Nobodys)
    }
}

impl MirrorFile {
    /// Read `dir`'s. [`Refused`] if it isn't one this tuber can read.
    pub fn read(dir: &Path) -> io::Result<MirrorFile> {
        let path = dir.join(FILE);
        let text = fs::read(&path)?;
        Self::parse(&text).map_err(|why| {
            Refused(format!(
                "{} can't be read ({why}), so there's no telling what this standby's copy \
                 holds. Make the copy again",
                path.display()
            ))
            .into()
        })
    }

    /// Replace `dir`'s with this, durably. What it lists must be fsynced
    /// already.
    pub fn write(&self, dir: &Path) -> io::Result<()> {
        if self.from.is_empty() || self.from.contains(char::is_control) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("{:?} can't name a primary", self.from),
            ));
        }
        write_checked(dir, FILE, self.to_text())
    }

    fn to_text(&self) -> String {
        let mut text = format!("{FIRST_LINE}\nfrom {}\n", self.from);
        match &self.state {
            State::Following(held) => {
                match held.updated {
                    Some(at) => text.push_str(&format!("updated {at}\n")),
                    None => text.push_str("incomplete\n"),
                }
                for (name, segments) in [("wal", &held.wal), ("toast", &held.toast)] {
                    for s in segments {
                        text.push_str(&format!("{name} {} {}\n", s.seq, s.len));
                    }
                }
            }
            State::Promoting { generation } => {
                text.push_str(&format!("promoting {generation}\n"));
            }
            State::Replaced { generation } => {
                text.push_str(&format!("replaced {generation}\n"));
            }
        }
        text
    }

    fn parse(text: &[u8]) -> Result<MirrorFile, String> {
        let mut lines = checked(text, FIRST_LINE)?.lines().skip(1);
        let from = (lines.next())
            .and_then(|l| l.strip_prefix("from "))
            .ok_or("it names no primary")?
            .to_string();
        let what = lines.next().ok_or("it doesn't say what it holds")?;
        let mut held = Held::default();
        if let Some((state @ ("promoting" | "replaced"), generation)) = what.split_once(' ') {
            let generation = generation
                .parse()
                .map_err(|_| format!("bad line {what:?}"))?;
            let state = match state {
                "promoting" => State::Promoting { generation },
                _ => State::Replaced { generation },
            };
            return Ok(MirrorFile { from, state });
        } else if let Some(at) = what.strip_prefix("updated ") {
            held.updated = Some(at.parse().map_err(|_| format!("bad line {what:?}"))?);
        } else if what != "incomplete" {
            return Err(format!("bad line {what:?}"));
        }
        for line in lines {
            let bad = || format!("bad line {line:?}");
            let mut words = line.split(' ');
            let segments = match words.next() {
                Some("wal") => &mut held.wal,
                Some("toast") => &mut held.toast,
                _ => return Err(bad()),
            };
            let mut number = || {
                words
                    .next()
                    .and_then(|w| w.parse::<u64>().ok())
                    .ok_or_else(bad)
            };
            let (seq, len) = (number()?, number()?);
            if words.next().is_some() || segments.last().is_some_and(|last| last.seq >= seq) {
                return Err(bad());
            }
            segments.push(Durable { seq, len });
        }
        Ok(MirrorFile {
            from,
            state: State::Following(held),
        })
    }

    /// The generation to raise this directory's WAL to, which is at `now`, to
    /// make it a primary's: past the other server's, as far as it's known.
    pub fn promoted_generation(&self, now: u32) -> u32 {
        match self.state {
            State::Following(_) => now + 1,
            State::Promoting { generation } => generation,
            State::Replaced { generation } => now.max(generation) + 1,
        }
    }
}

/// What the file is called that [`Request`] is kept in.
pub const REQUEST_FILE: &str = "request";

const REQUEST_FIRST_LINE: &str = "tuber-request 1";

/// What a person asked to be done with a directory that isn't a primary's, by
/// `tuber promote` or `tuber resync`. In a file, so that it needs no port, and a
/// crash or a restart doesn't lose it: whoever has the directory does it, or
/// else the next start on it. The file goes once that's done, or says why it
/// couldn't be ([`Request::fail`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Request {
    pub ask: Ask,
    /// When, which tells one from another.
    pub at: Timestamp,
    /// Why it wasn't done. It won't be: it has to be asked again.
    pub failed: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ask {
    /// Make it a primary's, and serve from it. With `skip_corrupt`, without
    /// what a damaged copy lacks, as `--wal-skip-corrupt` has a start do.
    Promote { skip_corrupt: bool },
    /// Empty it, and copy everything from the other server.
    Resync,
}

impl Request {
    pub fn new(ask: Ask) -> Request {
        Request {
            ask,
            at: Timestamp::now(),
            failed: None,
        }
    }

    /// `dir`'s, if it has one: done with or not.
    pub fn read(dir: &Path) -> io::Result<Option<Request>> {
        let Some(text) = read_if_there(&dir.join(REQUEST_FILE))? else {
            return Ok(None);
        };
        let request = Self::parse(&text).map_err(|why| {
            let path = dir.join(REQUEST_FILE);
            let why = format!("{} can't be read ({why}): ask again", path.display());
            io::Error::new(io::ErrorKind::InvalidData, why)
        })?;
        Ok(Some(request))
    }

    /// What `dir` has been asked for and hasn't got yet. One that can't be read
    /// is nothing to go by, and an error in the log.
    pub fn pending(dir: &Path) -> io::Result<Option<Request>> {
        match Self::read(dir) {
            Ok(request) => Ok(request.filter(|r| r.failed.is_none())),
            Err(e) if e.kind() == io::ErrorKind::InvalidData => {
                tracing::error!("{e}");
                Ok(None)
            }
            Err(e) => Err(e),
        }
    }

    /// Leave it in `dir`, durably, in place of any there.
    pub fn write(&self, dir: &Path) -> io::Result<()> {
        write_checked(dir, REQUEST_FILE, self.to_text())
    }

    /// Whether a promotion of `dir` that a start had begun is for the next to
    /// finish. A crash leaves the request as it was. Not if it failed: the other
    /// server may have come back since, and taken more jobs. Nor if a resync was
    /// asked for in its place. If it isn't, why.
    pub fn goes_on_promoting(dir: &Path) -> io::Result<Result<(), String>> {
        Ok(match Self::read(dir) {
            Ok(None) => Ok(()),
            Ok(Some(Request {
                failed: Some(why), ..
            })) => Err(why),
            Ok(Some(request)) => match request.ask {
                Ask::Promote { .. } => Ok(()),
                Ask::Resync => Err("a resync was asked for since".into()),
            },
            Err(e) if e.kind() == io::ErrorKind::InvalidData => Err(e.to_string()),
            Err(e) => return Err(e),
        })
    }

    /// It can't be done: have the file say why, for whoever asked, unless
    /// something else has been asked for since.
    pub fn fail(mut self, dir: &Path, why: &str) -> io::Result<()> {
        if !Self::pending(dir)?.is_some_and(|now| now.at == self.at) {
            return Ok(());
        }
        // In one line.
        self.failed = Some(why.replace(char::is_control, " "));
        self.write(dir)
    }

    /// Whatever `dir` was asked for is done, or doesn't matter any more.
    pub fn remove(dir: &Path) -> io::Result<()> {
        let path = dir.join(REQUEST_FILE);
        match fs::symlink_metadata(&path) {
            Ok(_) => remove(&path),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e),
        }
    }

    fn to_text(&self) -> String {
        let ask = match self.ask {
            Ask::Promote {
                skip_corrupt: false,
            } => "promote",
            Ask::Promote { skip_corrupt: true } => "promote skip-corrupt",
            Ask::Resync => "resync",
        };
        let mut text = format!("{REQUEST_FIRST_LINE}\n{ask}\nat {}\n", self.at);
        if let Some(why) = &self.failed {
            text.push_str(&format!("failed {why}\n"));
        }
        text
    }

    fn parse(text: &[u8]) -> Result<Request, String> {
        let mut lines = checked(text, REQUEST_FIRST_LINE)?.lines().skip(1);
        let ask = match lines.next().unwrap_or("") {
            "promote" => Ask::Promote {
                skip_corrupt: false,
            },
            "promote skip-corrupt" => Ask::Promote { skip_corrupt: true },
            "resync" => Ask::Resync,
            other => return Err(format!("bad line {other:?}")),
        };
        let at = (lines.next())
            .and_then(|l| l.strip_prefix("at ")?.parse().ok())
            .ok_or("it doesn't say when")?;
        let failed = match lines.next() {
            None => None,
            Some(line) => Some(
                line.strip_prefix("failed ")
                    .ok_or_else(|| format!("bad line {line:?}"))?
                    .to_string(),
            ),
        };
        Ok(Request { ask, at, failed })
    }
}

/// What the file is called that a directory's [`DirId`] is in.
pub const ID_FILE: &str = "id";

const ID_FIRST_LINE: &str = "tuber-id 1";

/// Which queue's a directory is: random, made by the first start on it that can
/// have a standby, and copied to that. So a server can tell its peer from some
/// other tuber at a mistyped address.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct DirId(pub [u8; 16]);

impl std::fmt::Display for DirId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.iter().try_for_each(|b| write!(f, "{b:02x}"))
    }
}

impl std::fmt::Debug for DirId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "DirId({self})")
    }
}

impl std::str::FromStr for DirId {
    type Err = ();

    fn from_str(hex: &str) -> Result<DirId, ()> {
        if hex.len() != 32 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(());
        }
        let id = u128::from_str_radix(hex, 16).map_err(|_| ())?;
        Ok(DirId(id.to_be_bytes()))
    }
}

impl DirId {
    /// `dir`'s, if it has one.
    pub fn read(dir: &Path) -> io::Result<Option<DirId>> {
        let Some(text) = read_if_there(&dir.join(ID_FILE))? else {
            return Ok(None);
        };
        let id = checked(&text, ID_FIRST_LINE).and_then(|lines| {
            let id = lines.lines().nth(1).and_then(|l| l.strip_prefix("id "));
            id.and_then(|id| id.parse().ok())
                .ok_or("it has no id".into())
        });
        // Not made anew: its peer would take this for another queue's, and
        // both would serve.
        id.map(Some).map_err(|why| {
            let path = dir.join(ID_FILE);
            io::Error::other(format!(
                "{} can't be read ({why}). Copy the other server's, if it has one, or else \
                 remove it",
                path.display()
            ))
        })
    }

    /// Give `dir` this one, durably.
    pub fn write(&self, dir: &Path) -> io::Result<()> {
        write_checked(dir, ID_FILE, format!("{ID_FIRST_LINE}\nid {self}\n"))
    }

    /// `dir`'s, made now if it has none.
    pub(crate) fn of(dir: &Path) -> io::Result<DirId> {
        if let Some(id) = Self::read(dir)? {
            return Ok(id);
        }
        let mut bytes = [0; 16];
        File::open("/dev/urandom")?.read_exact(&mut bytes)?;
        let id = DirId(bytes);
        id.write(dir)?;
        Ok(id)
    }
}

/// Make `dir` hold what its `mirror` file lists, `held`, and no more: take back
/// an apply that stopped partway, or finish the removals of one that didn't
/// get to them. Safe to stop and run again. The caller has the directory's
/// lock.
///
/// All of it is durable on return, whatever was already so before: a
/// removal or a cut that a killed process got as far as, but not to its
/// fsync, looks done, and a power cut could still undo it.
///
/// [`Damaged`], before anything is changed, if a segment it lists is missing
/// or short: the standby fsynced it before listing it. With `skip_corrupt`
/// (`--wal-skip-corrupt`) the rest is settled instead, and what's lacking is
/// returned.
pub fn settle(dir: &Path, held: &Held, skip_corrupt: bool) -> io::Result<Vec<StartupChange>> {
    // What follows can't be undone, so the file it goes by has to be what a
    // crash here would leave.
    let file = dir.join(FILE);
    fsync_file(&file, || File::open(&file)?.sync_all())?;
    fsync_dir(dir)?;

    let mut lacks = Vec::new();
    let mut found = Vec::new();
    for store in [Store::Wal, Store::Toast] {
        let mut on_disk = BTreeMap::new();
        for seq in store.segments(dir)? {
            on_disk.insert(seq, fs::metadata(store.path(dir, seq))?.len());
        }
        for listed in held.segments(store) {
            let has = on_disk.get(&listed.seq).copied();
            if has.is_none_or(|len| len < listed.len) {
                lacks.push(StartupChange {
                    path: store.path(dir, listed.seq),
                    found: format!(
                        "{}, but this standby had {} bytes of it on disk, by its `{FILE}` file",
                        has.map_or("is missing".into(), |len| format!("has {len} bytes")),
                        listed.len,
                    ),
                    action: ChangeAction::Missing,
                    lost: true,
                    kept: None,
                });
            }
        }
        found.push((store, on_disk));
    }
    if let Some(first) = lacks.first()
        && !skip_corrupt
    {
        let more = match lacks.len() {
            1 => String::new(),
            n => format!(" (and {} more like it)", n - 1),
        };
        return Err(Damaged(format!(
            "{} {}{more}. If the primary can still run, copy it all again (tuber resync). If this \
             copy is all there is, `tuber promote --wal-skip-corrupt` goes on without what it \
             lacks",
            first.path.display(),
            first.found,
        ))
        .into());
    }
    for lack in &lacks {
        tracing::error!("{lack}");
    }

    // The WAL before TOAST, so no record is ever without its body.
    for (store, on_disk) in found {
        let listed: BTreeMap<u64, u64> = held
            .segments(store)
            .iter()
            .map(|s| (s.seq, s.len))
            .collect();
        let newest = listed.keys().next_back().copied();
        // Appended since: newest first, so what's left is always the
        // primary's up to some point.
        for (&seq, &len) in on_disk.iter().rev() {
            let path = store.path(dir, seq);
            match listed.get(&seq) {
                Some(&keep) if keep < len => {
                    tracing::info!("{}: cutting {len} bytes to {keep}", path.display());
                    #[cfg(test)]
                    crate::crash_sim::before("cut", &path);
                    let f = OpenOptions::new().write(true).open(&path)?;
                    f.set_len(keep)?;
                    fsync_file(&path, || f.sync_all())?;
                }
                None if newest.is_none_or(|n| seq > n) => remove(&path)?,
                _ => {}
            }
        }
        // Not yet removed: oldest first, as the primary did.
        for &seq in on_disk.keys() {
            if !listed.contains_key(&seq) && newest.is_some_and(|n| seq < n) {
                remove(&store.path(dir, seq))?;
            }
        }
        // What was already as listed may have been made so by a process
        // killed before its fsync.
        for &seq in listed.keys().filter(|seq| on_disk.contains_key(seq)) {
            let path = store.path(dir, seq);
            fsync_file(&path, || File::open(&path)?.sync_all())?;
        }
        if store.folder(dir).exists() {
            fsync_dir(&store.folder(dir))?;
        }
    }
    Ok(lacks)
}

/// Remove a file, durably, before the next thing is done.
pub fn remove(path: &Path) -> io::Result<()> {
    #[cfg(test)]
    crate::crash_sim::before("remove", path);
    fs::remove_file(path)?;
    tracing::debug!("{}: removed", path.display());
    fsync_dir(path.parent().unwrap_or(Path::new(".")))
}

/// The `mirror` file of `dir`, which is to be promoted. [`Refused`] if it's a
/// first copy that was never finished.
fn read_whole_copy(dir: &Path) -> io::Result<MirrorFile> {
    let file = MirrorFile::read(dir)?;
    if let State::Following(Held { updated: None, .. }) = file.state {
        return Err(Refused(format!(
            "{} is a standby's first copy of {}, and it was never finished, so there is nothing \
             to promote",
            dir.display(),
            file.from
        ))
        .into());
    }
    Ok(file)
}

/// [`Damaged`] if the newest segment of either store in `dir`, which has been
/// made what `held` lists, can't be read to its end.
///
/// A start takes what it can't read there for what a crash left, and cuts it.
/// But a standby lists only what it has fsynced, so in its copy that's damage,
/// and jobs would go with it. In an older segment, the start refuses it itself.
fn check_ends(dir: &Path, held: &Held) -> io::Result<()> {
    for store in [Store::Wal, Store::Toast] {
        // One of which nothing was durable is as a crash can leave it.
        let Some(newest) = held.segments(store).last().filter(|s| s.len > 0) else {
            continue;
        };
        let path = store.path(dir, newest.seq);
        let damage = match store {
            Store::Wal => scan::damage_in(&path)?,
            Store::Toast => crate::body_store::damage_in(&path)?,
        };
        if let Some(damage) = damage {
            return Err(Damaged(format!(
                "{} {damage}, but this standby had all of it on disk, by its `{FILE}` file. To \
                 start from here would lose jobs. If the primary can still run, copy it all again \
                 (tuber resync). If this copy is all there is, `tuber promote --wal-skip-corrupt` \
                 goes on without what can't be read",
                path.display(),
            ))
            .into());
        }
    }
    Ok(())
}

/// Of damage that [`check_ends`] finds, what the start won't say it went on
/// without: it takes zeros at the end of the WAL for room a strict-mode server
/// hadn't used. A standby is never sent those.
fn zeros_at_the_end(dir: &Path, held: &Held) -> io::Result<Option<StartupChange>> {
    let Some(newest) = held.wal.last() else {
        return Ok(None);
    };
    let path = Store::Wal.path(dir, newest.seq);
    // Gone, with `skip_corrupt`.
    let Some(data) = read_if_there(&path)? else {
        return Ok(None);
    };
    let zeros = unused_zeros(&data).map(|at| StartupChange {
        path,
        found: scan::only_zeros(at, data.len()),
        action: ChangeAction::Cut {
            at: at as u64,
            dropped: (data.len() - at) as u64,
        },
        lost: true,
        kept: None,
    });
    if let Some(zeros) = &zeros {
        tracing::error!("{zeros}");
    }
    Ok(zeros)
}

/// Do to `dir`, which isn't a primary's, what a start that promotes it does
/// before it opens any segment, so `tuber check` sees the ones that start would.
pub(crate) fn settle_as_promoted(dir: &Path, skip_corrupt: bool) -> io::Result<()> {
    if let State::Following(held) = read_whole_copy(dir)?.state {
        settle(dir, &held, skip_corrupt)?;
    }
    Ok(())
}

/// A start that makes a directory a primary's: a standby's copy, or one that
/// was a primary's until it was replaced.
///
/// The start changes the directory (it cuts torn tails, compacts, writes
/// records), so from its first write what the standby listed no longer holds.
/// Before that, the `mirror` file is rewritten to say a promotion is under
/// way, and to which generation. A crash after that is an ordinary server's,
/// and the next start finishes the job without being asked again: it raises the
/// generation, unless the last one got that far, and removes the file. The
/// `request` goes last of all, once the server serves.
pub(crate) struct Promotion {
    dir: PathBuf,
    file: MirrorFile,
    /// Go on without what a damaged directory lacks. As the start was told, or
    /// as the request says.
    pub(crate) skip_corrupt: bool,
    /// What the copy lacked, for the WAL's list of what the start did.
    changes: Vec<StartupChange>,
}

impl Promotion {
    /// Begin, if `dir` isn't a primary's: settle its files, for the start to
    /// open. [`Refused`] if nobody asked for that, by `promote` or a `request`
    /// in the directory, or if there's no whole copy to promote. `skip_corrupt`
    /// as in [`settle`].
    pub(crate) fn begin(
        dir: &Path,
        promote: bool,
        skip_corrupt: bool,
        _held_throughout: &DirLock,
    ) -> io::Result<Option<Promotion>> {
        if !is_standbys(dir)? {
            return Ok(None);
        }
        let asked = Request::pending(dir)?.map(|r| r.ask);
        let skip_corrupt = skip_corrupt || asked == Some(Ask::Promote { skip_corrupt: true });
        let promote = promote || matches!(asked, Some(Ask::Promote { .. }));
        let file = MirrorFile::read(dir);
        let begun = matches!(&file, Ok(f) if matches!(f.state, State::Promoting { .. }));
        // One that has begun was asked for, and still is unless it failed.
        let refused = match begun {
            _ if promote => None,
            true => Request::goes_on_promoting(dir)?.err(),
            false => Some(String::new()),
        };
        if let Some(failed) = refused {
            let (why, or) = match file {
                Ok(MirrorFile {
                    from,
                    state: State::Promoting { .. },
                }) => (
                    format!(
                        "was to be made the primary in place of {from}, which may be serving, and \
                         wasn't: {failed}"
                    ),
                    format!("--peer {from} to become its standby"),
                ),
                Ok(MirrorFile {
                    from,
                    state: State::Replaced { generation },
                }) => (
                    format!(
                        "was a primary's until {from} replaced it, at generation {generation}, \
                         which may be serving"
                    ),
                    format!("--peer {from} to become its standby"),
                ),
                Ok(MirrorFile { from, .. }) => (
                    format!("is a standby's copy of {from}, which may still be running"),
                    format!("--peer {from} to go on following it"),
                ),
                Err(_) => (
                    "is a standby's copy, and its primary may still be running".into(),
                    "--peer and its primary's address to go on following it".into(),
                ),
            };
            let dir = dir.display();
            return Err(Refused(format!(
                "{dir} {why}. Start with {or}. Or once that is stopped for good, `tuber promote \
                 -b {dir}` and start again, to serve from this directory instead"
            ))
            .into());
        }
        let file = read_whole_copy(dir)?;
        let mut changes = Vec::new();
        match &file.state {
            State::Following(held) => {
                if let Some(updated) = held.updated {
                    tracing::warn!(
                        "promoting this standby's copy of {}, last changed at {updated} ({} ago)",
                        file.from,
                        ago(updated),
                    );
                }
                changes = settle(dir, held, skip_corrupt)?;
                match skip_corrupt {
                    false => check_ends(dir, held)?,
                    true => changes.extend(zeros_at_the_end(dir, held)?),
                }
            }
            State::Promoting { .. } => tracing::warn!(
                "finishing the promotion that put this server in place of {}, which was cut short",
                file.from
            ),
            State::Replaced { generation } => tracing::warn!(
                "going back to this server from {}, which replaced it at generation {generation}",
                file.from
            ),
        }
        // A crash left it, and it's in the way of nothing but disk space.
        let check = dir.join(CHECK_FOLDER);
        if let Err(e) = fs::remove_dir_all(&check)
            && e.kind() != io::ErrorKind::NotFound
        {
            tracing::warn!("couldn't remove {}: {e}", check.display());
        }
        Ok(Some(Promotion {
            dir: dir.to_path_buf(),
            file,
            skip_corrupt,
            changes,
        }))
    }

    /// What the copy lacked and was promoted without (`--wal-skip-corrupt`).
    pub(crate) fn take_changes(&mut self) -> Vec<StartupChange> {
        std::mem::take(&mut self.changes)
    }

    /// The start is about to change the directory, whose WAL is at
    /// `generation`.
    pub(crate) fn starting(&mut self, generation: u32) -> io::Result<()> {
        if !matches!(self.file.state, State::Promoting { .. }) {
            let generation = self.file.promoted_generation(generation);
            self.file.state = State::Promoting { generation };
            self.file.write(&self.dir)?;
        }
        Ok(())
    }

    /// The WAL has been replayed: raise its generation, so nothing is
    /// written, or answered, under the old one.
    pub(crate) fn raise(&self, wal: &mut Wal) -> io::Result<()> {
        if let State::Promoting { generation } = self.file.state
            && wal.generation() < generation
        {
            wal.promote_to(generation)?;
        }
        Ok(())
    }

    /// The start is done: the directory is a primary's. The request that asked
    /// for it is left for the caller to remove.
    pub(crate) fn finish(self) -> io::Result<()> {
        remove(&self.dir.join(FILE))?;
        tracing::warn!(
            "promoted: this is the primary now, in place of {}",
            self.file.from
        );
        Ok(())
    }
}

/// How long ago `then` was, to the second, as `1h 2m 3s`.
pub fn ago(then: Timestamp) -> String {
    let secs = Timestamp::now().as_second() - then.as_second();
    format!("{:#}", SignedDuration::from_secs(secs.max(0)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crash_sim::{Recorder, Rng};

    fn durable(seq: u64, len: u64) -> Durable {
        Durable { seq, len }
    }

    fn following(held: Held) -> MirrorFile {
        MirrorFile {
            from: "primary:11310".into(),
            state: State::Following(held),
        }
    }

    fn held(wal: &[(u64, u64)], toast: &[(u64, u64)]) -> Held {
        let list = |segments: &[(u64, u64)]| segments.iter().map(|s| durable(s.0, s.1)).collect();
        Held {
            updated: Some("2026-12-15T16:37:14Z".parse().unwrap()),
            wal: list(wal),
            toast: list(toast),
        }
    }

    /// A directory whose segments are these, each `len` bytes of its number.
    fn dir_of(wal: &[(u64, usize)], toast: &[(u64, usize)]) -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        fs::create_dir(dir.path().join("toast")).unwrap();
        for (store, segments) in [(Store::Wal, wal), (Store::Toast, toast)] {
            for &(seq, len) in segments {
                fs::write(store.path(dir.path(), seq), vec![seq as u8; len]).unwrap();
            }
        }
        dir
    }

    /// Each store's segments and their lengths.
    fn lengths(dir: &Path) -> [Vec<(u64, u64)>; 2] {
        [Store::Wal, Store::Toast].map(|store| {
            let seqs = store.segments(dir).unwrap().into_iter();
            seqs.map(|s| (s, fs::metadata(store.path(dir, s)).unwrap().len()))
                .collect()
        })
    }

    #[test]
    fn a_file_reads_back_as_written() {
        let dir = tempfile::tempdir().unwrap();
        assert!(!is_standbys(dir.path()).unwrap());
        let files = [
            following(Held::default()),
            following(Held {
                updated: None,
                ..held(&[(1, 10)], &[])
            }),
            following(held(&[(12, 4096), (13, 88)], &[(0, 67108864)])),
            MirrorFile {
                from: "unix:/run/a socket".into(),
                state: State::Promoting { generation: 3 },
            },
            MirrorFile {
                from: "http://b/tuber".into(),
                state: State::Replaced { generation: 7 },
            },
        ];
        for file in files {
            file.write(dir.path()).unwrap();
            assert!(is_standbys(dir.path()).unwrap());
            assert_eq!(MirrorFile::read(dir.path()).unwrap(), file);
        }
        let names: Vec<_> = fs::read_dir(dir.path()).unwrap().collect();
        assert_eq!(names.len(), 1, "{names:?}");
    }

    #[test]
    fn a_damaged_or_unknown_file_is_refused() {
        let whole = with_crc(following(held(&[(12, 4096)], &[(3, 100)])).to_text());
        assert!(MirrorFile::parse(whole.as_bytes()).is_ok());
        // Any one byte changed, or the end missing.
        for i in 0..whole.len() {
            let mut bytes = whole.clone().into_bytes();
            bytes[i] ^= 1;
            assert!(MirrorFile::parse(&bytes).is_err(), "byte {i} changed");
            assert!(
                MirrorFile::parse(&whole.as_bytes()[..i]).is_err(),
                "cut at {i}"
            );
        }
        let newer = whole.replace("tuber-mirror 1", "tuber-mirror 2");
        let why = MirrorFile::parse(newer.as_bytes()).unwrap_err();
        assert!(why.contains("another version"), "{why}");
    }

    #[test]
    fn a_primary_is_named_in_one_line() {
        let dir = tempfile::tempdir().unwrap();
        for from in ["", "a\nwal 1 0"] {
            let mut file = following(Held::default());
            file.from = from.into();
            assert!(file.write(dir.path()).is_err(), "{from:?}");
        }
    }

    #[test]
    fn a_directory_is_nobodys_a_primarys_or_neither() {
        let dir = dir_of(&[], &[]);
        assert_eq!(Whose::is(dir.path()).unwrap(), Whose::Nobodys);
        // What a server that's never had a job leaves there.
        DirId::of(dir.path()).unwrap();
        assert_eq!(Whose::is(dir.path()).unwrap(), Whose::Nobodys);
        for (wal, toast) in [(&[(1, 12)][..], &[][..]), (&[], &[(0, 16)])] {
            let dir = dir_of(wal, toast);
            assert_eq!(Whose::is(dir.path()).unwrap(), Whose::Primarys);
            let file = following(Held::default());
            file.write(dir.path()).unwrap();
            assert_eq!(Whose::is(dir.path()).unwrap(), Whose::Standbys(file));
            fs::write(dir.path().join(FILE), b"?").unwrap();
            let e = Whose::is(dir.path()).unwrap_err();
            assert!(e.get_ref().unwrap().is::<Refused>(), "{e}");
        }
    }

    #[test]
    fn a_request_stays_until_it_is_done_or_says_why_it_was_not() {
        let dir = tempfile::tempdir().unwrap();
        let pending = || Request::pending(dir.path()).unwrap();
        assert_eq!(pending(), None);
        Request::remove(dir.path()).unwrap();
        let asks = [
            Ask::Promote {
                skip_corrupt: false,
            },
            Ask::Promote { skip_corrupt: true },
            Ask::Resync,
        ];
        for ask in asks {
            let request = Request::new(ask);
            request.write(dir.path()).unwrap();
            assert_eq!(pending(), Some(request));
        }

        // The last. One that it replaced has nobody to be told.
        let last = pending().unwrap();
        let before = Request {
            at: "2026-12-22T21:20:00Z".parse().unwrap(),
            ..Request::new(Ask::Resync)
        };
        before.fail(dir.path(), "too late").unwrap();
        assert_eq!(pending(), Some(last.clone()));
        last.clone().fail(dir.path(), "two\nlines").unwrap();
        assert_eq!(pending(), None);
        let failed = Request::read(dir.path()).unwrap().unwrap();
        assert_eq!(failed.at, last.at);
        assert_eq!(failed.failed.as_deref(), Some("two lines"));
        Request::remove(dir.path()).unwrap();
        assert_eq!(Request::read(dir.path()).unwrap(), None);

        // Nothing is done on the word of a damaged one.
        fs::write(dir.path().join(REQUEST_FILE), b"tuber-request 1\nresync\n").unwrap();
        assert_eq!(pending(), None);
        assert!(Request::read(dir.path()).is_err());
    }

    #[test]
    fn a_directory_keeps_the_id_it_was_given() {
        let (one, other) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        assert_eq!(DirId::read(one.path()).unwrap(), None);
        let id = DirId::of(one.path()).unwrap();
        assert_eq!(DirId::of(one.path()).unwrap(), id);
        assert_eq!(id.to_string().parse(), Ok(id));
        assert_ne!(DirId::of(other.path()).unwrap(), id);
        id.write(other.path()).unwrap();
        assert_eq!(DirId::read(other.path()).unwrap(), Some(id));
        // Another would have its peer ignore it.
        fs::write(one.path().join(ID_FILE), b"tuber-id 1\nid ?\n").unwrap();
        assert!(DirId::of(one.path()).is_err());
        for not in ["", "+0112233445566778899aabbccddeeff", "00"] {
            assert_eq!(not.parse::<DirId>(), Err(()), "{not}");
        }
    }

    #[test]
    fn settling_takes_back_an_apply_that_was_not_listed() {
        // It held WAL 2 and 3, and TOAST 1. Then 3 and 1 grew, and more came.
        let dir = dir_of(&[(2, 50), (3, 40), (4, 60), (5, 9)], &[(1, 30), (2, 16)]);
        let held = held(&[(2, 50), (3, 25)], &[(1, 20)]);
        following(held.clone()).write(dir.path()).unwrap();
        settle(dir.path(), &held, false).unwrap();
        assert_eq!(lengths(dir.path()), [vec![(2, 50), (3, 25)], vec![(1, 20)]]);
        assert_eq!(fs::read(Store::Wal.path(dir.path(), 3)).unwrap(), [3; 25]);
        settle(dir.path(), &held, false).unwrap();
        assert_eq!(lengths(dir.path()), [vec![(2, 50), (3, 25)], vec![(1, 20)]]);
    }

    #[test]
    fn settling_finishes_the_removals_of_one_that_was() {
        let dir = dir_of(&[(1, 50), (2, 50), (4, 10)], &[(0, 30), (1, 30), (2, 30)]);
        let held = held(&[(4, 10)], &[(0, 30), (2, 30)]);
        following(held.clone()).write(dir.path()).unwrap();
        settle(dir.path(), &held, false).unwrap();
        assert_eq!(lengths(dir.path()), [vec![(4, 10)], vec![(0, 30), (2, 30)]]);
    }

    /// A receiver killed between renaming its file into place and fsyncing the
    /// directory leaves one that's there to read, but that a power cut could
    /// still undo. Nothing may be removed on its word until it can't.
    #[test]
    fn settling_first_makes_the_file_it_goes_by_durable() {
        let dir = dir_of(&[(1, 50), (2, 50)], &[]);
        following(held(&[(1, 50), (2, 50)], &[]))
            .write(dir.path())
            .unwrap();
        let rec = Recorder::start(dir.path());
        let new = held(&[(2, 50)], &[]);
        let (tmp, file) = (dir.path().join("mirror.tmp"), dir.path().join(FILE));
        fs::write(&tmp, with_crc(following(new.clone()).to_text())).unwrap();
        fsync_file(&tmp, || Ok(())).unwrap();
        fs::rename(&tmp, &file).unwrap();
        crate::crash_sim::renamed(&tmp, &file);

        settle(dir.path(), &new, false).unwrap();
        let mut rng = crate::crash_sim::Rng::new(1);
        let mut old = 0;
        for point in rec.finish() {
            for image in point.images(100, &mut rng) {
                let left = tempfile::tempdir().unwrap();
                image.write_to(left.path());
                let State::Following(lists) = MirrorFile::read(left.path()).unwrap().state else {
                    panic!("it was never promoting");
                };
                old += (lists != new) as u32;
                settle(left.path(), &lists, false)
                    .unwrap_or_else(|e| panic!("{}: {e}", point.what));
            }
        }
        assert!(old > 0, "no crash left the old file");
    }

    #[test]
    fn a_listed_segment_that_is_missing_or_short_is_damage() {
        for wal in [&[(1, 50)][..], &[(1, 50), (2, 24)]] {
            let dir = dir_of(wal, &[]);
            let held = held(&[(2, 25)], &[]);
            following(held.clone()).write(dir.path()).unwrap();
            let before = lengths(dir.path());
            let err = settle(dir.path(), &held, false).unwrap_err();
            assert!(err.get_ref().unwrap().is::<Damaged>(), "{err}");
            assert!(err.to_string().contains("binlog.000002"), "{err}");
            assert!(err.to_string().contains("--wal-skip-corrupt"), "{err}");
            assert_eq!(lengths(dir.path()), before, "changed before refusing");
        }
    }

    #[test]
    fn skipping_damage_settles_the_rest_and_says_what_is_lacking() {
        let dir = dir_of(&[(1, 50), (2, 24), (5, 10)], &[(3, 40), (4, 9)]);
        let held = held(&[(2, 25), (3, 7)], &[(3, 30)]);
        following(held.clone()).write(dir.path()).unwrap();
        let lacks = settle(dir.path(), &held, true).unwrap();
        let of: Vec<_> = lacks
            .iter()
            .map(|c| c.path.file_name().unwrap().to_str().unwrap())
            .collect();
        assert_eq!(of, ["binlog.000002", "binlog.000003"]);
        assert!(lacks.iter().all(|c| c.lost), "{lacks:?}");
        assert_eq!(lengths(dir.path()), [vec![(2, 24)], vec![(3, 30)]]);
    }

    /// A process killed partway through settling leaves files as they should
    /// be, but perhaps not durably so.
    #[test]
    fn settling_again_after_a_kill_makes_what_the_first_did_durable() {
        let dir = dir_of(&[(1, 50), (2, 40), (3, 5)], &[(1, 60), (2, 8)]);
        let held = held(&[(2, 25)], &[(1, 30)]);
        following(held.clone()).write(dir.path()).unwrap();
        let _fast = crate::crash_sim::skip_fsyncs();
        let rec = Recorder::start(dir.path());
        settle(dir.path(), &held, false).unwrap();
        rec.point("the end");
        let settled = lengths(dir.path());
        for point in rec.finish() {
            let left = tempfile::tempdir().unwrap();
            let rec = Recorder::after_kill(left.path(), &point);
            settle(left.path(), &held, false).unwrap();
            rec.point("a power cut");
            let points = rec.finish();
            for image in points.last().unwrap().images(8, &mut Rng::new(1)) {
                let left = tempfile::tempdir().unwrap();
                image.write_to(left.path());
                assert_eq!(lengths(left.path()), settled, "killed at {}", point.what);
            }
        }
    }
}
