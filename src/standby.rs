//! A standby's directory (design: `ee/docs/replication.md`): the `mirror` file
//! that says what it holds, and `--promote`, which makes it a primary's.
//!
//! A standby copies its primary's WAL and TOAST segments. Once it has every
//! byte a manifest names ([`crate::mirror::Manifest`]), fsynced, it writes
//! down in `mirror` which segments those are and how long each is ([`Held`]),
//! and only then removes the ones the manifest leaves out. So wherever it was
//! stopped, [`settle`] can make the directory exactly what the file says, and
//! that's one a crash of the primary could have left:
//!
//! - stopped before the file was written, what was appended since the last
//!   manifest is cut off again;
//! - stopped after, the removals are finished.
//!
//! **A start on a directory with a `mirror` file is refused** without
//! `--promote`: a standby restarted with the wrong flags mustn't hand out old
//! jobs. With it, the start settles the directory, starts on it as after a
//! crash, and raises the WAL's generation before anything is answered
//! ([`Promotion`]).
//!
//! The file is text, replaced whole by a rename. Its last line is a CRC32 of
//! the lines before it, since what it says decides what gets cut:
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
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use jiff::{SignedDuration, Timestamp};

use crate::body_store::{fsync_dir, fsync_file};
use crate::mirror::{Durable, Manifest, Store};
use crate::wal::{ChangeAction, Damaged, DirLock, StartupChange, Wal};

/// The file's name, in the WAL directory.
pub const FILE: &str = "mirror";

/// The folder in the WAL directory where a standby's receiver starts on a copy
/// now and then, to check one can.
pub const CHECK_FOLDER: &str = "mirror-check";

const FIRST_LINE: &str = "tuber-mirror 1";

/// What a directory's `mirror` file says.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MirrorFile {
    /// The primary it's a copy of, as the standby was given it.
    pub from: String,
    pub state: State,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum State {
    /// The standby's receiver has the directory.
    Following(Held),
    /// `--promote` has begun to start on it, which changes it, so it isn't the
    /// primary's copy any more. Done once the WAL's generation is this.
    Promoting { generation: u32 },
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

/// Why a start won't run on a standby's directory. Nothing is lost by it, as
/// nothing was changed.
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

/// Whether `dir` is a standby's, which is whether it has a `mirror` file,
/// readable or not.
pub fn is_standbys(dir: &Path) -> io::Result<bool> {
    match fs::symlink_metadata(dir.join(FILE)) {
        Ok(_) => Ok(true),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e),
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
        let path = dir.join(FILE);
        let tmp = dir.join(format!("{FILE}.tmp"));
        let written = File::create(&tmp)
            .and_then(|mut f| {
                f.write_all(self.to_text().as_bytes())?;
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
        }
        let crc = crc32fast::hash(text.as_bytes());
        text.push_str(&format!("crc {crc:08x}\n"));
        text
    }

    fn parse(text: &[u8]) -> Result<MirrorFile, String> {
        let text = std::str::from_utf8(text).map_err(|_| "it isn't text")?;
        // First, so another tuber's format isn't taken for damage.
        match text.lines().next() {
            Some(FIRST_LINE) => {}
            Some(line) if line.starts_with("tuber-mirror ") => {
                return Err(format!("another version of tuber wrote it: {line:?}"));
            }
            _ => return Err("it isn't a tuber-mirror file".into()),
        }
        let (rest, crc) = (text.strip_suffix('\n'))
            .and_then(|t| t.rsplit_once("\ncrc "))
            .ok_or("it ends early")?;
        let body = &text[..rest.len() + 1];
        if u32::from_str_radix(crc, 16) != Ok(crc32fast::hash(body.as_bytes())) {
            return Err("its CRC is wrong".into());
        }

        let mut lines = body.lines().skip(1);
        let from = (lines.next())
            .and_then(|l| l.strip_prefix("from "))
            .ok_or("it names no primary")?
            .to_string();
        let what = lines.next().ok_or("it doesn't say what it holds")?;
        let mut held = Held::default();
        if let Some(generation) = what.strip_prefix("promoting ") {
            let generation = generation
                .parse()
                .map_err(|_| format!("bad line {what:?}"))?;
            return Ok(MirrorFile {
                from,
                state: State::Promoting { generation },
            });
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
            "{} {}{more}. If the primary can still run, make the copy again. If this copy is all \
             there is, start with --wal-skip-corrupt (env TUBER_WAL_SKIP_CORRUPT) to promote it \
             without what it lacks",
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

/// The `mirror` file of `dir`, which is to be promoted. [`Refused`] if its
/// first copy was never finished.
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

/// Do to `dir`, a standby's, what a start with `--promote` does before it
/// opens any segment, so `tuber check` sees the ones that start would.
pub(crate) fn settle_as_promoted(dir: &Path, skip_corrupt: bool) -> io::Result<()> {
    if let State::Following(held) = read_whole_copy(dir)?.state {
        settle(dir, &held, skip_corrupt)?;
    }
    Ok(())
}

/// A start with `--promote` on a standby's directory, making it a primary's.
///
/// The start changes the directory (it cuts torn tails, compacts, writes
/// records), so from its first write what the standby listed no longer holds.
/// Before that, the `mirror` file is rewritten to say a promotion is under
/// way, and to which generation. A crash after that is an ordinary server's,
/// and a start with `--promote` again finishes the job: it raises the
/// generation, unless the last one got that far, and removes the file.
pub(crate) struct Promotion {
    dir: PathBuf,
    file: MirrorFile,
    /// What the copy lacked, for the WAL's list of what the start did.
    changes: Vec<StartupChange>,
}

impl Promotion {
    /// Begin, if `dir` is a standby's: settle its files, for the start to open.
    /// [`Refused`] if it is and the start wasn't given `--promote`, or if
    /// there's no whole copy to promote. `skip_corrupt` as in [`settle`].
    pub(crate) fn begin(
        dir: &Path,
        promote: bool,
        skip_corrupt: bool,
        _held_throughout: &DirLock,
    ) -> io::Result<Option<Promotion>> {
        if !is_standbys(dir)? {
            return Ok(None);
        }
        if !promote {
            return Err(Refused(format!(
                "{} is a standby's copy{}, and its primary may still be running. Once that is \
                 stopped for good, start with --promote (env TUBER_PROMOTE) to serve from this \
                 copy instead",
                dir.display(),
                match MirrorFile::read(dir) {
                    Ok(file) => format!(" of {}", file.from),
                    Err(_) => String::new(),
                }
            ))
            .into());
        }
        let file = read_whole_copy(dir)?;
        let mut changes = Vec::new();
        match &file.state {
            State::Following(held) => {
                if let Some(updated) = held.updated {
                    // A primary with nothing to do sends nothing, so an old
                    // time isn't always an old copy.
                    let ago = Timestamp::now().as_second() - updated.as_second();
                    tracing::warn!(
                        "promoting this standby's copy of {}, last changed at {updated} ({:#} ago)",
                        file.from,
                        SignedDuration::from_secs(ago.max(0)),
                    );
                }
                changes = settle(dir, held, skip_corrupt)?;
            }
            State::Promoting { .. } => tracing::warn!(
                "finishing the promotion of this standby's copy of {}, which was cut short",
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
        if let State::Following(_) = self.file.state {
            self.file.state = State::Promoting {
                generation: generation + 1,
            };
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
            wal.promote()?;
        }
        Ok(())
    }

    /// The start is done: the directory is a primary's.
    pub(crate) fn finish(self) -> io::Result<()> {
        remove(&self.dir.join(FILE))?;
        tracing::warn!(
            "promoted: this is the primary now, in place of {}",
            self.file.from
        );
        Ok(())
    }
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
        let whole = following(held(&[(12, 4096)], &[(3, 100)])).to_text();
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
        fs::write(&tmp, following(new.clone()).to_text()).unwrap();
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
