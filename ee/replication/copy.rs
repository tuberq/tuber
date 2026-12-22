//! A standby's copy of its primary's files, as its receiver keeps it
//! (`ee/docs/replication.md`, "How the standby applies a manifest").
//!
//! Bytes are appended as they come. Once they reach what a manifest names,
//! [`Copy::hold`] fsyncs them, writes the `mirror` file that lists them
//! ([`tuber::standby`]), and only then removes the segments the manifest leaves
//! out. So wherever this stops, `standby::settle` can make the directory what
//! the file lists, which is always some manifest's: a receiver that starts
//! does, and so does a start that promotes it.
//!
//! **Only a `resync` request in the directory empties it** ([`Copy::begin`]),
//! read again at the last moment.

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};

use jiff::Timestamp;
use tuber::body_store::{fsync_dir, fsync_file};
use tuber::mirror::{Durable, Manifest, Store};
use tuber::standby::{self, Ask, DirId, Held, MirrorFile, Refused, Request, State};
use tuber::wal::{Damaged, DirLock};

use super::wire::{HeldSegment, TAIL};

/// Why a copy couldn't take what the primary sent.
#[derive(Debug)]
pub enum CopyError {
    /// The disk failed, or is full. Bytes that didn't reach it may read back
    /// as if they had, so the receiver ends, and the next one goes by what the
    /// disk has.
    Disk(io::Error),
    /// What was sent doesn't follow from what the copy holds. The connection
    /// can't go on, but another can.
    Sent(String),
}

impl From<io::Error> for CopyError {
    fn from(e: io::Error) -> Self {
        CopyError::Disk(e)
    }
}

/// A standby's directory, and its lock.
pub struct Copy {
    dir: PathBuf,
    /// The primary it follows, as `--peer` names it.
    from: String,
    _lock: DirLock,
    id: Option<DirId>,
    /// What the `mirror` file says. `None` until there is one, or if it can't
    /// be read.
    listed: Option<MirrorFile>,
    /// Every segment there and its length: those listed, as far as they're
    /// listed, and what's been appended since.
    on_disk: BTreeMap<(Store, u64), u64>,
    /// The segment last appended to.
    open: Option<Open>,
    generation: u32,
    /// Why what's in the directory isn't the start of this primary's files, if
    /// it isn't. It has to be emptied before anything is copied into it.
    unfit: Option<String>,
}

struct Open {
    store: Store,
    seq: u64,
    file: File,
    /// Whether it has bytes that aren't fsynced.
    dirty: bool,
}

impl Copy {
    /// The copy in `dir`, which has `lock`, made what its `mirror` file lists.
    /// One that can't be gone on with is [`Copy::unfit`]. [`Refused`] if it's a
    /// primary's.
    pub fn open(lock: DirLock, dir: &Path, from: &str) -> io::Result<Copy> {
        let mut copy = Copy {
            _lock: lock,
            dir: dir.to_path_buf(),
            from: from.to_string(),
            id: DirId::read(dir)?,
            listed: None,
            on_disk: BTreeMap::new(),
            open: None,
            generation: 0,
            unfit: None,
        };
        copy.unfit = copy.settle()?.err();
        Ok(copy)
    }

    /// Make the directory what its `mirror` file lists, or say why there's no
    /// copy in it to go on with.
    fn settle(&mut self) -> io::Result<Result<(), String>> {
        // Even of one that's to be emptied: a primary of an older generation
        // mustn't have it be.
        self.generation = tuber::wal::generation_in(&self.dir)?;
        if !standby::is_standbys(&self.dir)? {
            for store in [Store::Wal, Store::Toast] {
                if !store.segments(&self.dir)?.is_empty() {
                    return Err(Refused(format!(
                        "{} is a primary's: it has a WAL, and no `mirror` file to say otherwise",
                        self.dir.display()
                    ))
                    .into());
                }
            }
            return Ok(Ok(()));
        }
        let file = match MirrorFile::read(&self.dir) {
            Ok(file) => self.listed.insert(file).clone(),
            Err(e) if e.get_ref().is_some_and(|e| e.is::<Refused>()) => {
                return Ok(Err(e.to_string()));
            }
            Err(e) => return Err(e),
        };
        let held = match &file.state {
            State::Following(held) => held,
            State::Promoting { .. } => {
                return Ok(Err("a start has begun to make it a primary's".into()));
            }
            State::Replaced { generation } => {
                return Ok(Err(format!(
                    "it was a primary's until {} replaced it, at generation {generation}",
                    file.from
                )));
            }
        };
        // Whatever stopped the last receiver may have been the disk: go by
        // what's on it, not by pages a failed write left in memory.
        for store in [Store::Wal, Store::Toast] {
            tuber::page_cache::drop_cached(&store.folder(&self.dir), "")?;
        }
        if let Err(e) = standby::settle(&self.dir, held, false) {
            return match e.get_ref().is_some_and(|e| e.is::<Damaged>()) {
                true => Ok(Err(e.to_string())),
                false => Err(e),
            };
        }
        for store in [Store::Wal, Store::Toast] {
            for s in held.segments(store) {
                self.on_disk.insert((store, s.seq), s.len);
            }
        }
        // Without the segments that weren't listed.
        self.generation = tuber::wal::generation_in(&self.dir)?;
        Ok(Ok(()))
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    pub fn id(&self) -> Option<DirId> {
        self.id
    }

    /// What `/status` calls a server with this directory.
    pub fn state(&self) -> &'static str {
        match self.listed.as_ref().map(|file| &file.state) {
            None if self.unfit.is_none() => "waiting",
            Some(State::Replaced { .. }) => "replaced",
            _ => "standby",
        }
    }

    /// Why what's in the directory is no use to the primary, if it isn't.
    pub fn unfit(&self) -> Option<&str> {
        self.unfit.as_deref()
    }

    /// What a start on the copy would have, or `None` until the first copy is
    /// whole.
    pub fn held(&self) -> Option<&Held> {
        match &self.listed.as_ref()?.state {
            State::Following(held) if held.updated.is_some() && self.unfit.is_none() => Some(held),
            _ => None,
        }
    }

    /// The generation of the primary it's a copy of, or of what's in the
    /// directory if that's to be emptied.
    pub fn generation(&self) -> u32 {
        self.generation
    }

    /// The copy is no use to this primary, and `why`.
    pub fn give_up(&mut self, why: String) {
        self.unfit = Some(why);
    }

    /// Whether `tuber resync` has asked for the directory to be emptied.
    pub fn resync_asked(&self) -> io::Result<bool> {
        let asked = Request::pending(&self.dir)?;
        Ok(asked.is_some_and(|r| r.ask == Ask::Resync))
    }

    /// Every segment there, for the primary to go on from. None, for a copy
    /// that's to be emptied.
    pub fn segments(&self) -> io::Result<Vec<HeldSegment>> {
        if self.unfit.is_some() {
            return Ok(Vec::new());
        }
        (self.on_disk.iter())
            .map(|(&(store, seq), &len)| {
                let file = File::open(store.path(&self.dir, seq))?;
                Ok(HeldSegment {
                    store,
                    seq,
                    len,
                    tail_crc: tail_crc(&file, len)?,
                })
            })
            .collect()
    }

    /// The primary, whose directory's id is `id`, has taken what
    /// [`Copy::segments`] said, and is about to send the rest. One that's unfit
    /// is emptied for it, if that's still asked for.
    pub fn begin(&mut self, id: DirId) -> Result<(), CopyError> {
        match self.id {
            Some(own) if own != id => {
                return Err(CopyError::Sent(format!(
                    "its directory's id is {id}, and this one's {own}"
                )));
            }
            Some(_) => {}
            None => {
                id.write(&self.dir)?;
                self.id = Some(id);
            }
        }
        let resync = Request::pending(&self.dir)?.filter(|r| r.ask == Ask::Resync);
        if self.unfit.is_some() {
            if resync.is_none() {
                let why = "this directory would have to be emptied, and nobody asks for that now";
                return Err(CopyError::Sent(why.into()));
            }
            // Listing nothing, it's a first copy that hasn't begun, which is
            // what a crash from here on leaves. So the request is done with.
            self.open = None;
            self.list(Held::default())?;
            Request::remove(&self.dir)?;
            standby::settle(&self.dir, &Held::default(), false)?;
            self.on_disk.clear();
            self.generation = 0;
            self.unfit = None;
            tracing::warn!("{}: emptied, to copy everything again", self.dir.display());
        } else if self.listed.is_none() {
            self.list(Held::default())?;
        } else if let Some(resync) = resync {
            match self.held() {
                Some(_) => {
                    let from = &self.from;
                    let why = format!("this copy can follow {from} as it is, and does");
                    resync.fail(&self.dir, &why)?;
                }
                // The last receiver emptied it, and was stopped.
                None => Request::remove(&self.dir)?,
            }
        }
        Ok(())
    }

    /// Add `bytes` to the end of a segment, `offset` bytes in.
    pub fn append(
        &mut self,
        store: Store,
        seq: u64,
        offset: u64,
        bytes: &[u8],
    ) -> Result<(), CopyError> {
        let has = self.on_disk.get(&(store, seq)).copied();
        if offset != has.unwrap_or(0) {
            return Err(CopyError::Sent(format!(
                "{store:?} segment {seq} was sent from byte {offset}, but this copy has {} of it",
                has.unwrap_or(0)
            )));
        }
        if (self.open.as_ref()).is_none_or(|o| (o.store, o.seq) != (store, seq)) {
            // Each is durable before the next is begun, so the bytes a crash
            // can take are only ever the last segment's.
            self.sync()?;
            if self.held().is_none() {
                self.list_progress()?;
            }
            self.open = Some(self.open_segment(store, seq, has.is_none())?);
        }
        let open = self.open.as_mut().expect("just opened");
        open.dirty = true;
        open.file.write_all_at(bytes, offset)?;
        self.on_disk
            .insert((store, seq), offset + bytes.len() as u64);
        Ok(())
    }

    fn open_segment(&self, store: Store, seq: u64, new: bool) -> io::Result<Open> {
        let folder = store.folder(&self.dir);
        if new && !folder.exists() {
            fs::create_dir(&folder)?;
            fsync_dir(&self.dir)?;
        }
        let path = store.path(&self.dir, seq);
        let file = OpenOptions::new()
            .write(true)
            .create(new)
            .truncate(new)
            .open(&path)?;
        if new {
            fsync_dir(&folder)?;
        }
        Ok(Open {
            store,
            seq,
            file,
            dirty: false,
        })
    }

    /// Make all that's been appended durable.
    fn sync(&mut self) -> io::Result<()> {
        if let Some(open) = &mut self.open
            && open.dirty
        {
            let path = open.store.path(&self.dir, open.seq);
            fsync_file(&path, || open.file.sync_data())?;
            open.dirty = false;
        }
        Ok(())
    }

    /// Everything `manifest` names has been appended: make the copy that, and
    /// no more.
    pub fn hold(&mut self, manifest: &Manifest) -> Result<(), CopyError> {
        for store in [Store::Wal, Store::Toast] {
            for s in manifest.segments(store) {
                let has = self.on_disk.get(&(store, s.seq)).copied();
                if has != Some(s.len) {
                    return Err(CopyError::Sent(format!(
                        "manifest {} names {} bytes of {store:?} segment {}, but {} were sent",
                        manifest.number,
                        s.len,
                        s.seq,
                        has.unwrap_or(0)
                    )));
                }
            }
        }
        self.sync()?;
        let new = Held::all_of(manifest, Timestamp::now());
        let same = self.held().is_some_and(|held| {
            (&held.wal, &held.toast) == (&new.wal, &new.toast)
                && self.listed.as_ref().is_some_and(|f| f.from == self.from)
        });
        if !same {
            self.list(new)?;
        }
        self.generation = manifest.generation;

        // The WAL's first, and each store's oldest first, as the primary does.
        let listed = |store: Store, seq: u64| {
            let segments = manifest.segments(store);
            segments.binary_search_by_key(&seq, |s| s.seq).is_ok()
        };
        let gone: Vec<(Store, u64)> = (self.on_disk.keys().copied())
            .filter(|&(store, seq)| !listed(store, seq))
            .collect();
        for (store, seq) in gone {
            standby::remove(&store.path(&self.dir, seq))?;
            self.on_disk.remove(&(store, seq));
        }
        if (self.open.as_ref()).is_some_and(|o| !listed(o.store, o.seq)) {
            self.open = None;
        }
        Ok(())
    }

    /// List what a first copy has so far, all of it durable, so that a
    /// receiver started again goes on from there.
    fn list_progress(&mut self) -> io::Result<()> {
        let of = |store| {
            (self.on_disk.iter())
                .filter(|((s, _), _)| *s == store)
                .map(|(&(_, seq), &len)| Durable { seq, len })
                .collect()
        };
        let held = Held {
            updated: None,
            wal: of(Store::Wal),
            toast: of(Store::Toast),
        };
        self.list(held)
    }

    /// Have the `mirror` file say the copy is `held`.
    fn list(&mut self, held: Held) -> io::Result<()> {
        let file = MirrorFile {
            from: self.from.clone(),
            state: State::Following(held),
        };
        file.write(&self.dir)?;
        self.listed = Some(file);
        Ok(())
    }
}

/// [`HeldSegment::tail_crc`] of a segment `len` bytes long.
pub fn tail_crc(file: &File, len: u64) -> io::Result<u32> {
    let from = len.saturating_sub(TAIL);
    let mut tail = vec![0; (len - from) as usize];
    file.read_exact_at(&mut tail, from)?;
    Ok(crc32fast::hash(&tail))
}
