//! What a standby needs from a server to mirror its files (design:
//! `ee/docs/replication.md`). Two things:
//!
//! - **A [`Manifest`]** after each WAL sync: every WAL and TOAST segment, and
//!   how far it's durable. A directory holding each segment to there is one
//!   a crash could have left, so a standby holding it can start.
//! - **A segment's file, just before it's removed**, handed to each [`Tap`],
//!   so a sender can still send one its standby doesn't have whole. On Unix
//!   an unlinked file stays readable through a handle opened before.
//!
//! Nothing here sends anything: `ee/`'s sender reads the files. A server
//! without a standby has no [`Hub`], and pays nothing.

use std::fs::File;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};

use tokio::sync::watch;

/// Which store a segment is in.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Store {
    Wal,
    Toast,
}

impl Store {
    /// The folder its segments are in, in the WAL directory `dir`.
    pub fn folder(self, dir: &Path) -> PathBuf {
        match self {
            Store::Wal => dir.to_path_buf(),
            Store::Toast => dir.join("toast"),
        }
    }

    /// Where its segment `seq` is, in the WAL directory `dir`.
    pub fn path(self, dir: &Path, seq: u64) -> PathBuf {
        match self {
            Store::Wal => crate::wal::segment_path(dir, seq),
            Store::Toast => crate::body_store::segment_path(&self.folder(dir), seq),
        }
    }

    /// The segments it has in the WAL directory `dir`, oldest first.
    pub fn segments(self, dir: &Path) -> io::Result<Vec<u64>> {
        let seqs = match self {
            Store::Wal => crate::wal::list_segment_seqs(dir),
            Store::Toast => crate::body_store::list_segment_seqs(&self.folder(dir)),
        };
        match seqs {
            // No folder, no segments.
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(Vec::new()),
            seqs => seqs,
        }
    }
}

/// A segment, and how many of its bytes are durable.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Durable {
    pub seq: u64,
    pub len: u64,
}

/// Every segment of both stores, oldest first, each to where it's durable.
///
/// Built on the engine's thread, the WAL's part first, then TOAST's, read
/// under TOAST's lock (`ServerState::publish_manifest`). That order makes
/// the directory it describes one a crash could have left: the WAL's
/// `ToastMark`s name only TOAST bytes fsynced before them; a TOAST segment
/// compaction removed had its live bodies copied and fsynced first, and the
/// rest freed only once their deletes were fsynced; and WAL GC removes a
/// segment only once what superseded it is fsynced.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Manifest {
    /// One more than the one before; 0 before the first.
    pub number: u64,
    /// The WAL's generation (`Wal::generation`).
    pub generation: u32,
    pub wal: Vec<Durable>,
    pub toast: Vec<Durable>,
}

impl Manifest {
    pub fn segments(&self, store: Store) -> &[Durable] {
        match store {
            Store::Wal => &self.wal,
            Store::Toast => &self.toast,
        }
    }
}

/// A segment about to be removed, readable through `file` after the unlink.
pub struct Removed {
    pub store: Store,
    pub seq: u64,
    /// Its length, all of it durable: only sealed segments are removed.
    pub len: u64,
    pub file: Arc<File>,
}

/// Where a server publishes its manifests and hands over the segments it
/// removes. One per server, shared with its stores and with `ee/`'s sender.
pub struct Hub {
    manifests: watch::Sender<Arc<Manifest>>,
    taps: Mutex<Vec<Weak<Tap>>>,
}

/// One sender's share of the segments removed while it's attached.
#[derive(Default)]
pub struct Tap {
    removed: Mutex<Vec<Removed>>,
    lost: AtomicBool,
}

impl Hub {
    pub fn new() -> Arc<Hub> {
        Arc::new(Hub {
            manifests: watch::Sender::new(Arc::default()),
            taps: Mutex::new(Vec::new()),
        })
    }

    /// The manifests, as they're published. A receiver sees the newest:
    /// one that falls behind skips to it.
    pub fn subscribe(&self) -> watch::Receiver<Arc<Manifest>> {
        self.manifests.subscribe()
    }

    pub fn latest(&self) -> Arc<Manifest> {
        Arc::clone(&self.manifests.borrow())
    }

    /// A share of every segment removed from now on, until it's dropped.
    /// Take one before reading the first manifest, so no segment can be
    /// removed between the two unseen.
    pub fn tap(&self) -> Arc<Tap> {
        let tap = Arc::new(Tap::default());
        let mut taps = self.taps.lock().unwrap();
        taps.retain(|t| t.strong_count() > 0);
        taps.push(Arc::downgrade(&tap));
        tap
    }

    /// Publish what's durable now, unless it's what the last manifest said.
    pub fn publish(&self, generation: u32, wal: Vec<Durable>, toast: Vec<Durable>) {
        self.manifests.send_if_modified(|last| {
            if last.generation == generation && last.wal == wal && last.toast == toast {
                return false;
            }
            *last = Arc::new(Manifest {
                number: last.number + 1,
                generation,
                wal,
                toast,
            });
            true
        });
    }

    /// Hand the segment about to be removed to every tap, before the
    /// unlink. `open` gives its file, and is called only if a tap wants it.
    /// If it fails, each tap is told it lost one ([`Tap::lost`]).
    pub fn removing(
        &self,
        store: Store,
        seq: u64,
        len: u64,
        open: impl FnOnce() -> io::Result<Arc<File>>,
    ) {
        let mut taps = self.taps.lock().unwrap();
        taps.retain(|t| t.strong_count() > 0);
        if taps.is_empty() {
            return;
        }
        let taps: Vec<Arc<Tap>> = taps.iter().filter_map(Weak::upgrade).collect();
        match open() {
            Ok(file) => {
                for tap in taps {
                    tap.removed.lock().unwrap().push(Removed {
                        store,
                        seq,
                        len,
                        file: Arc::clone(&file),
                    });
                }
            }
            Err(e) => {
                tracing::warn!(
                    "mirror: couldn't keep {store:?} segment {seq} for the standby before \
                     removing it: {e}"
                );
                for tap in taps {
                    tap.lost.store(true, Ordering::Relaxed);
                }
            }
        }
    }
}

impl Tap {
    /// The segments removed since the last call, oldest removal first.
    pub fn take_removed(&self) -> Vec<Removed> {
        std::mem::take(&mut self.removed.lock().unwrap())
    }

    /// Whether a segment was removed that couldn't be handed over. The
    /// sender can't then give its standby every segment, and must drop it,
    /// to come back as after an outage.
    pub fn lost(&self) -> bool {
        self.lost.load(Ordering::Relaxed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    fn durable(seq: u64, len: u64) -> Durable {
        Durable { seq, len }
    }

    #[test]
    fn a_manifest_is_published_only_when_something_moved() {
        let hub = Hub::new();
        let mut rx = hub.subscribe();
        assert_eq!(hub.latest().number, 0);
        hub.publish(0, vec![durable(1, 100)], vec![]);
        assert!(rx.has_changed().unwrap());
        assert_eq!(rx.borrow_and_update().number, 1);
        hub.publish(0, vec![durable(1, 100)], vec![]);
        assert!(!rx.has_changed().unwrap());
        hub.publish(0, vec![durable(1, 100)], vec![durable(1, 16)]);
        hub.publish(1, vec![durable(1, 100)], vec![durable(1, 16)]);
        // A receiver that fell behind skips to the newest.
        let m = rx.borrow_and_update().clone();
        assert_eq!((m.number, m.generation), (3, 1));
        assert_eq!(m.segments(Store::Toast), [durable(1, 16)]);
    }

    #[test]
    fn a_removed_segment_goes_to_every_tap_and_stays_readable() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("seg");
        File::create(&path).unwrap().write_all(b"bytes").unwrap();
        let hub = Hub::new();
        let (a, b) = (hub.tap(), hub.tap());
        hub.removing(Store::Wal, 7, 5, || File::open(&path).map(Arc::new));
        std::fs::remove_file(&path).unwrap();
        for tap in [&a, &b] {
            let removed = tap.take_removed();
            assert_eq!(removed.len(), 1);
            let r = &removed[0];
            assert_eq!((r.store, r.seq, r.len), (Store::Wal, 7, 5));
            let mut buf = [0u8; 5];
            std::os::unix::fs::FileExt::read_exact_at(&*r.file, &mut buf, 0).unwrap();
            assert_eq!(&buf, b"bytes");
            assert!(tap.take_removed().is_empty());
        }
    }

    #[test]
    fn nothing_is_opened_without_a_tap() {
        let hub = Hub::new();
        let tap = hub.tap();
        drop(tap);
        hub.removing(Store::Toast, 1, 16, || panic!("opened for no tap"));
    }

    #[test]
    fn a_segment_that_cannot_be_kept_is_lost_to_every_tap() {
        let hub = Hub::new();
        let tap = hub.tap();
        assert!(!tap.lost());
        hub.removing(Store::Toast, 1, 16, || Err(io::ErrorKind::NotFound.into()));
        assert!(tap.lost());
        assert!(tap.take_removed().is_empty());
    }
}
