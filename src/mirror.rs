//! What a standby needs from a server to mirror its files (design:
//! `ee/docs/replication.md`): a [`Manifest`] after each WAL sync, naming
//! every WAL and TOAST segment and how far it's durable. A directory holding
//! each segment to there is one a crash could have left, so a standby holding
//! it can start.
//!
//! Nothing here sends anything: `ee/`'s sender reads the files. A segment a
//! manifest names can be gone by the time the sender opens it, compacted or
//! collected. The next manifest then leaves it out, so the sender goes on with
//! that one. A server without a standby has no [`Hub`], and pays nothing.

use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use tokio::sync::watch;

use crate::standby::DirId;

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

    /// The newest format version of its segments this tuber reads.
    pub fn newest_version(self) -> u32 {
        match self {
            Store::Wal => crate::wal::WAL_VERSION_MAX,
            Store::Toast => crate::body_store::TOAST_VERSION,
        }
    }

    /// The format version in a segment's header, which `head` starts with.
    /// `None` if it's too short, or not a segment of this store's.
    pub fn version_in(self, head: &[u8]) -> Option<u32> {
        let magic = match self {
            Store::Wal => crate::wal::WAL_MAGIC,
            Store::Toast => crate::body_store::TOAST_MAGIC,
        };
        let version = head.strip_prefix(magic)?.first_chunk::<4>()?;
        Some(u32::from_le_bytes(*version))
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

/// What one of two servers says of itself and the other, on its HTTP ports: a
/// primary's sender, a standby's receiver, or one that's neither for now.
pub trait Reports: Send + Sync {
    /// A JSON object, for the `mirror` key of `/status`.
    fn status(&self) -> String;
    /// Metrics in Prometheus's text format, for `/metrics`.
    fn metrics(&self) -> String {
        String::new()
    }
    /// The `state` of a server that serves nothing.
    fn state(&self) -> &'static str {
        "standby"
    }
    /// The generation of what's in the directory, if there's anything, or that
    /// a start is raising it to. A serving server's `/status` has its WAL's.
    fn generation(&self) -> Option<u32> {
        None
    }
    /// The directory's id, once it has one.
    fn id(&self) -> Option<DirId> {
        None
    }
}

/// Where a server publishes its manifests, for `ee/`'s sender, and hears how
/// that's going. One per server.
pub struct Hub {
    manifests: watch::Sender<Arc<Manifest>>,
    /// The last manifest the connected standby has; `None` without one.
    held: watch::Sender<Option<u64>>,
    reports: OnceLock<Arc<dyn Reports>>,
    id: OnceLock<DirId>,
}

impl Hub {
    pub fn new() -> Arc<Hub> {
        Arc::new(Hub {
            manifests: watch::Sender::new(Arc::default()),
            held: watch::Sender::new(None),
            reports: OnceLock::new(),
            id: OnceLock::new(),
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

    /// The connected standby has everything manifest `held` names, or, for
    /// `None`, there's no standby connected any more.
    pub fn standby_holds(&self, held: Option<u64>) {
        self.held.send_replace(held);
    }

    /// Wait until the standby has the last manifest, if one is connected, but
    /// no longer than `patience`. A server that has stopped does, so that
    /// promoting the standby then loses nothing. Whether there's none still
    /// waiting for it.
    pub async fn sent_all(&self, patience: Duration) -> bool {
        let last = self.latest().number;
        let mut held = self.held.subscribe();
        let sent = held.wait_for(|held| held.is_none_or(|n| n >= last));
        tokio::time::timeout(patience, sent).await.is_ok()
    }

    /// Say where `/status` and `/metrics` get the sender's part. Set once,
    /// before the server starts; later calls do nothing.
    pub fn report_with(&self, reports: Arc<dyn Reports>) {
        let _ = self.reports.set(reports);
    }

    pub fn reports(&self) -> Option<Arc<dyn Reports>> {
        self.reports.get().cloned()
    }

    /// The id of the directory whose manifests these are. Set once: a directory
    /// has only the one.
    pub fn set_id(&self, id: DirId) {
        let _ = self.id.set(id);
    }

    /// `None` until the server has read it, or made it.
    pub fn id(&self) -> Option<DirId> {
        self.id.get().copied()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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

    #[tokio::test]
    async fn a_stopped_server_waits_only_for_a_standby_that_is_behind() {
        let hub = Hub::new();
        hub.publish(0, vec![durable(1, 100)], vec![]);
        let patience = Duration::from_secs(10);
        assert!(hub.sent_all(patience).await, "no standby");
        hub.standby_holds(Some(0));
        let short = Duration::from_millis(20);
        assert!(!hub.sent_all(short).await, "one that never gets it");
        let (sent, ()) = tokio::join!(hub.sent_all(patience), async {
            tokio::time::sleep(short).await;
            hub.standby_holds(Some(1));
        });
        assert!(sent, "one that does");
        hub.standby_holds(None);
        assert!(hub.sent_all(patience).await, "one that left");
    }

    #[test]
    fn a_segments_version_is_read_from_its_own_stores_header() {
        let wal = b"TWAL\x0b\0\0\0\0\0\0\0";
        let toast = b"TBOD\x02\0\0\0\0\0\0\0\0\0\0\0";
        assert_eq!(Store::Wal.version_in(wal), Some(11));
        assert_eq!(Store::Toast.version_in(toast), Some(2));
        assert_eq!(Store::Toast.version_in(wal), None);
        assert_eq!(Store::Wal.version_in(&wal[..7]), None);
    }
}
