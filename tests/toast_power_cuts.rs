//! Power cuts on TOAST's newest segment, by a model separate from the crash
//! simulator's (`src/crash_sim.rs`), so that a wrong assumption in one needn't
//! be in the other. Here a segment is only blocks of 512 or 4096 bytes. After
//! a crash each is as it was at the last fsync or as it is now, whatever the
//! others are, and the file is any length between. One past what was fsynced
//! can also hold garbage, or zeros, with good blocks after it.
//!
//! It drives `BodyStore` alone, through random puts, fsyncs, compactions,
//! kills and power cuts. `TUBER_CUT_SEED` and `TUBER_CUT_RUNS` make another or
//! a longer run.

use std::collections::HashMap;
use std::fs;
use std::path::Path;

use tempfile::tempdir;
use tuber::body_store::{BodyStore, BodyStoreError, DurablePoint, Fill};
use tuber::job::BodyId;

const SEGMENT_SIZE: u64 = 40_000;
const FILE_HEADER_SIZE: usize = 16;

type Files = HashMap<String, Vec<u8>>;
type Bodies = HashMap<BodyId, Vec<u8>>;

struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }

    fn one_in(&mut self, n: u64) -> bool {
        self.below(n) == 0
    }

    fn body(&mut self) -> Vec<u8> {
        let most = if self.one_in(4) { 9000 } else { 900 };
        let len = self.below(most);
        let zeros = self.one_in(8);
        (0..len)
            .map(|_| if zeros { 0 } else { self.below(255) as u8 + 1 })
            .collect()
    }
}

fn env(name: &str, default: u64) -> u64 {
    std::env::var(name).map_or(default, |v| v.parse().unwrap())
}

fn files(dir: &Path) -> Files {
    fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap())
        .map(|e| {
            (
                e.file_name().into_string().unwrap(),
                fs::read(e.path()).unwrap(),
            )
        })
        .collect()
}

fn open(dir: &Path, mark: Option<DurablePoint>) -> Result<BodyStore, BodyStoreError> {
    // As a server does with a WAL that has no mark.
    let mark = mark.or(Some(DurablePoint::START));
    BodyStore::open_with_recovery_point(dir, SEGMENT_SIZE, false, mark)
}

/// What a power cut could leave of a file that held `durable` at its last
/// fsync and holds `now`.
fn after_power_cut(rng: &mut Rng, durable: &[u8], now: &[u8]) -> Vec<u8> {
    let grown = now.len().saturating_sub(durable.len()) as u64;
    let len = match rng.one_in(2) {
        true => durable.len() + rng.below(grown + 1) as usize,
        false => now.len().max(durable.len()),
    };
    let block = if rng.one_in(2) { 512 } else { 4096 };
    let garbage = rng.one_in(4);
    let lost_in_8 = 1 + rng.below(6);
    let mut left = vec![0; len];
    for (i, bytes) in left.chunks_mut(block).enumerate() {
        let lost = rng.below(8) < lost_in_8;
        for (j, byte) in bytes.iter_mut().enumerate() {
            let at = i * block + j;
            *byte = match durable.get(at) {
                _ if !lost => now.get(at).copied().unwrap_or(0),
                Some(&old) => old,
                None if garbage => rng.below(256) as u8,
                None => 0,
            };
        }
    }
    left
}

struct Run {
    seed: u64,
    rng: Rng,
    dir: tempfile::TempDir,
    fill: Fill,
    /// `None` only while a kill replaces it.
    store: Option<BodyStore>,
    /// The recovery point the WAL would have, which can lag.
    mark: Option<DurablePoint>,
    /// The files, as far as they were fsynced.
    fsynced: Files,
    durable: Bodies,
    /// Written since the last fsync.
    pending: Bodies,
    deleted: Bodies,
}

impl Run {
    fn new(seed: u64) -> Self {
        let mut rng = Rng::new(seed);
        let dir = tempdir().unwrap();
        let fill = Fill {
            zeros: 1 + rng.below(20_000),
            most: 1 + rng.below(8000),
        };
        let store = open(dir.path(), None).unwrap().with_fill(fill);
        Run {
            seed,
            rng,
            fill,
            store: Some(store),
            mark: None,
            fsynced: files(dir.path()),
            dir,
            durable: Bodies::new(),
            pending: Bodies::new(),
            deleted: Bodies::new(),
        }
    }

    fn store(&self) -> &BodyStore {
        self.store.as_ref().unwrap()
    }

    fn all_fsynced(&mut self) {
        self.fsynced = files(self.dir.path());
        self.durable.extend(self.pending.drain());
    }

    fn put(&mut self) {
        let body = self.rng.body();
        let segments = self.store().segment_count();
        let id = self.store().write_body(&body).unwrap();
        if self.store().segment_count() != segments {
            // Rotation fsynced the old segment, and the new one's header.
            self.all_fsynced();
            let newest = self.fsynced.keys().max().unwrap().clone();
            self.fsynced
                .get_mut(&newest)
                .unwrap()
                .truncate(FILE_HEADER_SIZE);
        }
        // A restart can give out a compacted body's id again.
        self.deleted.remove(&id);
        self.pending.insert(id, body);
    }

    fn fsync(&mut self) {
        let point = self.store().fsync().unwrap();
        if !self.rng.one_in(3) {
            self.mark = point;
        }
        self.all_fsynced();
    }

    fn delete_and_compact(&mut self) {
        let mut ids: Vec<BodyId> = self.durable.keys().copied().collect();
        ids.sort_by_key(|id| id.0);
        for id in ids {
            if self.rng.one_in(2) {
                self.store().delete(id);
                self.deleted.insert(id, self.durable.remove(&id).unwrap());
            }
        }
        if let Some(seq) = self.store().compaction_candidate(0.6) {
            self.store().compact_segment(seq).unwrap();
            self.all_fsynced();
        }
    }

    /// Start on what a power cut now could leave, and check it. Returns
    /// whether the start had something to cut.
    fn power_cut(&mut self) -> bool {
        let image = tempdir().unwrap();
        let now = files(self.dir.path());
        let newest = now.keys().max().cloned();
        for (name, bytes) in &now {
            let left = if Some(name) == newest.as_ref() {
                let durable = self.fsynced.get(name).map_or(&[][..], |b| b);
                after_power_cut(&mut self.rng, durable, bytes)
            } else {
                bytes.clone()
            };
            fs::write(image.path().join(name), left).unwrap();
        }
        let cut = self.check(image.path());
        assert!(!self.check(image.path()), "seed {}: cut twice", self.seed);
        cut
    }

    fn check(&self, image: &Path) -> bool {
        let seed = self.seed;
        let store = open(image, self.mark).unwrap_or_else(|e| panic!("seed {seed}: refused: {e}"));
        for (id, body) in &self.durable {
            match store.read_body(*id) {
                Ok(found) => assert!(&found == body, "seed {seed}: {id:?} has other bytes"),
                Err(e) => panic!("seed {seed}: lost fsynced {id:?}: {e}"),
            }
        }
        // The rest can be there or not, but not in part.
        for (id, body) in self.pending.iter().chain(&self.deleted) {
            match store.read_body(*id) {
                Ok(found) => assert!(&found == body, "seed {seed}: {id:?} has other bytes"),
                Err(BodyStoreError::NotFound(_)) => {}
                Err(e) => panic!("seed {seed}: kept part of {id:?}: {e}"),
            }
        }
        let on_disk: usize = files(image).values().map(Vec::len).sum();
        assert_eq!(
            on_disk as u64,
            store.total_bytes(),
            "seed {seed}: more than bodies"
        );
        !store.startup_changes().is_empty()
    }

    /// Go on from the files as they are: a kill loses no writes.
    fn kill(&mut self) {
        self.store = None;
        let store = open(self.dir.path(), self.mark)
            .unwrap()
            .with_fill(self.fill);
        self.mark = store.synced_point().or(self.mark);
        // The WAL knows these are deleted; the segments don't.
        for id in self.deleted.keys() {
            store.delete(*id);
        }
        self.store = Some(store);
        self.all_fsynced();
    }
}

#[test]
fn a_power_cut_keeps_fsynced_bodies_and_no_part_of_another() {
    let seed = env("TUBER_CUT_SEED", 1);
    let mut cuts = 0;
    for n in 0..env("TUBER_CUT_RUNS", 300) {
        let mut run = Run::new(seed * 1_000_003 + n);
        for _ in 0..60 {
            match run.rng.below(10) {
                0..=5 => (0..=run.rng.below(4)).for_each(|_| run.put()),
                6 | 7 => run.fsync(),
                8 => run.delete_and_compact(),
                _ => {
                    cuts += run.power_cut() as u32;
                    if run.rng.one_in(3) {
                        run.kill();
                    }
                }
            }
        }
    }
    assert!(cuts > 0, "no power cut left anything to cut off");
}
