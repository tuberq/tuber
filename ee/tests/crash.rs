//! Crash tests of the standby's receiver (`ee/replication/copy.rs`), with the
//! crash simulator tuber's own have (`src/crash_sim.rs`): at each of its
//! fsyncs, renames and removals, everything a crash there could leave.
//!
//! - **It can be promoted**, and is exactly what one of the manifests had:
//!   `src/server/promote_tests.rs`, with this receiver doing the applying.
//! - **A receiver started again goes on from it**, and ends with the files the
//!   manifest describes, byte for byte, and no others.
//!
//! `TUBER_CRASH_SEED` and the rest change the run as they do those.

use std::collections::{BTreeMap, HashSet};
use std::os::unix::fs::FileExt;
use std::path::Path;

use tuber::crash_sim::{Recorder, Rng, skip_fsyncs};
use tuber::ee::replication::copy::Copy;
use tuber::mirror::{Durable, Manifest, Store};
use tuber::server::crash_tests::{Mode, OTHER_FORMAT, env};
use tuber::server::promote_tests::{
    Copied, PRIMARY, manifests, pick, promotion_test, standby_holding,
};
use tuber::standby::{MirrorFile, State};

/// Small, so that most segments take several.
const CHUNK: u64 = 700;

fn receive(standby: &Path, to: &Copied) {
    receive_until(standby, to, u64::MAX);
}

/// Start a receiver on `standby`, and send it what it lacks of `to`, as a
/// primary would, but stop after `most` bytes.
fn receive_until(standby: &Path, to: &Copied, most: u64) {
    let mut copy = Copy::open(standby, PRIMARY, false).unwrap();
    let has: BTreeMap<(Store, u64), u64> = (copy.segments().unwrap().iter())
        .map(|s| ((s.store, s.seq), s.len))
        .collect();
    copy.begin().unwrap();
    let mut left = most;
    for store in [Store::Toast, Store::Wal] {
        for &Durable { seq, len } in to.held.segments(store) {
            let file = std::fs::File::open(store.path(to.dir.path(), seq)).unwrap();
            let mut at = has.get(&(store, seq)).copied().unwrap_or(0);
            while at < len {
                let mut bytes = vec![0; (len - at).min(CHUNK) as usize];
                file.read_exact_at(&mut bytes, at).unwrap();
                copy.append(store, seq, at, &bytes).unwrap();
                at += bytes.len() as u64;
                left = left.saturating_sub(bytes.len() as u64);
                if left == 0 {
                    return;
                }
            }
        }
    }
    copy.hold(&Manifest {
        number: 1,
        generation: 0,
        wal: to.held.wal.clone(),
        toast: to.held.toast.clone(),
    })
    .unwrap();
}

/// The segments in `dir`, with their bytes.
fn files(dir: &Path) -> BTreeMap<(Store, u64), Vec<u8>> {
    let mut files = BTreeMap::new();
    for store in [Store::Wal, Store::Toast] {
        for seq in store.segments(dir).unwrap() {
            files.insert((store, seq), std::fs::read(store.path(dir, seq)).unwrap());
        }
    }
    files
}

#[test]
fn a_receivers_copy_can_be_promoted_wherever_it_stopped_in_strict_mode() {
    promotion_test(Mode::STRICT, receive);
}

#[test]
fn a_receivers_copy_can_be_promoted_wherever_it_stopped_in_relaxed_mode() {
    promotion_test(Mode::RELAXED.writing(OTHER_FORMAT), receive);
}

/// Whatever a crash leaves of one receiver's work, the next ends with the
/// primary's files. One that's cut off partway first, without a crash, does
/// too.
#[test]
fn a_receiver_goes_on_from_wherever_the_last_one_stopped() {
    let mode = Mode::STRICT;
    let mut rng = Rng::new(env("TUBER_CRASH_SEED", 14));
    let per_point = env("TUBER_CRASH_IMAGES", 6) as usize;
    let _fast = skip_fsyncs();
    let manifests = manifests(mode, &mut rng);
    let mut tried = 0;
    for i in 0..env("TUBER_CRASH_APPLIES", 8) as usize {
        let (a, b) = pick(i, &manifests, mode, &mut rng);
        let expected = files(b.dir.path());
        let standby = standby_holding(a.as_ref());
        let rec = Recorder::start(standby.path());
        let some = expected.values().map(Vec::len).sum::<usize>();
        receive_until(standby.path(), &b, 1 + rng.below(some) as u64);
        receive(standby.path(), &b);
        rec.point("the end of the apply");
        assert!(files(standby.path()) == expected);
        let mut seen = HashSet::new();
        for point in &rec.finish() {
            for image in point.images(per_point, &mut rng) {
                if !seen.insert(image.key()) {
                    continue;
                }
                tried += 1;
                let dir = tempfile::tempdir().unwrap();
                image.write_to(dir.path());
                receive(dir.path(), &b);
                assert!(
                    files(dir.path()) == expected,
                    "a crash at {:?} (apply {i}), and a receiver started again: the files \
                     aren't the primary's\nthe image:\n{}",
                    point.what,
                    image.describe()
                );
                let State::Following(held) = MirrorFile::read(dir.path()).unwrap().state else {
                    panic!("a receiver doesn't promote");
                };
                assert!(held.updated.is_some());
                assert_eq!((&held.wal, &held.toast), (&b.held.wal, &b.held.toast));
            }
        }
    }
    assert!(tried > 0);
    eprintln!("receiver test: {tried} images of a crash gone on from");
}
