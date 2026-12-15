//! Crash tests of `--promote` ([`crate::standby`]). The crash tests' workload
//! runs on a primary, and gives the directory each of its manifests describes.
//! A standby holding one of those then applies a later one, as `ee/`'s
//! receiver does, and on every directory a crash of the standby there could
//! leave, a start is tried:
//!
//! - **Without `--promote`, it's refused.**
//! - **With it, it finds exactly what one of the two manifests had**: the one
//!   the `mirror` file lists, whichever that is. It loses nothing and has
//!   nothing left to cut.
//! - **The WAL's generation is raised by one, once**, and the `mirror` file is
//!   gone, so a restart needs no flag.
//! - **A crash during that start changes none of this**: until it's done the
//!   directory takes `--promote`, and the start after finds the same.
//!
//! The later manifest is often not the next one. Then the segments between
//! were never sent, as after an outage, and partway through the apply the
//! standby holds what no crash of the primary could have left.
//!
//! `TUBER_CRASH_SEED`, `TUBER_CRASH_STEPS` and `TUBER_CRASH_IMAGES` change the
//! run as they do the crash tests', and `TUBER_CRASH_APPLIES` how many applies
//! are tried.

use super::crash_tests::{Driver, Faults, View, diff, env, start_on, view, workload};
use super::*;
use crate::body_store::{fsync_dir, fsync_file};
use crate::crash_sim::{Image, Recorder, Rng};
use crate::mirror::{Durable, Store};
use crate::standby::{Held, MirrorFile, Refused, State, is_standbys};
use std::fs;
use std::io::Write;

/// A manifest's directory, and what a start on it finds.
struct Copied {
    dir: tempfile::TempDir,
    held: Held,
    view: View,
}

impl Copied {
    fn of(image: &Image, strict: bool) -> Copied {
        let write = || {
            let dir = tempfile::tempdir().unwrap();
            image.write_to(dir.path());
            dir
        };
        let dir = write();
        let segments = |store: Store| {
            let seqs = store.segments(dir.path()).unwrap().into_iter();
            seqs.map(|seq| Durable {
                seq,
                len: fs::metadata(store.path(dir.path(), seq)).unwrap().len(),
            })
            .collect()
        };
        let held = Held {
            updated: Some("2026-12-15T16:37:14Z".parse().unwrap()),
            wal: segments(Store::Wal),
            toast: segments(Store::Toast),
        };
        let view = view(&start_on(write().path(), strict, false).unwrap());
        Copied { dir, held, view }
    }
}

fn mirror_file(held: Held) -> MirrorFile {
    MirrorFile {
        from: "primary:11310".into(),
        state: State::Following(held),
    }
}

/// Make the standby `dir` hold `to`, as the receiver does: append TOAST, then
/// the WAL, write down what it holds, then remove the rest.
fn apply(dir: &Path, to: &Copied) {
    for store in [Store::Toast, Store::Wal] {
        let folder = store.folder(dir);
        if !folder.exists() {
            fs::create_dir(&folder).unwrap();
            fsync_dir(dir).unwrap();
        }
        for seg in to.held.segments(store) {
            let path = store.path(dir, seg.seq);
            let new = !path.exists();
            let mut f = fs::OpenOptions::new()
                .append(true)
                .create(true)
                .open(&path)
                .unwrap();
            if new {
                fsync_dir(&folder).unwrap();
            }
            let has = f.metadata().unwrap().len() as usize;
            let bytes = fs::read(store.path(to.dir.path(), seg.seq)).unwrap();
            f.write_all(&bytes[has..]).unwrap();
            fsync_file(&path, || f.sync_all()).unwrap();
        }
    }
    mirror_file(to.held.clone()).write(dir).unwrap();
    for store in [Store::Wal, Store::Toast] {
        for seq in store.segments(dir).unwrap() {
            if !to.held.segments(store).iter().any(|s| s.seq == seq) {
                let path = store.path(dir, seq);
                crate::crash_sim::before("remove", &path);
                fs::remove_file(&path).unwrap();
                fsync_dir(&store.folder(dir)).unwrap();
            }
        }
    }
}

fn is_refused(started: io::Result<ServerState>) -> bool {
    started.is_err_and(|e| e.get_ref().is_some_and(|e| e.is::<Refused>()))
}

/// Promote the standby `dir`, which lists what had `expected`, and check what
/// the start found and left.
fn promote(dir: &Path, strict: bool, expected: &View) -> Result<(), String> {
    if !is_refused(start_on(dir, strict, false)) {
        return Err("a start without --promote wasn't refused".into());
    }
    let s = start_on(dir, strict, true).map_err(|e| format!("the start was refused: {e}"))?;
    let got = view(&s);
    if got != *expected {
        return Err(format!(
            "it found something else:\n{}",
            diff(expected, &got)
        ));
    }
    if s.stats.recovered_missing_bodies > 0 {
        return Err("a job was missing its body".into());
    }
    drop(s);
    serves_as_promoted(dir, strict, expected)
}

/// Check `dir` is a primary's, promoted once.
fn serves_as_promoted(dir: &Path, strict: bool, expected: &View) -> Result<(), String> {
    if is_standbys(dir).unwrap() {
        return Err("the `mirror` file is still there".into());
    }
    let s = start_on(dir, strict, false).map_err(|e| format!("the restart was refused: {e}"))?;
    let generation = s.wal.as_ref().unwrap().generation();
    if generation != 1 {
        return Err(format!("its WAL is at generation {generation}"));
    }
    if view(&s) != *expected {
        return Err(format!(
            "a restart found something else:\n{}",
            diff(expected, &view(&s))
        ));
    }
    Ok(())
}

/// Crash while the standby `dir` is promoted, at each of its points, and
/// promote what that leaves. Returns how many that was.
fn crash_promoting(
    image: &Image,
    strict: bool,
    expected: &View,
    max: usize,
    rng: &mut Rng,
) -> usize {
    let dir = tempfile::tempdir().unwrap();
    image.write_to(dir.path());
    let rec = Recorder::start(dir.path());
    drop(start_on(dir.path(), strict, true).unwrap());
    rec.point("the end of the start");
    let mut tried = 0;
    for point in rec.finish() {
        for image in point.images(max, rng) {
            tried += 1;
            let dir = tempfile::tempdir().unwrap();
            image.write_to(dir.path());
            let checked = match is_standbys(dir.path()).unwrap() {
                true => promote(dir.path(), strict, expected),
                false => serves_as_promoted(dir.path(), strict, expected),
            };
            checked.unwrap_or_else(|e| {
                panic!(
                    "a crash while promoting, at {:?}: {e}\nthe image:\n{}",
                    point.what,
                    image.describe()
                )
            });
        }
    }
    tried
}

fn promotion_test(strict: bool) {
    let seed = env("TUBER_CRASH_SEED", 14);
    let steps = env("TUBER_CRASH_STEPS", 160) as usize;
    let per_point = env("TUBER_CRASH_IMAGES", 6) as usize;
    let applies = env("TUBER_CRASH_APPLIES", 8) as usize;
    let mut rng = Rng::new(seed);
    let _fast = crate::crash_sim::skip_fsyncs();

    let primary = tempfile::tempdir().unwrap();
    let mut d = Driver::start(primary.path(), strict, Faults::None);
    workload(&mut d, &mut rng, steps);
    let manifests: Vec<Image> = d.mirrored.drain(..).map(|(_, image)| image).collect();
    drop(d);

    let (mut images_tried, mut first_copies, mut taken_back, mut crashed_again) = (0, 0, 0, 0);
    for i in 0..applies {
        // The standby's first copy, the next manifest, one a little later,
        // and one after any gap.
        let b = manifests.len() / 2 + rng.below(manifests.len() / 2);
        let a = match i % 4 {
            0 => None,
            1 => Some(b - 1),
            2 => Some(b - 1 - rng.below(8)),
            _ => Some(rng.below(b)),
        };
        let a = a.map(|a| Copied::of(&manifests[a], strict));
        let b = Copied::of(&manifests[b], strict);

        let standby = tempfile::tempdir().unwrap();
        let held = match &a {
            None => Held::default(),
            Some(a) => {
                for store in [Store::Wal, Store::Toast] {
                    fs::create_dir_all(store.folder(standby.path())).unwrap();
                    for seg in a.held.segments(store) {
                        fs::copy(
                            store.path(a.dir.path(), seg.seq),
                            store.path(standby.path(), seg.seq),
                        )
                        .unwrap();
                    }
                }
                a.held.clone()
            }
        };
        mirror_file(held.clone()).write(standby.path()).unwrap();

        let rec = Recorder::start(standby.path());
        apply(standby.path(), &b);
        rec.point("the end of the apply");
        let mut seen = std::collections::HashSet::new();
        let mut to_crash_again = Vec::new();
        for point in rec.finish() {
            for image in point.images(per_point, &mut rng) {
                if !seen.insert(image.key()) {
                    continue;
                }
                images_tried += 1;
                let dir = tempfile::tempdir().unwrap();
                image.write_to(dir.path());
                let State::Following(lists) = MirrorFile::read(dir.path()).unwrap().state else {
                    panic!("an apply doesn't promote");
                };
                let checked = if lists == b.held {
                    promote(dir.path(), strict, &b.view)
                } else if let Some(a) = &a {
                    assert_eq!(lists, a.held);
                    taken_back += 1;
                    promote(dir.path(), strict, &a.view)
                } else {
                    first_copies += 1;
                    match is_refused(start_on(dir.path(), strict, true)) {
                        true => Ok(()),
                        false => Err("part of a first copy was promoted".into()),
                    }
                };
                if let Err(e) = checked {
                    panic!(
                        "a crash of the standby at {:?} (seed {seed}, apply {i}): {e}\nthe \
                         image:\n{}",
                        point.what,
                        image.describe()
                    );
                }
                if let Some(expected) = match &a {
                    _ if lists == b.held => Some(&b.view),
                    a => a.as_ref().map(|a| &a.view),
                } {
                    to_crash_again.push((image, expected));
                }
            }
        }
        // Early in the apply, in the middle, and late.
        for k in [1, 2, 3] {
            let (image, expected) = &to_crash_again[(to_crash_again.len() - 1) * k / 3];
            crashed_again += crash_promoting(image, strict, expected, 3, &mut rng);
        }
    }
    assert!(first_copies > 0 && taken_back > 0 && crashed_again > 0);
    eprintln!(
        "promotion test ({}): {} manifests, {applies} applies, {images_tried} images of a crash \
         during one ({first_copies} of part of a first copy, {taken_back} taken back), \
         {crashed_again} of a crash while promoting",
        if strict { "strict" } else { "relaxed" },
        manifests.len(),
    );
}

#[test]
fn a_standby_can_be_promoted_wherever_it_stopped_in_strict_mode() {
    promotion_test(true);
}

#[test]
fn a_standby_can_be_promoted_wherever_it_stopped_in_relaxed_mode() {
    promotion_test(false);
}

/// A start that's refused before it writes leaves a standby's copy as it was,
/// so its receiver can go on with it.
#[test]
fn a_promotion_refused_at_the_gate_leaves_the_copy_a_standbys() {
    let dir = tempfile::tempdir().unwrap();
    // A v7 segment with no records, which takes --migrate-wal.
    let mut segment = b"TWAL".to_vec();
    segment.extend_from_slice(&7u32.to_le_bytes());
    segment.extend_from_slice(&0u32.to_le_bytes());
    fs::write(Store::Wal.path(dir.path(), 1), &segment).unwrap();
    let file = mirror_file(Held {
        updated: Some(jiff::Timestamp::now()),
        wal: vec![Durable {
            seq: 1,
            len: segment.len() as u64,
        }],
        toast: vec![],
    });
    file.write(dir.path()).unwrap();

    let err = start_on(dir.path(), true, true).err().unwrap().to_string();
    assert!(err.contains("--migrate-wal"), "{err}");
    assert_eq!(MirrorFile::read(dir.path()).unwrap(), file);
}
