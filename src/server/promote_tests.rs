//! Crash tests of promoting a standby ([`crate::standby`]). The crash tests'
//! workload runs on a primary, and gives the directory each of its manifests
//! describes. A standby holding one of those then applies a later one, and on
//! every directory a crash of the standby there could leave, a start is tried:
//!
//! - **Until somebody asks, it's refused.**
//! - **Asked, it finds exactly what one of the two manifests had**: the one
//!   the `mirror` file lists, whichever that is. It loses nothing and has
//!   nothing left to cut.
//! - **The WAL's generation is raised by one, once**, and the `mirror` file and
//!   the request are gone.
//! - **A crash from the request to its removal changes none of this**: the next
//!   start finishes what was asked, without being asked again, and finds the
//!   same.
//! - **Nor does a process killed, the standby's or that start, and then a power
//!   cut** after the next start has taken a job: what the killed one hadn't
//!   fsynced is there for the next to go by, and then may not be.
//!
//! So too for a server that was replaced and is gone back to, but its
//! generation is raised past the other's.
//!
//! The later manifest is often not the next one. Then the segments between
//! were never sent, as after an outage, and partway through the apply the
//! standby holds what no crash of the primary could have left.
//!
//! The apply here is the least that keeps to the design. `ee/`'s receiver is
//! put through the same by its own tests (`ee/tests/crash.rs`).
//!
//! `TUBER_CRASH_SEED`, `TUBER_CRASH_STEPS` and `TUBER_CRASH_IMAGES` change the
//! run as they do the crash tests', `TUBER_CRASH_APPLIES` how many applies are
//! tried, and `TUBER_CRASH_KILLS` how many kills, over all of them.

use super::crash_tests::{
    Driver, Faults, Mode, OTHER_FORMAT, View, diff, env, put_synced, start_on, view, workload,
};
use super::*;
use crate::body_store::{fsync_dir, fsync_file};
use crate::crash_sim::{CrashPoint, Image, Recorder, Rng, Steps};
use crate::mirror::{Durable, Store};
use crate::standby::{Ask, Held, MirrorFile, Refused, Request, State, is_standbys};
use std::fs;
use std::io::Write;

/// A manifest's directory, and what a start on it finds.
pub(crate) struct Copied {
    pub(crate) dir: tempfile::TempDir,
    pub(crate) held: Held,
    view: View,
}

impl Copied {
    pub(crate) fn of(image: &Image, mode: Mode) -> Copied {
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
        let view = view(&start_on(write().path(), mode, false).unwrap());
        Copied { dir, held, view }
    }
}

/// The primary a standby's `mirror` file names.
pub(crate) const PRIMARY: &str = "primary:11310";

/// Whether two lists are of the same segments. A receiver notes the time, too.
fn same(a: &Held, b: &Held) -> bool {
    (&a.wal, &a.toast, a.updated.is_some()) == (&b.wal, &b.toast, b.updated.is_some())
}

fn mirror_file(held: Held) -> MirrorFile {
    MirrorFile {
        from: PRIMARY.into(),
        state: State::Following(held),
    }
}

/// Make a standby's directory hold what a later manifest describes.
pub(crate) type Apply = fn(&Path, &Copied);

/// Make the standby `dir` hold `to`: append TOAST, then the WAL, write down
/// what it holds, then remove the rest.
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

/// Whether a start on `dir` as it is gets nowhere.
pub(crate) fn refuses_to_serve(dir: &Path, mode: Mode) -> bool {
    is_refused(start_on(dir, mode, false))
}

/// What `tuber promote` leaves in `dir`.
fn ask(dir: &Path) {
    let request = Request::new(Ask::Promote {
        skip_corrupt: false,
    });
    request.write(dir).unwrap();
}

/// The generation a standby's copy is at once it's promoted: the primaries here
/// are at 0.
const NEXT: u32 = 1;

/// Promote `dir`, which isn't a primary's and has what had `expected`, and
/// check what the start found and left. It isn't asked again, if it was.
fn promote(dir: &Path, mode: Mode, expected: &View, generation: u32) -> Result<(), String> {
    let asked = Request::pending(dir).unwrap().is_some();
    let state = MirrorFile::read(dir).unwrap().state;
    if !asked && !matches!(state, State::Promoting { .. }) {
        if !refuses_to_serve(dir, mode) {
            return Err("a start nobody asked to promote it wasn't refused".into());
        }
        ask(dir);
    }
    let s = start_on(dir, mode, false).map_err(|e| format!("the start was refused: {e}"))?;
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
    serves_as_promoted(dir, mode, expected, generation)
}

/// Check `dir` is a primary's, promoted once, to `generation`.
fn serves_as_promoted(
    dir: &Path,
    mode: Mode,
    expected: &View,
    generation: u32,
) -> Result<(), String> {
    if is_standbys(dir).unwrap() {
        return Err("the `mirror` file is still there".into());
    }
    let s = start_on(dir, mode, false).map_err(|e| format!("the restart was refused: {e}"))?;
    if Request::read(dir).unwrap().is_some() {
        return Err("the request is still there".into());
    }
    let is_at = s.wal.as_ref().unwrap().generation();
    if is_at != generation {
        return Err(format!("its WAL is at generation {is_at}"));
    }
    if view(&s) != *expected {
        return Err(format!(
            "a restart found something else:\n{}",
            diff(expected, &view(&s))
        ));
    }
    Ok(())
}

/// Crash while `dir`, which holds `image`, is promoted, from the request on, at
/// each of its points, and go on from what that leaves. Returns how many that
/// was, and the points.
fn crash_promoting(
    image: &Image,
    mode: Mode,
    expected: &View,
    generation: u32,
    max: usize,
    rng: &mut Rng,
) -> (usize, Vec<CrashPoint>) {
    let dir = tempfile::tempdir().unwrap();
    image.write_to(dir.path());
    let rec = Recorder::start(dir.path());
    ask(dir.path());
    drop(start_on(dir.path(), mode, false).unwrap());
    rec.point("the end of the start");
    let mut tried = 0;
    let points = rec.finish();
    for point in &points {
        for image in point.images(max, rng) {
            tried += 1;
            let dir = tempfile::tempdir().unwrap();
            image.write_to(dir.path());
            let checked = match is_standbys(dir.path()).unwrap() {
                true => promote(dir.path(), mode, expected, generation),
                false => serves_as_promoted(dir.path(), mode, expected, generation),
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
    (tried, points)
}

/// The process killed at `point`, the standby's or a start's promoting it,
/// then a start that takes a job, and the power cut at each of that one's
/// points. `expected` is what a start finds on the directory, by what its
/// `mirror` file lists, if it lists anything. Returns how many were tried.
fn kill_then_crash(
    point: &CrashPoint,
    mode: Mode,
    expected: &dyn Fn(Option<&Held>) -> View,
    max: usize,
    rng: &mut Rng,
) -> usize {
    let lists = |dir: &Path| match is_standbys(dir).unwrap() {
        true => match MirrorFile::read(dir).unwrap().state {
            State::Following(held) => Some(held),
            State::Promoting { .. } | State::Replaced { .. } => None,
        },
        false => None,
    };
    let dir = tempfile::tempdir().unwrap();
    let rec = Recorder::after_kill(dir.path(), point);
    if is_standbys(dir.path()).unwrap() && Request::pending(dir.path()).unwrap().is_none() {
        ask(dir.path());
    }
    let before = expected(lists(dir.path()).as_ref());
    let failed = |e: String| -> ! {
        panic!("killed at {:?}, then started again: {e}", point.what);
    };
    let mut s = start_on(dir.path(), mode, false).unwrap_or_else(|e| failed(e.to_string()));
    if view(&s) != before {
        failed(format!(
            "it found something else:\n{}",
            diff(&before, &view(&s))
        ));
    }
    rec.set_steps(Steps {
        durable: 0,
        begun: 1,
    });
    put_synced(&mut s);
    let after = view(&s);
    rec.set_steps(Steps {
        durable: 1,
        begun: 1,
    });
    rec.point("the job is synced");
    drop(s);

    let mut tried = 0;
    for cut in rec.finish() {
        for image in cut.images(max, rng) {
            tried += 1;
            let dir = tempfile::tempdir().unwrap();
            image.write_to(dir.path());
            let standbys = is_standbys(dir.path()).unwrap();
            let before = match lists(dir.path()) {
                Some(held) => expected(Some(&held)),
                None => before.clone(),
            };
            let check = |found: &View| match standbys {
                true => promote(dir.path(), mode, found, NEXT),
                false => serves_as_promoted(dir.path(), mode, found, NEXT),
            };
            // Which of the two is there, so a start doesn't have to be tried
            // twice on one directory.
            let probe = tempfile::tempdir().unwrap();
            image.write_to(probe.path());
            let has_it =
                start_on(probe.path(), mode, standbys).is_ok_and(|s| view(&s).len() > before.len());
            let checked = match (cut.steps.durable, cut.steps.begun, has_it) {
                (1, ..) | (_, 1, true) => check(&after),
                _ => check(&before),
            };
            if let Err(e) = checked {
                panic!(
                    "killed at {:?}, started again, then a power cut at {:?} (steps {}..={}): \
                     {e}\nthe image:\n{}",
                    point.what,
                    cut.what,
                    cut.steps.durable,
                    cut.steps.begun,
                    image.describe()
                );
            }
        }
    }
    tried
}

/// The directories the manifests of a run of the crash tests' workload
/// described.
pub(crate) fn manifests(mode: Mode, rng: &mut Rng) -> Vec<Image> {
    let primary = tempfile::tempdir().unwrap();
    let mut d = Driver::start(primary.path(), mode, Faults::None);
    workload(&mut d, rng, env("TUBER_CRASH_STEPS", 160) as usize);
    d.mirrored.drain(..).map(|(_, image)| image).collect()
}

/// What standby `i` of a test holds, and what it's to hold next: a first
/// copy, the next manifest, one a little later, and one after any gap.
pub(crate) fn pick(
    i: usize,
    manifests: &[Image],
    mode: Mode,
    rng: &mut Rng,
) -> (Option<Copied>, Copied) {
    let b = manifests.len() / 2 + rng.below(manifests.len() / 2);
    let a = match i % 4 {
        0 => None,
        1 => Some(b - 1),
        2 => Some(b - 1 - rng.below(8)),
        _ => Some(rng.below(b)),
    };
    let a = a.map(|a| Copied::of(&manifests[a], mode));
    (a, Copied::of(&manifests[b], mode))
}

/// A standby holding `a`, or whose first copy hasn't begun.
pub(crate) fn standby_holding(a: Option<&Copied>) -> tempfile::TempDir {
    let standby = tempfile::tempdir().unwrap();
    let held = match a {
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
    mirror_file(held).write(standby.path()).unwrap();
    standby
}

pub(crate) fn promotion_test(mode: Mode, apply: Apply) {
    let seed = env("TUBER_CRASH_SEED", 14);
    let per_point = env("TUBER_CRASH_IMAGES", 6) as usize;
    let applies = env("TUBER_CRASH_APPLIES", 8) as usize;
    let kills = env("TUBER_CRASH_KILLS", 24) as usize;
    let mut rng = Rng::new(seed);
    let _fast = crate::crash_sim::skip_fsyncs();

    let manifests = manifests(mode, &mut rng);
    let (mut images_tried, mut first_copies, mut taken_back, mut crashed_again) = (0, 0, 0, 0);
    let mut after_kills = 0;
    for i in 0..applies {
        let (a, b) = pick(i, &manifests, mode, &mut rng);
        let standby = standby_holding(a.as_ref());

        let rec = Recorder::start(standby.path());
        apply(standby.path(), &b);
        rec.point("the end of the apply");
        let mut seen = std::collections::HashSet::new();
        let mut to_crash_again = Vec::new();
        let points = rec.finish();
        for point in &points {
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
                let checked = if same(&lists, &b.held) {
                    promote(dir.path(), mode, &b.view, NEXT)
                } else if let Some(a) = &a {
                    assert!(same(&lists, &a.held), "{lists:?}");
                    taken_back += 1;
                    promote(dir.path(), mode, &a.view, NEXT)
                } else {
                    first_copies += 1;
                    ask(dir.path());
                    match refuses_to_serve(dir.path(), mode) {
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
                    _ if same(&lists, &b.held) => Some(&b.view),
                    a => a.as_ref().map(|a| &a.view),
                } {
                    to_crash_again.push((image, expected));
                }
            }
        }
        // Early in the apply, in the middle, and late.
        let mut promoting = Vec::new();
        for k in [1, 2, 3] {
            let (image, expected) = &to_crash_again[(to_crash_again.len() - 1) * k / 3];
            let (tried, points) = crash_promoting(image, mode, expected, NEXT, 3, &mut rng);
            crashed_again += tried;
            promoting.push((points, *expected));
        }
        // A first copy killed partway is refused, so there's no start to try.
        let older = a.as_ref().map(|a| &a.view);
        let applying = older.map(|view| (&points, view));
        for n in 0..kills.div_ceil(applies) {
            let (points, older) = match applying {
                Some(applying) if n % 2 == 0 => applying,
                _ => {
                    let (points, view) = &promoting[rng.below(promoting.len())];
                    (points, *view)
                }
            };
            let expected = |lists: Option<&Held>| match lists {
                Some(held) if same(held, &b.held) => b.view.clone(),
                _ => older.clone(),
            };
            let point = &points[rng.below(points.len())];
            after_kills += kill_then_crash(point, mode, &expected, 2, &mut rng);
        }
    }
    assert!(first_copies > 0 && taken_back > 0 && crashed_again > 0);
    eprintln!(
        "promotion test ({}): {} manifests, {applies} applies, {images_tried} images of a crash \
         during one ({first_copies} of part of a first copy, {taken_back} taken back), \
         {crashed_again} of a crash while promoting, {after_kills} of a power cut after one of \
         {kills} kills",
        mode,
        manifests.len(),
    );
}

#[test]
fn a_standby_can_be_promoted_wherever_it_stopped_in_strict_mode() {
    promotion_test(Mode::STRICT, apply);
}

// In the WAL version that isn't the default.
#[test]
fn a_standby_can_be_promoted_wherever_it_stopped_in_relaxed_mode() {
    promotion_test(Mode::RELAXED.writing(OTHER_FORMAT), apply);
}

/// An old primary gone back to, after its standby had been promoted. That one
/// has to find itself replaced, so this one's generation goes past it.
#[test]
fn a_replaced_server_can_be_gone_back_to_wherever_that_stopped() {
    let mode = Mode::STRICT;
    let mut rng = Rng::new(env("TUBER_CRASH_SEED", 14));
    let _fast = crate::crash_sim::skip_fsyncs();
    let manifests = manifests(mode, &mut rng);
    let mut tried = 0;
    for _ in 0..3 {
        let had = Copied::of(&manifests[rng.below(manifests.len())], mode);
        let replaced = MirrorFile {
            from: PRIMARY.into(),
            state: State::Replaced { generation: 4 },
        };
        replaced.write(had.dir.path()).unwrap();
        assert!(refuses_to_serve(had.dir.path(), mode));
        let rec = Recorder::start(had.dir.path());
        rec.point("replaced");
        let image = &rec.finish()[0].images(1, &mut rng)[0];
        tried += crash_promoting(image, mode, &had.view, 5, 6, &mut rng).0;
    }
    eprintln!("going back to a replaced server: {tried} images of a crash");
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

    ask(dir.path());
    let err = start_on(dir.path(), Mode::STRICT, false)
        .err()
        .unwrap()
        .to_string();
    assert!(err.contains("--migrate-wal"), "{err}");
    assert_eq!(MirrorFile::read(dir.path()).unwrap(), file);
}
