//! Crash tests (#14). A workload runs while [`crate::crash_sim`] keeps every
//! moment a crash could leave something different on disk. Then tuber starts
//! on each directory a crash there could leave, as `tuber server -b` would,
//! and what it finds is checked against what the workload had been told:
//!
//! - **It starts**, without `--wal-skip-corrupt`, and says nothing was lost
//!   (what `tuber check` reports).
//! - **No job is missing its body.**
//! - **What was acknowledged is there, and nothing else.** Every job,
//!   cooldown, setting and schedule stamp is as some step left it, from the
//!   last one known durable (in strict mode, answered; in relaxed mode,
//!   synced) to the one under way.
//! - **A crash loses the last steps, not ones between.** Everything is as
//!   one step left it, give or take the one after it, which may be partly
//!   there.
//! - **A job reserved in a session is still that session's**, and everything
//!   that says who holds what agrees. One reserved outside one goes back.
//! - **A schedule's tick is never fired twice.** A job a tick put is there
//!   only with that tick's stamp.
//! - **A restart after that finds the same**, and so does one after a crash
//!   during the first.
//!
//! Each run mirrors itself too, as a standby would: at each manifest it
//! publishes ([`crate::mirror`]), the directory that manifest describes is
//! taken from the files and started on in the same way. A start there must also change
//! nothing on disk: a manifest names only fsynced bytes, which end on a
//! record, so there's no torn tail to cut.
//!
//! The same runs with TOAST's writes or its fsyncs failing now and then, as
//! a full or failing disk's would ([`crate::body_store::Faults`]): a put is
//! refused, a compaction gives up, or a sync fails and drops the WAL, and
//! still the checks above hold, from the last step known durable.
//!
//! And a server killed, rather than the machine stopping, then started again,
//! then a power cut: what that start answered is still there, along with
//! everything it found ([`kill_test`]).
//!
//! The workload is drawn from a seed, and so are the images tried at each
//! point. `TUBER_CRASH_SEED`, `TUBER_CRASH_STEPS`, `TUBER_CRASH_IMAGES` (per
//! point), `TUBER_CRASH_AGAIN` (starts to crash during) and `TUBER_CRASH_KILLS`
//! (kills to start after) change them, for a longer run than CI's. `TUBER_CRASH_KEEP` names a directory to keep the
//! first failing image of each kind in.

use super::*;
use crate::crash_sim::{CrashPoint, Image, Recorder, Rng, Steps};
use crate::mirror::{Hub, Manifest, Store};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;

/// Small enough that a short workload rotates, compacts and collects both
/// stores' segments.
const SIZES: SegmentSizes = SegmentSizes {
    wal: 4096,
    toast: 2048,
    // Not a multiple of a sector, and small enough to be passed often.
    wal_fill: 700,
    // Under a segment and over most bodies, and `most` is less than a few of
    // the bigger ones together, so that some fsyncs go without.
    toast_fill: crate::body_store::Fill {
        zeros: 900,
        most: 1000,
    },
};

/// What a restart should bring back, item by item.
pub(crate) type View = BTreeMap<Item, String>;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Item {
    Job(u64),
    Cooldown(String, String),
    LastFire(String, String),
    ConLimit(String),
    Paused(String),
}

pub(super) fn view(s: &ServerState) -> View {
    let mut v = View::new();
    for (id, job) in &s.jobs {
        // A restart puts a reserved job back, unless it's in a session.
        let state = match (job.state, &job.session) {
            (JobState::Reserved, Some(id)) => {
                format!("reserved by {}", String::from_utf8_lossy(id.as_bytes()))
            }
            (JobState::Reserved, None) => JobState::Ready.as_str().into(),
            (other, _) => other.as_str().into(),
        };
        let body = s.fetch_body(job).map(|b| (b.len(), crc32fast::hash(&b)));
        v.insert(
            Item::Job(*id),
            format!(
                "{} {state} pri={} body={body:?} reserves={} losses={} releases={} buries={} kicks={} \
                 since-kick={} reason={:?} idp={:?} groups={:?}",
                job.tube_name,
                job.priority,
                job.reserve_ct,
                job.loss_streak,
                job.release_ct,
                job.bury_ct,
                job.kick_ct,
                job.releases_since_kick,
                job.bury_reason(),
                job.idempotency_key(),
                job.groups().collect::<Vec<_>>(),
            ),
        );
    }
    for (name, tube) in &s.tubes {
        for (key, cooldown) in &tube.idempotency_cooldowns {
            v.insert(
                Item::Cooldown(name.clone(), key.to_string()),
                format!("job {}", cooldown.job_id),
            );
        }
        if tube.unpause_at.is_some_and(|t| t > Instant::now()) {
            v.insert(Item::Paused(name.clone()), "paused".into());
        }
    }
    for e in s.schedules.iter() {
        if let Some(t) = e.last_fire {
            v.insert(Item::LastFire(e.owner.clone(), e.line.name.clone()), t.to_string());
        }
    }
    if let Some(limit) = s.cons.get(CON_KEY).and_then(|k| k.limit) {
        v.insert(Item::ConLimit(CON_KEY.into()), limit.to_string());
    }
    v
}

const CON_KEY: &str = "k";

/// How the server under test runs: its sync mode, and the WAL version it
/// writes.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Mode {
    /// Strict mode: a write is fsynced before it's answered
    /// (`--sync-interval 0`). Otherwise group commits every 100 ms.
    pub(crate) strict: bool,
    /// `--wal-format`.
    pub(crate) format: u32,
}

impl Mode {
    pub(crate) const STRICT: Mode = Mode {
        strict: true,
        format: crate::wal::WAL_VERSION,
    };
    pub(crate) const RELAXED: Mode = Mode {
        strict: false,
        format: crate::wal::WAL_VERSION,
    };

    /// The same, writing WAL `format`.
    pub(crate) const fn writing(self, format: u32) -> Mode {
        Mode { format, ..self }
    }
}

impl std::fmt::Display for Mode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let sync = if self.strict { "strict" } else { "relaxed" };
        write!(f, "{sync}, WAL v{}", self.format)
    }
}

fn open(dir: &Path, mode: Mode) -> io::Result<ServerState> {
    start_on(dir, mode, false)
}

/// Start on `dir`. With `promote`, as `tuber check` does, whoever asked.
pub(super) fn start_on(dir: &Path, mode: Mode, promote: bool) -> io::Result<ServerState> {
    let state = build_state(StateConfig {
        max_job_size: 65535,
        max_storage_bytes: Some(1 << 30),
        wal_dir: Some(dir),
        sync_interval: if mode.strict {
            Duration::ZERO
        } else {
            Duration::from_millis(100)
        },
        promote,
        wal_format: mode.format,
        segment_sizes: SIZES,
        ..StateConfig::default()
    })?;
    // As `serve` does.
    crate::standby::Request::remove(dir)?;
    Ok(state)
}

fn register(s: &mut ServerState, id: u64) -> u64 {
    s.conns.insert(id, ConnState::new(id));
    s.ensure_tube("default");
    id
}

/// Runs a workload's steps on a server, keeping the crash points and what
/// each step left.
pub(super) struct Driver {
    s: ServerState,
    conn: u64,
    rec: Recorder,
    mode: Mode,
    steps: Steps,
    /// What each step left: `history[k]` after step `k`, `history[0]` at
    /// the start.
    history: Vec<View>,
    /// The jobs schedule ticks put, with the entry and the tick.
    fired: BTreeMap<u64, (String, String, jiff::Timestamp)>,
    /// Which of TOAST's I/O may fail ([`crate::body_store::Faults`]): then a
    /// sync or a compaction may fail too.
    faults: Faults,
    /// How many TOAST operations have failed.
    failed: u32,
    /// How many sessions were resumed.
    resumed: u32,
    /// How many puts of a key in use added its job to another group.
    joins: u32,
    /// How many buried jobs were given a new body.
    replaced: u32,
    /// The mirror: the manifests published, and the directory each manifest
    /// described, with the steps then.
    dir: PathBuf,
    manifests: tokio::sync::watch::Receiver<Arc<Manifest>>,
    pub(super) mirrored: Vec<(Steps, Image)>,
}

/// Which of TOAST's I/O a crash test makes fail now and then.
#[derive(Clone, Copy, PartialEq)]
pub(super) enum Faults {
    None,
    /// Writes, a segment's creation included. The WAL carries on.
    Writes,
    /// fsyncs. The first stops TOAST until a restart, and the WAL's next
    /// sync then fails and drops the WAL.
    Fsyncs,
}

impl Driver {
    pub(super) fn start(dir: &Path, mode: Mode, faults: Faults) -> Driver {
        let rec = Recorder::start(dir);
        let mut s = open(dir, mode).unwrap();
        let conn = register(&mut s, 1);
        let history = vec![view(&s)];
        let hub = Hub::new();
        let manifests = hub.subscribe();
        s.attach_mirror(hub);
        let mut d = Driver {
            s,
            conn,
            rec,
            mode,
            steps: Steps::default(),
            history,
            fired: BTreeMap::new(),
            faults,
            failed: 0,
            resumed: 0,
            joins: 0,
            replaced: 0,
            dir: dir.to_path_buf(),
            manifests,
            mirrored: Vec::new(),
        };
        d.mirror();
        d
    }

    /// If a manifest was published, take the directory it describes, as a
    /// standby's sender would send it: each segment to where it's durable. One
    /// that names a segment removed since is passed over for the next, which
    /// the engine's tick would publish by now.
    fn mirror(&mut self) {
        while self.manifests.has_changed().unwrap() {
            let m = Arc::clone(&self.manifests.borrow_and_update());
            if let Some(image) = self.described_by(&m) {
                self.mirrored.push((self.steps, image));
                return;
            }
            self.s.publish_manifest();
            assert!(
                self.s.wal.is_none() || self.manifests.has_changed().unwrap(),
                "manifest {} names a segment that's gone, and so does the next",
                m.number
            );
        }
    }

    /// The directory `m` describes; `None` if a segment it names is gone.
    fn described_by(&self, m: &Manifest) -> Option<Image> {
        let mut files = Vec::new();
        for store in [Store::Wal, Store::Toast] {
            for seg in m.segments(store) {
                let path = store.path(&self.dir, seg.seq);
                let mut bytes = vec![0; seg.len as usize];
                let read = fs::File::open(&path)
                    .and_then(|f| std::os::unix::fs::FileExt::read_exact_at(&f, &mut bytes, 0));
                match read {
                    Ok(()) => {}
                    Err(e) if e.kind() == io::ErrorKind::NotFound => return None,
                    Err(e) => panic!(
                        "manifest {} names {} of {}: {e}",
                        m.number,
                        seg.len,
                        path.display()
                    ),
                }
                files.push((path.strip_prefix(&self.dir).unwrap().to_path_buf(), bytes));
            }
        }
        Some(Image::of_files(files))
    }

    fn step<R>(&mut self, f: impl FnOnce(&mut ServerState, u64) -> R) -> R {
        self.steps.begun += 1;
        self.rec.set_steps(self.steps);
        let before: BTreeSet<u64> = self.s.jobs.keys().copied().collect();
        let r = f(&mut self.s, self.conn);
        self.history.push(view(&self.s));
        super::sessions::assert_reservations_agree(&self.s);
        super::tests::assert_groups_agree(&self.s);
        self.mirror();
        // Only the schedule puts into its tube: by `fire`, or by a tick
        // whose clock passed its time.
        let last_fire = self.s.schedules.get("app", "tick").and_then(|e| e.last_fire);
        for job in self.s.jobs.values() {
            if !before.contains(&job.id) && &*job.tube_name == "ticks" {
                let tick = last_fire.expect("a tick's job came with its stamp");
                self.fired.insert(job.id, ("app".into(), "tick".into(), tick));
            }
        }
        r
    }

    fn send(&mut self, line: &str, body: Option<&[u8]>) -> Response {
        let cmd = protocol::parse_line(line.as_bytes()).unwrap_or_else(|r| panic!("{line}: {r:?}"));
        let body = body.map(<[u8]>::to_vec);
        self.step(|s, c| s.handle_command(c, cmd, body))
    }

    fn cmd(&mut self, line: &str) -> Response {
        self.send(line, None)
    }

    fn put(&mut self, pri: u32, delay: u32, tags: &str, body: &[u8]) -> Response {
        let before = self.joined();
        let resp = self.send(
            &format!("put {pri} {delay} 600 {} {tags}", body.len()),
            Some(body),
        );
        self.joins += (self.joined() > before) as u32;
        resp
    }

    /// How many groups jobs are in besides their first.
    fn joined(&self) -> usize {
        self.s
            .jobs
            .values()
            .map(|j| j.joined_groups().count())
            .sum()
    }

    /// End a group commit: in strict mode, the fsync its answers wait for.
    fn commit(&mut self) {
        if self.mode.strict {
            self.sync();
        }
    }

    /// fsync: every step so far is durable once it returns. One that fails
    /// drops the WAL, and nothing after is.
    fn sync(&mut self) {
        let synced = self.s.sync_wal();
        assert!(synced || self.faults != Faults::None, "the WAL failed");
        if synced && self.s.wal.is_some() {
            self.steps.durable = self.steps.begun;
            self.rec.set_steps(self.steps);
        }
        self.mirror();
    }

    /// Make some of TOAST's next writes or fsyncs fail, as a disk that's
    /// full or failing would.
    fn fault(&mut self, rng: &mut Rng) {
        let bs = Arc::clone(self.s.body_store.as_ref().unwrap());
        self.failed += bs.faults_injected();
        bs.inject_faults(crate::body_store::Faults {
            writes: self.faults == Faults::Writes,
            fsyncs: self.faults == Faults::Fsyncs,
            after: rng.below(4) as u32,
            failures: Some(1 + rng.below(3) as u32),
            seed: rng.next(),
            ..Default::default()
        });
    }

    /// The engine's tick and what its loop does after it. Relaxed mode's
    /// timed fsync is left to `sync`, where the workload calls it.
    fn tick(&mut self) {
        // The engine ends a group commit before it ticks.
        self.commit();
        self.step(|s, _| {
            s.tick();
            if let Some(wal) = s.wal.as_mut() {
                wal.note_toast_progress();
            }
        });
        self.commit();
    }

    /// A pass of the TOAST compaction task. It runs beside the engine, so
    /// between any two of its steps, group commits included.
    fn compact_toast(&mut self) {
        let faults = self.faults;
        self.step(|s, _| {
            let bs = Arc::clone(s.body_store.as_ref().unwrap());
            for _ in 0..16 {
                let Some(seq) =
                    bs.compaction_candidate(crate::body_store::COMPACTION_LIVE_RATIO_THRESHOLD)
                else {
                    break;
                };
                // The compaction task logs a failure and tries again later.
                if let Err(e) = bs.compact_segment(seq) {
                    assert!(faults != Faults::None, "{e}");
                    break;
                }
            }
        });
    }

    /// Fire the schedule's next tick, as the engine's tick does when the
    /// clock reaches it. Each is a minute on: the engine takes a stamp more
    /// than an hour ahead of its clock for a clock that was wrong, and
    /// resets it.
    fn fire(&mut self) {
        let entry = self.s.schedules.get("app", "tick").unwrap();
        let Some(t) = entry.next_fire else { return };
        let wal = self.s.wal.is_some();
        self.step(|s, _| s.fire_due_schedules(t));
        // A fire whose stamp couldn't be synced puts nothing and keeps the
        // last stamp, but the stamp's record may be on disk: then a start
        // takes the tick as fired, losing it, as a crash after the sync would.
        if wal && self.s.wal.is_none() {
            let item = Item::LastFire("app".into(), "tick".into());
            self.history.last_mut().unwrap().insert(item, t.to_string());
        }
        self.commit();
    }

    /// The worker connects again, in one of two sessions or in none, after
    /// its connection dropped, or it quit, or with it still open.
    fn reconnect(&mut self, rng: &mut Rng) {
        let old = self.conn;
        let how = rng.below(4);
        if how != 0 {
            self.step(|s, _| {
                if how == 1 {
                    s.end_session(old);
                }
                s.unregister_conn(old);
            });
        }
        self.conn = old + 1;
        register(&mut self.s, self.conn);
        if rng.below(4) != 0 {
            let reply = self.cmd(&format!("session s{}", rng.below(2)));
            assert!(matches!(reply, Response::Session { .. }), "{reply:?}");
            self.resumed += (reply == Response::Session { resumed: true }) as u32;
        }
        if how == 0 {
            self.step(|s, _| s.unregister_conn(old));
        }
        self.cmd("watch other");
    }

    /// The time runs out of every job held for a session with no connection.
    fn expire_detached(&mut self) {
        self.step(|s, _| {
            for conn in s.conns.values_mut().filter(|c| c.detached) {
                conn.min_deadline = None;
                for id in &conn.reserved_jobs {
                    s.jobs.get_mut(id).unwrap().deadline_at = Some(Instant::now());
                }
            }
            s.tick();
        });
        self.commit();
    }

    /// A job to act on, if there is one in `state`.
    fn pick(&self, rng: &mut Rng, state: Option<JobState>) -> Option<u64> {
        let ids: Vec<u64> = {
            let mut ids: Vec<u64> = self
                .s
                .jobs
                .values()
                .filter(|j| state.is_none_or(|st| j.state == st))
                .map(|j| j.id)
                .collect();
            ids.sort();
            ids
        };
        (!ids.is_empty()).then(|| ids[rng.below(ids.len())])
    }
}

/// A body of `len` bytes, different for each `n`.
fn body(n: usize, len: usize) -> Vec<u8> {
    (0..len).map(|i| b'a' + ((n * 7 + i) % 26) as u8).collect()
}

/// A mix of what a server sees, drawn from `rng`: puts with small bodies
/// (in the WAL) and large ones (in TOAST), `idp:` keys with cooldowns and
/// ones held `until-reserved`, whose duplicates join groups, delays, `con:`
/// keys and batches; reserves, releases, buries, kicks and
/// deletes; schedule fires, settings, ticks, and passes of TOAST
/// compaction. In strict mode commands are answered in group commits of one
/// to three; in relaxed mode the timed fsync comes every few steps. The
/// worker drops its connection, quits and reconnects, in sessions and out.
pub(super) fn workload(d: &mut Driver, rng: &mut Rng, steps: usize) {
    // Hold a job in a session from the start, so every run has one.
    d.cmd("session s0");
    d.cmd("watch other");
    d.put(0, 0, "", &body(0, 50));
    d.cmd("reserve-with-timeout 0");
    d.cmd("schedule-begin app");
    d.send("schedule-put tick ticks 0 0 600 4 every 60s", Some(b"tick"));
    d.cmd("schedule-commit");
    d.commit();

    let mut n = 0;
    // A server exits when its WAL fails (`ServerState::fail_wal`): a crash
    // there, and nothing after.
    while d.steps.begun < steps && d.s.wal.is_some() {
        n += 1;
        // Its own draw, so a run without faults keeps its sequence. A failed
        // fsync stops TOAST and then the WAL for the rest of the run, so
        // those come in its second half, after a history to lose.
        if d.faults != Faults::None
            && rng.below(8) == 0
            && (d.faults == Faults::Writes || d.steps.begun >= steps / 2)
        {
            d.fault(rng);
        }
        match rng.below(100) {
            0..=14 => {
                d.put(rng.below(3) as u32, 0, "", &body(n, 5 + rng.below(200)));
            }
            15..=29 => {
                d.put(rng.below(3) as u32, 0, "", &body(n, 300 + rng.below(700)));
            }
            30..=36 => {
                // Twice, in two groups, so one job is in both.
                let key = match rng.below(9) {
                    n @ 0..=5 => format!("idp:key{n}:3600"),
                    n => format!("idp:key{n}:until-reserved"),
                };
                let len = if rng.below(2) == 0 { 40 } else { 400 };
                for group in [n % 5, (n + 1) % 5] {
                    d.put(1, 0, &format!("{key} grp:g{group}"), &body(n, len));
                }
            }
            37..=39 => {
                d.put(0, 3600, "", &body(n, 350));
            }
            40..=42 => {
                d.put(0, 0, &format!("con:{CON_KEY}:3"), &body(n, 320));
            }
            43..=45 => {
                let jobs = (0..2 + rng.below(3))
                    .map(|i| BatchJob {
                        pri: 0,
                        delay: 0,
                        ttr: 600,
                        tube: None,
                        ext: JobExt::default(),
                        body: body(n + i, if i % 2 == 0 { 30 } else { 600 }),
                    })
                    .collect::<Vec<_>>();
                let cmd = Command::PutBatch {
                    count: jobs.len() as u32,
                    bytes: 0,
                    jobs,
                };
                d.step(|s, c| s.handle_command(c, cmd, None));
            }
            46..=57 => {
                if let Response::Reserved { id, .. } = d.cmd("reserve-with-timeout 0") {
                    match rng.below(8) {
                        0..=2 => {
                            d.cmd(&format!("delete {id}"));
                        }
                        3 => {
                            let delay = if rng.below(2) == 0 { 0 } else { 3600 };
                            d.cmd(&format!("release {id} 1 {delay}"));
                        }
                        4 => {
                            d.cmd(&format!("bury {id} 2 reason=Err::N{id}"));
                        }
                        _ => {}
                    }
                }
            }
            58..=67 => {
                if let Some(id) = d.pick(rng, None) {
                    d.cmd(&format!("delete {id}"));
                }
            }
            68..=69 => {
                d.cmd("kick 2");
            }
            70..=71 => {
                if let Some(id) = d.pick(rng, Some(JobState::Buried)) {
                    d.cmd(&format!("kick-job {id}"));
                }
            }
            72 => {
                d.cmd("flush-buried default");
            }
            73..=75 => d.fire(),
            76..=77 => {
                d.cmd(&format!("con-set {CON_KEY} limit={}", 1 + rng.below(4)));
            }
            78 => {
                d.cmd(&format!("pause-tube other {}", 3600 * rng.below(2)));
            }
            79..=80 => {
                let tube = if rng.below(2) == 0 { "default" } else { "other" };
                d.cmd(&format!("use {tube}"));
            }
            81..=87 => d.tick(),
            88..=91 => d.reconnect(rng),
            92 => d.expire_detached(),
            93..=95 => {
                // A job that fails, and whose key is put again: that kicks
                // it, at the put's priority and after its delay, and into
                // the put's group. Half of them get a new body first, as one
                // whose own can't be read does from the put. That's a record
                // of its own, so it's a step of its own here.
                let key = format!("idp:again{n}:3600 grp:g{}", n % 5);
                let len = if rng.below(2) == 0 { 40 } else { 400 };
                let delay = 3600 * rng.below(2) as u32;
                if let Response::Inserted(id) = d.put(1, 0, &key, &body(n, len)) {
                    d.cmd(&format!("reserve-job {id}"));
                    d.cmd(&format!("bury {id} 2 reason=Err::N{id}"));
                    if n % 2 == 0 {
                        let new = body(n + 1, if n % 4 == 0 { 50 } else { 500 });
                        let refused = d.step(|s, _| s.replace_body(id, Some(new), None));
                        d.replaced += refused.is_none() as u32;
                    }
                    let again = format!("idp:again{n}:3600 grp:again");
                    let again = d.put(0, delay, &again, &body(n, len + 1));
                    assert_eq!(again, Response::InsertedDup(id, KICKED, Some(0)));
                }
            }
            _ => d.compact_toast(),
        }
        if d.mode.strict {
            if rng.below(3) != 0 {
                d.commit();
            }
        } else if rng.below(5) == 0 {
            d.sync();
        }
    }
    d.rec.point("the end");
    if let Some(bs) = d.s.body_store.as_ref() {
        d.failed += bs.faults_injected();
    }
}

/// What a start on an image found.
struct Recovered {
    view: View,
    missing_bodies: u64,
    /// What the start changed on disk, for a crash during it to be tried.
    changed_disk: bool,
    /// The changes it made that lost data, as `tuber check` reports them.
    lost: Vec<String>,
}

/// What's wrong, by kind, so a report can show one of each.
type Failure = (&'static str, String);

/// Start on `image`, then again, as a restart after the first would.
fn recover(image: &Image, mode: Mode) -> Result<Recovered, Failure> {
    let dir = tempfile::tempdir().unwrap();
    image.write_to(dir.path());
    if let Some(older) = older_segment_ending_in_zeros(dir.path()) {
        return Err(("an older segment ends in zeros", older));
    }
    let s = open(dir.path(), mode).map_err(|e| ("the start was refused", e.to_string()))?;
    // What a standby would be sent: of the segments the start found, all of
    // each and no more. The last is the one it created.
    if let Some((_, found)) = s.wal.as_ref().unwrap().durable_segments().split_last() {
        for segment in found {
            let path = dir.path().join(format!("binlog.{:06}", segment.seq));
            let len = fs::metadata(&path).unwrap().len();
            if len != segment.len {
                let what = format!("{}: {len} bytes, and says {}", path.display(), segment.len);
                return Err(("a manifest has a segment's length wrong", what));
            }
        }
    }
    let changes: Vec<&crate::wal::StartupChange> = (s.wal.iter())
        .flat_map(|w| w.startup_changes())
        .chain(s.body_store.iter().flat_map(|b| b.startup_changes()))
        .collect();
    let recovered = Recovered {
        view: view(&s),
        missing_bodies: s.stats.recovered_missing_bodies,
        changed_disk: !changes.is_empty(),
        lost: changes.iter().filter(|c| c.lost).map(|c| c.to_string()).collect(),
    };
    super::sessions::assert_reservations_agree(&s);
    super::tests::assert_idp_keys_name_their_jobs(&s);
    super::tests::assert_groups_agree(&s);
    drop(s);
    let again =
        open(dir.path(), mode).map_err(|e| ("a restart after it was refused", e.to_string()))?;
    if view(&again) != recovered.view {
        return Err((
            "a restart after it found something else",
            diff(&recovered.view, &view(&again)),
        ));
    }
    Ok(recovered)
}

/// A WAL or TOAST segment that isn't the newest of its kind and ends in zeros.
/// This version calls that damage and so do older ones, which would refuse to
/// start.
fn older_segment_ending_in_zeros(dir: &Path) -> Option<String> {
    let older = |dir: &Path, unused: fn(&[u8]) -> Option<usize>| {
        // TOAST's folder may not have survived.
        let mut segments: Vec<PathBuf> = (fs::read_dir(dir).into_iter().flatten())
            .map(|e| e.unwrap().path())
            .filter(|p| {
                p.extension()
                    .is_some_and(|n| n.to_str().unwrap().parse::<u64>().is_ok())
            })
            .collect();
        segments.sort();
        segments.pop();
        (segments.into_iter())
            .find(|p| unused(&fs::read(p).unwrap()).is_some())
            .map(|p| p.display().to_string())
    };
    older(dir, crate::wal::unused_zeros)
        .or_else(|| older(&dir.join("toast"), crate::body_store::unused_zeros))
}

pub(super) fn diff(a: &View, b: &View) -> String {
    let keys: BTreeSet<&Item> = a.keys().chain(b.keys()).collect();
    let mut out = String::new();
    for k in keys {
        if a.get(k) != b.get(k) {
            out.push_str(&format!("  {k:?}: {:?} then {:?}\n", a.get(k), b.get(k)));
        }
    }
    out
}

/// What's wrong with what a start found after a crash in `steps`: the first
/// of each kind, none if it's what it may be.
fn judge(
    steps: Steps,
    got: &Recovered,
    history: &[View],
    fired: &BTreeMap<u64, (String, String, jiff::Timestamp)>,
) -> Vec<Failure> {
    let mut failures = Vec::new();
    if got.missing_bodies > 0 {
        failures.push((
            "a job was missing its body",
            format!("{} jobs were missing their bodies", got.missing_bodies),
        ));
    }
    if !got.lost.is_empty() {
        failures.push(("the start said data was lost", got.lost.join("\n")));
    }
    let (lo, hi) = (steps.durable, steps.begun);
    let items: BTreeSet<&Item> = history[lo..=hi]
        .iter()
        .flat_map(|v| v.keys())
        .chain(got.view.keys())
        .collect();
    // For each item, the steps that left it as found.
    let mut matches: Vec<(&Item, Vec<usize>)> = Vec::new();
    let mut unexplained = String::new();
    for item in items {
        let found = got.view.get(item);
        let ks: Vec<usize> = (lo..=hi).filter(|&k| history[k].get(item) == found).collect();
        if ks.is_empty() {
            let left: BTreeSet<Option<&String>> =
                (lo..=hi).map(|k| history[k].get(item)).collect();
            unexplained.push_str(&format!(
                "  {item:?} is {found:?}, but steps {lo} to {hi} left it as one of {left:?}\n"
            ));
        } else {
            matches.push((item, ks));
        }
    }
    if !unexplained.is_empty() {
        failures.push(("something is as no step left it", unexplained));
    }
    let consistent = (lo..=hi).any(|c| {
        matches
            .iter()
            .all(|(_, ks)| ks.contains(&c) || (c > lo && ks.contains(&(c - 1))))
    });
    if !consistent {
        let mut out = format!("not as any one step from {lo} to {hi} left it:\n");
        for (item, ks) in &matches {
            if ks.len() < hi - lo + 1 {
                out.push_str(&format!("  {item:?} as steps {ks:?} left it\n"));
            }
        }
        failures.push(("a crash lost a step but kept a later one", out));
    }
    for (id, (owner, name, tick)) in fired {
        if !got.view.contains_key(&Item::Job(*id)) {
            continue;
        }
        let stamp = got
            .view
            .get(&Item::LastFire(owner.clone(), name.clone()))
            .and_then(|t| t.parse::<jiff::Timestamp>().ok());
        if stamp.is_none_or(|s| s < *tick) {
            failures.push((
                "a tick would fire again",
                format!("job {id}, put by the tick at {tick}, is there but the last fire is {stamp:?}"),
            ));
            break;
        }
    }
    failures
}

pub(crate) fn env(name: &str, default: u64) -> u64 {
    std::env::var(name).ok().and_then(|v| v.parse().ok()).unwrap_or(default)
}

/// Run the workload, then start on what a crash at each of its points could
/// leave, and on what a crash during some of those starts could.
fn crash_test(mode: Mode, faults: Faults) {
    let seed = env("TUBER_CRASH_SEED", 14);
    let steps = env("TUBER_CRASH_STEPS", 160) as usize;
    let per_point = env("TUBER_CRASH_IMAGES", 6) as usize;
    let mut rng = Rng::new(seed);
    let _fast = crate::crash_sim::skip_fsyncs();

    let dir = tempfile::tempdir().unwrap();
    let mut d = Driver::start(dir.path(), mode, faults);
    workload(&mut d, &mut rng, steps);
    let Driver {
        s,
        rec,
        history,
        fired,
        failed,
        resumed,
        joins,
        replaced,
        mirrored,
        ..
    } = d;
    assert!(
        failed > 0 || faults == Faults::None,
        "no TOAST operation failed"
    );
    assert!(joins > 0, "no duplicate put joined a group");
    assert!(replaced > 0, "no job was given a new body");
    let points: Vec<CrashPoint> = rec.finish();
    drop(s);

    let mut tried: HashMap<u64, Result<Recovered, Failure>> = HashMap::new();
    // By kind: how many, and the first.
    let mut failures: BTreeMap<&'static str, (usize, String)> = BTreeMap::new();
    let mut fail = |(kind, detail): Failure, at: String, image: &Image| {
        let entry = failures.entry(kind).or_insert((0, String::new()));
        if entry.0 == 0 {
            entry.1 = format!("{kind}: {at}\n{detail}\nthe image:\n{}", image.describe());
            if let Ok(keep) = std::env::var("TUBER_CRASH_KEEP") {
                let dir = Path::new(&keep).join(kind.replace(' ', "-"));
                let _ = fs::remove_dir_all(&dir);
                image.write_to(&dir);
                entry.1.push_str(&format!("kept in {}\n", dir.display()));
            }
        }
        entry.0 += 1;
    };
    let mut images_tried = 0;
    let mut to_crash_again: Vec<(Steps, Image)> = Vec::new();
    for point in &points {
        for image in point.images(per_point, &mut rng) {
            images_tried += 1;
            let got = tried
                .entry(image.key())
                .or_insert_with(|| recover(&image, mode));
            let verdict = match got {
                Ok(got) => judge(point.steps, got, &history, &fired),
                Err(failure) => vec![failure.clone()],
            };
            let at = format!(
                "a crash at {:?} in steps {}..={}",
                point.what, point.steps.durable, point.steps.begun
            );
            if verdict.is_empty() && got.as_ref().is_ok_and(|g| g.changed_disk) {
                to_crash_again.push((point.steps, image.clone()));
            }
            for failure in verdict {
                fail(failure, at.clone(), &image);
            }
        }
    }

    // What a standby held at each manifest: a start there finds what a crash
    // could have left, and cuts nothing.
    for (steps, image) in &mirrored {
        let got = tried
            .entry(image.key())
            .or_insert_with(|| recover(image, mode));
        let mut verdict = match got {
            Ok(got) => judge(*steps, got, &history, &fired),
            Err(failure) => vec![failure.clone()],
        };
        if got.as_ref().is_ok_and(|g| g.changed_disk) {
            verdict.push(("a start on a manifest changed the disk", String::new()));
        }
        let at = format!("a manifest in steps {}..={}", steps.durable, steps.begun);
        for failure in verdict {
            fail(failure, at.clone(), image);
        }
    }

    // A crash during a start that changed something on disk: the start after
    // it must find the same.
    let mut again_tried = 0;
    let budget = env("TUBER_CRASH_AGAIN", 40) as usize;
    let stride = (to_crash_again.len() / budget.max(1)).max(1);
    for (steps, image) in to_crash_again.iter().step_by(stride).take(budget) {
        let dir = tempfile::tempdir().unwrap();
        image.write_to(dir.path());
        let rec = Recorder::start(dir.path());
        rec.set_steps(*steps);
        let s = open(dir.path(), mode).unwrap();
        drop(s);
        rec.point("the end of the start");
        for point in rec.finish() {
            for image in point.images(per_point, &mut rng) {
                again_tried += 1;
                let verdict = match recover(&image, mode) {
                    Ok(got) => judge(*steps, &got, &history, &fired),
                    Err(failure) => vec![failure],
                };
                for failure in verdict {
                    fail(
                        failure,
                        format!(
                            "a crash during a start, at {:?}, after one in steps {}..={}",
                            point.what, steps.durable, steps.begun
                        ),
                        &image,
                    );
                }
            }
        }
    }

    // Starts that found a job held for a session.
    let held = (tried.values().flatten())
        .filter(|got| got.view.values().any(|job| job.contains(" reserved by ")))
        .count();
    assert!(held > 0, "no start found a job held for a session");
    eprintln!(
        "crash test ({}{}): {} steps, {} points, {} images ({} distinct), {} starts that \
         changed the disk, {} images of a crash during one, {} manifests, {resumed} sessions \
         resumed, {held} starts with a job held for one, {joins} duplicates joined a group, {replaced} jobs given a new body",
        mode,
        match faults {
            Faults::None => String::new(),
            Faults::Writes => format!(", {failed} failed TOAST writes"),
            Faults::Fsyncs => format!(", {failed} failed TOAST fsyncs"),
        },
        history.len() - 1,
        points.len(),
        images_tried,
        tried.len(),
        to_crash_again.len(),
        again_tried,
        mirrored.len(),
    );
    if !failures.is_empty() {
        let total: usize = failures.values().map(|(n, _)| n).sum();
        let mut report = format!(
            "{total} of {} crash images failed (seed {seed}), the first of each kind:\n",
            images_tried + again_tried
        );
        for (n, first) in failures.values() {
            report.push_str(&format!("\n({n} like this) {first}"));
        }
        panic!("{report}");
    }
}

/// Put a job with its body in TOAST, as a client would, and sync it: in strict
/// mode it would be answered now.
pub(super) fn put_synced(s: &mut ServerState) {
    let conn = register(s, 1);
    let put = protocol::parse_line(b"put 0 0 600 700").unwrap();
    let reply = s.handle_command(conn, put, Some(vec![b'z'; 700]));
    assert!(matches!(reply, Response::Inserted(_)), "{reply:?}");
    assert!(s.sync_wal());
}

/// The server killed, started again, and then a power cut. The kernel had all
/// that the killed one wrote, so the next start goes by it, the power cut can
/// still lose what wasn't fsynced, and the start must have seen to that before
/// it answers anyone.
fn kill_test(mode: Mode) {
    let seed = env("TUBER_CRASH_SEED", 14);
    let steps = env("TUBER_CRASH_STEPS", 160) as usize;
    let mut rng = Rng::new(seed);
    let _fast = crate::crash_sim::skip_fsyncs();
    let dir = tempfile::tempdir().unwrap();
    let mut d = Driver::start(dir.path(), mode, Faults::None);
    workload(&mut d, &mut rng, steps);
    let Driver { s, rec, .. } = d;
    let points = rec.finish();
    drop(s);

    let mut tried = 0;
    let stride = (points.len() / env("TUBER_CRASH_KILLS", 40).max(1) as usize).max(1);
    for point in points.iter().step_by(stride) {
        let dir = tempfile::tempdir().unwrap();
        let rec = Recorder::after_kill(dir.path(), point);
        let mut s = open(dir.path(), mode).unwrap();
        let found = view(&s);
        rec.set_steps(Steps {
            durable: 0,
            begun: 1,
        });
        put_synced(&mut s);
        let answered = view(&s);
        assert_eq!(answered.len(), found.len() + 1);
        rec.set_steps(Steps {
            durable: 1,
            begun: 1,
        });
        rec.point("the job is synced");
        drop(s);
        for cut in rec.finish() {
            for image in cut.images(4, &mut rng) {
                tried += 1;
                let at = || {
                    format!(
                        "killed at {:?}, started again, then a power cut at {:?} (seed {seed})",
                        point.what, cut.what
                    )
                };
                let got = recover(&image, mode).unwrap_or_else(|(kind, detail)| {
                    panic!(
                        "{}: {kind}\n{detail}\nthe image:\n{}",
                        at(),
                        image.describe()
                    )
                });
                // Before the answer, what the killed server hadn't synced may
                // go still, as the last test has it.
                if cut.steps.durable == 1 && got.view != answered {
                    panic!(
                        "{}: it found something else:\n{}\nthe image:\n{}",
                        at(),
                        diff(&answered, &got.view),
                        image.describe()
                    );
                }
            }
        }
    }
    eprintln!("kill test ({}): {tried} images of a power cut", mode);
}

/// The WAL version that isn't the default, which the same tests run on too.
pub(crate) const OTHER_FORMAT: u32 = if crate::wal::WAL_VERSION == 10 {
    11
} else {
    10
};

#[test]
fn a_power_cut_after_a_kill_and_a_restart_loses_nothing_answered_in_strict_mode() {
    kill_test(Mode::STRICT);
    kill_test(Mode::STRICT.writing(OTHER_FORMAT));
}

#[test]
fn a_power_cut_after_a_kill_and_a_restart_loses_nothing_synced_in_relaxed_mode() {
    kill_test(Mode::RELAXED);
    kill_test(Mode::RELAXED.writing(OTHER_FORMAT));
}

#[test]
fn a_crash_in_strict_mode_keeps_every_answered_write() {
    crash_test(Mode::STRICT, Faults::None);
}

#[test]
fn a_crash_in_relaxed_mode_keeps_every_synced_write() {
    crash_test(Mode::RELAXED, Faults::None);
}

#[test]
fn a_crash_in_strict_mode_keeps_every_answered_write_in_the_other_wal_format() {
    crash_test(Mode::STRICT.writing(OTHER_FORMAT), Faults::None);
}

#[test]
fn a_crash_in_relaxed_mode_keeps_every_synced_write_in_the_other_wal_format() {
    crash_test(Mode::RELAXED.writing(OTHER_FORMAT), Faults::None);
}

// The runs with faults alternate formats between them, rather than doubling.

#[test]
fn failing_toast_writes_in_strict_mode_lose_no_answered_write() {
    crash_test(Mode::STRICT, Faults::Writes);
}

#[test]
fn failing_toast_writes_in_relaxed_mode_lose_no_synced_write() {
    crash_test(Mode::RELAXED.writing(OTHER_FORMAT), Faults::Writes);
}

#[test]
fn failing_toast_fsyncs_in_strict_mode_lose_no_answered_write() {
    crash_test(Mode::STRICT.writing(OTHER_FORMAT), Faults::Fsyncs);
}

#[test]
fn failing_toast_fsyncs_in_relaxed_mode_lose_no_synced_write() {
    crash_test(Mode::RELAXED, Faults::Fsyncs);
}

/// Whether TOAST's newest segment in `dir` ends in unused zeros.
fn toast_ends_in_zeros(dir: &Path) -> bool {
    let toast = dir.join("toast");
    let seq = *(crate::body_store::list_segment_seqs(&toast).unwrap())
        .last()
        .unwrap();
    let bytes = fs::read(crate::body_store::segment_path(&toast, seq)).unwrap();
    crate::body_store::unused_zeros(&bytes).is_some()
}

#[test]
fn toast_has_zeros_ahead_in_strict_mode_until_a_clean_stop() {
    for mode in [Mode::STRICT, Mode::RELAXED] {
        let dir = tempfile::tempdir().unwrap();
        let mut s = open(dir.path(), mode).unwrap();
        put_synced(&mut s);
        assert_eq!(toast_ends_in_zeros(dir.path()), mode.strict, "{mode}");
        s.wal.as_mut().unwrap().flush_and_sync();
        assert!(!toast_ends_in_zeros(dir.path()), "{mode}");
    }
}

#[test]
fn a_first_body_with_a_hole_no_sync_covered_is_not_a_job() {
    // The WAL's buffer can reach the file before the first sync, so before
    // there's a recovery point, with a record naming a body only partly there.
    let dir = tempfile::tempdir().unwrap();
    let mut s = open(dir.path(), Mode::STRICT).unwrap();
    let conn = register(&mut s, 1);
    let put = protocol::parse_line(b"put 0 0 600 700").unwrap();
    s.handle_command(conn, put, Some(vec![b'z'; 700]));
    s.wal.as_mut().unwrap().maintain();
    let image = tempfile::tempdir().unwrap();
    fs::create_dir(image.path().join("toast")).unwrap();
    for name in ["binlog.000001", "toast/body.000000"] {
        fs::copy(dir.path().join(name), image.path().join(name)).unwrap();
    }
    let segment = image.path().join("toast/body.000000");
    let mut bytes = fs::read(&segment).unwrap();
    bytes[512..700].fill(0);
    fs::write(&segment, bytes).unwrap();

    let s = open(image.path(), Mode::STRICT).unwrap();
    assert!(s.jobs.is_empty());
    assert_eq!(s.stats.recovered_missing_bodies, 0);
}
