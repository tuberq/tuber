//! Real crashes (#14, part 3): the `tuber` binary, killed with SIGKILL while
//! clients put and work jobs, then started again on what it left.
//!
//! `src/server/crash_tests.rs` models what a crash could leave and starts on
//! each image in-process. These tests back the model up with the real thing,
//! a process crash: what the server had written to its files stays (the page
//! cache outlives it), and what it held only in memory, the WAL's write
//! buffer among it, goes. Each round kills the server at a random moment, and
//! now and then kills the start that follows too, then checks:
//!
//! - **What was acknowledged is there.** With `--sync-interval 0` (strict)
//!   every put, delete, bury, release and kick that was answered survives. In
//!   the default interval mode, everything answered `RELAXED_MARGIN` before
//!   the kill does.
//! - **A crash loses the last steps, not ones between.** A job ends as some
//!   prefix of what was done to it left it, one that keeps everything that
//!   had to survive. A lost put takes every later put with it.
//! - **Nothing else turns up.** No job no one put, and every body is the one
//!   put. An `idp:` key names its job, or after a delete its cooldown.
//! - **No id is given twice** to jobs a client was told about.
//! - **A session's jobs wait for its worker** (#53). One of the workers is in
//!   a session, and reconnects to the same one in each round: what it held is
//!   still reserved, and no other worker gets it. The other worker's go back.
//! - **A crash needs no repair.** `tuber check` says the directory opens
//!   cleanly, and the server starts on it without `--wal-skip-corrupt`.
//!
//! The rounds share one directory, so each starts on what the crashes before
//! it left. `TUBER_KILL_SEED` and `TUBER_KILL_ROUNDS` make a different or
//! longer run. The kills land in real time, so a seed doesn't repeat a run
//! exactly; a failure prints what it needs.
#![cfg(unix)]

use std::collections::HashMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};

/// In interval mode, what was answered this long before the kill must have
/// survived it. The README promises a crash loses up to one interval (100
/// ms); what a kill lost here was answered at most 40 ms before it. The
/// rest is room for a loaded machine.
const RELAXED_MARGIN: Duration = Duration::from_millis(500);

/// The longest a round's clients run before the kill.
const MAX_RUN_MS: u64 = 2500;

const WORKERS: usize = 2;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_was_acknowledged_survives_a_kill_in_strict_mode() {
    run(true, None).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_kill_loses_only_the_last_steps_in_interval_mode() {
    run(false, None).await;
}

/// With every start given `--wal-format 11`, which isn't the default yet.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_was_acknowledged_survives_a_kill_in_strict_mode_in_wal_v11() {
    run(true, Some(11)).await;
}

/// `format` is the `--wal-format` each start is given, if one is.
async fn run(strict: bool, format: Option<u32>) {
    let seed = env_u64("TUBER_KILL_SEED").unwrap_or(14);
    let rounds = env_u64("TUBER_KILL_ROUNDS").unwrap_or(5);
    let mode = if strict { "strict" } else { "interval" };
    let wal = format.map_or(String::new(), |v| format!(", WAL v{v}"));
    eprintln!("{mode} mode{wal}, seed {seed}, {rounds} rounds");
    // Strict mode answers a put only after an fsync; more producers make
    // more of them share one.
    let producers = if strict { 6 } else { 3 };

    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("wal");
    let mut rng = Rng::new(seed);
    let mut jobs: HashMap<u64, Job> = HashMap::new();
    // No new job may get an id at or below this: one a client was told
    // about, or that survived a crash.
    let mut floor = 0;
    // The highest id any client was given or a check found. A job put and
    // deleted just before a kill can be kept, and leave no trace in `jobs`,
    // but the server's next id goes on from it.
    let mut seen = 0;
    let mut server = start(&dir, strict, format).await;
    // How many jobs the starts found held for the session.
    let mut kept = 0;

    for round in 0..rounds {
        let found = |want: State| {
            let mut ids: Vec<u64> = (jobs.iter())
                .filter(|(_, job)| job.origin.is_some_and(|s| s.op.state() == want))
                .map(|(id, _)| *id)
                .collect();
            ids.sort_unstable();
            ids
        };
        let (buried, held) = (found(State::Buried), found(State::Reserved));
        kept += held.len();
        let shared = Arc::new(Mutex::new(std::mem::take(&mut jobs)));

        let port = server.port;
        let mut clients = Vec::new();
        for p in 0..producers {
            let rng = Rng::new(rng.below(u64::MAX));
            let name = format!("r{round}p{p}");
            clients.push(tokio::spawn(produce(
                port,
                shared.clone(),
                rng,
                name,
                floor,
            )));
        }
        let mut workers = Vec::new();
        for w in 0..WORKERS {
            let rng = Rng::new(rng.below(u64::MAX));
            let mine: Vec<u64> = buried.iter().skip(w).step_by(WORKERS).copied().collect();
            let session = (w == 0).then(|| held.clone());
            workers.push(tokio::spawn(work(port, shared.clone(), rng, mine, session)));
        }

        let ran = Duration::from_millis(10 + rng.below(MAX_RUN_MS));
        tokio::time::sleep(ran).await;
        let kill = Instant::now();
        server.kill().await;
        let mut pending = Pending::default();
        for client in clients {
            pending.puts.extend(finished(client).await);
        }
        for worker in workers {
            pending.reserve |= finished(worker).await;
        }
        let mut jobs_now = Arc::into_inner(shared).unwrap().into_inner().unwrap();

        // Now and then, a crash in the start that follows as well.
        let killed_start = rng.below(3) == 0;
        if killed_start {
            let (mut again, log) = spawn(&dir, strict, format, free_port());
            tokio::time::sleep(Duration::from_millis(rng.below(40))).await;
            match again.try_wait().unwrap() {
                Some(status) => assert!(
                    log.lost_its_port(),
                    "the start after the kill exited {status} by itself:\n{}",
                    log.tail()
                ),
                None => {
                    again.start_kill().unwrap();
                    again.wait().await.unwrap();
                }
            }
        }

        check(&dir, format).await;
        server = start(&dir, strict, format).await;
        if strict {
            // A kill tears no record, and the zeros written ahead of them
            // aren't damage.
            for entry in std::fs::read_dir(&dir).unwrap() {
                let name = entry.unwrap().file_name().into_string().unwrap();
                assert!(
                    !name.contains(".corrupt"),
                    "round {round}: the start kept {name}"
                );
            }
        }
        let found = verify(
            server.port,
            &mut jobs_now,
            kill,
            strict,
            pending,
            floor,
            seen,
        )
        .await;
        eprintln!(
            "round {round}: killed after {} ms{}; {}",
            ran.as_millis(),
            if killed_start {
                ", and the start after it"
            } else {
                ""
            },
            found.summary,
        );
        floor = floor.max(found.floor);
        seen = seen.max(found.seen);
        jobs = jobs_now;
    }
    assert!(
        rounds < 5 || kept > 0,
        "no round found a job held for the session"
    );
    // Every segment is in the version asked for.
    if let Some(format) = format {
        for entry in std::fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            let name = path.file_name().unwrap().to_str().unwrap();
            if name.starts_with("binlog.") && !name.ends_with(".corrupt") {
                let header = std::fs::read(&path).unwrap();
                let version = u32::from_le_bytes(header[4..8].try_into().unwrap());
                assert_eq!(version, format, "{name}");
            }
        }
    }
}

/// What a client returned, once the server it was talking to is gone.
async fn finished<T>(client: tokio::task::JoinHandle<T>) -> T {
    tokio::time::timeout(Duration::from_secs(30), client)
        .await
        .expect("a client still running 30 s after the kill")
        .unwrap_or_else(|e| std::panic::resume_unwind(e.into_panic()))
}

// ---------------------------------------------------------------------------
// What the clients did
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum State {
    Gone,
    Ready,
    /// In the session: a restart puts back any other.
    Reserved,
    Delayed,
    Buried,
}

#[derive(Clone, Copy, Debug)]
enum Op {
    /// What the last check found, which is on disk, so no later crash undoes it.
    Found(State),
    Put {
        delayed: bool,
    },
    /// By the worker in the session.
    Reserve,
    Delete,
    Bury,
    Release {
        delayed: bool,
    },
    Kick,
}

impl Op {
    /// The job's state once this is done to it: each op sets it outright.
    fn state(self) -> State {
        match self {
            Op::Found(state) => state,
            Op::Put { delayed } | Op::Release { delayed } if delayed => State::Delayed,
            Op::Put { .. } | Op::Release { .. } | Op::Kick => State::Ready,
            Op::Reserve => State::Reserved,
            Op::Delete => State::Gone,
            Op::Bury => State::Buried,
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum Ack {
    /// Sent, and the server died without answering.
    None,
    At(Instant),
    /// Found by a check.
    Found,
}

#[derive(Clone, Copy, Debug)]
struct Step {
    op: Op,
    ack: Ack,
}

#[derive(Default, Debug)]
struct Job {
    body: Vec<u8>,
    idp: Option<String>,
    /// Its put, or what the last check found. `None` while only a worker has
    /// seen it: its put was sent and not yet answered.
    origin: Option<Step>,
    /// What workers did to it since.
    steps: Vec<Step>,
}

impl Job {
    /// Every step, its put first.
    fn all(&self) -> Vec<Step> {
        let origin = self.origin.unwrap_or(Step {
            op: Op::Put { delayed: false },
            ack: Ack::None,
        });
        std::iter::once(origin)
            .chain(self.steps.iter().copied())
            .collect()
    }

    fn is_new(&self) -> bool {
        !matches!(
            self.origin,
            Some(Step {
                op: Op::Found(_),
                ..
            })
        )
    }
}

/// How many of `steps` a crash may have kept, and the state each leaves: any
/// prefix that keeps every step that had to survive (`durable`).
fn allowed(steps: &[Step], durable: &dyn Fn(Ack) -> bool) -> Vec<(usize, State)> {
    let from = steps
        .iter()
        .rposition(|s| durable(s.ack))
        .map_or(0, |i| i + 1);
    (from..=steps.len())
        .map(|k| {
            (
                k,
                if k == 0 {
                    State::Gone
                } else {
                    steps[k - 1].op.state()
                },
            )
        })
        .collect()
}

type Shared = Arc<Mutex<HashMap<u64, Job>>>;

/// What the server died without answering.
#[derive(Default)]
struct Pending {
    puts: Vec<PendingPut>,
    /// The session's worker sent a reserve, which may have got a job.
    reserve: bool,
}

/// A put sent when the server died, unanswered.
struct PendingPut {
    body: Vec<u8>,
    delayed: bool,
}

/// Put jobs until the server dies: small bodies, kept in the WAL, and larger
/// ones, kept in TOAST; some delayed, some with an `idp:` key and a cooldown.
/// Returns the put it was waiting on, if any.
async fn produce(
    port: u16,
    jobs: Shared,
    mut rng: Rng,
    name: String,
    floor: u64,
) -> Option<PendingPut> {
    let mut c = Conn::open(port).await.expect("connecting a producer");
    let mut seq = 0u64;
    loop {
        let delayed = rng.below(10) == 0;
        let len = if rng.below(2) == 0 {
            1 + rng.below(200)
        } else {
            300 + rng.below(3000)
        };
        let body = body_for(&format!("{name}-{seq}:"), len as usize);
        let idp = (rng.below(8) == 0).then(|| format!("{name}-{seq}"));
        let tag = idp
            .as_ref()
            .map(|k| format!(" idp:{k}:3600"))
            .unwrap_or_default();
        let delay = if delayed { 3600 } else { 0 };
        let mut cmd = format!(
            "put {} {delay} 600 {}{tag}\r\n",
            rng.below(2000),
            body.len()
        )
        .into_bytes();
        cmd.extend_from_slice(&body);
        cmd.extend_from_slice(b"\r\n");
        let Ok(line) = c.ask(&cmd).await else {
            return Some(PendingPut { body, delayed });
        };
        let at = Instant::now();
        let id = parse_id(&line, "INSERTED ");
        assert!(
            id > floor,
            "{name}: put #{seq} got id {id}, not above {floor}, which a job before it had"
        );
        {
            let mut jobs = jobs.lock().unwrap();
            let job = jobs.entry(id).or_default();
            if job.body.is_empty() {
                job.body = body;
            } else {
                assert!(
                    job.body == body,
                    "job {id}: a worker reserved it with another body"
                );
            }
            job.idp = idp;
            job.origin = Some(Step {
                op: Op::Put { delayed },
                ack: Ack::At(at),
            });
        }
        seq += 1;
        if seq.is_multiple_of(4) {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }
}

/// Reserve jobs until the server dies, and delete, bury or release each;
/// now and then kick one of the buried ones. With a `session`, the jobs it
/// should still hold from the last round, resume it and finish those too, and
/// leave some jobs reserved for a while. True if a reserve in the session was
/// sent and not answered.
async fn work(
    port: u16,
    jobs: Shared,
    mut rng: Rng,
    mut buried: Vec<u64>,
    session: Option<Vec<u64>>,
) -> bool {
    let mut c = Conn::open(port).await.expect("connecting a worker");
    let in_session = session.is_some();
    let mut held = session.unwrap_or_default();
    if in_session {
        let Ok(line) = c.ask(b"session the-worker\r\n").await else {
            return false;
        };
        let known = if held.is_empty() { "new" } else { "resumed" };
        assert_eq!(line, format!("SESSION {known}"), "holding {held:?}");
    }
    loop {
        if !buried.is_empty() && rng.below(10) == 0 {
            let id = buried.swap_remove(rng.below(buried.len() as u64) as usize);
            if !step(
                &mut c,
                &jobs,
                id,
                Op::Kick,
                &format!("kick-job {id}\r\n"),
                "KICKED",
            )
            .await
            {
                return false;
            }
            continue;
        }
        if !held.is_empty() && rng.below(3) == 0 {
            let id = held.swap_remove(rng.below(held.len() as u64) as usize);
            if !finish(&mut c, &jobs, &mut rng, id, &mut buried).await {
                return false;
            }
            continue;
        }
        let Ok(line) = c.ask(b"reserve-with-timeout 0\r\n").await else {
            return in_session;
        };
        let at = Instant::now();
        if line == "TIMED_OUT" {
            tokio::time::sleep(Duration::from_millis(2)).await;
            continue;
        }
        let (id, len) = parse_reserved(&line);
        let Ok(body) = c.data(len).await else {
            return in_session;
        };
        {
            let mut jobs = jobs.lock().unwrap();
            let job = jobs.entry(id).or_default();
            assert!(
                job.all().last().unwrap().op.state() != State::Reserved,
                "job {id}: reserved while the session held it"
            );
            if in_session {
                job.steps.push(Step {
                    op: Op::Reserve,
                    ack: Ack::At(at),
                });
            }
            if job.body.is_empty() {
                job.body = body;
            } else {
                assert!(
                    job.body == body,
                    "job {id}: reserved with a body other than the one put"
                );
            }
        }
        if in_session && held.len() < 20 && rng.below(2) == 0 {
            held.push(id);
        } else if !finish(&mut c, &jobs, &mut rng, id, &mut buried).await {
            return false;
        }
    }
}

/// Delete, bury or release job `id`. False once the server is gone.
async fn finish(
    c: &mut Conn,
    jobs: &Shared,
    rng: &mut Rng,
    id: u64,
    buried: &mut Vec<u64>,
) -> bool {
    let pri = rng.below(2000);
    let (op, cmd, ok) = match rng.below(100) {
        0..55 => (Op::Delete, format!("delete {id}\r\n"), "DELETED"),
        55..75 => (Op::Bury, format!("bury {id} {pri}\r\n"), "BURIED"),
        75..90 => (
            Op::Release { delayed: false },
            format!("release {id} {pri} 0\r\n"),
            "RELEASED",
        ),
        _ => (
            Op::Release { delayed: true },
            format!("release {id} {pri} 3600\r\n"),
            "RELEASED",
        ),
    };
    let alive = step(c, jobs, id, op, &cmd, ok).await;
    if alive && let Op::Bury = op {
        buried.push(id);
    }
    alive
}

/// Note `op` on job `id`, send `cmd`, and note the answer, which must be
/// `ok`. False once the server is gone.
async fn step(c: &mut Conn, jobs: &Shared, id: u64, op: Op, cmd: &str, ok: &str) -> bool {
    let i = {
        let mut jobs = jobs.lock().unwrap();
        let steps = &mut jobs.entry(id).or_default().steps;
        steps.push(Step { op, ack: Ack::None });
        steps.len() - 1
    };
    let Ok(line) = c.ask(cmd.as_bytes()).await else {
        return false;
    };
    let at = Instant::now();
    assert_eq!(line, ok, "job {id}: {cmd:?}");
    jobs.lock().unwrap().get_mut(&id).unwrap().steps[i].ack = Ack::At(at);
    true
}

// ---------------------------------------------------------------------------
// What the restart has
// ---------------------------------------------------------------------------

struct Found {
    /// The highest id a later job mustn't get.
    floor: u64,
    /// The highest id seen, the jobs found among them.
    seen: u64,
    summary: String,
}

/// Check what the server on `port`, just started, holds against `jobs`, and
/// leave `jobs` holding what it found.
async fn verify(
    port: u16,
    jobs: &mut HashMap<u64, Job>,
    kill: Instant,
    strict: bool,
    mut pending: Pending,
    floor: u64,
    seen: u64,
) -> Found {
    let durable = |ack: Ack| match ack {
        Ack::Found => true,
        Ack::None => false,
        Ack::At(at) => strict || at + RELAXED_MARGIN <= kill,
    };
    let mut c = Conn::open(port).await.unwrap();
    let mut ids: Vec<u64> = jobs.keys().copied().collect();
    ids.sort_unstable();
    let states = job_states(&mut c, &ids).await;
    let mut failures = Vec::new();
    let mut fail = |id: u64, job: &Job, what: String| {
        failures.push(format!("job {id}: {what}\n    {}", describe(job, kill)));
    };

    // Each job is in a state some allowed prefix of its steps leaves.
    for (&id, &state) in ids.iter().zip(&states) {
        let job = &jobs[&id];
        let ok = allowed(&job.all(), &durable);
        // The one reserve the session's worker never heard about.
        if state == State::Reserved
            && pending.reserve
            && !ok.iter().any(|&(_, s)| s == state)
            && ok.iter().any(|&(_, s)| s == State::Ready)
        {
            pending.reserve = false;
            continue;
        }
        if !ok.iter().any(|&(_, s)| s == state) {
            fail(
                id,
                job,
                format!("is {state:?}; a crash could leave it {ok:?}"),
            );
        }
    }

    // A lost put takes every later put with it: the WAL holds them in id
    // order, and a crash loses its end.
    let lost_put = |id: &u64, state: &State| {
        let job = &jobs[id];
        *state == State::Gone
            && job.is_new()
            && !job.steps.iter().any(|s| matches!(s.op, Op::Delete))
    };
    let first_lost = ids
        .iter()
        .zip(&states)
        .find(|(id, s)| lost_put(id, s))
        .map(|(id, _)| *id);
    if let Some(first_lost) = first_lost {
        for (&id, &state) in ids.iter().zip(&states) {
            if id > first_lost && jobs[&id].is_new() && state != State::Gone {
                fail(
                    id,
                    &jobs[&id],
                    format!("is {state:?}, though job {first_lost}'s put, before it, was lost"),
                );
            }
        }
    }

    // Each body is the one put.
    let here: Vec<u64> = ids
        .iter()
        .zip(&states)
        .filter(|(_, s)| **s != State::Gone)
        .map(|(id, _)| *id)
        .collect();
    for (id, body) in here.iter().zip(bodies(&mut c, &here).await) {
        let job = &jobs[id];
        if body.as_deref() != Some(&job.body[..]) {
            fail(
                *id,
                job,
                format!(
                    "peek gives a body of {:?} bytes, not the {} put",
                    body.map(|b| b.len()),
                    job.body.len()
                ),
            );
        }
    }

    // Each `idp:` key names its job, or after a delete its cooldown.
    let keyed: Vec<(u64, State)> = ids
        .iter()
        .zip(&states)
        .filter(|(id, _)| jobs[id].idp.is_some())
        .map(|(id, s)| (*id, *s))
        .collect();
    let cmds: Vec<String> = keyed
        .iter()
        .map(|(id, _)| format!("stats-idp default {}\r\n", jobs[id].idp.as_ref().unwrap()))
        .collect();
    for ((id, state), (line, yaml)) in keyed.iter().zip(ask_all(&mut c, &cmds).await) {
        let job = &jobs[id];
        let named = (line != "NOT_FOUND").then(|| {
            (
                field(&yaml, "id").parse::<u64>().unwrap(),
                field(&yaml, "state"),
            )
        });
        let ok = if *state != State::Gone {
            named
                .as_ref()
                .is_some_and(|(n, s)| n == id && *s == state_name(*state))
        } else {
            // Gone because its delete was kept (a cooldown) or its put lost (nothing).
            let prefixes = allowed(&job.all(), &durable);
            let by_delete = prefixes
                .iter()
                .any(|&(k, _)| k > 0 && matches!(job.all()[k - 1].op, Op::Delete));
            let by_loss = prefixes.iter().any(|&(k, _)| k == 0);
            match &named {
                Some((n, s)) => by_delete && n == id && s == "deleted",
                None => by_loss,
            }
        };
        if !ok {
            fail(
                *id,
                job,
                format!("is {state:?}, and stats-idp says {line} {named:?}"),
            );
        }
    }

    // Jobs no one was answered about: only puts that were unanswered.
    let mut unknown = Vec::new();
    let seen = seen.max(floor).max(ids.last().copied().unwrap_or(0));
    let top = seen + pending.puts.len() as u64;
    let probe: Vec<u64> = (floor + 1..=top)
        .filter(|id| !jobs.contains_key(id))
        .collect();
    for (id, body) in probe.iter().zip(bodies(&mut c, &probe).await) {
        let Some(body) = body else { continue };
        match pending.puts.iter().find(|p| p.body == body) {
            Some(p) => unknown.push((*id, body, p.delayed)),
            None => failures.push(format!(
                "job {id}: no one put its body of {} bytes",
                body.len()
            )),
        }
    }
    if let Some(first_lost) = first_lost {
        for (id, ..) in unknown.iter().filter(|u| u.0 > first_lost) {
            failures.push(format!(
                "job {id}: an unanswered put after job {first_lost}'s, which was lost, survived"
            ));
        }
    }
    let unknown_states = job_states(&mut c, &unknown.iter().map(|u| u.0).collect::<Vec<_>>()).await;
    for ((id, _, delayed), state) in unknown.iter().zip(&unknown_states) {
        let put = if *delayed {
            State::Delayed
        } else {
            State::Ready
        };
        if *state == State::Reserved && pending.reserve && put == State::Ready {
            pending.reserve = false;
        } else if *state != put {
            failures.push(format!(
                "job {id}: unanswered put came back {state:?}, not {put:?}"
            ));
        }
    }
    let total = server_total(&mut c).await;
    let counted = here.len() + unknown.len();
    if total != counted {
        failures.push(format!(
            "the server holds {total} jobs, and only {counted} are accounted for"
        ));
    }

    assert!(
        failures.is_empty(),
        "{} problems after the restart (killed at t=0; times in ms):\n{}",
        failures.len(),
        failures
            .iter()
            .take(20)
            .cloned()
            .collect::<Vec<_>>()
            .join("\n"),
    );

    // Tally, then keep what was found.
    let answered = |job: &Job| {
        job.all()
            .iter()
            .filter(|s| matches!(s.ack, Ack::At(_)))
            .count()
    };
    let new_puts = jobs
        .values()
        .filter(|j| j.is_new() && j.origin.is_some())
        .count();
    let steps: usize = jobs.values().map(answered).sum();
    let unanswered = jobs
        .values()
        .map(|j| {
            j.all()
                .iter()
                .filter(|s| matches!(s.ack, Ack::None))
                .count()
        })
        .sum::<usize>();
    // Answered puts lost, and how long before the kill the first was answered.
    let lost: Vec<Duration> = ids
        .iter()
        .zip(&states)
        .filter(|(id, s)| lost_put(id, s))
        .filter_map(|(id, _)| match jobs[id].origin {
            Some(Step {
                ack: Ack::At(at), ..
            }) => Some(kill.saturating_duration_since(at)),
            _ => None,
        })
        .collect();
    let lost = match lost.iter().max() {
        Some(oldest) => format!(
            "{} answered puts lost, the first answered {} ms before the kill",
            lost.len(),
            oldest.as_millis()
        ),
        None => "no answered put lost".to_string(),
    };
    let new_floor = ids
        .iter()
        .zip(&states)
        .filter(|(id, s)| **s != State::Gone || jobs[id].all().iter().any(|st| durable(st.ack)))
        .map(|(id, _)| *id)
        .chain(unknown.iter().map(|u| u.0))
        .max()
        .unwrap_or(0);
    for (id, state) in ids.iter().zip(&states) {
        if *state == State::Gone {
            jobs.remove(id);
        } else {
            let job = jobs.get_mut(id).unwrap();
            job.origin = Some(Step {
                op: Op::Found(*state),
                ack: Ack::Found,
            });
            job.steps.clear();
        }
    }
    for ((id, body, _), state) in unknown.into_iter().zip(unknown_states) {
        jobs.insert(
            id,
            Job {
                body,
                idp: None,
                origin: Some(Step {
                    op: Op::Found(state),
                    ack: Ack::Found,
                }),
                steps: Vec::new(),
            },
        );
    }
    let count = |want: State| {
        jobs.values()
            .filter(|j| j.origin.unwrap().op.state() == want)
            .count()
    };
    Found {
        floor: new_floor,
        seen: seen.max(new_floor),
        summary: format!(
            "{new_puts} puts and {} other steps answered, {unanswered} unanswered, {lost}; \
             now {} ready, {} held for the session, {} delayed, {} buried",
            steps - new_puts,
            count(State::Ready),
            count(State::Reserved),
            count(State::Delayed),
            count(State::Buried),
        ),
    }
}

/// Each job's state, `Gone` for one the server doesn't have.
async fn job_states(c: &mut Conn, ids: &[u64]) -> Vec<State> {
    let cmds: Vec<String> = ids.iter().map(|id| format!("stats-job {id}\r\n")).collect();
    let replies = ask_all(c, &cmds).await;
    ids.iter()
        .zip(replies)
        .map(
            |(id, (line, yaml))| match (line.as_str(), field(&yaml, "state").as_str()) {
                ("NOT_FOUND", _) => State::Gone,
                (_, "ready") => State::Ready,
                (_, "reserved") => State::Reserved,
                (_, "delayed") => State::Delayed,
                (_, "buried") => State::Buried,
                (line, state) => panic!("stats-job {id}: {line}, state {state:?}"),
            },
        )
        .collect()
}

/// Each job's body, as `peek` gives it.
async fn bodies(c: &mut Conn, ids: &[u64]) -> Vec<Option<Vec<u8>>> {
    let cmds: Vec<String> = ids.iter().map(|id| format!("peek {id}\r\n")).collect();
    let replies = ask_all(c, &cmds).await;
    replies
        .into_iter()
        .map(|(line, body)| line.starts_with("FOUND").then_some(body))
        .collect()
}

/// The jobs `stats` counts, in every state.
async fn server_total(c: &mut Conn) -> usize {
    let (_, yaml) = ask_all(c, &["stats\r\n".to_string()]).await.pop().unwrap();
    ["ready", "reserved", "delayed", "buried"]
        .iter()
        .map(|s| {
            field(&yaml, &format!("current-jobs-{s}"))
                .parse::<usize>()
                .unwrap()
        })
        .sum()
}

fn state_name(state: State) -> &'static str {
    match state {
        State::Gone => "gone",
        State::Ready => "ready",
        State::Reserved => "reserved",
        State::Delayed => "delayed",
        State::Buried => "buried",
    }
}

/// A job's steps, with times in ms from the kill.
fn describe(job: &Job, kill: Instant) -> String {
    let steps: Vec<String> = job
        .all()
        .iter()
        .map(|s| {
            let when = match s.ack {
                Ack::None => "unanswered".to_string(),
                Ack::Found => "found".to_string(),
                Ack::At(at) if at < kill => format!("answered at -{}", (kill - at).as_millis()),
                Ack::At(at) => format!("answered at +{}", (at - kill).as_millis()),
            };
            format!("{:?} ({when})", s.op)
        })
        .collect();
    format!(
        "{}; body {} bytes; idp {:?}",
        steps.join(", "),
        job.body.len(),
        job.idp
    )
}

// ---------------------------------------------------------------------------
// The server and connections to it
// ---------------------------------------------------------------------------

struct Server {
    child: tokio::process::Child,
    port: u16,
    log: Log,
}

impl Server {
    /// SIGKILL it. It mustn't have died of anything else first: killing a
    /// process that has exited succeeds, and would hide that.
    async fn kill(&mut self) {
        if let Some(status) = self.child.try_wait().unwrap() {
            panic!(
                "the server died before the kill, {status}:
{}",
                self.log.tail()
            );
        }
        self.child.start_kill().unwrap();
        self.child.wait().await.unwrap();
    }
}

/// What one server wrote to the log the servers on a directory share.
struct Log {
    path: PathBuf,
    from: usize,
}

impl Log {
    fn text(&self) -> String {
        let all = std::fs::read(&self.path).unwrap_or_default();
        String::from_utf8_lossy(&all[self.from.min(all.len())..]).into_owned()
    }

    fn tail(&self) -> String {
        let text = self.text();
        let lines: Vec<&str> = text.lines().collect();
        lines[lines.len().saturating_sub(20)..].join("\n")
    }

    /// Whether it exited because something else had its port. A server
    /// binds only after replaying, so a port picked free can be gone by then.
    fn lost_its_port(&self) -> bool {
        self.text().contains("Address already in use")
    }
}

fn spawn(dir: &Path, strict: bool, format: Option<u32>, port: u16) -> (tokio::process::Child, Log) {
    let path = dir.with_extension("log");
    let file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&path)
        .unwrap();
    let from = file.metadata().unwrap().len() as usize;
    let mut cmd = tokio::process::Command::new(env!("CARGO_BIN_EXE_tuber"));
    cmd.args(["server", "-l", "127.0.0.1", "-p", &port.to_string()])
        .args(["-b", dir.to_str().unwrap(), "--max-storage-bytes", "4g"]);
    if strict {
        cmd.args(["--sync-interval", "0"]);
    }
    if let Some(format) = format {
        cmd.args(["--wal-format", &format.to_string()]);
    }
    for var in [
        "TUBER_WAL_SKIP_CORRUPT",
        "TUBER_SYNC_INTERVAL",
        "TUBER_WAL_SYNC_INTERVAL",
        "TUBER_WAL_FORMAT",
    ] {
        cmd.env_remove(var);
    }
    // The server logs to stdout.
    let child = cmd
        .stdout(file.try_clone().unwrap())
        .stderr(file)
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    (child, Log { path, from })
}

/// The server on `dir`, once it answers, on another port if something took
/// the one it was given. Another server answering there doesn't count.
async fn start(dir: &Path, strict: bool, format: Option<u32>) -> Server {
    for _ in 0..5 {
        let port = free_port();
        let (mut child, log) = spawn(dir, strict, format, port);
        let pid = child.id().unwrap();
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            if server_pid(port).await == Some(pid) {
                return Server { child, port, log };
            }
            if let Some(status) = child.try_wait().unwrap() {
                if log.lost_its_port() {
                    break;
                }
                panic!(
                    "the server on {} exited {status} at the start:\n{}",
                    dir.display(),
                    log.tail()
                );
            }
            assert!(
                Instant::now() < deadline,
                "the server on {} didn't answer within 60 s:\n{}",
                dir.display(),
                log.tail()
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    panic!("the server on {} lost its port five times", dir.display());
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// The pid `stats` gives on `port`, if a server answers there within a
/// second: what has the port may not be a server, and may never answer.
async fn server_pid(port: u16) -> Option<u32> {
    let ask = async {
        let mut c = Conn::open(port).await.ok()?;
        let line = c.ask(b"stats\r\n").await.ok()?;
        let yaml = c.data(data_len(&line)?).await.ok()?;
        field(&yaml, "pid").parse().ok()
    };
    tokio::time::timeout(Duration::from_secs(1), ask)
        .await
        .ok()?
}

/// `tuber check` on `dir`, given the server's `--wal-format`, must say it
/// opens cleanly.
async fn check(dir: &Path, format: Option<u32>) {
    let scratch = tempfile::tempdir().unwrap();
    let mut cmd = tokio::process::Command::new(env!("CARGO_BIN_EXE_tuber"));
    cmd.args([
        "check",
        "-b",
        dir.to_str().unwrap(),
        "--scratch",
        scratch.path().to_str().unwrap(),
    ]);
    if let Some(format) = format {
        cmd.args(["--wal-format", &format.to_string()]);
    }
    let out = cmd
        .env_remove("TUBER_WAL_SKIP_CORRUPT")
        .env_remove("TUBER_WAL_FORMAT")
        .output()
        .await
        .unwrap();
    assert_eq!(
        out.status.code(),
        Some(0),
        "tuber check after the kill:\n{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr),
    );
}

struct Conn {
    r: BufReader<OwnedReadHalf>,
    w: OwnedWriteHalf,
}

impl Conn {
    async fn open(port: u16) -> io::Result<Self> {
        let stream = TcpStream::connect(("127.0.0.1", port)).await?;
        stream.set_nodelay(true)?;
        let (r, w) = stream.into_split();
        Ok(Conn {
            r: BufReader::new(r),
            w,
        })
    }

    /// Send `cmd` and read the first line of the reply.
    async fn ask(&mut self, cmd: &[u8]) -> io::Result<String> {
        self.w.write_all(cmd).await?;
        self.line().await
    }

    /// A line without its CRLF. A line cut short is no answer.
    async fn line(&mut self) -> io::Result<String> {
        let mut line = String::new();
        self.r.read_line(&mut line).await?;
        match line.strip_suffix("\r\n") {
            Some(whole) => Ok(whole.to_string()),
            None => Err(io::ErrorKind::UnexpectedEof.into()),
        }
    }

    /// A reply's `len` bytes and the CRLF after them.
    async fn data(&mut self, len: usize) -> io::Result<Vec<u8>> {
        let mut buf = vec![0; len + 2];
        self.r.read_exact(&mut buf).await?;
        if !buf.ends_with(b"\r\n") {
            return Err(io::ErrorKind::InvalidData.into());
        }
        buf.truncate(len);
        Ok(buf)
    }
}

/// Send `cmds` a batch at a time, and read each reply: its first line, and
/// its data if it has any.
async fn ask_all(c: &mut Conn, cmds: &[String]) -> Vec<(String, Vec<u8>)> {
    let mut replies = Vec::with_capacity(cmds.len());
    for batch in cmds.chunks(256) {
        c.w.write_all(batch.concat().as_bytes()).await.unwrap();
        for cmd in batch {
            let line = c.line().await.unwrap_or_else(|e| panic!("{cmd:?}: {e}"));
            let data = match data_len(&line) {
                Some(len) => c.data(len).await.unwrap(),
                None => Vec::new(),
            };
            replies.push((line, data));
        }
    }
    replies
}

/// The length of the data after a reply line that has some.
fn data_len(line: &str) -> Option<usize> {
    let mut words = line.split(' ');
    match words.next()? {
        "OK" | "FOUND" | "RESERVED" => words.next_back()?.parse().ok(),
        _ => None,
    }
}

fn parse_id(line: &str, prefix: &str) -> u64 {
    line.strip_prefix(prefix)
        .and_then(|id| id.parse().ok())
        .unwrap_or_else(|| panic!("expected {prefix}<id>, got {line:?}"))
}

fn parse_reserved(line: &str) -> (u64, usize) {
    let words: Vec<&str> = line.split(' ').collect();
    match words[..] {
        ["RESERVED", id, len] => (id.parse().unwrap(), len.parse().unwrap()),
        _ => panic!("reserve-with-timeout 0: {line:?}"),
    }
}

/// A `key: value` field of a stats reply, quotes stripped.
fn field(yaml: &[u8], key: &str) -> String {
    let yaml = String::from_utf8_lossy(yaml);
    let prefix = format!("{key}: ");
    yaml.lines()
        .find_map(|l| l.strip_prefix(&prefix))
        .map(|v| v.trim_matches('"').to_string())
        .unwrap_or_default()
}

/// `head`, then letters to make up `len` bytes.
fn body_for(head: &str, len: usize) -> Vec<u8> {
    let filler = (0..).map(|i| b'a' + (i % 26) as u8);
    head.bytes()
        .chain(filler)
        .take(len.max(head.len()))
        .collect()
}

fn env_u64(name: &str) -> Option<u64> {
    std::env::var(name)
        .ok()
        .map(|v| v.parse().unwrap_or_else(|_| panic!("{name}={v:?}")))
}

/// xorshift64*, so a seed makes the same choices.
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1)
    }

    fn below(&mut self, n: u64) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D) % n
    }
}
