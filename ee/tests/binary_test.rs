//! A primary and its standby, as real `tuber` processes, whose flags never
//! change: a primary killed under load, or stopped, and its standby promoted;
//! an old primary that comes back; and what's refused.
//!
//! What a crash of the standby could leave is `ee/tests/crash.rs`'s, and a
//! link that breaks or goes silent `ee/tests/link_test.rs`'s.
#![cfg(unix)]

use std::collections::BTreeSet;
use std::fs::Permissions;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixStream;
use std::os::unix::process::ExitStatusExt;
use std::path::PathBuf;
use std::process::{Child, Command, ExitStatus};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const PATIENCE: Duration = Duration::from_secs(20);

static GIVEN: Mutex<BTreeSet<u16>> = Mutex::new(BTreeSet::new());

/// Start `cmd`, but not while `free_ports` has its listeners.
fn spawn(cmd: &mut Command) -> Child {
    let _given = GIVEN.lock().unwrap();
    cmd.spawn().unwrap()
}

/// Loopback ports nothing is listening on, as of now, all different. Not ones the
/// system gives to outgoing connections (from 32768 on Linux, 49152 on macOS):
/// another test's could then have one for as long as it lasts. Nor one another
/// test here was given, as its server may not have it yet.
///
/// And not while a process is started (`spawn`). On macOS a socket is made
/// before it's closed to children, so one started just then keeps the listener,
/// and the port, for as long as it runs.
fn free_ports<const N: usize>() -> [u16; N] {
    use std::hash::{BuildHasher, RandomState};
    let mut given = GIVEN.lock().unwrap();
    let listeners = [(); N].map(|()| {
        std::iter::repeat_with(|| 10_000 + (RandomState::new().hash_one(0) % 22_000) as u16)
            .filter(|&port| given.insert(port))
            .find_map(|port| TcpListener::bind(("127.0.0.1", port)).ok())
            .unwrap()
    });
    listeners.map(|l| l.local_addr().unwrap().port())
}

fn wait_for<T>(what: &str, mut done: impl FnMut() -> Option<T>) -> T {
    let started = Instant::now();
    loop {
        if let Some(done) = done() {
            return done;
        }
        assert!(started.elapsed() < PATIENCE, "waited too long for {what}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// One of two hosts: a WAL directory, a socket and a log, and the flags its
/// server is always given.
struct Host {
    dir: tempfile::TempDir,
    link: u16,
    metrics: u16,
    /// Where it's told the other is.
    peer: u16,
}

/// Two, each other's peer.
fn hosts() -> (Host, Host) {
    let [link_a, link_b, metrics_a, metrics_b] = free_ports();
    let host = |link, metrics, peer| Host {
        dir: tempfile::tempdir().unwrap(),
        link,
        metrics,
        peer,
    };
    (
        host(link_a, metrics_a, link_b),
        host(link_b, metrics_b, link_a),
    )
}

/// A primary with a job queue made just now, and its standby.
fn started(a: &Host, b: &Host, extra: &[&str]) -> (Tuber, Tuber) {
    let (primary, standby) = (a.start(extra), b.start(extra));
    primary.says(r#""state":"waiting""#);
    let said = a.ask("promote", 0);
    assert!(said.contains("at generation 0"), "{said}");
    primary.caught_up();
    (primary, standby)
}

impl Host {
    fn wal(&self) -> PathBuf {
        self.dir.path().join("wal")
    }

    /// Where its standby checks a copy.
    fn checking(&self) -> PathBuf {
        self.wal().join("mirror-check")
    }

    fn sock(&self) -> PathBuf {
        self.dir.path().join("sock")
    }

    fn log(&self) -> String {
        std::fs::read_to_string(self.dir.path().join("log")).unwrap_or_default()
    }

    /// `tuber server` here, with `args`.
    fn command(&self, args: &[&str]) -> Command {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_tuber"));
        let log = std::fs::File::create(self.dir.path().join("log")).unwrap();
        cmd.args(["server", "-V", "-s", "1g", "-b"])
            .arg(self.wal())
            .arg("-l")
            .arg(format!("unix:{}", self.sock().display()))
            .args(args)
            .stdout(log.try_clone().unwrap())
            .stderr(log);
        for var in [
            "PEER",
            "REPLICATION_LISTEN",
            "MIRROR_CHECK_INTERVAL",
            "METRICS_PORT",
        ] {
            cmd.env_remove(format!("TUBER_{var}"));
        }
        cmd
    }

    /// Start its server, whichever that is for now, and wait for it to answer.
    fn start(&self, extra: &[&str]) -> Tuber {
        let flags = [
            format!("--metrics-port={}", self.metrics),
            format!("--replication-listen=127.0.0.1:{}", self.link),
            format!("--peer=127.0.0.1:{}", self.peer),
        ];
        let mut args: Vec<&str> = flags.iter().map(String::as_str).collect();
        args.extend(extra);
        // Something else may have a port for a moment, such as a connection
        // another test makes.
        for _ in 0..5 {
            let child = spawn(&mut self.command(&args));
            let mut tuber = Tuber {
                child,
                metrics: self.metrics,
                log: self.dir.path().join("log"),
            };
            let up = wait_for("it to answer", || {
                if TcpStream::connect(("127.0.0.1", self.metrics)).is_ok() {
                    return Some(true);
                }
                let failed = self.log().contains("can't listen");
                (failed || tuber.child.try_wait().unwrap().is_some()).then_some(false)
            });
            if up {
                return tuber;
            }
            drop(tuber);
            std::thread::sleep(Duration::from_millis(200));
        }
        panic!("it never started:\n{}", self.log());
    }

    /// Start it where it should refuse; what it said.
    fn refused(&self, args: &[&str]) -> String {
        let mut child = spawn(&mut self.command(args));
        let status = exited(&mut child);
        assert!(!status.success(), "{}", self.log());
        self.log()
    }

    /// `tuber promote` or `tuber resync` here, which should exit with `code`;
    /// what it said.
    fn ask(&self, command: &str, code: i32) -> String {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_tuber"));
        cmd.args(command.split(' ')).arg("-b").arg(self.wal());
        let out = cmd.output().unwrap();
        let said = String::from_utf8([out.stdout, out.stderr].concat()).unwrap();
        let log = self.log();
        assert_eq!(out.status.code(), Some(code), "{command}: {said}\n{log}");
        said
    }

    fn client(&self) -> Client {
        let stream = wait_for("the queue to open", || {
            UnixStream::connect(self.sock()).ok()
        });
        stream.set_read_timeout(Some(PATIENCE)).unwrap();
        Client(BufReader::new(stream))
    }

    fn is_open(&self) -> bool {
        UnixStream::connect(self.sock()).is_ok()
    }
}

fn exited(child: &mut Child) -> ExitStatus {
    wait_for("it to exit", || child.try_wait().unwrap())
}

struct Tuber {
    child: Child,
    metrics: u16,
    log: PathBuf,
}

impl Drop for Tuber {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Tuber {
    fn log(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap_or_default()
    }

    fn kill(mut self) {
        self.child.kill().unwrap();
        self.child.wait().unwrap();
    }

    /// Stop it as a supervisor does, with SIGTERM.
    fn stop(mut self) {
        self.terminate();
        let status = exited(&mut self.child);
        assert!(status.success(), "{status}\n{}", self.log());
    }

    /// Stop it while it's starting, which a signal ends at once.
    fn stop_starting(mut self) {
        self.terminate();
        let status = exited(&mut self.child);
        assert_eq!(status.signal(), Some(15), "{status}\n{}", self.log());
    }

    fn terminate(&self) {
        let pid = self.child.id().to_string();
        assert!(Command::new("kill").arg(&pid).status().unwrap().success());
    }

    /// What `path` on the metrics port answers, head and all.
    fn get(&self, path: &str) -> String {
        let mut stream = TcpStream::connect(("127.0.0.1", self.metrics)).unwrap();
        stream.set_read_timeout(Some(PATIENCE)).unwrap();
        write!(stream, "GET {path} HTTP/1.1\r\nHost: t\r\n\r\n").unwrap();
        let mut answer = String::new();
        stream.read_to_string(&mut answer).unwrap();
        answer
    }

    /// `tuber status` of it: whether it exited 0, and what it printed.
    fn asked(&self) -> (bool, String) {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_tuber"));
        cmd.args(["status", "-a", &format!("127.0.0.1:{}", self.metrics)]);
        let out = cmd.output().unwrap();
        let said = String::from_utf8([out.stdout, out.stderr].concat()).unwrap();
        (out.status.success(), said)
    }

    /// Wait for `/status` to have `text`, and return it.
    fn says(&self, text: &str) -> String {
        let mut last = String::new();
        let started = Instant::now();
        while started.elapsed() < PATIENCE {
            last = self.get("/status");
            if last.contains(text) {
                return last;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        panic!("/status never had {text}: {last}");
    }

    /// Wait for this primary's standby to have everything.
    fn caught_up(&self) {
        self.says(r#""up_to_date":true"#);
    }
}

struct Client(BufReader<UnixStream>);

impl Client {
    /// Send a command; the first line of its answer, unless the server's gone.
    fn ask(&mut self, command: &str) -> Option<String> {
        self.0.get_mut().write_all(command.as_bytes()).ok()?;
        self.0.get_mut().write_all(b"\r\n").ok()?;
        let mut line = String::new();
        self.0.read_line(&mut line).ok()?;
        let line = line.strip_suffix("\r\n")?;
        Some(line.to_string())
    }

    fn put(&mut self, body: &str) -> Option<u64> {
        let inserted = self.ask(&format!("put 0 0 60 {}\r\n{body}", body.len()))?;
        Some(inserted.strip_prefix("INSERTED ")?.parse().unwrap())
    }

    fn body(&mut self, id: u64) -> Option<String> {
        let found = self.ask(&format!("peek {id}")).unwrap();
        let len: usize = found
            .strip_prefix(&format!("FOUND {id} "))?
            .parse()
            .unwrap();
        let mut body = vec![0; len + 2];
        self.0.read_exact(&mut body).unwrap();
        body.truncate(len);
        Some(String::from_utf8(body).unwrap())
    }
}

/// One thing the load did, and when it was answered.
#[derive(Clone, Copy)]
enum Did {
    Put(u64),
    Delete(u64),
}

fn body_of(id: u64) -> String {
    format!("job {id} ").repeat(1 + (id as usize * 37) % 400)
}

/// Killed under load, a primary's standby has all it did up to some moment
/// just before, and nothing it did after.
#[test]
fn a_standby_promoted_after_a_kill_has_what_its_primary_had_just_before() {
    let (a, b) = hosts();
    // With a check of the standby's nearly always running.
    let extra = ["--sync-interval", "20ms", "--mirror-check-interval", "50ms"];
    let (primary, promoted) = started(&a, &b, &extra);

    // One connection, so what it did has one order. Its ids are 1, 2, 3...
    let done: Arc<Mutex<Vec<(Did, Instant)>>> = Arc::default();
    let mut client = a.client();
    let load = {
        let done = Arc::clone(&done);
        std::thread::spawn(move || {
            for n in 1u64.. {
                match client.put(&body_of(n)) {
                    Some(id) => assert_eq!(id, n),
                    None => return,
                }
                done.lock().unwrap().push((Did::Put(n), Instant::now()));
                if n % 3 == 0 {
                    if client.ask(&format!("delete {}", n / 3)).is_none() {
                        return;
                    }
                    let deleted = (Did::Delete(n / 3), Instant::now());
                    done.lock().unwrap().push(deleted);
                }
            }
        })
    };
    std::thread::sleep(Duration::from_millis(2500));
    let killed = Instant::now();
    primary.kill();
    load.join().unwrap();
    let done = std::mem::take(&mut *done.lock().unwrap());

    promoted.says(r#""result":"passed""#);
    assert!(
        !b.log().contains("can't be promoted as it is"),
        "{}",
        b.log()
    );
    let said = b.ask("promote", 0);
    assert!(said.contains("doesn't prove it has stopped"), "{said}");
    assert!(!b.checking().exists());
    promoted.says(r#""generation":1"#);
    let mut client = b.client();

    // Every id it could know, and one that was put but not answered.
    let puts = done.iter().filter(|(did, _)| matches!(did, Did::Put(_)));
    let last = puts.count() as u64 + 1;
    let has: Vec<bool> = (0..=last)
        .map(|id| {
            let body = client.body(id);
            assert!(body.is_none() || body == Some(body_of(id)), "job {id}");
            body.is_some()
        })
        .collect();
    // The jobs there after the first `k` steps, for each `k`: one has to be
    // what it has. The step under way at the kill may be one of them.
    let mut now = vec![false; last as usize + 1];
    let mut matches = Vec::new();
    let mut steps: Vec<Did> = done.iter().map(|(did, _)| *did).collect();
    steps.push(match steps.last() {
        Some(Did::Put(n)) if n % 3 == 0 => Did::Delete(n / 3),
        _ => Did::Put(last),
    });
    for (k, did) in steps.iter().enumerate() {
        if now == has {
            matches.push(k);
        }
        match *did {
            Did::Put(id) => now[id as usize] = true,
            Did::Delete(id) => now[id as usize] = false,
        }
    }
    if now == has {
        matches.push(steps.len());
    }
    let Some(&kept) = matches.last() else {
        panic!(
            "its jobs aren't those after any number of the {} steps",
            done.len()
        );
    };
    let lost = done.get(kept).map_or(Duration::ZERO, |(_, at)| {
        killed.saturating_duration_since(*at)
    });
    eprintln!(
        "kept {kept} of {} steps, losing the last {lost:?}",
        done.len()
    );
    // It's tens of milliseconds. The rest is room for a loaded machine.
    assert!(lost < Duration::from_secs(2), "lost the last {lost:?}");
}

/// A stopped primary waits for its standby, so nothing answered is lost. Then
/// they swap back. Each is started with the same flags throughout, and a role
/// lasts until it's changed.
#[test]
fn two_servers_swap_roles_and_back_with_no_flag_changed() {
    let (a, b) = hosts();
    // Long enough that the last puts are only synced by the stop. A check is
    // nearly always running.
    let extra = ["--sync-interval", "10s", "--mirror-check-interval", "50ms"];
    let (in_a, in_b) = started(&a, &b, &extra);
    let mut client = a.client();
    for n in 1..=200 {
        assert_eq!(client.put(&body_of(n)), Some(n));
    }
    // Not while the primary's there, and it goes on following.
    let said = b.ask("promote", 1);
    assert!(said.contains("stop it first"), "{said}");
    in_a.stop();

    let said = b.ask("promote", 0);
    assert!(said.contains("at generation 1"), "{said}");
    // By the time it says so.
    let status = in_b.get("/status");
    assert!(
        status.contains(r#""state":"primary","generation":1"#),
        "{status}"
    );
    let mut client = b.client();
    for n in 1..=200 {
        assert_eq!(client.body(n), Some(body_of(n)), "job {n}");
    }
    assert_eq!(client.put("after the failover").unwrap(), 201);

    // The old primary finds out, and doesn't forget.
    let in_a = a.start(&extra);
    let replaced = in_a.says(r#""state":"replaced","generation":0"#);
    assert!(replaced.contains("HTTP/1.1 503 "), "{replaced}");
    assert!(!in_a.asked().0 && !a.is_open());
    assert!(a.log().contains("tuber resync -b"), "{}", a.log());
    in_a.stop();
    let in_a = a.start(&extra);
    in_a.says(r#""state":"replaced""#);
    // A plain server won't serve from it either.
    let link = in_a.says(r#""trouble""#);
    assert!(
        link.contains("tuber resync") || link.contains("replaced it"),
        "{link}"
    );

    let said = a.ask("resync", 0);
    assert!(said.contains("emptied"), "{said}");
    in_a.says(r#""whole":true"#);
    in_a.says(r#""state":"standby","generation":1"#);
    in_b.caught_up();
    // There's nothing to gain by another.
    let said = a.ask("resync", 1);
    assert!(said.contains("can follow"), "{said}");
    in_b.stop();

    let said = a.ask("promote", 0);
    assert!(said.contains("at generation 2"), "{said}");
    assert_eq!(a.client().body(201).as_deref(), Some("after the failover"));
    assert_eq!(a.client().put("after the second").unwrap(), 202);
    let in_b = b.start(&extra);
    in_b.says(r#""state":"replaced","generation":1"#);
    b.ask("resync", 0);
    in_a.caught_up();
    in_a.stop();
    b.ask("promote", 0);
    in_b.says(r#""state":"primary","generation":3"#);
    assert_eq!(b.client().body(202).as_deref(), Some("after the second"));
}

/// What stands between a server and its peer: a port that's shut until it's
/// opened.
struct Gate {
    shut: Arc<AtomicBool>,
    port: u16,
}

impl Gate {
    fn new() -> Gate {
        let [port] = free_ports();
        Gate {
            shut: Arc::new(AtomicBool::new(true)),
            port,
        }
    }

    /// Pass connections on to `to`, until it's shut.
    fn open(&self, to: u16) {
        self.shut.store(false, Ordering::SeqCst);
        let shut = Arc::clone(&self.shut);
        let listener = wait_for("the gate's port", || {
            TcpListener::bind(("127.0.0.1", self.port)).ok()
        });
        listener.set_nonblocking(true).unwrap();
        std::thread::spawn(move || {
            while !shut.load(Ordering::SeqCst) {
                let Ok((from, _)) = listener.accept() else {
                    std::thread::sleep(Duration::from_millis(10));
                    continue;
                };
                from.set_nonblocking(false).unwrap();
                let Ok(to) = TcpStream::connect(("127.0.0.1", to)) else {
                    continue;
                };
                for (mut from, mut to) in [
                    (from.try_clone().unwrap(), to.try_clone().unwrap()),
                    (to, from),
                ] {
                    std::thread::spawn(move || {
                        let _ = std::io::copy(&mut from, &mut to);
                        let _ = to.shutdown(Shutdown::Write);
                    });
                }
            }
        });
    }

    fn shut(&self) {
        self.shut.store(true, Ordering::SeqCst);
        wait_for("the gate to shut", || {
            TcpStream::connect(("127.0.0.1", self.port))
                .is_err()
                .then_some(())
        });
    }
}

impl Drop for Gate {
    fn drop(&mut self) {
        self.shut.store(true, Ordering::SeqCst);
    }
}

/// An old primary that can't reach the one that replaced it serves, as it can't
/// know. It stops as soon as it can, its clients' connections closed, and
/// remembers it when it can't again.
#[test]
fn an_old_primary_stops_once_it_can_reach_the_one_that_replaced_it() {
    let (mut a, b) = hosts();
    let gate = Gate::new();
    a.peer = gate.port;
    let (in_a, _in_b) = started(&a, &b, &["--sync-interval", "0"]);
    a.client().put("both have it").unwrap();
    in_a.caught_up();
    in_a.kill();
    b.ask("promote", 0);

    let in_a = a.start(&["--sync-interval", "0"]);
    in_a.says(r#""state":"primary","generation":0"#);
    let mut client = a.client();
    client.put("only the old one has it").unwrap();
    // One that waits for a job, and one that does nothing.
    let mut worker = a.client();
    worker
        .0
        .get_mut()
        .write_all(b"watch w\r\nignore default\r\nreserve\r\n")
        .unwrap();
    for expected in ["WATCHING 2\r\n", "WATCHING 1\r\n"] {
        let mut line = String::new();
        worker.0.read_line(&mut line).unwrap();
        assert_eq!(line, expected);
    }

    gate.open(b.link);
    let replaced = in_a.says("replaced it, at generation 1");
    assert!(
        replaced.contains(r#""state":"replaced","generation":0"#),
        "{replaced}"
    );
    for mut client in [client, worker] {
        assert_eq!(client.0.read(&mut [0; 16]).unwrap(), 0, "it's still open");
    }
    assert!(!a.is_open());
    assert!(a.log().contains("has been replaced"), "{}", a.log());
    assert_eq!(b.client().body(1).as_deref(), Some("both have it"));

    gate.shut();
    in_a.stop();
    let in_a = a.start(&[]);
    in_a.says(r#""state":"replaced""#);
    std::thread::sleep(Duration::from_secs(1));
    assert!(!a.is_open());
}

/// Something that isn't a tuber with a `/status`, where a server's peer should
/// be: it answers everything with the status it's given.
struct Other {
    status: Arc<Mutex<&'static str>>,
    gone: Arc<AtomicBool>,
}

impl Other {
    fn at(port: u16, status: &'static str) -> Other {
        let other = Other {
            status: Arc::new(Mutex::new(status)),
            gone: Arc::new(AtomicBool::new(false)),
        };
        let listener = wait_for("the port", || TcpListener::bind(("127.0.0.1", port)).ok());
        listener.set_nonblocking(true).unwrap();
        let (status, gone) = (Arc::clone(&other.status), Arc::clone(&other.gone));
        std::thread::spawn(move || {
            while !gone.load(Ordering::SeqCst) {
                let Ok((stream, _)) = listener.accept() else {
                    std::thread::sleep(Duration::from_millis(10));
                    continue;
                };
                stream.set_nonblocking(false).unwrap();
                let mut stream = BufReader::new(stream);
                let mut line = String::new();
                while stream.read_line(&mut line).is_ok_and(|n| n > 0) && line != "\r\n" {
                    line.clear();
                }
                let status = *status.lock().unwrap();
                let _ = write!(
                    stream.get_mut(),
                    "HTTP/1.1 {status}\r\nContent-Length: 0\r\n\r\n"
                );
            }
        });
        other
    }

    fn answers(&self, status: &'static str) {
        *self.status.lock().unwrap() = status;
    }
}

impl Drop for Other {
    fn drop(&mut self) {
        self.gone.store(true, Ordering::SeqCst);
    }
}

/// A primary on 0.36.0 answers `/status` with a 404, and never asks whether
/// it's been replaced: promoting its standby would have both serve for good.
#[test]
fn a_standby_is_not_promoted_while_its_peer_answers_as_something_else() {
    let (a, b) = hosts();
    let (in_a, in_b) = started(&a, &b, &["--sync-interval", "0"]);
    a.client().put("one").unwrap();
    in_a.caught_up();
    in_a.stop();
    let other = Other::at(a.link, "404 Not Found");
    let said = b.ask("promote", 1);
    assert!(said.contains("404 Not Found"), "{said}");
    assert!(said.contains("stop it first"), "{said}");
    in_b.says(r#""state":"standby""#);
    assert!(!b.is_open());

    // A proxy with nothing to pass it on to.
    other.answers("502 Bad Gateway");
    let said = b.ask("promote", 0);
    assert!(said.contains("502 Bad Gateway"), "{said}");
    assert!(said.contains("doesn't prove it has stopped"), "{said}");
    assert_eq!(b.client().body(1).as_deref(), Some("one"));
}

/// A tuber before 0.37.0 gave its directory no id. So its standby, promoted
/// before the two were ever connected on this version, makes one that the old
/// primary can't know.
#[test]
fn an_old_primary_with_no_id_does_not_serve_beside_a_newer_one() {
    let (a, b) = hosts();
    let strict = ["--sync-interval", "0"];
    let (in_a, in_b) = started(&a, &b, &strict);
    a.client().put("one").unwrap();
    in_a.caught_up();
    in_a.stop();
    in_b.stop();
    for host in [&a, &b] {
        std::fs::remove_file(host.wal().join("id")).unwrap();
    }

    let in_b = b.start(&strict);
    let said = b.ask("promote", 0);
    assert!(said.contains("empty its directory"), "{said}");
    in_b.says(r#""state":"primary","generation":1"#);
    let in_a = a.start(&strict);
    in_a.says(r#""step":"asking its peer""#);
    wait_for("it to say why", || {
        a.log().contains("has no id").then_some(())
    });
    std::thread::sleep(Duration::from_secs(1));
    assert!(!a.is_open(), "{}", a.log());

    // As it says to.
    in_a.stop_starting();
    std::fs::remove_dir_all(a.wal()).unwrap();
    std::fs::create_dir(a.wal()).unwrap();
    let in_a = a.start(&strict);
    in_a.says(r#""whole":true"#);
    in_b.caught_up();
    in_b.stop();
    // The two have an id now.
    let said = a.ask("promote", 0);
    assert!(!said.contains("empty its directory"), "{said}");
    b.start(&strict)
        .says(r#""state":"replaced","generation":1"#);
}

/// The wrong server was promoted, and stopped before the old primary was back
/// to hear of it. That one can't be promoted past it, but says what to do.
#[test]
fn an_old_primary_that_never_heard_can_be_kept_by_emptying_the_other() {
    let (a, b) = hosts();
    let strict = ["--sync-interval", "0"];
    let (in_a, in_b) = started(&a, &b, &strict);
    a.client().put("one").unwrap();
    in_a.caught_up();
    in_a.stop();
    b.ask("promote", 0);
    in_b.stop();

    let in_a = a.start(&strict);
    in_a.says(r#""state":"primary","generation":0"#);
    assert_eq!(a.client().put("taken since").unwrap(), 2);
    let said = a.ask("promote", 0);
    assert!(said.contains("nothing to do"), "{said}");
    assert!(said.contains("empty that one's directory"), "{said}");

    // As it says to.
    std::fs::remove_dir_all(b.wal()).unwrap();
    std::fs::create_dir(b.wal()).unwrap();
    let in_b = b.start(&strict);
    in_b.says(r#""whole":true"#);
    in_a.caught_up();
    in_a.says(r#""state":"primary","generation":0"#);
    assert_eq!(a.client().body(2).as_deref(), Some("taken since"));
    in_a.stop();
    b.ask("promote", 0);
    assert_eq!(b.client().body(2).as_deref(), Some("taken since"));
}

/// A promotion that failed is over, though it had begun to change the
/// directory: the primary may have come back since, and taken more jobs.
#[test]
fn a_promotion_that_failed_is_not_finished_by_a_later_start() {
    let (a, b) = hosts();
    let strict = ["--sync-interval", "0"];
    let (in_a, in_b) = started(&a, &b, &strict);
    a.client().put(&"x".repeat(5000)).unwrap();
    in_a.caught_up();
    in_a.stop();
    // Which the start only finds once it has begun: it's to write to it.
    let toast = std::fs::read_dir(b.wal().join("toast")).unwrap();
    let toast = toast.map(|f| f.unwrap().path()).max().unwrap();
    let mode = |mode| std::fs::set_permissions(&toast, Permissions::from_mode(mode)).unwrap();
    mode(0o444);
    if std::fs::File::options().append(true).open(&toast).is_ok() {
        eprintln!("skipped: root can write to any file");
        return;
    }
    let failure = b.ask("promote", 1);
    assert!(failure.contains("Permission denied"), "{failure}");
    let mirror = || std::fs::read_to_string(b.wal().join("mirror")).unwrap();
    assert!(mirror().contains("promoting 1"), "{}", mirror());
    // Whatever was wrong no longer is.
    mode(0o644);

    let in_a = a.start(&strict);
    assert_eq!(a.client().put("taken since").unwrap(), 2);
    in_a.stop();
    in_b.stop();
    let does_not_serve = |in_b: &Tuber| {
        in_b.says(r#""state":"standby""#);
        std::thread::sleep(Duration::from_secs(1));
        in_b.says(r#""state":"standby""#);
        assert!(!b.is_open(), "{}", b.log());
    };
    let in_b = b.start(&strict);
    does_not_serve(&in_b);
    in_b.says("couldn't be made the primary");
    in_b.stop();
    // Nor once it's been asked for the opposite.
    let said = b.ask("resync", 0);
    assert!(said.contains("the next start"), "{said}");
    let in_b = b.start(&strict);
    does_not_serve(&in_b);

    let in_a = a.start(&strict);
    in_b.says(r#""whole":true"#);
    in_a.caught_up();
    in_a.stop();
    b.ask("promote", 0);
    assert_eq!(b.client().body(2).as_deref(), Some("taken since"));
}

/// Neither of two empty directories is served, and a primary whose directory
/// came back empty waits for its jobs from the standby.
#[test]
fn an_empty_directory_waits_to_be_told_or_for_a_primary() {
    let (a, b) = hosts();
    let strict = ["--sync-interval", "0"];
    let (in_a, in_b) = (a.start(&strict), b.start(&strict));
    for (host, tuber) in [(&a, &in_a), (&b, &in_b)] {
        let waiting = tuber.says(r#""state":"waiting""#);
        assert!(waiting.contains("HTTP/1.1 503 "), "{waiting}");
        assert!(!tuber.asked().0 && !host.is_open());
        assert!(tuber.get("/live").starts_with("HTTP/1.1 200 "));
    }
    assert!(a.ask("resync", 0).contains("is empty"));
    a.ask("promote", 0);
    in_b.says(r#""state":"standby""#);
    a.client().put("one").unwrap();
    in_a.caught_up();

    in_a.stop();
    std::fs::remove_dir_all(a.wal()).unwrap();
    std::fs::create_dir(a.wal()).unwrap();
    let in_a = a.start(&strict);
    in_a.says(r#""state":"waiting""#);
    in_b.says(r#""state":"standby""#);
    b.ask("promote", 0);
    in_a.says(r#""whole":true"#);
    in_b.caught_up();
    assert_eq!(b.client().body(1).as_deref(), Some("one"));
}

/// A damaged copy isn't promoted, but the server stays up to be asked again.
#[test]
fn a_damaged_copy_is_promoted_only_without_what_it_lacks() {
    let (a, b) = hosts();
    // Only the one that's serving has the HTTP port open.
    let [http] = free_ports();
    let http_port = format!("--http-port={http}");
    let strict = ["--sync-interval", "0", &http_port];
    let (in_a, in_b) = started(&a, &b, &strict);
    let mut client = a.client();
    client.put(&"x".repeat(5000)).unwrap();
    client.put(&"y".repeat(5000)).unwrap();
    in_a.caught_up();
    in_b.stop();
    let toast = b.wal().join("toast").join("body.000000");
    let toast = match toast.exists() {
        true => toast,
        false => b.wal().join("toast").join("body.000001"),
    };
    let file = std::fs::File::options().write(true).open(&toast).unwrap();
    file.set_len(file.metadata().unwrap().len() - 100).unwrap();

    let in_b = b.start(&strict);
    let status = in_b.says("tuber resync");
    assert!(status.contains(r#""state":"standby""#), "{status}");
    in_a.kill();
    let said = b.ask("promote", 1);
    assert!(said.contains("--wal-skip-corrupt"), "{said}");
    in_b.says(r#""state":"standby""#);
    assert!(!b.is_open());
    assert!(TcpStream::connect(("127.0.0.1", http)).is_err());

    b.ask("promote --wal-skip-corrupt", 0);
    in_b.says(r#""state":"primary","generation":1"#);
    let mut client = b.client();
    assert_eq!(client.body(1), Some("x".repeat(5000)));
    assert_eq!(client.body(2), None);
    assert!(TcpStream::connect(("127.0.0.1", http)).is_ok());
}

/// A standby says whether it could be promoted, from a start on a copy of its
/// files, and goes on following whatever that finds.
#[test]
fn a_standby_checks_that_it_can_be_promoted() {
    let (a, b) = hosts();
    let often = ["--sync-interval", "0", "--mirror-check-interval", "200ms"];
    let (in_a, in_b) = started(&a, &b, &often);
    let mut client = a.client();
    for n in 1..=20 {
        client.put(&body_of(n)).unwrap();
    }
    in_a.caught_up();
    let status = in_b.says(r#""result":"passed","jobs":20,"start_seconds":"#);
    assert!(status.contains(r#""state":"standby""#), "{status}");
    let metrics = in_b.get("/metrics");
    assert!(
        metrics.contains("\ntuber_mirror_check_passed 1\n"),
        "{metrics}"
    );
    for name in ["timestamp_seconds", "start_seconds"] {
        let name = format!("\ntuber_mirror_check_{name} ");
        assert!(metrics.contains(&name), "{name}: {metrics}");
    }
    // Not of a primary.
    assert!(!in_a.get("/status").contains(r#""check""#));

    // The disk loses some of what the standby had put there.
    let wal = b.wal().join("binlog.000001");
    let file = std::fs::File::options().write(true).open(&wal).unwrap();
    use std::os::unix::fs::FileExt;
    file.write_all_at(&[0xff; 64], 600).unwrap();
    let status = in_b.says(r#""result":"failed""#);
    // Named as it is in the standby's directory.
    assert!(status.contains("/wal/binlog.000001"), "{status}");
    assert!(!status.contains("mirror-check"), "{status}");
    assert!(b.log().contains("tuber resync -b"), "{}", b.log());
    let metrics = in_b.get("/metrics");
    assert!(
        metrics.contains("\ntuber_mirror_check_passed 0\n"),
        "{metrics}"
    );
    // It's still a standby, and `tuber status` leaves it running.
    client.put("one more").unwrap();
    in_a.caught_up();
    assert!(in_b.asked().0);

    // Its primary sees nothing wrong with it, but a resync is what it says to
    // do, so it does it.
    let said = b.ask("resync", 0);
    assert!(said.contains("emptied"), "{said}");
    in_b.says(r#""result":"passed","jobs":21"#);
    in_b.stop();
    assert!(!b.checking().exists());
}

/// Damage at the end of the copy is found by the promotion if no check has. It
/// stops it, the standby says so, and it can be copied again.
#[test]
fn a_promotion_stops_at_damage_and_the_copy_can_be_made_again() {
    let (a, b) = hosts();
    let extra = ["--sync-interval", "0", "--mirror-check-interval", "0"];
    let (in_a, in_b) = started(&a, &b, &extra);
    let mut client = a.client();
    for n in 1..=20 {
        client.put(&body_of(n)).unwrap();
    }
    in_a.caught_up();
    in_a.stop();
    let wal = b.wal().join("binlog.000001");
    let file = std::fs::File::options().write(true).open(&wal).unwrap();
    use std::os::unix::fs::FileExt;
    file.write_all_at(&[0xff; 64], 600).unwrap();

    let said = b.ask("promote", 1);
    assert!(said.contains("--wal-skip-corrupt"), "{said}");
    let status = in_b.says(r#""state":"standby","generation":0"#);
    assert!(status.contains(r#""result":"failed""#), "{status}");
    assert!(!b.is_open());

    let in_a = a.start(&extra);
    in_a.caught_up();
    let said = b.ask("resync", 0);
    assert!(said.contains("emptied"), "{said}");
    in_a.caught_up();
    in_a.stop();
    b.ask("promote", 0);
    let mut client = b.client();
    for n in 1..=20 {
        assert_eq!(client.body(n), Some(body_of(n)), "job {n}");
    }
}

/// What a crash left of a check is removed, though there are to be no more.
#[test]
fn a_checks_leftovers_are_removed_and_it_can_be_turned_off() {
    let (a, b) = hosts();
    std::fs::create_dir_all(b.checking().join("toast")).unwrap();
    std::fs::write(b.checking().join("binlog.000001"), "half of one").unwrap();
    let off = ["--sync-interval", "0", "--mirror-check-interval", "0"];
    let (_in_a, in_b) = started(&a, &b, &off);
    wait_for("the leftovers to go", || {
        (!b.checking().exists()).then_some(())
    });
    std::thread::sleep(Duration::from_millis(300));
    assert!(!in_b.get("/status").contains(r#""check""#));
}

/// One directory copied from the other by hand: each is a primary's.
#[test]
fn of_two_primaries_at_one_generation_the_second_does_not_serve() {
    let (a, b) = hosts();
    let (in_a, in_b) = started(&a, &b, &["--sync-interval", "0"]);
    a.client().put("one").unwrap();
    in_a.stop();
    in_b.stop();
    std::fs::remove_dir_all(b.wal()).unwrap();
    let copied = Command::new("cp")
        .arg("-R")
        .args([a.wal(), b.wal()])
        .status();
    assert!(copied.unwrap().success());

    let in_a = a.start(&[]);
    in_a.says(r#""state":"primary""#);
    let in_b = b.start(&[]);
    in_b.says(r#""step":"asking its peer""#);
    // Held back, it's starting: a signal ends that at once, as any start.
    in_b.stop_starting();
    let in_b = b.start(&[]);
    in_b.says(r#""step":"asking its peer""#);
    wait_for("it to say why", || {
        b.log().contains("is a primary too").then_some(())
    });
    assert!(!b.is_open());
    // With the other gone, there's one.
    in_a.stop();
    in_b.says(r#""state":"primary""#);
    assert_eq!(b.client().body(1).as_deref(), Some("one"));
}

/// A mistyped `--peer` stops nobody's server.
#[test]
fn a_peer_with_another_queues_directory_is_ignored() {
    let (a, b) = hosts();
    let (in_a, in_b) = started(&a, &b, &[]);
    in_a.kill();
    b.ask("promote", 0);

    let (mut c, _) = hosts();
    let own = c.start(&[]);
    own.says(r#""state":"waiting""#);
    c.ask("promote", 0);
    own.stop();
    // At generation 1, which its own isn't.
    c.peer = b.link;
    let own = c.start(&[]);
    own.says(r#""state":"primary","generation":0"#);
    wait_for("it to say so", || {
        c.log().contains("another queue's server").then_some(())
    });
    in_b.says(r#""state":"primary""#);
    c.client().put("one").unwrap();
}

/// The standby follows a primary that's killed and started again, and what
/// each says of the link.
#[test]
fn a_standby_reconnects_to_a_restarted_primary_and_reports_it() {
    let (a, b) = hosts();
    // So what's answered is in a manifest, for `caught_up` to wait for.
    let strict = ["--sync-interval", "0"];
    let (primary, standby) = started(&a, &b, &strict);
    a.client().put("one").unwrap();
    primary.caught_up();
    let status = standby.says(r#""link":"connected""#);
    for text in [
        "HTTP/1.1 503 ",
        r#""state":"standby""#,
        r#""generation":0"#,
        r#""id":""#,
        r#""whole":true"#,
        r#""wal_segment":"#,
    ] {
        assert!(status.contains(text), "no {text} in {status}");
    }
    let metrics = standby.get("/metrics");
    assert!(metrics.contains("\ntuber_mirror_whole 1\n"), "{metrics}");
    let metrics = primary.get("/metrics");
    assert!(
        metrics.contains("\ntuber_mirror_connected 1\n"),
        "{metrics}"
    );
    assert!(metrics.contains("\ntuber_jobs_ready 1\n"), "{metrics}");
    // A standby serves no clients, so none can come to it by mistake.
    assert!(!b.is_open());
    // Which is no reason to restart it, or to call it unhealthy.
    let live = standby.get("/live");
    assert!(live.starts_with("HTTP/1.1 200 "), "{live}");
    let (well, said) = standby.asked();
    assert!(well && said.contains(r#""state":"standby""#), "{said}");

    primary.kill();
    standby.says(r#""link":"connecting""#);
    let primary = a.start(&strict);
    a.client().put("two").unwrap();
    primary.caught_up();
    let status = primary.says(r#""state":"primary""#);
    assert!(status.contains("HTTP/1.1 200 "), "{status}");

    // Started again itself, too. A server without a peer isn't one.
    standby.stop();
    let said = b.refused(&[]);
    assert!(
        said.contains("--peer") && said.contains("tuber promote"),
        "{said}"
    );
    let _standby = b.start(&strict);
    a.client().put("three").unwrap();
    primary.caught_up();
    primary.stop();
    b.ask("promote", 0);
    let mut client = b.client();
    let bodies: Vec<_> = (1..=3).map(|id| client.body(id).unwrap()).collect();
    assert_eq!(bodies, ["one", "two", "three"]);
}

/// A standby whose disk fails exits as a server does, for its supervisor to
/// start it again, and then goes on from what it had.
#[test]
fn a_standby_whose_disk_fails_exits_and_goes_on_when_started_again() {
    let (a, b) = hosts();
    let strict = ["--sync-interval", "0"];
    let (primary, mut standby) = started(&a, &b, &strict);
    // It can't write its `mirror` file with this in the way.
    let in_the_way = b.wal().join("mirror.tmp");
    std::fs::create_dir(&in_the_way).unwrap();
    a.client().put("one").unwrap();
    assert_eq!(exited(&mut standby.child).code(), Some(74), "{}", b.log());

    std::fs::remove_dir(&in_the_way).unwrap();
    let _standby = b.start(&strict);
    primary.caught_up();
    primary.stop();
    b.ask("promote", 0);
    assert_eq!(b.client().body(1).as_deref(), Some("one"));
}

/// Asked while nothing runs on the directory, the next start does it.
#[test]
fn what_was_asked_of_a_stopped_server_is_done_by_its_next_start() {
    let (a, b) = hosts();
    let (in_a, in_b) = started(&a, &b, &["--sync-interval", "0"]);
    a.client().put("one").unwrap();
    in_a.caught_up();
    in_b.stop();
    in_a.stop();
    let said = b.ask("promote", 0);
    assert!(said.contains("the next start"), "{said}");
    let in_b = b.start(&[]);
    in_b.says(r#""state":"primary","generation":1"#);
    assert_eq!(b.client().body(1).as_deref(), Some("one"));

    let in_a = a.start(&[]);
    in_a.says(r#""state":"replaced""#);
    in_a.stop();
    let said = a.ask("resync", 0);
    assert!(said.contains("the next start"), "{said}");
    let in_a = a.start(&[]);
    in_a.says(r#""whole":true"#);
    in_b.caught_up();
}

#[test]
fn what_the_flags_cannot_do_together_is_refused() {
    let (host, _) = hosts();
    let refused = |args: &[&str]| host.refused(args);
    let alone = refused(&["--peer=127.0.0.1:1"]);
    assert!(
        alone.contains("--peer needs --replication-listen"),
        "{alone}"
    );
    let listen = "--replication-listen=127.0.0.1:0";
    for (addr, why) in [
        ("primary", "expected host:port"),
        ("https://primary", "https"),
        ("unix:/run/tuber.sock", "--peer unix:"),
    ] {
        let said = refused(&[listen, "--peer", addr]);
        assert!(said.contains(why), "{addr}: {said}");
    }
    let said = refused(&[listen, "--mirror-check-interval=60"]);
    assert!(said.contains("needs a unit"), "{said}");
    // Gone, and not taken for something else.
    for old in ["--follow=127.0.0.1:1", "--resync", "--promote"] {
        let said = refused(&[listen, old]);
        assert!(said.contains("unexpected argument"), "{old}: {said}");
    }
    let taken = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = taken.local_addr().unwrap().to_string();
    for more in [&[][..], &["--peer=127.0.0.1:1"]] {
        let args = [&["--replication-listen", &addr], more].concat();
        let said = refused(&args);
        assert!(said.contains("can't listen on"), "{said}");
    }
    assert!(!host.wal().join("binlog.000001").exists());
}

/// Neither has anything to copy, or to copy to, without `--binlog-dir`. The
/// flags are read from the environment too.
#[test]
fn both_flags_are_read_from_the_environment_and_need_a_binlog_dir() {
    for (vars, expected) in [
        (
            &["TUBER_REPLICATION_LISTEN"][..],
            "--replication-listen needs --binlog-dir",
        ),
        (&["TUBER_PEER"], "--peer needs --replication-listen"),
    ] {
        let [port] = free_ports();
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_tuber"));
        cmd.args(["server", "-p", &port.to_string()])
            .env_remove("TUBER_BINLOG_DIR");
        for var in vars {
            cmd.env(var, "127.0.0.1:0");
        }
        let out = cmd.output().unwrap();
        assert_eq!(out.status.code(), Some(1));
        let said = String::from_utf8_lossy(&out.stdout) + String::from_utf8_lossy(&out.stderr);
        assert!(said.contains(expected), "{said}");
    }
}

#[test]
fn replication_is_hidden_from_help() {
    for (args, has) in [
        (&["server", "--help"][..], "--binlog-dir"),
        (&["--help"], "status"),
    ] {
        let out = Command::new(env!("CARGO_BIN_EXE_tuber"))
            .args(args)
            .output()
            .unwrap();
        assert!(out.status.success());
        let help = String::from_utf8_lossy(&out.stdout);
        assert!(help.contains(has), "not the help: {help}");
        for word in ["replication", "--peer", "promote", "resync"] {
            assert!(!help.contains(word), "{word} shows in {help}");
        }
    }
}
