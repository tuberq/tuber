//! A primary and its standby, as real `tuber` processes: a primary killed
//! under load, or stopped, and its standby promoted; and what's refused.
//!
//! What a crash of the standby could leave is `ee/tests/crash.rs`'s, and a
//! link that breaks or goes silent `ee/tests/link_test.rs`'s.
#![cfg(unix)]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::os::unix::net::UnixStream;
use std::path::PathBuf;
use std::process::{Child, Command, ExitStatus};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const PATIENCE: Duration = Duration::from_secs(20);

/// A loopback port nothing is listening on, as of now.
fn free_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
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

/// A host: a WAL directory, a socket and a log.
struct Host(tempfile::TempDir);

impl Host {
    fn new() -> Host {
        Host(tempfile::tempdir().unwrap())
    }

    fn wal(&self) -> PathBuf {
        self.0.path().join("wal")
    }

    fn sock(&self) -> PathBuf {
        self.0.path().join("sock")
    }

    fn log(&self) -> String {
        std::fs::read_to_string(self.0.path().join("log")).unwrap_or_default()
    }

    /// `tuber server` here, with `args`.
    fn command(&self, args: &[&str]) -> Command {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_tuber"));
        let log = std::fs::File::create(self.0.path().join("log")).unwrap();
        cmd.args(["server", "-V", "-s", "1g", "-b"])
            .arg(self.wal())
            .arg("-l")
            .arg(format!("unix:{}", self.sock().display()))
            .args(args)
            .stdout(log.try_clone().unwrap())
            .stderr(log);
        for var in [
            "PROMOTE",
            "FOLLOW",
            "RESYNC",
            "REPLICATION_LISTEN",
            "METRICS_PORT",
        ] {
            cmd.env_remove(format!("TUBER_{var}"));
        }
        cmd
    }

    /// Start it, and wait for its log to have `line`. `args` is given two free
    /// ports, and called again for others if it exits: something else took one
    /// before it could.
    fn start(&self, line: &str, args: impl Fn(u16, u16) -> Vec<String>) -> Tuber {
        for _ in 0..5 {
            let ports = (free_port(), free_port());
            let args = args(ports.0, ports.1);
            let args: Vec<&str> = args.iter().map(String::as_str).collect();
            let mut tuber = Tuber {
                child: self.command(&args).spawn().unwrap(),
                metrics: ports.0,
                link: ports.1,
            };
            let up = wait_for(&format!("{line:?} in the log"), || {
                if self.log().contains(line) {
                    return Some(true);
                }
                tuber.child.try_wait().unwrap().map(|_| false)
            });
            if up && !self.log().contains("can't listen") {
                return tuber;
            }
        }
        panic!("it never started:\n{}", self.log());
    }

    /// A primary, which a standby can follow on `link`.
    fn primary(&self, extra: &[&str]) -> Tuber {
        self.primary_on(None, extra)
    }

    fn primary_on(&self, link: Option<u16>, extra: &[&str]) -> Tuber {
        let mut tuber = self.start(" listening on ", |metrics, free| {
            let link = link.unwrap_or(free);
            let listen = format!("--replication-listen=127.0.0.1:{link}");
            let mut args = vec![format!("--metrics-port={metrics}"), listen];
            args.extend(extra.iter().map(|a| a.to_string()));
            args
        });
        tuber.link = link.unwrap_or(tuber.link);
        tuber
    }

    /// A standby of the primary on port `link`.
    fn standby(&self, link: u16, extra: &[&str]) -> Tuber {
        self.start("a standby of", |metrics, _| {
            let follow = format!("--follow=127.0.0.1:{link}");
            let mut args = vec![format!("--metrics-port={metrics}"), follow];
            args.extend(extra.iter().map(|a| a.to_string()));
            args
        })
    }

    /// Start it where it should refuse; what it said.
    fn refused(&self, args: &[&str]) -> String {
        let mut child = self.command(args).spawn().unwrap();
        let status = exited(&mut child);
        assert_eq!(status.code(), Some(1), "{}", self.log());
        self.log()
    }

    fn client(&self) -> Client {
        let stream = wait_for("the queue to open", || {
            UnixStream::connect(self.sock()).ok()
        });
        stream.set_read_timeout(Some(PATIENCE)).unwrap();
        Client(BufReader::new(stream))
    }
}

fn exited(child: &mut Child) -> ExitStatus {
    wait_for("it to exit", || child.try_wait().unwrap())
}

struct Tuber {
    child: Child,
    metrics: u16,
    link: u16,
}

impl Drop for Tuber {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Tuber {
    fn kill(mut self) {
        self.child.kill().unwrap();
        self.child.wait().unwrap();
    }

    /// Stop it as a supervisor does, with SIGTERM.
    fn stop(mut self) {
        let pid = self.child.id().to_string();
        assert!(Command::new("kill").arg(&pid).status().unwrap().success());
        assert!(exited(&mut self.child).success());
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
    let (a, b) = (Host::new(), Host::new());
    let primary = a.primary(&["--sync-interval", "20ms"]);
    let standby = b.standby(primary.link, &[]);
    primary.caught_up();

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

    standby.says(r#""link":"connecting""#);
    standby.stop();
    let promoted = b.primary(&["--promote"]);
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
/// what's needed to swap them back.
#[test]
fn a_stopped_primary_hands_over_everything_and_can_come_back_as_the_standby() {
    let (a, b) = (Host::new(), Host::new());
    // Long enough that the last puts are only synced by the stop.
    let primary = a.primary(&["--sync-interval", "10s"]);
    let standby = b.standby(primary.link, &[]);
    primary.caught_up();
    let mut client = a.client();
    for n in 1..=200 {
        assert_eq!(client.put(&body_of(n)), Some(n));
    }
    primary.stop();
    standby.stop();

    let promoted = b.primary(&["--promote"]);
    let mut client = b.client();
    for n in 1..=200 {
        assert_eq!(client.body(n), Some(body_of(n)), "job {n}");
    }
    assert_eq!(client.put("after the failover").unwrap(), 201);

    // The old primary has no `mirror` file, so nothing says it can be
    // overwritten but --resync.
    let follow = format!("--follow=127.0.0.1:{}", promoted.link);
    let said = a.refused(&[&follow]);
    assert!(
        said.contains("may be a primary's") && said.contains("--resync"),
        "{said}"
    );
    let standby = a.standby(promoted.link, &["--resync"]);
    promoted.caught_up();
    assert!(
        standby
            .says(r#""whole":true"#)
            .contains(r#""generation":1"#)
    );
    promoted.stop();
    standby.stop();
    let _back = a.primary(&["--promote"]);
    assert_eq!(a.client().body(201).as_deref(), Some("after the failover"));
}

/// The standby follows a primary that's killed and started again, and what
/// each says of the link.
#[test]
fn a_standby_reconnects_to_a_restarted_primary_and_reports_it() {
    let (a, b) = (Host::new(), Host::new());
    // So what's answered is in a manifest, for `caught_up` to wait for.
    let strict = ["--sync-interval", "0"];
    let primary = a.primary(&strict);
    let link = primary.link;
    let standby = b.standby(link, &[]);
    a.client().put("one").unwrap();
    primary.caught_up();
    let status = standby.says(r#""link":"connected""#);
    for text in [
        "HTTP/1.1 503 ",
        r#""state":"standby""#,
        r#""generation":0"#,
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
    assert!(UnixStream::connect(b.sock()).is_err());
    // Which is no reason to restart it, or to call it unhealthy.
    let live = standby.get("/live");
    assert!(live.starts_with("HTTP/1.1 200 "), "{live}");
    let (well, said) = standby.asked();
    assert!(well && said.contains(r#""state":"standby""#), "{said}");

    primary.kill();
    standby.says(r#""link":"connecting""#);
    let primary = a.primary_on(Some(link), &strict);
    a.client().put("two").unwrap();
    primary.caught_up();
    let status = primary.says(r#""state":"primary""#);
    assert!(status.contains("HTTP/1.1 200 "), "{status}");

    // Started again itself, too, and without --promote refused.
    standby.stop();
    let said = b.refused(&[]);
    assert!(said.contains("--promote"), "{said}");
    let standby = b.standby(link, &[]);
    a.client().put("three").unwrap();
    primary.caught_up();
    standby.stop();
    let _promoted = b.primary(&["--promote"]);
    let mut client = b.client();
    let bodies: Vec<_> = (1..=3).map(|id| client.body(id).unwrap()).collect();
    assert_eq!(bodies, ["one", "two", "three"]);
}

/// A standby whose disk fails exits as a server does, for its supervisor to
/// start it again, and then goes on from what it had.
#[test]
fn a_standby_whose_disk_fails_exits_and_goes_on_when_started_again() {
    let (a, b) = (Host::new(), Host::new());
    let primary = a.primary(&["--sync-interval", "0"]);
    let mut standby = b.standby(primary.link, &[]);
    primary.caught_up();
    // It can't write its `mirror` file with this in the way.
    let in_the_way = b.wal().join("mirror.tmp");
    std::fs::create_dir(&in_the_way).unwrap();
    a.client().put("one").unwrap();
    assert_eq!(exited(&mut standby.child).code(), Some(74), "{}", b.log());

    std::fs::remove_dir(&in_the_way).unwrap();
    let standby = b.standby(primary.link, &[]);
    primary.caught_up();
    standby.stop();
    let _promoted = b.primary(&["--promote"]);
    assert_eq!(b.client().body(1).as_deref(), Some("one"));
}

#[test]
fn what_the_flags_cannot_do_together_is_refused() {
    let host = Host::new();
    let refused = |args: &[&str]| host.refused(args);
    let follow = "--follow=127.0.0.1:1";
    let both = refused(&[follow, "--promote"]);
    assert!(both.contains("--follow and --promote"), "{both}");
    let both = refused(&[follow, "--replication-listen=127.0.0.1:0"]);
    assert!(both.contains("a standby of its own"), "{both}");
    for (addr, why) in [
        ("primary", "expected host:port"),
        ("https://primary", "https"),
        ("unix:/run/tuber.sock", "--follow unix:"),
    ] {
        let said = refused(&["--follow", addr]);
        assert!(said.contains(why), "{addr}: {said}");
    }
    let taken = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = taken.local_addr().unwrap().to_string();
    let said = refused(&["--replication-listen", &addr]);
    assert!(said.contains("can't listen on"), "{said}");
    assert!(!host.wal().join("binlog.000001").exists());
}

/// Neither end has anything to copy, or to copy to, without `--binlog-dir`.
/// The flags are read from the environment too.
#[test]
fn both_ends_need_a_binlog_dir() {
    for (var, flag) in [
        ("TUBER_REPLICATION_LISTEN", "--replication-listen"),
        ("TUBER_FOLLOW", "--follow"),
    ] {
        let out = Command::new(env!("CARGO_BIN_EXE_tuber"))
            .args(["server", "-p", &free_port().to_string()])
            .env(var, "127.0.0.1:0")
            .env_remove("TUBER_BINLOG_DIR")
            .output()
            .unwrap();
        assert_eq!(out.status.code(), Some(1));
        let said = String::from_utf8_lossy(&out.stdout) + String::from_utf8_lossy(&out.stderr);
        assert!(
            said.contains(&format!("{flag} needs --binlog-dir")),
            "{said}"
        );
    }
}

#[test]
fn replication_is_hidden_from_help() {
    let out = Command::new(env!("CARGO_BIN_EXE_tuber"))
        .args(["server", "--help"])
        .output()
        .unwrap();
    assert!(out.status.success());
    let help = String::from_utf8_lossy(&out.stdout);
    assert!(help.contains("--binlog-dir"), "not server's help: {help}");
    for word in ["replication", "--follow", "--resync"] {
        assert!(!help.contains(word), "{word} shows in {help}");
    }
}
