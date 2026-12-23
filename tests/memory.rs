//! What a job is charged against `--max-jobs-size` is at least what it takes,
//! by jemalloc's own count, and not much more (#111). From the real binary,
//! as only that has jemalloc.

use std::io::{BufRead, BufReader, Read, Write};
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

struct Server {
    child: Child,
    conn: BufReader<UnixStream>,
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Server {
    fn start(dir: &Path) -> Server {
        let socket = dir.join("sock");
        let child = Command::new(env!("CARGO_BIN_EXE_tuber"))
            .args(["server", "--max-jobs-size", "0", "-s", "10g", "-b"])
            .arg(dir.join("wal"))
            .arg("-l")
            .arg(format!("unix:{}", socket.display()))
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(20);
        let conn = loop {
            match UnixStream::connect(&socket) {
                Ok(conn) => break BufReader::new(conn),
                Err(e) if Instant::now() > deadline => panic!("no server: {e}"),
                Err(_) => std::thread::sleep(Duration::from_millis(20)),
            }
        };
        Server { child, conn }
    }

    fn line(&mut self) -> String {
        let mut line = String::new();
        self.conn.read_line(&mut line).unwrap();
        line.trim_end().to_string()
    }

    /// Send `commands`, each answered with one line that starts with `want`.
    fn run(&mut self, commands: impl Iterator<Item = String>, want: &str) {
        let commands: Vec<String> = commands.collect();
        for some in commands.chunks(500) {
            self.conn
                .get_mut()
                .write_all(some.concat().as_bytes())
                .unwrap();
            for _ in some {
                let got = self.line();
                assert!(got.starts_with(want), "{got}");
            }
        }
    }

    /// `mem-allocated-bytes`, and what's charged.
    fn memory(&mut self) -> (u64, u64) {
        self.conn.get_mut().write_all(b"stats\r\n").unwrap();
        let line = self.line();
        let len: usize = line.strip_prefix("OK ").unwrap().parse().unwrap();
        let mut body = vec![0; len + 2];
        self.conn.read_exact(&mut body).unwrap();
        let body = String::from_utf8(body).unwrap();
        let stat = |key: &str| -> u64 {
            let line = body.lines().find_map(|l| l.strip_prefix(key));
            line.unwrap().trim_start_matches(": ").parse().unwrap()
        };
        (stat("mem-allocated-bytes"), stat("current-jobs-size"))
    }
}

/// A job each table has just grown for: one more than seven-eighths of a
/// power of two, where hash tables double, and than the power of two, where
/// vectors do. A server never takes more for each than at one of these.
const JUST_GROWN: [usize; 2] = [57_345, 65_537];

/// Allocated beside the jobs, whatever their number: buffers that grew to
/// take the puts.
const BUFFERS: u64 = 512 * 1024;

/// Put jobs with `line(i)`'s body length and tags, each `puts` times, and
/// compare what they're charged with what they take.
fn check(shape: &str, puts: usize, line: impl Fn(usize, usize) -> (usize, String)) {
    let dir = tempfile::tempdir().unwrap();
    let mut server = Server::start(dir.path());
    let before = server.memory();
    let mut at = 0;
    for jobs in JUST_GROWN {
        let commands = (at..jobs).flat_map(|i| (0..puts).map(move |nth| (i, nth)));
        let commands = commands.map(|(i, nth)| {
            let (body, tags) = line(i, nth);
            format!("put 1 0 120 {body}{tags}\r\n{}\r\n", "x".repeat(body))
        });
        server.run(commands, "INSERTED");
        at = jobs;
        compare(&mut server, shape, jobs, before);
    }
}

fn compare(server: &mut Server, shape: &str, jobs: usize, before: (u64, u64)) {
    let (allocated, charged) = server.memory();
    let (allocated, charged) = (allocated.saturating_sub(before.0), charged - before.1);
    let each = |bytes: u64| bytes / jobs as u64;
    let says = format!(
        "{shape}, {jobs} jobs: {} bytes each, charged {}",
        each(allocated),
        each(charged)
    );
    println!("{says}");
    assert!(allocated <= charged + BUFFERS, "charged too little: {says}");
    assert!(
        charged <= allocated + allocated / 2,
        "charged too much: {says}"
    );
}

#[test]
fn jobs_without_tags() {
    check("no tags", 1, |_, _| (1, String::new()));
    check("256-byte body", 1, |_, _| (256, String::new()));
    check("body in TOAST", 1, |_, _| (257, String::new()));
}

#[test]
fn jobs_with_an_idp_key() {
    check("idp:", 1, |i, _| (97, format!(" idp:book-{i:08}")));
    check("idp: of 200 bytes", 1, |i, _| {
        (97, format!(" idp:{i:0>200}"))
    });
}

#[test]
fn jobs_that_share_keys() {
    check("shared con: and rate:", 1, |i, _| {
        (97, format!(" idp:book-{i:08} con:goodreads rate:goodreads"))
    });
    check("a con: key each, shared rate:", 1, |i, _| {
        (97, format!(" con:work-{i:08} rate:goodreads"))
    });
}

#[test]
fn jobs_with_keys_of_their_own() {
    check("a con: key each", 1, |i, _| {
        (97, format!(" idp:work-{i:08} con:work-{i:08}"))
    });
    check("one of each key each", 1, |i, _| {
        (
            97,
            format!(" idp:w-{i:08} con:w-{i:08} rate:w-{i:08} grp:w-{i:08}"),
        )
    });
}

/// They're charged as much while they can't run as once they can, when there
/// may be no room left for more.
#[test]
fn delayed_jobs_with_keys_of_their_own() {
    let dir = tempfile::tempdir().unwrap();
    let mut server = Server::start(dir.path());
    let before = server.memory();
    let jobs = JUST_GROWN[0];
    let puts = (0..jobs)
        .map(|i| format!("put 1 3600 120 1 idp:w-{i:08} con:w-{i:08} rate:w-{i:08}\r\nx\r\n"));
    server.run(puts, "INSERTED");
    let (allocated, charged) = server.memory();
    assert!(allocated - before.0 <= charged - before.1 + BUFFERS);

    server.run([format!("kick {jobs}\r\n")].into_iter(), "KICKED");
    assert_eq!(server.memory().1, charged);
    // The delay queue gives its room back in the tick, once a second.
    std::thread::sleep(Duration::from_millis(2500));
    compare(&mut server, "delayed, then ready", jobs, before);
}

#[test]
fn jobs_in_groups() {
    check("a shared group", 1, |_, _| (1, " grp:batch-1".into()));
    check("a group each", 1, |i, _| (1, format!(" grp:batch-{i:08}")));
    check("three shared groups", 3, |i, nth| {
        (1, format!(" idp:book-{i:08} grp:batch-{nth}"))
    });
}

#[test]
fn jobs_in_several_groups_of_their_own() {
    check("three groups each", 3, |i, nth| {
        (1, format!(" idp:book-{i:08} grp:batch-{nth}-{i:08}"))
    });
}

#[test]
fn jobs_that_wait_for_groups() {
    check("held for one group", 1, |i, _| match i {
        0 => (1, " grp:batch".into()),
        _ => (1, " aft:batch".into()),
    });
    // Each held for the one before it.
    check("a chain of groups", 1, |i, _| match i {
        0 => (1, " grp:step-00000000".into()),
        _ => (1, format!(" grp:step-{i:08} aft:step-{:08}", i - 1)),
    });
}

#[test]
fn cooldowns() {
    let dir = tempfile::tempdir().unwrap();
    let mut server = Server::start(dir.path());
    let before = server.memory();
    let jobs = JUST_GROWN[0];
    let puts = (0..jobs).map(|i| format!("put 1 0 120 1 idp:book-{i:08}:3600\r\nx\r\n"));
    server.run(puts, "INSERTED");
    let deletes = (1..=jobs).map(|id| format!("delete {id}\r\n"));
    server.run(deletes, "DELETED");
    // The jobs' tables are given back by the tick, once a second.
    std::thread::sleep(Duration::from_millis(2500));
    compare(&mut server, "cooldowns", jobs, before);
}
