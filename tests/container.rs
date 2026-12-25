//! Puts are refused before tuber reaches its container's memory limit,
//! whatever has taken the memory (#111). From the real binary, as only that
//! has jemalloc. The limit is given with `--memory-limit`, as a test can't set
//! its cgroup's; `src/container.rs` tests how that's found.

use std::io::{BufRead, BufReader, Read, Write};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

const PATIENCE: Duration = Duration::from_secs(20);
const LIMIT: u64 = 40 << 20;
/// Where puts are refused.
const CEILING: u64 = LIMIT / 100 * 85;

struct Server {
    child: Child,
    socket: PathBuf,
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

struct Client(BufReader<UnixStream>);

impl Server {
    fn start(dir: &Path, args: &[&str]) -> Server {
        let socket = dir.join("sock");
        let child = Command::new(env!("CARGO_BIN_EXE_tuber"))
            .args(["server", "-l"])
            .arg(format!("unix:{}", socket.display()))
            .args(args)
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        Server { child, socket }
    }

    fn connect(&self) -> Client {
        let deadline = Instant::now() + PATIENCE;
        loop {
            match UnixStream::connect(&self.socket) {
                Ok(conn) => {
                    conn.set_read_timeout(Some(PATIENCE)).unwrap();
                    return Client(BufReader::new(conn));
                }
                Err(e) if Instant::now() > deadline => panic!("no server: {e}"),
                Err(_) => std::thread::sleep(Duration::from_millis(20)),
            }
        }
    }
}

impl Client {
    fn write(&mut self, bytes: &[u8]) {
        self.0.get_mut().write_all(bytes).unwrap();
    }

    fn line(&mut self) -> String {
        let mut line = String::new();
        self.0.read_line(&mut line).unwrap();
        line.trim_end().to_string()
    }

    fn put(&mut self) -> String {
        self.write(b"put 0 0 60 1\r\nx\r\n");
        self.line()
    }

    /// Put until the reply starts with `want`.
    fn put_until(&mut self, want: &str) {
        let deadline = Instant::now() + PATIENCE;
        loop {
            let got = self.put();
            if got.starts_with(want) {
                return;
            }
            assert!(Instant::now() < deadline, "still {got}, not {want}");
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    fn stat(&mut self, key: &str) -> u64 {
        self.write(b"stats\r\n");
        let line = self.line();
        let len: usize = line.strip_prefix("OK ").unwrap().parse().unwrap();
        let mut body = vec![0; len + 2];
        self.0.read_exact(&mut body).unwrap();
        let body = String::from_utf8(body).unwrap();
        let line = body.lines().find_map(|l| l.strip_prefix(key));
        line.unwrap().trim_start_matches(": ").parse().unwrap()
    }
}

/// With no `--max-jobs-size` at all, and as fast as a client can put.
#[test]
fn jobs_stop_short_of_the_containers_limit() {
    let dir = tempfile::tempdir().unwrap();
    let args = ["--memory-limit", "40m", "--max-jobs-size", "0"];
    let server = Server::start(dir.path(), &args);
    let mut client = server.connect();
    assert_eq!(client.stat("mem-limit-bytes"), LIMIT);

    let puts = b"put 0 0 60 1\r\nx\r\n".repeat(500);
    // Far more than fit.
    let mut refused = false;
    for _ in 0..(LIMIT / 200 / 500) {
        client.write(&puts);
        for _ in 0..500 {
            refused |= client.line() == "OUT_OF_MEMORY";
        }
        if refused {
            break;
        }
    }
    assert!(refused, "never full");
    let allocated = client.stat("mem-allocated-bytes");
    assert!(allocated <= CEILING + (1 << 20), "{allocated}");
    assert!(allocated >= CEILING / 2, "{allocated}");
    assert!(client.stat("puts-refused-memory") > 0);

    // Workers empty it, and there's room again.
    client.write(b"reserve\r\n");
    assert!(client.line().starts_with("RESERVED"));
    assert_eq!(client.line(), "x");
    client.write(b"flush-tube default\r\n");
    assert!(client.line().starts_with("FLUSHED"));
    client.put_until("INSERTED");
}

/// Bodies still arriving are no job's yet, so `--max-jobs-size` can't count
/// them.
#[test]
fn memory_that_no_job_has_counts_too() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(dir.path(), &["--memory-limit", "40m"]);
    let mut client = server.connect();
    assert!(client.put().starts_with("INSERTED"));

    let half_sent: Vec<Client> = (0..40)
        .map(|_| {
            let mut c = server.connect();
            c.write(b"put 0 0 60 1048576\r\n");
            c.write(&vec![b'x'; 1_000_000]);
            c
        })
        .collect();
    client.put_until("OUT_OF_MEMORY");
    assert!(client.stat("current-jobs-size") < 1 << 20);

    drop(half_sent);
    client.put_until("INSERTED");
}

#[test]
fn no_limit_is_no_limit() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(dir.path(), &["--memory-limit", "0"]);
    assert_eq!(server.connect().stat("mem-limit-bytes"), 0);
}

#[test]
fn a_max_jobs_size_over_the_containers_limit_is_warned_of() {
    let warned = |max: &str| {
        let dir = tempfile::tempdir().unwrap();
        let args = ["--memory-limit", "40m", "--max-jobs-size", max];
        let mut server = Server::start(dir.path(), &args);
        server.connect();
        server.child.kill().unwrap();
        let mut log = String::new();
        let mut out = server.child.stdout.take().unwrap();
        out.read_to_string(&mut log).unwrap();
        log.contains("--max-jobs-size is 41943041 bytes, more than the 41943040")
    };
    assert!(warned("41943041"));
    assert!(!warned("40m"));
}
