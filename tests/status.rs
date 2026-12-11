//! `GET /status`, from the real binary: it's up before the server is, and says
//! what the server is doing.

use std::ffi::CString;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::OpenOptionsExt;
use std::os::unix::net::UnixStream;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

const PATIENCE: Duration = Duration::from_secs(10);

const PRIMARY: &str = r#"{"state":"primary"}
"#;

/// A server on a Unix socket in `dir`, and on an HTTP port the system chose,
/// so no test can meet another's ports.
struct Server {
    child: Child,
    socket: PathBuf,
    http_port: u16,
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn command(dir: &Path, args: &[&str]) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_tuber"));
    cmd.args(["server", "-V", "--metrics-port", "0", "-l"])
        .arg(format!("unix:{}", dir.join("sock").display()))
        .args(args);
    cmd
}

/// Start `cmd`, returning once it says where its HTTP port is.
fn start(dir: &Path, mut cmd: Command) -> Server {
    let mut child = cmd
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let http_port = lines
        .by_ref()
        .map_while(Result::ok)
        .find_map(|line| {
            let (_, rest) = line.split_once("metrics endpoint on 127.0.0.1:")?;
            rest.split('/').next()?.parse().ok()
        })
        .expect("the server never said where its HTTP port is");
    // Keep the pipe drained so the server never blocks on a log line.
    std::thread::spawn(move || lines.for_each(drop));
    Server {
        child,
        socket: dir.join("sock"),
        http_port,
    }
}

/// Cap one of this process's resources, for a `pre_exec`.
macro_rules! cap {
    ($resource:expr, $max:expr) => {{
        let cap = libc::rlimit {
            rlim_cur: $max,
            rlim_max: $max,
        };
        match libc::setrlimit($resource, &cap) {
            0 => Ok(()),
            _ => Err(std::io::Error::last_os_error()),
        }
    }};
}

impl Server {
    /// The reply's status code and body.
    fn http(&self, request: &str) -> (u16, String) {
        let mut s = TcpStream::connect(("127.0.0.1", self.http_port)).unwrap();
        s.set_read_timeout(Some(PATIENCE)).unwrap();
        write!(s, "{request} HTTP/1.1\r\nHost: t\r\n\r\n").unwrap();
        let mut reply = String::new();
        s.read_to_string(&mut reply).unwrap();
        let (head, body) = reply.split_once("\r\n\r\n").unwrap();
        let code = head.split(' ').nth(1).unwrap().parse().unwrap();
        (code, body.to_string())
    }

    fn status(&self) -> (u16, String) {
        self.http("GET /status")
    }

    /// Wait for `/status` to answer `code` and `body`.
    fn wait_for_status(&self, code: u16, body: &str) {
        let deadline = Instant::now() + PATIENCE;
        loop {
            let got = self.status();
            if got == (code, body.to_string()) {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "still {got:?}, not {code} {body:?}"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    fn connect(&self) -> Client {
        let s = UnixStream::connect(&self.socket).unwrap();
        s.set_read_timeout(Some(PATIENCE)).unwrap();
        Client(BufReader::new(s))
    }

    fn signal(&self, signal: i32) {
        assert_eq!(unsafe { libc::kill(self.child.id() as i32, signal) }, 0);
    }
}

struct Client(BufReader<UnixStream>);

impl Client {
    fn send(&mut self, command: &str) -> String {
        self.0.get_mut().write_all(command.as_bytes()).unwrap();
        let mut reply = String::new();
        self.0.read_line(&mut reply).unwrap();
        reply.trim_end().to_string()
    }
}

#[test]
fn a_serving_server_is_primary() {
    let dir = tempfile::tempdir().unwrap();
    let server = start(dir.path(), command(dir.path(), &[]));
    server.wait_for_status(200, PRIMARY);

    // For load balancers: a HEAD gets the code alone, and a query is ignored.
    assert_eq!(server.http("HEAD /status"), (200, String::new()));
    assert_eq!(server.http("GET /status?x=1").0, 200);
    assert_eq!(server.http("GET /statuses").0, 404);
    assert_eq!(server.http("POST /status").0, 404);
}

/// The HTTP port is open while the WAL is being read, so a loading server can
/// be told from a dead one. The queue isn't, so no client is sent to it.
#[test]
fn a_loading_server_is_starting_and_its_queue_is_closed() {
    let dir = tempfile::tempdir().unwrap();
    let wal = dir.path().join("wal");
    let args = ["-b", wal.to_str().unwrap(), "-s", "1g"];
    {
        let mut server = start(dir.path(), command(dir.path(), &args));
        server.wait_for_status(200, PRIMARY);
        assert_eq!(
            server.connect().send("put 0 0 60 5\r\nhello\r\n"),
            "INSERTED 1"
        );
        server.signal(libc::SIGTERM);
        server.child.wait().unwrap();
    }

    // Swap the segment for a FIFO, which holds the server up where it first
    // opens the segment until the FIFO's other end is closed.
    let segment = wal.join("binlog.000001");
    let kept = dir.path().join("kept");
    std::fs::rename(&segment, &kept).unwrap();
    let path = CString::new(segment.as_os_str().as_bytes()).unwrap();
    assert_eq!(unsafe { libc::mkfifo(path.as_ptr(), 0o600) }, 0);

    let server = start(dir.path(), command(dir.path(), &args));
    let deadline = Instant::now() + PATIENCE;
    let fifo = loop {
        // Opens only once the server has it open to read.
        let opened = std::fs::OpenOptions::new()
            .write(true)
            .custom_flags(libc::O_NONBLOCK)
            .open(&segment);
        match opened {
            Ok(fifo) => break fifo,
            Err(e) => assert!(Instant::now() < deadline, "never opened its WAL: {e}"),
        }
        std::thread::sleep(Duration::from_millis(20));
    };

    assert_eq!(
        server.status(),
        (503, "{\"state\":\"starting\"}\n".to_string())
    );
    assert_eq!(server.http("GET /metrics").0, 503);
    assert!(UnixStream::connect(&server.socket).is_err());

    std::fs::rename(&kept, &segment).unwrap();
    drop(fifo);
    server.wait_for_status(200, PRIMARY);
    assert_eq!(server.http("GET /metrics").0, 200);
    assert_eq!(server.connect().send("peek 1\r\n"), "FOUND 1 5");
}

#[test]
fn a_draining_server_says_so() {
    let dir = tempfile::tempdir().unwrap();
    let server = start(dir.path(), command(dir.path(), &[]));
    server.wait_for_status(200, PRIMARY);

    assert_eq!(server.connect().send("drain\r\n"), "DRAINING");
    assert_eq!(
        server.status(),
        (503, "{\"state\":\"draining\"}\n".to_string())
    );
    assert_eq!(server.connect().send("undrain\r\n"), "NOT_DRAINING");
    assert_eq!(server.status(), (200, PRIMARY.to_string()));
}

/// Every file is capped at 64 KiB, so the WAL fails a few hundred puts in.
#[test]
fn a_server_whose_wal_failed_says_so() {
    let dir = tempfile::tempdir().unwrap();
    let wal = dir.path().join("wal");
    let args = ["-b", wal.to_str().unwrap(), "-s", "1g", "-i", "0"];
    let mut cmd = command(dir.path(), &args);
    // SIGXFSZ ignored, so an oversize write fails rather than killing it.
    unsafe {
        cmd.pre_exec(|| {
            libc::signal(libc::SIGXFSZ, libc::SIG_IGN);
            cap!(libc::RLIMIT_FSIZE, 64 * 1024)
        });
    }
    let server = start(dir.path(), cmd);
    server.wait_for_status(200, PRIMARY);

    let mut client = server.connect();
    let failed = (0..5000).any(|_| client.send("put 0 0 60 1\r\nx\r\n") == "INTERNAL_ERROR");
    assert!(failed, "the 64 KiB cap never failed a WAL write");
    assert_eq!(
        server.status(),
        (500, "{\"state\":\"binlog-failed\"}\n".to_string())
    );
}

/// It asks the engine itself, not through the queue's listener, so a server
/// with no connections to spare isn't taken for a stuck one.
#[test]
fn a_server_at_its_connection_limit_is_still_primary() {
    let dir = tempfile::tempdir().unwrap();
    let server = start(dir.path(), command(dir.path(), &["--max-connections", "1"]));
    server.wait_for_status(200, PRIMARY);
    let mut client = server.connect();
    assert_eq!(client.send("use t\r\n"), "USING t");
    assert_eq!(server.status(), (200, PRIMARY.to_string()));
}

/// Out of file descriptors is a reason to look at a server, so it mustn't end
/// the way to look.
#[test]
fn status_survives_running_out_of_file_descriptors() {
    let dir = tempfile::tempdir().unwrap();
    let mut cmd = command(dir.path(), &["--max-connections", "8"]);
    unsafe {
        cmd.pre_exec(|| cap!(libc::RLIMIT_NOFILE, 64));
    }
    let server = start(dir.path(), cmd);
    server.wait_for_status(200, PRIMARY);

    let held: Vec<_> = (0..100)
        .map(|_| TcpStream::connect(("127.0.0.1", server.http_port)).unwrap())
        .collect();
    std::thread::sleep(Duration::from_millis(200));
    drop(held);
    server.wait_for_status(200, PRIMARY);
}

/// A client that connected to a server that's shutting down would wait on it
/// for nothing. Refused, it can try another.
#[test]
fn a_stopping_server_has_closed_its_queue() {
    let dir = tempfile::tempdir().unwrap();
    let wal = dir.path().join("wal");
    // Nothing is synced until it stops, which then takes long enough to see.
    let args = ["-b", wal.to_str().unwrap(), "-s", "1g", "-i", "1h"];
    let server = start(dir.path(), command(dir.path(), &args));
    server.wait_for_status(200, PRIMARY);
    let mut client = server.connect();
    let put = format!("put 0 0 60 1000000\r\n{}\r\n", "x".repeat(1_000_000));
    for _ in 0..60 {
        assert!(client.send(&put).starts_with("INSERTED"));
    }

    server.signal(libc::SIGTERM);
    while TcpStream::connect(("127.0.0.1", server.http_port)).is_ok() {
        if server.status().1 == "{\"state\":\"stopping\"}\n" {
            assert!(UnixStream::connect(&server.socket).is_err());
            return;
        }
    }
    panic!("it stopped without ever saying so");
}
