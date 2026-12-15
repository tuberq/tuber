//! `tuber server -l unix:<path>` and clients dialling it, as the real binary:
//! what's served over the socket, and what becomes of the socket's file.

use std::io::{BufRead, BufReader, Read, Write};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant};

const BIN: &str = env!("CARGO_BIN_EXE_tuber");

/// A `tuber` command run in `dir`, with none of the `TUBER_*` vars `cargo
/// test` may have inherited.
fn tuber(dir: &Path, args: &[&str]) -> Command {
    let mut cmd = Command::new(BIN);
    cmd.current_dir(dir).args(args).stdin(Stdio::null());
    for (var, _) in std::env::vars_os() {
        let name = var.to_string_lossy();
        if name.starts_with("TUBER_") || name == "BEANSTALKD_URL" {
            cmd.env_remove(&var);
        }
    }
    cmd
}

/// Run a client command, with `TUBER_URL` set to `url`.
fn client(dir: &Path, url: &str, args: &[&str]) -> Output {
    tuber(dir, args).env("TUBER_URL", url).output().unwrap()
}

/// What a command that should have succeeded printed.
fn printed(out: Output) -> String {
    assert!(
        out.status.success(),
        "{:?}: {}",
        out.status,
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap()
}

/// Poll `check` for up to 5 s.
fn eventually(check: impl Fn() -> bool) -> bool {
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if check() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    check()
}

/// Whether a server on `socket` answers a command.
fn answers(socket: &Path) -> bool {
    let Ok(mut conn) = UnixStream::connect(socket) else {
        return false;
    };
    conn.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let mut reply = String::new();
    conn.write_all(b"list-tube-used\r\n").is_ok()
        && BufReader::new(conn).read_line(&mut reply).is_ok()
        && reply == "USING default\r\n"
}

/// A running server, killed on drop.
struct Server(Child);

impl Server {
    /// Start one listening at `socket`, and wait until it answers.
    fn start(socket: &Path, args: &[&str]) -> Server {
        let listen = format!("unix:{}", socket.display());
        let mut cmd = tuber(socket.parent().unwrap(), &["server", "-l", &listen]);
        Self::spawn(cmd.args(args), socket)
    }

    fn spawn(cmd: &mut Command, socket: &Path) -> Server {
        let mut server = Server(
            cmd.stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .unwrap(),
        );
        // Connecting isn't enough: the kernel accepts connections before the
        // server has its signal handlers, so `stop` could kill it outright.
        if !eventually(|| answers(socket)) {
            panic!(
                "nothing answers on {}; the server: {:?}",
                socket.display(),
                server.0.try_wait()
            );
        }
        server
    }

    /// Shut down cleanly, as SIGTERM does.
    fn stop(mut self) {
        // SAFETY: plain kill(2) of a child that hasn't been waited for.
        unsafe { libc::kill(self.0.id() as libc::pid_t, libc::SIGTERM) };
        assert!(self.0.wait().unwrap().success());
    }

    /// Die without any cleanup.
    fn kill(mut self) {
        self.0.kill().unwrap();
        self.0.wait().unwrap();
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// A protocol connection.
struct Conn(BufReader<UnixStream>);

impl Conn {
    fn open(socket: &Path) -> Conn {
        let stream = UnixStream::connect(socket).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        Conn(BufReader::new(stream))
    }

    fn send(&mut self, bytes: &str) {
        self.0.get_mut().write_all(bytes.as_bytes()).unwrap();
    }

    fn line(&mut self) -> String {
        let mut line = String::new();
        self.0.read_line(&mut line).unwrap();
        line.trim_end().to_string()
    }

    fn ask(&mut self, command: &str) -> String {
        self.send(&format!("{command}\r\n"));
        self.line()
    }

    fn tube_stat(&mut self, tube: &str, field: &str) -> String {
        let header = self.ask(&format!("stats-tube {tube}"));
        let len: usize = header.strip_prefix("OK ").unwrap().parse().unwrap();
        let mut body = vec![0; len + 2];
        self.0.read_exact(&mut body).unwrap();
        String::from_utf8(body)
            .unwrap()
            .lines()
            .find_map(|l| l.strip_prefix(field)?.strip_prefix(": "))
            .unwrap()
            .to_string()
    }
}

/// A temporary directory, and a socket path in it.
fn socket_dir() -> (tempfile::TempDir, PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("tuber.sock");
    (dir, socket)
}

/// Run a server expected not to start, and return its log.
fn refusal(dir: &Path, args: &[&str]) -> String {
    let mut child = tuber(dir, &["server"])
        .args(args)
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while child.try_wait().unwrap().is_none() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
    }
    let _ = child.kill();
    let out = child.wait_with_output().unwrap();
    let log = String::from_utf8(out.stdout).unwrap();
    assert_eq!(out.status.code(), Some(1), "{args:?}: {log}");
    log
}

#[test]
fn the_protocol_works_over_a_unix_socket() {
    let (_dir, socket) = socket_dir();
    let _server = Server::start(&socket, &[]);

    let mut worker = Conn::open(&socket);
    assert_eq!(worker.ask("watch q"), "WATCHING 2");
    // Parked before there's a job, so the put below has to wake it.
    worker.send("reserve-with-timeout 10\r\n");

    let mut producer = Conn::open(&socket);
    assert_eq!(producer.ask("use q"), "USING q");
    // Longer than any one read, both ways.
    let body = "x".repeat(300_000);
    producer.send(&format!("put 0 0 60 {}\r\n{body}\r\n", body.len()));
    assert_eq!(producer.line(), "INSERTED 1");

    assert_eq!(worker.line(), "RESERVED 1 300000");
    assert_eq!(worker.line(), body);
    assert_eq!(producer.tube_stat("q", "current-jobs-reserved"), "1");

    // The worker goes, and its job with it, back to ready.
    drop(worker);
    let mut back = false;
    for _ in 0..100 {
        back = producer.tube_stat("q", "current-jobs-ready") == "1";
        if back {
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(back, "the job is still reserved by a closed connection");
}

#[test]
fn client_commands_take_a_unix_socket() {
    let (dir, socket) = socket_dir();
    let _server = Server::start(&socket, &[]);
    let url = format!("unix:{}", socket.display());

    // By flag, which beats the env var.
    let put = client(dir.path(), "unix:nowhere", &["put", "hi", "-a", &url]);
    assert_eq!(printed(put), "INSERTED 1\n");
    // By env var.
    assert!(printed(client(dir.path(), &url, &["tubes"])).contains("default"));
    let stats = printed(client(dir.path(), &url, &["stats"]));
    assert!(stats.contains("current-jobs-ready: 1"), "{stats}");
}

#[test]
fn a_worker_runs_jobs_from_a_unix_socket() {
    let (dir, socket) = socket_dir();
    let _server = Server::start(&socket, &[]);
    let url = format!("unix:{}", socket.display());
    printed(client(dir.path(), &url, &["put", "touch ran"]));

    let _worker = Server(
        tuber(dir.path(), &["work", "-a", &url])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );
    assert!(eventually(|| dir.path().join("ran").exists()));
}

#[test]
fn the_same_relative_path_in_the_env_names_it_for_both_ends() {
    let (dir, socket) = socket_dir();
    let mut cmd = tuber(dir.path(), &["server"]);
    cmd.env("TUBER_LISTEN", "unix:tuber.sock");
    let server = Server::spawn(&mut cmd, &socket);

    let put = client(dir.path(), "unix:tuber.sock", &["put", "hi"]);
    assert_eq!(printed(put), "INSERTED 1\n");
    server.stop();
    assert!(!socket.exists(), "the socket outlived a clean shutdown");
}

#[test]
fn a_client_names_the_socket_it_could_not_reach() {
    let dir = tempfile::tempdir().unwrap();
    let out = client(dir.path(), "unix:gone.sock", &["stats"]);
    assert_eq!(out.status.code(), Some(1));
    let err = String::from_utf8(out.stderr).unwrap();
    assert!(err.contains("unix:gone.sock: No such file"), "{err}");
}

#[test]
fn a_socket_a_killed_server_left_is_replaced() {
    let (dir, socket) = socket_dir();
    Server::start(&socket, &[]).kill();
    assert!(socket.exists(), "a killed server can't have cleaned up");

    let _server = Server::start(&socket, &[]);
    let url = format!("unix:{}", socket.display());
    assert_eq!(
        printed(client(dir.path(), &url, &["put", "hi"])),
        "INSERTED 1\n"
    );
}

#[test]
fn a_live_servers_socket_is_not_taken_over() {
    let (dir, socket) = socket_dir();
    let _server = Server::start(&socket, &[]);
    let url = format!("unix:{}", socket.display());

    let log = refusal(dir.path(), &["-l", &url]);
    assert!(log.contains(&url), "{log}");
    assert!(log.contains("a server is already listening there"), "{log}");

    // The first still has it: the second didn't remove it on the way out.
    assert_eq!(
        printed(client(dir.path(), &url, &["put", "hi"])),
        "INSERTED 1\n"
    );
}

#[test]
fn a_file_that_is_not_a_socket_is_left_alone() {
    let (dir, socket) = socket_dir();
    std::fs::write(&socket, "precious").unwrap();
    let log = refusal(dir.path(), &["-l", "unix:tuber.sock"]);
    assert!(log.contains("isn't a socket"), "{log}");
    assert_eq!(std::fs::read_to_string(&socket).unwrap(), "precious");
}

#[test]
fn a_symlink_is_not_followed_to_the_socket_it_names() {
    let (dir, socket) = socket_dir();
    let target = dir.path().join("target.sock");
    // Nothing listens on it once this listener is dropped: a stale socket.
    drop(UnixListener::bind(&target).unwrap());
    std::os::unix::fs::symlink(&target, &socket).unwrap();
    let log = refusal(dir.path(), &["-l", "unix:tuber.sock"]);
    assert!(log.contains("isn't a socket"), "{log}");
    assert!(target.exists());
}

#[test]
fn a_bad_path_is_refused_by_name() {
    let dir = tempfile::tempdir().unwrap();
    let log = refusal(dir.path(), &["-l", "unix:"]);
    assert!(log.contains("needs a path"), "{log}");

    let log = refusal(dir.path(), &["-l", "unix:missing/tuber.sock"]);
    assert!(log.contains("unix:missing/tuber.sock"), "{log}");
    assert!(log.contains("No such file"), "{log}");

    let long = format!("unix:{}", "x".repeat(200));
    let log = refusal(dir.path(), &["-l", &long]);
    assert!(log.contains("can't listen on unix:xxx"), "{log}");
}

#[test]
fn a_socket_another_server_has_since_made_is_left_at_shutdown() {
    let (_dir, socket) = socket_dir();
    let server = Server::start(&socket, &[]);
    // Someone removes the file by hand, and something else listens there.
    std::fs::remove_file(&socket).unwrap();
    let _other = UnixListener::bind(&socket).unwrap();
    server.stop();
    assert!(socket.exists(), "removed a socket it didn't make");
}

#[test]
fn the_log_says_where_it_listens_and_which_flags_it_ignores() {
    let (dir, socket) = socket_dir();
    let mut child = tuber(dir.path(), &["server", "-V", "-l", "unix:tuber.sock"])
        .args(["-p", "11399"])
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let up = eventually(|| UnixStream::connect(&socket).is_ok());
    let _ = child.kill();
    let out = child.wait_with_output().unwrap();
    let log = String::from_utf8(out.stdout).unwrap();

    assert!(up, "{log}");
    assert!(log.contains("listening on unix:tuber.sock "), "{log}");
    assert!(log.contains("--port / TUBER_PORT is ignored"), "{log}");
    // Not given, so nothing to warn of; and there's none on a Unix socket.
    assert!(!log.contains("tcp-keepalive"), "{log}");
}

#[test]
fn metrics_are_served_for_a_unix_socket_server() {
    let (_dir, socket) = socket_dir();
    let listen = format!("unix:{}", socket.display());
    // Port 0, so the system picks a port no other test can have; the log
    // says which. A port found free beforehand could be taken in between.
    let args = ["server", "-V", "-l", &listen, "--metrics-port", "0"];
    let mut child = tuber(socket.parent().unwrap(), &args)
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let port: u16 = lines
        .by_ref()
        .map_while(Result::ok)
        .find_map(|line| {
            let (_, rest) = line.split_once("metrics endpoint on 127.0.0.1:")?;
            rest.split('/').next()?.parse().ok()
        })
        .expect("the server never said where its metrics port is");
    // Keep the pipe drained so the server never blocks on a log line.
    std::thread::spawn(move || lines.for_each(drop));
    let _server = Server(child);
    // `/metrics` is a 503 until the queue listens.
    assert!(eventually(|| answers(&socket)), "nothing answers");

    let mut conn = std::net::TcpStream::connect(("127.0.0.1", port)).unwrap();
    conn.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    conn.write_all(b"GET /metrics HTTP/1.1\r\nHost: t\r\n\r\n")
        .unwrap();
    let mut reply = String::new();
    conn.read_to_string(&mut reply).unwrap();
    assert!(reply.starts_with("HTTP/1.1 200"), "{reply}");
    assert!(reply.contains("tuber_tcp_keepalive_seconds 0"), "{reply}");
}

/// A worker that says `quit` while it waits in a reserve, and goes, is done
/// with its session. Its `quit` is read only once the reserve is answered, and
/// on a Unix socket writing that answer fails at once.
#[test]
fn a_quit_behind_a_reserve_still_ends_the_session() {
    let (_dir, socket) = socket_dir();
    let _server = Server::start(&socket, &[]);
    let mut other = Conn::open(&socket);
    let mut worker = Conn::open(&socket);
    other.send("put 0 0 600 1\r\na\r\n");
    assert_eq!(other.line(), "INSERTED 1");
    assert_eq!(worker.ask("session s"), "SESSION new");
    assert_eq!(worker.ask("reserve"), "RESERVED 1 1");
    assert_eq!(worker.line(), "a");
    worker.send("reserve\r\n");
    assert!(eventually(|| {
        Conn::open(&socket).tube_stat("default", "current-waiting") == "1"
    }));
    worker.send("quit\r\n");
    drop(worker);

    other.send("put 0 0 600 1\r\nb\r\n");
    assert_eq!(other.line(), "INSERTED 2");
    assert!(
        eventually(|| { Conn::open(&socket).tube_stat("default", "current-jobs-ready") == "2" }),
        "reserved: {}",
        other.tube_stat("default", "current-jobs-reserved")
    );
}
