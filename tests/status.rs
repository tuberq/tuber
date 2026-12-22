//! `GET /status` and `/live`, from the real binary: they're up before the
//! server is, and say what the server is doing. And what goes by them:
//! `tuber status`, and the Docker image's health check.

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

use tuber::memory;

const PATIENCE: Duration = Duration::from_secs(10);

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
        self.try_http(request).unwrap()
    }

    /// [`Self::http`], of a server that may exit before it answers.
    fn try_http(&self, request: &str) -> std::io::Result<(u16, String)> {
        let mut s = TcpStream::connect(("127.0.0.1", self.http_port))?;
        s.set_read_timeout(Some(PATIENCE))?;
        write!(s, "{request} HTTP/1.1\r\nHost: t\r\n\r\n")?;
        let mut reply = String::new();
        s.read_to_string(&mut reply)?;
        let Some((head, body)) = reply.split_once("\r\n\r\n") else {
            return Err(std::io::ErrorKind::UnexpectedEof.into());
        };
        let code = head.split(' ').nth(1).unwrap().parse().unwrap();
        Ok((code, body.to_string()))
    }

    /// `/status`'s code, and the `state` in its body.
    fn status(&self) -> (u16, String) {
        let (code, body) = self.http("GET /status");
        (code, field(&body, "state").unwrap().to_string())
    }

    /// `/live`'s code. Its body is `/status`'s.
    fn live(&self) -> u16 {
        self.http("GET /live").0
    }

    /// `tuber status` of this server: its exit code, and what it printed.
    fn asked(&self) -> (i32, String) {
        let addr = format!("127.0.0.1:{}", self.http_port);
        ran(tuber().args(["status", "-a", &addr]))
    }

    fn wait_until_primary(&self) {
        let deadline = Instant::now() + PATIENCE;
        loop {
            let got = self.status();
            if got == (200, "primary".to_string()) {
                return;
            }
            assert!(Instant::now() < deadline, "still {got:?}");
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

/// A field's value in one of `/status`'s bodies, which are flat.
fn field<'a>(json: &'a str, name: &str) -> Option<&'a str> {
    let fields = json.trim_end().strip_prefix('{')?.strip_suffix('}')?;
    fields.split(',').find_map(|field| {
        let (key, value) = field.split_once(':')?;
        (key.trim_matches('"') == name).then(|| value.trim_matches('"'))
    })
}

/// The binary, without the environment this test was given.
fn tuber() -> Command {
    without_env(Command::new(env!("CARGO_BIN_EXE_tuber")))
}

fn without_env(mut cmd: Command) -> Command {
    for (name, _) in std::env::vars_os() {
        if name.to_string_lossy().starts_with("TUBER_") {
            cmd.env_remove(name);
        }
    }
    cmd
}

/// Run it: its exit code, and what it printed to stdout and then stderr.
fn ran(cmd: &mut Command) -> (i32, String) {
    let out = cmd.output().unwrap();
    let said = [out.stdout, out.stderr].concat();
    (out.status.code().unwrap(), String::from_utf8(said).unwrap())
}

struct Client(BufReader<UnixStream>);

impl Client {
    fn send(&mut self, command: &str) -> String {
        self.0.get_mut().write_all(command.as_bytes()).unwrap();
        let mut reply = String::new();
        self.0.read_line(&mut reply).unwrap();
        reply.trim_end().to_string()
    }

    /// The body of a reply that's `OK <bytes>` and then the body, as
    /// `stats`'s is.
    fn body(&mut self, command: &str) -> String {
        let head = self.send(command);
        let bytes: usize = head.strip_prefix("OK ").unwrap().parse().unwrap();
        let mut body = vec![0; bytes + 2];
        self.0.read_exact(&mut body).unwrap();
        String::from_utf8(body).unwrap()
    }
}

#[test]
fn a_serving_server_is_primary() {
    let dir = tempfile::tempdir().unwrap();
    let server = start(dir.path(), command(dir.path(), &[]));
    server.wait_until_primary();

    // For load balancers: a HEAD gets the code alone, and a query is ignored.
    assert_eq!(server.http("HEAD /status"), (200, String::new()));
    assert_eq!(server.http("GET /status?x=1").0, 200);
    assert_eq!(server.http("GET /statuses").0, 404);
    assert_eq!(server.http("POST /status").0, 404);
    assert_eq!(server.http("HEAD /live"), (200, String::new()));
    assert_eq!(server.http("POST /live").0, 404);
}

/// It prints what `/status` says, and finds the server by the variables the
/// server's own flags are read from.
#[test]
fn tuber_status_prints_what_status_says() {
    let dir = tempfile::tempdir().unwrap();
    let mut server = start(dir.path(), command(dir.path(), &[]));
    server.wait_until_primary();
    let (_, body) = server.http("GET /status");
    assert_eq!(server.asked(), (0, body.clone()));
    let port = server.http_port.to_string();
    let by_env = || ran(tuber().arg("status").env("TUBER_METRICS_PORT", &port));
    assert_eq!(by_env(), (0, body));

    // The queue's port, or anything else that isn't `/status`.
    let addr = format!("http://127.0.0.1:{port}/metrics");
    let (code, said) = ran(tuber().args(["status", "-a", &addr]));
    assert_eq!(code, 1);
    assert!(said.contains("answered 200 OK, and not as"), "{said}");

    server.child.kill().unwrap();
    server.child.wait().unwrap();
    let (code, said) = by_env();
    assert_eq!(code, 1);
    assert!(said.contains("couldn't connect to 127.0.0.1:"), "{said}");
    let (code, said) = ran(tuber().arg("status"));
    assert_eq!(code, 1);
    assert!(said.contains("TUBER_METRICS_PORT"), "{said}");
}

/// The image's own command, run as Docker does. It asks the metrics port if
/// the environment has one, and the queue if not.
#[test]
fn the_docker_health_check_asks_whichever_port_there_is() {
    let dockerfile = include_str!("../Dockerfile").replace("\\\n", " ");
    let mut lines = dockerfile.lines();
    let line = lines.find(|l| l.starts_with("HEALTHCHECK")).unwrap();
    let (_, check) = line.split_once(" CMD ").unwrap();

    let bin = Path::new(env!("CARGO_BIN_EXE_tuber")).parent().unwrap();
    let path = std::env::join_paths(
        std::iter::once(bin.to_path_buf())
            .chain(std::env::split_paths(&std::env::var_os("PATH").unwrap())),
    );
    let mut sh = without_env(Command::new("/bin/sh"));
    sh.args(["-c", check]).env("PATH", path.unwrap());

    let dir = tempfile::tempdir().unwrap();
    let mut server = start(dir.path(), command(dir.path(), &[]));
    server.wait_until_primary();
    sh.env("TUBER_LISTEN", format!("unix:{}", server.socket.display()));
    assert_eq!(ran(&mut sh), (0, String::new()), "the queue");
    let port = server.http_port.to_string();
    let (code, said) = ran(sh.env("TUBER_METRICS_PORT", &port));
    assert_eq!(code, 0, "{said}");
    // Which `docker inspect` shows.
    assert!(said.contains(r#""state":"primary""#), "{said}");

    server.child.kill().unwrap();
    server.child.wait().unwrap();
    assert_eq!(ran(&mut sh).0, 1, "the metrics port of no server");
    assert_eq!(ran(sh.env_remove("TUBER_METRICS_PORT")).0, 1, "nor a queue");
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
        server.wait_until_primary();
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
        (503, "starting".to_string())
    );
    assert_eq!(server.http("GET /metrics").0, 503);
    // Not to be restarted, nor said to be well.
    assert_eq!(server.live(), 200);
    let (code, said) = server.asked();
    assert_eq!(code, 1, "{said}");
    assert!(said.contains(r#""state":"starting""#), "{said}");
    assert!(UnixStream::connect(&server.socket).is_err());

    std::fs::rename(&kept, &segment).unwrap();
    drop(fifo);
    server.wait_until_primary();
    assert_eq!(server.http("GET /metrics").0, 200);
    assert_eq!(server.connect().send("peek 1\r\n"), "FOUND 1 5");
}

#[test]
fn a_draining_server_says_so() {
    let dir = tempfile::tempdir().unwrap();
    let server = start(dir.path(), command(dir.path(), &[]));
    server.wait_until_primary();

    assert_eq!(server.connect().send("drain\r\n"), "DRAINING");
    assert_eq!(
        server.status(),
        (503, "draining".to_string())
    );
    // It was told to, and a restart would end the drain.
    assert_eq!(server.live(), 200);
    let (code, said) = server.asked();
    assert_eq!(code, 0, "{said}");
    assert_eq!(server.connect().send("undrain\r\n"), "NOT_DRAINING");
    assert_eq!(server.status(), (200, "primary".to_string()));
}

/// Every file is capped at 64 KiB, so the WAL fails a few hundred puts in,
/// and the server exits for its supervisor to restart, as PostgreSQL does:
/// it doesn't stay up to say so.
#[test]
fn a_server_whose_wal_fails_exits() {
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
    let mut server = start(dir.path(), cmd);
    server.wait_until_primary();

    let mut client = server.connect();
    let closed = (0..5000).any(|_| client.send("put 0 0 60 1\r\nx\r\n").is_empty());
    assert!(closed, "the 64 KiB cap never failed a WAL write");
    let status = server.child.wait().unwrap();
    assert_eq!(status.code(), Some(tuber::server::EXIT_WAL_FAILED));
}

/// A monitor sees a full server coming, and that it turned jobs away, but
/// it's still the one to send clients to: workers empty it.
#[test]
fn a_full_server_says_so_and_is_still_primary() {
    let dir = tempfile::tempdir().unwrap();
    let job = memory::job_cost(memory::body_to_store(512, false), None);
    let limit = (10 * job).to_string();
    let server = start(dir.path(), command(dir.path(), &["--max-jobs-size", &limit]));
    server.wait_until_primary();
    let (_, body) = server.http("GET /status");
    assert_eq!(
        body,
        "{\"state\":\"primary\",\"percent_full\":0.0,\"memory_percent\":0.0,\"refused_15m\":0}\n"
    );

    let mut client = server.connect();
    let put = format!("put 0 0 60 512\r\n{}\r\n", "x".repeat(512));
    for _ in 0..5 {
        assert!(client.send(&put).starts_with("INSERTED"));
    }
    let (_, body) = server.http("GET /status");
    assert_eq!(field(&body, "percent_full"), Some("50.0"), "{body}");
    for _ in 0..5 {
        assert!(client.send(&put).starts_with("INSERTED"));
    }
    assert_eq!(client.send(&put), "OUT_OF_MEMORY");
    assert_eq!(client.send(&put), "OUT_OF_MEMORY");

    let (code, body) = server.http("GET /status");
    assert_eq!(code, 200);
    assert_eq!(field(&body, "state"), Some("primary"));
    assert_eq!(field(&body, "percent_full"), Some("100.0"), "{body}");
    assert_eq!(field(&body, "refused_15m"), Some("2"), "{body}");
    let (_, metrics) = server.http("GET /metrics");
    assert!(metrics.contains("\ntuber_puts_refused_total{limit=\"memory\"} 2\n"));
    assert!(metrics.contains("\ntuber_puts_refused_total{limit=\"storage\"} 0\n"));

    // Emptied, it isn't full, but the jobs it refused were still refused.
    for id in 1..=10 {
        assert_eq!(client.send(&format!("delete {id}\r\n")), "DELETED");
    }
    let (_, body) = server.http("GET /status");
    assert_eq!(field(&body, "percent_full"), Some("0.0"), "{body}");
    assert_eq!(field(&body, "refused_15m"), Some("2"), "{body}");
}

/// 100% of storage is where puts are refused, not the whole of the limit:
/// a WAL segment's worth is kept back.
#[test]
fn a_server_out_of_storage_is_100_percent_full() {
    let dir = tempfile::tempdir().unwrap();
    let wal = dir.path().join("wal");
    let args = ["-b", wal.to_str().unwrap(), "-s", "13m"];
    let server = start(dir.path(), command(dir.path(), &args));
    server.wait_until_primary();
    let (_, body) = server.http("GET /status");
    assert_eq!(field(&body, "storage_percent"), Some("0.0"), "{body}");

    let mut client = server.connect();
    let put = format!("put 0 0 60 10000\r\n{}\r\n", "x".repeat(10_000));
    let puts = (0..1000).find(|_| client.send(&put) == "OUT_OF_STORAGE");
    assert!(puts.is_some(), "13 MiB held 1000 10 KB jobs");
    let (code, body) = server.http("GET /status");
    assert_eq!(code, 200);
    let storage: f64 = field(&body, "storage_percent").unwrap().parse().unwrap();
    assert!((99.0..=100.0).contains(&storage), "{body}");
    assert_eq!(field(&body, "percent_full"), field(&body, "storage_percent"));
    assert_eq!(field(&body, "refused_15m"), Some("1"), "{body}");
}

/// A server says which generation its WAL is, so a monitor watching two can
/// tell when both serve after a promotion. A promotion leaves a newer segment
/// of a higher generation, which every later segment keeps; a header raised
/// by hand stands in for one here.
#[test]
fn a_server_says_which_generation_it_is() {
    let dir = tempfile::tempdir().unwrap();
    let wal = dir.path().join("wal");
    let args = ["-b", wal.to_str().unwrap(), "-s", "1g"];
    let server = start(dir.path(), command(dir.path(), &args));
    server.wait_until_primary();
    let (_, body) = server.http("GET /status");
    assert_eq!(field(&body, "generation"), Some("0"), "{body}");
    drop(server);

    let newest = std::fs::read_dir(&wal)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.to_string_lossy().contains("/binlog."))
        .max()
        .unwrap();
    // The generation is the header's third u32, after the magic and the
    // version.
    let segment = std::fs::OpenOptions::new().write(true).open(&newest);
    let segment = segment.unwrap();
    std::os::unix::fs::FileExt::write_at(&segment, &3u32.to_le_bytes(), 8).unwrap();
    drop(segment);

    let server = start(dir.path(), command(dir.path(), &args));
    server.wait_until_primary();
    let (_, body) = server.http("GET /status");
    assert_eq!(field(&body, "generation"), Some("3"), "{body}");
    let stats = server.connect().body("stats\r\n");
    assert!(stats.contains("\nbinlog-generation: 3\n"), "{stats}");
    let (_, metrics) = server.http("GET /metrics");
    let gauge = "\ntuber_binlog_generation 3\n";
    assert!(metrics.contains(gauge), "{metrics}");
}

/// It asks the engine itself, not through the queue's listener, so a server
/// with no connections to spare isn't taken for a stuck one.
#[test]
fn a_server_at_its_connection_limit_is_still_primary() {
    let dir = tempfile::tempdir().unwrap();
    let server = start(dir.path(), command(dir.path(), &["--max-connections", "1"]));
    server.wait_until_primary();
    let mut client = server.connect();
    assert_eq!(client.send("use t\r\n"), "USING t");
    assert_eq!(server.status(), (200, "primary".to_string()));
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
    server.wait_until_primary();

    let held: Vec<_> = (0..100)
        .map(|_| TcpStream::connect(("127.0.0.1", server.http_port)).unwrap())
        .collect();
    std::thread::sleep(Duration::from_millis(200));
    drop(held);
    server.wait_until_primary();
}

/// A client that connected to a server that's shutting down would wait on it
/// for nothing. Refused, it can try another.
#[test]
fn a_stopping_server_has_closed_its_queue() {
    // It says so only while its last sync runs, which can be over between two
    // requests. One that never says so fails every time.
    if !(0..10).any(|_| times_it_said_stopping() > 0) {
        panic!("it stopped ten times without ever saying so");
    }
}

/// The last sync takes as long as the disk does, and a monitor that got no
/// answer during it would take a clean stop for a crash. This server has one
/// thread. If the sync held it, there'd be time for a reply or two at most.
#[test]
fn a_server_answers_all_through_its_last_sync() {
    let mut times = Vec::new();
    while times.last().is_none_or(|n| *n < 10) {
        assert!(times.len() < 10, "it said so this often: {times:?}");
        times.push(times_it_said_stopping());
    }
}

/// The last sync has a thread of its own, but does without if the system
/// won't start one: a server that waited for it would never stop, and what it
/// hadn't synced would be lost when it was killed. Root has no such limit, so
/// as root this is only a restart.
#[cfg(target_os = "linux")]
#[test]
fn a_server_that_cant_start_a_thread_still_syncs_and_stops() {
    let dir = tempfile::tempdir().unwrap();
    let wal = dir.path().join("wal");
    let args = ["-b", wal.to_str().unwrap(), "-s", "1g", "-i", "1h"];
    let mut server = start(dir.path(), command(dir.path(), &args));
    server.wait_until_primary();
    let put = "put 0 0 60 5\r\nhello\r\n";
    assert_eq!(server.connect().send(put), "INSERTED 1");

    let none = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    let pid = server.child.id() as i32;
    let capped = unsafe { libc::prlimit(pid, libc::RLIMIT_NPROC, &none, std::ptr::null_mut()) };
    assert_eq!(capped, 0, "{}", std::io::Error::last_os_error());
    server.signal(libc::SIGTERM);
    let deadline = Instant::now() + PATIENCE;
    while server.child.try_wait().unwrap().is_none() {
        assert!(Instant::now() < deadline, "it never stopped");
        std::thread::sleep(Duration::from_millis(20));
    }

    let server = start(dir.path(), command(dir.path(), &args));
    server.wait_until_primary();
    assert_eq!(server.connect().send("peek 1\r\n"), "FOUND 1 5");
}

/// Stop a server with a lot to sync, and return how many times it answered
/// `stopping` before it exited. Once it has, its queue must be closed.
fn times_it_said_stopping() -> usize {
    let dir = tempfile::tempdir().unwrap();
    // Not in `dir`: where `/tmp` is in memory, a sync takes no time.
    let disk = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let wal = disk.path().join("wal");
    // Nothing is synced until it stops, which then takes long enough to see.
    let mut args = vec!["-b", wal.to_str().unwrap(), "-s", "1g", "-i", "1h"];
    args.extend(["--threads", "1"]);
    let server = start(dir.path(), command(dir.path(), &args));
    server.wait_until_primary();
    let mut client = server.connect();
    let put = format!("put 0 0 60 1000000\r\n{}\r\n", "x".repeat(1_000_000));
    for _ in 0..60 {
        assert!(client.send(&put).starts_with("INSERTED"));
    }

    server.signal(libc::SIGTERM);
    let mut times = 0;
    while let Ok((_, body)) = server.try_http("GET /status") {
        if field(&body, "state") == Some("stopping") {
            assert!(UnixStream::connect(&server.socket).is_err());
            times += 1;
        }
    }
    times
}
