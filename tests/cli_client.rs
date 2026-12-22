//! Client subcommands (`put`, `stats`, `tubes`, `work`) run as the real binary
//! against a real server: exit status on rejected puts, where the server
//! address comes from (`-a`, then `TUBER_URL`, `TUBER_ADDR`, `BEANSTALKD_URL`),
//! and output into a pipe whose reader has gone (`tuber … | head`).

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::process::{Child, Command, Output, Stdio};
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

fn bin() -> &'static str {
    env!("CARGO_BIN_EXE_tuber")
}

/// Address env vars, cleared from every client run so tests are hermetic
/// regardless of the environment `cargo test` inherits.
const ADDR_ENVS: &[&str] = &["TUBER_URL", "TUBER_ADDR", "BEANSTALKD_URL"];

/// Nothing listens here: a client that dials it fails to connect.
const DEAD_ADDR: &str = "127.0.0.1:1";

/// A `tuber server` on a free loopback port, killed on drop.
struct Server {
    child: Child,
    port: u16,
}

/// Held by `Server::start` until its server is listening. A port from binding
/// port 0 is only free, not reserved: until the spawned server binds it, a
/// test starting in parallel can be handed the same one. That second server
/// dies with EADDRINUSE while its readiness probe connects to the first, so
/// the two tests share a server -- job ids collide, and once one test ends
/// and kills it the other gets `Connection refused`.
///
/// It isn't enough on macOS, where a socket can't be made close-on-exec in one
/// step: a client that another test spawns at the wrong moment inherits the
/// socket the port came from, and holds the port until it exits. So
/// `try_start` checks whose server answers.
static STARTING: Mutex<()> = Mutex::new(());

impl Server {
    fn start(extra_args: &[&str]) -> Server {
        let _starting = STARTING.lock().unwrap_or_else(PoisonError::into_inner);
        (0..5)
            .find_map(|_| Server::try_start(extra_args))
            .expect("a tuber server on a port of its own")
    }

    /// `None` if something else got the port first.
    fn try_start(extra_args: &[&str]) -> Option<Server> {
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .and_then(|l| l.local_addr())
            .expect("bind ephemeral port")
            .port();
        let child = Command::new(bin())
            .args(["server", "-l", "127.0.0.1", "-p", &port.to_string()])
            .args(extra_args)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn tuber server");
        let mut server = Server { child, port };
        for _ in 0..100 {
            if server.answers() {
                return Some(server);
            }
            if server.child.try_wait().unwrap().is_some() {
                return None;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        panic!(
            "tuber server never accepted connections on {}",
            server.addr()
        );
    }

    /// Whether it's this server that answers on its port.
    fn answers(&self) -> bool {
        let Ok(mut conn) = TcpStream::connect(self.addr()) else {
            return false;
        };
        conn.set_read_timeout(Some(Duration::from_secs(1))).unwrap();
        let pid = format!("pid: {}", self.child.id());
        conn.write_all(b"stats\r\n").is_ok()
            && BufReader::new(conn)
                .lines()
                .map_while(Result::ok)
                .any(|line| line == pid)
    }

    fn addr(&self) -> String {
        format!("127.0.0.1:{}", self.port)
    }

    /// `current-jobs-ready` for `tube`.
    fn ready_count(&self, tube: &str) -> u64 {
        self.tube_stat(tube, "current-jobs-ready")
    }

    /// Put `body` into `tube` over the protocol directly, as the `tuber` CLI
    /// can't send every body: one with a NUL byte, say.
    fn put_raw(&self, tube: &str, body: &[u8]) {
        let mut conn = TcpStream::connect(self.addr()).unwrap();
        let mut request = format!("use {tube}\r\nput 0 0 60 {}\r\n", body.len()).into_bytes();
        request.extend_from_slice(body);
        request.extend_from_slice(b"\r\n");
        conn.write_all(&request).unwrap();
        let mut reader = BufReader::new(conn);
        let (mut using, mut inserted) = (String::new(), String::new());
        reader.read_line(&mut using).unwrap();
        reader.read_line(&mut inserted).unwrap();
        assert!(
            inserted.starts_with("INSERTED"),
            "put answered {inserted:?}"
        );
    }

    /// One field of `stats-tube <tube>` (0 if there is no such tube), read
    /// over the protocol directly so the check doesn't depend on the client
    /// code under test.
    fn tube_stat(&self, tube: &str, field: &str) -> u64 {
        let Some(body) = self.stats(&format!("stats-tube {tube}")) else {
            return 0;
        };
        body.lines()
            .find_map(|l| l.strip_prefix(field)?.strip_prefix(": "))
            .unwrap()
            .parse()
            .unwrap()
    }

    /// One field of the server's `stats`.
    fn stat(&self, field: &str) -> u64 {
        let body = self.stats("stats").unwrap();
        body.lines()
            .find_map(|l| l.strip_prefix(field)?.strip_prefix(": "))
            .unwrap()
            .parse()
            .unwrap()
    }

    /// A stats command's reply, `None` for `NOT_FOUND`.
    fn stats(&self, cmd: &str) -> Option<String> {
        let mut conn = TcpStream::connect(self.addr()).unwrap();
        conn.write_all(format!("{cmd}\r\n").as_bytes()).unwrap();
        let mut reader = BufReader::new(conn);
        let mut header = String::new();
        reader.read_line(&mut header).unwrap();
        if header.starts_with("NOT_FOUND") {
            return None;
        }
        let len: usize = header.trim().strip_prefix("OK ").unwrap().parse().unwrap();
        let mut body = vec![0u8; len + 2];
        reader.read_exact(&mut body).unwrap();
        Some(String::from_utf8(body).unwrap())
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Spawn `tuber <args>` with `envs` as the only address env vars, feeding
/// `stdin` if given.
fn spawn(
    args: &[&str],
    envs: &[(&str, &str)],
    stdin: Option<&str>,
    stdout: Stdio,
    stderr: Stdio,
) -> Child {
    let mut cmd = Command::new(bin());
    cmd.args(args)
        .stdin(Stdio::piped())
        .stdout(stdout)
        .stderr(stderr);
    for e in ADDR_ENVS {
        cmd.env_remove(e);
    }
    for (k, v) in envs {
        cmd.env(k, v);
    }
    let mut child = cmd.spawn().expect("spawn tuber client");
    let mut pipe = child.stdin.take().unwrap();
    if let Some(input) = stdin {
        pipe.write_all(input.as_bytes()).unwrap();
    }
    drop(pipe);
    child
}

/// Run `tuber <args>` to completion, capturing its output.
fn run(args: &[&str], envs: &[(&str, &str)], stdin: Option<&str>) -> Output {
    spawn(args, envs, stdin, Stdio::piped(), Stdio::piped())
        .wait_with_output()
        .unwrap()
}

/// A pipe whose read end is already closed, so the first write to it fails
/// with EPIPE -- what `| head` does, minus the race.
fn closed_pipe() -> Stdio {
    let (reader, writer) = std::io::pipe().unwrap();
    drop(reader);
    writer.into()
}

/// Run `tuber <args>` with stdout -- and stderr too, if `close_stderr` --
/// writing into a closed pipe. Otherwise stderr is captured.
fn run_into_closed_pipe(args: &[&str], stdin: Option<&str>, close_stderr: bool) -> Output {
    let stderr = if close_stderr {
        closed_pipe()
    } else {
        Stdio::piped()
    };
    spawn(args, &[], stdin, closed_pipe(), stderr)
        .wait_with_output()
        .unwrap()
}

/// Exited with `code`, not a panic (which exits 101 and says "panicked").
fn assert_exit(out: &Output, code: i32) {
    assert!(
        !stderr(out).contains("panicked"),
        "tuber panicked: {}",
        stderr(out)
    );
    assert_eq!(out.status.code(), Some(code), "stderr: {}", stderr(out));
}

fn stdout(out: &Output) -> String {
    String::from_utf8_lossy(&out.stdout).into_owned()
}

fn stderr(out: &Output) -> String {
    String::from_utf8_lossy(&out.stderr).into_owned()
}

// --- `tuber put` exit status -------------------------------------------------

#[test]
fn put_rejected_by_the_server_exits_nonzero() {
    let server = Server::start(&["-z", "10"]);
    let out = run(
        &["put", "-a", &server.addr(), "longer than ten bytes"],
        &[],
        None,
    );
    assert_eq!(stdout(&out), "JOB_TOO_BIG\n");
    assert!(
        !out.status.success(),
        "a rejected put must not exit 0; stderr: {}",
        stderr(&out)
    );
}

#[test]
fn put_from_stdin_reports_every_line_then_exits_nonzero_if_any_was_rejected() {
    let server = Server::start(&["-z", "10"]);
    let out = run(
        &["put", "-a", &server.addr()],
        &[],
        Some("short\nthis line is longer than ten bytes\nok\n"),
    );
    // The rejection doesn't stop the run: the line after it is still put.
    assert_eq!(stdout(&out), "INSERTED 1\nJOB_TOO_BIG\nINSERTED 2\n");
    assert_eq!(server.ready_count("default"), 2);
    assert_eq!(out.status.code(), Some(1), "stderr: {}", stderr(&out));
    assert!(
        stderr(&out).contains("1 of 3"),
        "stderr should count the rejections: {}",
        stderr(&out)
    );
}

/// Lines piped in go in batches, past one batch's worth, every line answered
/// in order and queued in order.
#[test]
fn put_from_stdin_puts_every_line_in_order_across_batches() {
    let server = Server::start(&[]);
    let input: String = (1..=2500).map(|i| format!("job {i}\n")).collect();
    let out = run(&["put", "-a", &server.addr()], &[], Some(&input));
    assert!(out.status.success(), "stderr: {}", stderr(&out));
    let want: String = (1..=2500).map(|i| format!("INSERTED {i}\n")).collect();
    assert_eq!(stdout(&out), want);
    assert_eq!(server.ready_count("default"), 2500);
    assert_eq!(server.tube_stat("default", "total-jobs"), 2500);
}

/// A batch stops at the first job refused, so the CLI sends the rest again:
/// each line still gets its own answer, as one put at a time gave it.
#[test]
fn put_from_stdin_answers_every_line_when_the_server_fills_up() {
    // Room for three jobs and part of another.
    let limit = (3 * tuber::memory::JOB + 100).to_string();
    let server = Server::start(&["--max-jobs-size", &limit]);
    let out = run(&["put", "-a", &server.addr()], &[], Some("a\nb\nc\nd\ne\n"));
    assert_eq!(
        stdout(&out),
        "INSERTED 1\nINSERTED 2\nINSERTED 3\nOUT_OF_MEMORY\nOUT_OF_MEMORY\n"
    );
    assert_eq!(out.status.code(), Some(1), "stderr: {}", stderr(&out));
    assert!(stderr(&out).contains("2 of 5"), "{}", stderr(&out));
}

#[test]
fn put_that_is_accepted_or_deduplicated_exits_zero() {
    let server = Server::start(&[]);
    let first = run(&["put", "-a", &server.addr(), "-i", "k", "x"], &[], None);
    let dup = run(&["put", "-a", &server.addr(), "-i", "k", "x"], &[], None);
    assert_eq!(stdout(&first), "INSERTED 1\n");
    assert!(first.status.success(), "stderr: {}", stderr(&first));
    // A dedup hit is the idempotency key working, not a failure.
    assert_eq!(stdout(&dup), "INSERTED 1 READY\n");
    assert!(dup.status.success(), "stderr: {}", stderr(&dup));
    assert_eq!(stderr(&dup), "", "a dedup against a live job is no news");
}

#[test]
fn put_defaults_to_priority_65536_and_ttr_120() {
    // As tuber-ruby and beaneater put, so a job put by hand queues
    // alongside theirs rather than ahead.
    let server = Server::start(&[]);
    let put = run(&["put", "-a", &server.addr(), "x"], &[], None);
    assert_eq!(stdout(&put), "INSERTED 1\n");

    let mut conn = TcpStream::connect(server.addr()).unwrap();
    conn.write_all(b"stats-job 1\r\n").unwrap();
    let mut reader = BufReader::new(conn);
    let mut yaml = String::new();
    let mut line = String::new();
    while !line.trim_end().starts_with("file:") {
        line.clear();
        reader.read_line(&mut line).unwrap();
        yaml.push_str(&line);
    }
    assert!(yaml.lines().any(|l| l == "pri: 65536"), "{yaml}");
    assert!(yaml.lines().any(|l| l == "ttr: 120"), "{yaml}");
}

#[test]
fn put_deduplicated_against_a_buried_job_warns() {
    let server = Server::start(&[]);
    let first = run(&["put", "-a", &server.addr(), "-i", "k", "x"], &[], None);
    assert!(first.status.success(), "stderr: {}", stderr(&first));

    let mut conn = TcpStream::connect(server.addr()).unwrap();
    conn.write_all(b"reserve-with-timeout 0\r\nbury 1 0\r\n")
        .unwrap();
    let mut reader = BufReader::new(conn);
    for expected in ["RESERVED 1 1", "x", "BURIED"] {
        let mut line = String::new();
        reader.read_line(&mut line).unwrap();
        assert_eq!(line.trim_end(), expected);
    }

    let dup = run(&["put", "-a", &server.addr(), "-i", "k", "x"], &[], None);
    assert_eq!(stdout(&dup), "INSERTED 1 KICKED\n");
    // The job will run again, so this is a success. But it failed before, and
    // from cron, stderr is the only place that gets noticed.
    assert!(dup.status.success(), "stderr: {}", stderr(&dup));
    assert!(
        stderr(&dup).contains("buried job 1, and kicked it"),
        "a put that kicks a buried job should say so: {:?}",
        stderr(&dup)
    );
}

// --- schedules ---------------------------------------------------------------

/// Sync `entries` — (name, tube, tags and spec) — for `owner`, over the
/// protocol directly.
fn sync_schedules(server: &Server, owner: &str, entries: &[(&str, &str, &str)]) {
    let mut conn = TcpStream::connect(server.addr()).unwrap();
    let mut wire = format!("schedule-begin {owner}\r\n");
    for (name, tube, rest) in entries {
        wire.push_str(&format!(
            "schedule-put {name} {tube} 1024 0 120 2 {rest}\r\n{{}}\r\n"
        ));
    }
    wire.push_str("schedule-commit\r\n");
    conn.write_all(wire.as_bytes()).unwrap();
    let mut reader = BufReader::new(conn);
    let mut last = String::new();
    for _ in 0..entries.len() + 2 {
        last.clear();
        reader.read_line(&mut last).unwrap();
    }
    assert!(last.starts_with("SYNCED"), "{last:?}");
}

#[test]
fn schedules_lists_entries_with_their_next_fire() {
    let server = Server::start(&[]);
    let none = run(&["schedules", "-a", &server.addr()], &[], None);
    assert!(none.status.success(), "stderr: {}", stderr(&none));
    assert_eq!(stdout(&none), "No schedules.\n");

    sync_schedules(
        &server,
        "splat",
        &[("retention", "maint", "con:1 0 2 * * * Australia/Melbourne")],
    );
    sync_schedules(&server, "booko", &[("ping", "jobs", "@hourly")]);

    let all = run(&["schedules", "-a", &server.addr()], &[], None);
    assert!(all.status.success(), "stderr: {}", stderr(&all));
    let out = stdout(&all);
    let lines: Vec<&str> = out.lines().collect();
    assert_eq!(lines.len(), 2, "{out}");
    assert!(
        lines[0].starts_with("booko ping: @hourly -> jobs next="),
        "{out}"
    );
    assert!(lines[0].contains(":00:00+00:00 last=-"), "{out}");
    assert!(
        lines[1].starts_with("splat retention: 0 2 * * * Australia/Melbourne -> maint next="),
        "{out}"
    );
    // 02:00 Melbourne time, at +10:00 or +11:00 depending on the season.
    assert!(lines[1].contains("T02:00:00+1"), "{out}");

    let one = run(
        &["schedules", "-o", "splat", "-a", &server.addr()],
        &[],
        None,
    );
    assert_eq!(stdout(&one).lines().count(), 1, "{}", stdout(&one));
}

// --- server address ----------------------------------------------------------

#[test]
fn put_reads_tuber_url() {
    let server = Server::start(&[]);
    let out = run(
        &["put", "-t", "env", "x"],
        &[("TUBER_URL", &server.addr())],
        None,
    );
    assert!(out.status.success(), "stderr: {}", stderr(&out));
    assert_eq!(server.ready_count("env"), 1);
}

#[test]
fn tuber_url_beats_tuber_addr_which_beats_beanstalkd_url() {
    let server = Server::start(&[]);
    let good = server.addr();
    for envs in [
        vec![("TUBER_URL", good.as_str()), ("TUBER_ADDR", DEAD_ADDR)],
        vec![("TUBER_URL", good.as_str()), ("BEANSTALKD_URL", DEAD_ADDR)],
        vec![("TUBER_ADDR", good.as_str()), ("BEANSTALKD_URL", DEAD_ADDR)],
        vec![("BEANSTALKD_URL", good.as_str())],
    ] {
        let out = run(&["put", "-t", "env", "x"], &envs, None);
        assert!(out.status.success(), "{envs:?}: stderr: {}", stderr(&out));
    }
    assert_eq!(server.ready_count("env"), 4);
}

#[test]
fn an_empty_env_var_falls_through_to_the_next() {
    let server = Server::start(&[]);
    let out = run(
        &["put", "-t", "env", "x"],
        &[("TUBER_URL", ""), ("TUBER_ADDR", &server.addr())],
        None,
    );
    assert!(out.status.success(), "stderr: {}", stderr(&out));
    assert_eq!(server.ready_count("env"), 1);
}

#[test]
fn addr_flag_beats_env() {
    let server = Server::start(&[]);
    let out = run(
        &["put", "-a", &server.addr(), "-t", "env", "x"],
        &[("TUBER_URL", DEAD_ADDR)],
        None,
    );
    assert!(out.status.success(), "stderr: {}", stderr(&out));
    assert_eq!(server.ready_count("env"), 1);
}

#[test]
fn port_only_address_means_localhost() {
    let server = Server::start(&[]);
    let port_only = format!(":{}", server.port);
    let flag = run(&["put", "-a", &port_only, "-t", "env", "x"], &[], None);
    let env = run(
        &["put", "-t", "env", "x"],
        &[("TUBER_URL", &port_only)],
        None,
    );
    assert!(flag.status.success(), "-a :port: {}", stderr(&flag));
    assert!(env.status.success(), "TUBER_URL=:port: {}", stderr(&env));
    assert_eq!(server.ready_count("env"), 2);
}

#[test]
fn stats_and_tubes_read_tuber_url() {
    let server = Server::start(&[]);
    let envs = [("TUBER_URL", server.addr())];
    let envs: Vec<(&str, &str)> = envs.iter().map(|(k, v)| (*k, v.as_str())).collect();

    let put = run(&["put", "-t", "env", "x"], &envs, None);
    assert!(put.status.success(), "put: {}", stderr(&put));

    let tubes = run(&["tubes"], &envs, None);
    assert!(tubes.status.success(), "tubes: {}", stderr(&tubes));
    assert!(
        stdout(&tubes).contains("env: ready=1"),
        "{}",
        stdout(&tubes)
    );

    let stats = run(&["stats", "-t", "env"], &envs, None);
    assert!(stats.status.success(), "stats: {}", stderr(&stats));
    assert!(
        stdout(&stats).contains("current-jobs-ready: 1"),
        "{}",
        stdout(&stats)
    );
}

#[test]
fn tubes_counts_jobs_held_for_their_group() {
    let server = Server::start(&[]);
    let addr = server.addr();
    for flags in [["--grp", "g"], ["--aft", "g"]] {
        let mut args = vec!["put", "-a", &addr, "-t", "pipe"];
        args.extend(flags);
        args.push("x");
        let put = run(&args, &[], None);
        assert!(put.status.success(), "put: {}", stderr(&put));
    }

    let tubes = run(&["tubes", "-a", &addr], &[], None);
    assert!(tubes.status.success(), "tubes: {}", stderr(&tubes));
    assert!(
        stdout(&tubes).contains("pipe: ready=1 reserved=0 delayed=0 held=1 buried=0"),
        "{}",
        stdout(&tubes)
    );
}

// --- output into a closed pipe (`tuber … | head`) ----------------------------

#[test]
fn tubes_into_a_closed_pipe_exits_cleanly() {
    let server = Server::start(&[]);
    for tube in ["a", "b", "c"] {
        run(&["put", "-a", &server.addr(), "-t", tube, "x"], &[], None);
    }
    let out = run_into_closed_pipe(&["tubes", "-a", &server.addr()], None, false);
    assert_exit(&out, 0);
}

#[test]
fn stats_into_a_closed_pipe_exits_cleanly() {
    let server = Server::start(&[]);
    let out = run_into_closed_pipe(&["stats", "-a", &server.addr()], None, false);
    assert_exit(&out, 0);
}

#[test]
fn put_into_a_closed_pipe_still_puts_every_line() {
    // Losing the reader of the replies must not lose the jobs: before, the
    // first reply's println! panicked and only one of these was ever put.
    let server = Server::start(&[]);
    let out = run_into_closed_pipe(&["put", "-a", &server.addr()], Some("a\nb\nc\n"), false);
    assert_exit(&out, 0);
    assert_eq!(server.ready_count("default"), 3);
}

#[test]
fn rejected_put_with_both_pipes_closed_still_exits_1() {
    // The rejection count can't be reported anywhere, but the exit status
    // still has to say the run failed.
    let server = Server::start(&["-z", "10"]);
    let out = run_into_closed_pipe(
        &["put", "-a", &server.addr()],
        Some("short\nlonger than ten bytes\n"),
        true,
    );
    assert_eq!(out.status.code(), Some(1), "101 means it panicked");
    assert_eq!(server.ready_count("default"), 1);
}

#[test]
fn work_buries_a_job_no_shell_can_run_and_carries_on() {
    // `sh -c` can't be given either body: no argument can hold a NUL byte,
    // and none can be 2 MB (Linux allows 128 KiB, macOS 1 MiB for them all).
    // Each is buried, and the workers go on to the next job rather than
    // stopping, or ending their sessions so the server puts it back.
    let server = Server::start(&["-z", "4m"]);
    server.put_raw("w", b"true\0x");
    let mut long = b": ".to_vec();
    long.resize(2_000_000, b'x');
    server.put_raw("w", &long);
    let log = tempfile::NamedTempFile::new().unwrap();
    let mut worker = spawn(
        &["work", "-a", &server.addr(), "-t", "w", "-j", "2"],
        &[],
        None,
        Stdio::null(),
        log.reopen().unwrap().into(),
    );

    let until = |field: &str, n: u64| {
        (0..100).any(|_| {
            std::thread::sleep(Duration::from_millis(50));
            server.tube_stat("w", field) == n
        })
    };
    assert!(until("current-jobs-buried", 2), "both weren't buried");
    run(&["put", "-a", &server.addr(), "-t", "w", "true"], &[], None);
    assert!(until("cmd-delete", 1), "the workers didn't go on");
    assert!(worker.try_wait().unwrap().is_none(), "the workers stopped");

    Command::new("kill")
        .args(["-TERM", &worker.id().to_string()])
        .status()
        .unwrap();
    assert_eq!(worker.wait().unwrap().code(), Some(0));
    let log = std::fs::read_to_string(log.path()).unwrap();
    assert_eq!(log.matches("can't be run").count(), 2, "{log}");
    assert!(!log.contains("session ended"), "{log}");
}

#[test]
fn work_says_why_it_buried_a_job() {
    let server = Server::start(&["-z", "4m"]);
    for body in ["exit 3", "kill -9 $$"] {
        run(&["put", "-a", &server.addr(), "-t", "w", body], &[], None);
    }
    server.put_raw("w", b"true\0x");
    let mut worker = spawn(
        &["work", "-a", &server.addr(), "-t", "w"],
        &[],
        None,
        Stdio::null(),
        Stdio::null(),
    );
    let buried = (0..100).any(|_| {
        std::thread::sleep(Duration::from_millis(50));
        server.tube_stat("w", "current-jobs-buried") == 3
    });
    worker.kill().unwrap();
    worker.wait().unwrap();
    assert!(buried, "they weren't all buried");
    for (id, why) in [(1, "exit-3"), (2, "signal-9"), (3, "cannot-run")] {
        let stats = server.stats(&format!("stats-job {id}")).unwrap();
        assert!(
            stats.contains(&format!("\nbury-reason: \"{why}\"\n")),
            "{stats}"
        );
    }
}

#[test]
fn work_keeps_working_when_its_log_pipe_closes() {
    // `tuber work 2>&1 | grep -m1 completed`: once grep exits, every worker
    // log line hits a dead pipe. That must not take the worker down.
    let server = Server::start(&[]);
    run(&["put", "-a", &server.addr(), "-t", "w", "true"], &[], None);
    let mut worker = spawn(
        &["work", "-a", &server.addr(), "-t", "w"],
        &[],
        None,
        Stdio::null(),
        closed_pipe(),
    );

    let mut deleted = 0;
    for _ in 0..100 {
        deleted = server.tube_stat("w", "cmd-delete");
        if deleted == 1 {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }

    // Shut down the way `timeout` or Ctrl-C would.
    Command::new("kill")
        .args(["-TERM", &worker.id().to_string()])
        .status()
        .unwrap();
    let status = worker.wait().unwrap();

    assert_eq!(deleted, 1, "the worker never finished the job");
    assert_eq!(status.code(), Some(0), "101 means it panicked");
}

/// A job body that writes what `tuber work` told it about its job into `out`.
fn tell(out: &std::path::Path) -> String {
    format!(
        "echo \"$TUBER_JOB_ID $TUBER_TUBE $TUBER_TTR $TUBER_RESERVES\" > '{}'",
        out.display()
    )
}

/// What a [`tell`] job wrote, once it has.
fn told(out: &std::path::Path) -> String {
    for _ in 0..100 {
        let written = std::fs::read_to_string(out).unwrap();
        if let Some(line) = written.strip_suffix('\n') {
            return line.to_string();
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    panic!("the job never ran");
}

#[test]
fn work_takes_the_ttr_from_reserve_meta_and_touches_in_time() {
    // The TTR comes on the RESERVED line, with no `stats-job` for it, and
    // the job, which runs past it, is touched in time.
    let server = Server::start(&[]);
    let put = ["put", "-a", &server.addr(), "-t", "w", "--ttr", "2"];
    run(&[&put[..], &["sleep 3"]].concat(), &[], None);
    let mut worker = spawn(
        &["work", "-a", &server.addr(), "-t", "w"],
        &[],
        None,
        Stdio::null(),
        Stdio::null(),
    );
    let finished = (0..200).any(|_| {
        std::thread::sleep(Duration::from_millis(50));
        server.stat("cmd-delete") == 1
    });
    worker.kill().unwrap();
    worker.wait().unwrap();

    assert!(finished, "the worker never finished the job");
    assert_eq!(server.stat("job-timeouts"), 0, "it wasn't touched in time");
    assert_eq!(server.stat("cmd-stats-job"), 0);
}

#[test]
fn work_tells_the_command_which_job_it_runs() {
    let server = Server::start(&[]);
    let out = tempfile::NamedTempFile::new().unwrap();
    let put = ["put", "-a", &server.addr(), "-t", "w", "--ttr", "30"];
    run(&[&put[..], &[&tell(out.path())]].concat(), &[], None);
    // Reserved and released once already, so the worker's is the second try.
    let mut conn = TcpStream::connect(server.addr()).unwrap();
    conn.write_all(b"watch w\r\nreserve\r\nrelease 1 0 0\r\n")
        .unwrap();
    let released = BufReader::new(conn)
        .lines()
        .map_while(Result::ok)
        .any(|line| line == "RELEASED");
    assert!(released);

    let mut worker = spawn(
        &["work", "-a", &server.addr(), "-t", "w"],
        &[],
        None,
        Stdio::null(),
        Stdio::null(),
    );
    let told = told(out.path());
    worker.kill().unwrap();
    worker.wait().unwrap();
    assert_eq!(told, "1 w 30 2");
}

/// A server without `reserve-meta`, which answers it with `refusal` and
/// `stats-job 7` with `stats_job`. It hands `tuber work` job 7, whose body
/// is `body`, then nothing more. Returns its address and the commands it has
/// been sent so far.
fn without_reserve_meta(
    refusal: &'static str,
    stats_job: String,
    body: String,
) -> (String, std::sync::Arc<Mutex<Vec<String>>>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let seen = std::sync::Arc::new(Mutex::new(Vec::new()));
    let sent = std::sync::Arc::clone(&seen);
    std::thread::spawn(move || {
        let (conn, _) = listener.accept().unwrap();
        let mut out = conn.try_clone().unwrap();
        let mut handed = false;
        for line in BufReader::new(conn).lines().map_while(Result::ok) {
            sent.lock().unwrap().push(line.clone());
            let reply = match line.split(' ').next().unwrap() {
                "watch" => "WATCHING 2".to_string(),
                "ignore" => "WATCHING 1".to_string(),
                "reserve-meta" => refusal.to_string(),
                "reserve-with-timeout" if handed => continue,
                "reserve-with-timeout" => {
                    handed = true;
                    format!("RESERVED 7 {}\r\n{body}", body.len())
                }
                "stats-job" => format!("OK {}\r\n{stats_job}", stats_job.len()),
                "touch" => "TOUCHED".to_string(),
                "delete" => "DELETED".to_string(),
                _ => "UNKNOWN_COMMAND".to_string(),
            };
            if out.write_all(format!("{reply}\r\n").as_bytes()).is_err() {
                break;
            }
        }
    });
    (addr, seen)
}

#[test]
fn work_asks_stats_job_where_reserve_meta_is_refused() {
    // An older tuber answers `UNKNOWN_COMMAND` and quotes the tube's name;
    // beanstalkd answers `BAD_FORMAT` and doesn't.
    for (refusal, tube) in [("UNKNOWN_COMMAND", "\"w\""), ("BAD_FORMAT", "w")] {
        let stats_job = format!(
            "---\nid: 7\ntube: {tube}\nstate: reserved\npri: 0\nage: 4\n\
             delay: 0\nttr: 9\ntime-left: 8\nfile: 0\nreserves: 3\n\
             timeouts: 0\nreleases: 2\nburies: 0\nkicks: 0\n"
        );
        let out = tempfile::NamedTempFile::new().unwrap();
        let (addr, seen) = without_reserve_meta(refusal, stats_job, tell(out.path()));
        let mut worker = spawn(
            &["work", "-a", &addr, "-t", "w"],
            &[],
            None,
            Stdio::null(),
            Stdio::null(),
        );
        let told = told(out.path());
        let deleted = (0..100).any(|_| {
            std::thread::sleep(Duration::from_millis(50));
            seen.lock().unwrap().iter().any(|c| c == "delete 7")
        });
        worker.kill().unwrap();
        worker.wait().unwrap();

        assert_eq!(told, "7 w 9 3", "{refusal}");
        assert!(deleted, "{refusal}: {:?}", seen.lock().unwrap());
        let seen = seen.lock().unwrap();
        assert!(seen.contains(&"reserve-meta on".to_string()), "{seen:?}");
        assert!(seen.contains(&"stats-job 7".to_string()), "{seen:?}");
    }
}

/// A server that hands `tuber work` job 7, a long sleep, and answers its
/// release with `answer`. Returns its address and the commands it's been sent.
fn answering_release(answer: &'static str) -> (String, std::sync::Arc<Mutex<Vec<String>>>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let seen = std::sync::Arc::new(Mutex::new(Vec::new()));
    let sent = std::sync::Arc::clone(&seen);
    std::thread::spawn(move || {
        let (conn, _) = listener.accept().unwrap();
        let mut out = conn.try_clone().unwrap();
        for line in BufReader::new(conn).lines().map_while(Result::ok) {
            sent.lock().unwrap().push(line.clone());
            let reply = match line.split(' ').next().unwrap() {
                "watch" => "WATCHING 2",
                "ignore" => "WATCHING 1",
                "reserve-meta" => "RESERVE_META on",
                "reserve-with-timeout" => {
                    "RESERVED 7 13 tube=w ttr=120 reserves=1\r\nexec sleep 60"
                }
                "touch" => "TOUCHED",
                "release" => answer,
                _ => "UNKNOWN_COMMAND",
            };
            if out.write_all(format!("{reply}\r\n").as_bytes()).is_err() {
                break;
            }
        }
    });
    (addr, seen)
}

/// A worker stopped partway through a job releases it. "released" is said
/// only of a job that was: beanstalkd without the memory to queue it buries
/// it, and nothing runs it until it's kicked.
#[test]
fn work_says_what_became_of_the_job_it_was_stopped_in() {
    for (answer, says) in [
        ("RELEASED", "released job 7"),
        ("BURIED", "won't run again until it's kicked"),
        ("NOT_FOUND", "releasing job 7 was answered NOT_FOUND"),
    ] {
        let (addr, seen) = answering_release(answer);
        let log = tempfile::NamedTempFile::new().unwrap();
        let mut worker = spawn(
            &["work", "-a", &addr, "-t", "w"],
            &[],
            None,
            Stdio::null(),
            log.reopen().unwrap().into(),
        );
        let read = || std::fs::read_to_string(log.path()).unwrap();
        let started = (0..100).any(|_| {
            std::thread::sleep(Duration::from_millis(50));
            read().contains("executing job 7")
        });
        assert!(started, "{answer}: {}", read());
        Command::new("kill")
            .args(["-TERM", &worker.id().to_string()])
            .status()
            .unwrap();
        assert_eq!(worker.wait().unwrap().code(), Some(0), "{answer}");
        let log = read();
        assert!(log.contains(says), "{answer}: {log}");
        assert_eq!(log.contains("released job"), answer == "RELEASED", "{log}");
        let seen = seen.lock().unwrap();
        assert_eq!(seen.last().unwrap(), "release 7 0 0", "{seen:?}");
    }
}
