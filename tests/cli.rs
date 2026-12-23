//! CLI startup tests for the `server` subcommand, spawning the real binary.
//!
//! Regression coverage for review item #3: a persistence-only flag provided
//! via env var (e.g. `TUBER_SYNC_INTERVAL`) used to trip clap's `requires =
//! "binlog_dir"` and refuse in-memory startup. Those flags are now validated
//! after parsing: ignored (with a warning) in-memory, while the genuine
//! "persistence needs a disk budget" constraint is still enforced.

use std::collections::BTreeSet;
use std::io::Read;
use std::process::{Child, Command, Stdio};
use std::sync::Mutex;
use std::time::Duration;

fn bin() -> &'static str {
    env!("CARGO_BIN_EXE_tuber")
}

/// Startup-influencing env vars, cleared so each test is hermetic regardless
/// of the environment `cargo test` inherits.
const PERSIST_ENVS: &[&str] = &[
    "TUBER_SYNC_INTERVAL",
    "TUBER_WAL_SYNC_INTERVAL",
    "TUBER_BINLOG_DIR",
    "TUBER_MAX_STORAGE_BYTES",
    "TUBER_MIGRATE_WAL",
    "TUBER_WAL_SKIP_CORRUPT",
    "TUBER_TCP_KEEPALIVE",
];

/// The ports `free_port` has given out.
static GIVEN: Mutex<BTreeSet<u16>> = Mutex::new(BTreeSet::new());

/// Start `cmd`, but not while `free_port` has its listener. Every process here
/// is started with this.
fn spawn(cmd: &mut Command) -> Child {
    let _given = GIVEN.lock().unwrap();
    cmd.spawn().expect("spawn tuber binary")
}

/// Spawn `tuber server <extra_args>` with a hermetic env plus `envs`, piping
/// stdout (tracing's writer) and discarding stderr.
fn spawn_server(envs: &[(&str, &str)], extra_args: &[&str]) -> Child {
    let mut cmd = Command::new(bin());
    cmd.args(["server", "-l", "127.0.0.1", "-p", "0"])
        .args(extra_args)
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    for e in PERSIST_ENVS {
        cmd.env_remove(e);
    }
    for (k, v) in envs {
        cmd.env(k, v);
    }
    spawn(&mut cmd)
}

/// Let the process run briefly, then capture whether it had already exited and
/// drain its stdout. Always kills/reaps the child.
fn settle(mut child: Child) -> (Option<std::process::ExitStatus>, String) {
    std::thread::sleep(Duration::from_millis(700));
    let early = child.try_wait().expect("try_wait");
    let _ = child.kill();
    let mut out = String::new();
    if let Some(mut so) = child.stdout.take() {
        let _ = so.read_to_string(&mut out);
    }
    let _ = child.wait();
    (early, out)
}

#[test]
fn sync_interval_env_does_not_block_in_memory_start() {
    // The bug: this exited immediately with code 2 ("--binlog-dir required").
    let child = spawn_server(&[("TUBER_SYNC_INTERVAL", "50ms")], &[]);
    let (early, out) = settle(child);

    assert!(
        early.is_none(),
        "server exited early ({early:?}); TUBER_SYNC_INTERVAL must not block in-memory startup.\nstdout:\n{out}"
    );
    assert!(
        out.contains("--sync-interval") && out.contains("ignored"),
        "expected an in-memory ignore warning; stdout:\n{out}"
    );
}

#[test]
fn legacy_wal_sync_interval_env_does_not_block_in_memory_start() {
    // The deprecation shim copies this into TUBER_SYNC_INTERVAL before parse;
    // it must not resurrect the refuse-to-start behaviour either.
    let child = spawn_server(&[("TUBER_WAL_SYNC_INTERVAL", "50ms")], &[]);
    let (early, out) = settle(child);

    assert!(
        early.is_none(),
        "server exited early ({early:?}); legacy TUBER_WAL_SYNC_INTERVAL must not block in-memory startup.\nstdout:\n{out}"
    );
}

#[test]
fn legacy_wal_sync_interval_env_sets_the_sync_interval() {
    // The bug: clap read TUBER_SYNC_INTERVAL when `main` built the command,
    // before the shim copied the old var in, so this warned and then ran at
    // the 100ms default: strict mode silently relaxed.
    let dir = tempfile::tempdir().unwrap();
    let child = spawn_server(
        &[("TUBER_WAL_SYNC_INTERVAL", "0")],
        &["-V", "-b", dir.path().to_str().unwrap(), "-s", "1g"],
    );
    let (early, out) = settle(child);

    assert!(
        early.is_none(),
        "server exited early ({early:?})\nstdout:\n{out}"
    );
    assert!(
        out.contains(" sync=every-write"),
        "TUBER_WAL_SYNC_INTERVAL=0 must mean fsync on every write; stdout:\n{out}"
    );
}

#[test]
fn plain_in_memory_start_emits_no_ignore_warning() {
    // No persistence flags set: clean startup, no spurious warning.
    let child = spawn_server(&[], &[]);
    let (early, out) = settle(child);

    assert!(early.is_none(), "plain in-memory server exited early ({early:?})\nstdout:\n{out}");
    assert!(
        !out.contains("ignored"),
        "unexpected ignore warning on a plain start:\n{out}"
    );
}

#[test]
fn binlog_without_storage_budget_is_rejected() {
    // The real constraint (persistence requires a disk budget) must still be
    // enforced — moving it out of clap `requires` didn't drop it.
    let dir = std::env::temp_dir().join("tuber_cli_no_budget_test");
    let _ = std::fs::remove_dir_all(&dir);
    let child = spawn_server(&[], &["-b", dir.to_str().unwrap()]);
    let (early, out) = settle(child);
    let _ = std::fs::remove_dir_all(&dir);

    let status = early.expect("server must refuse to start with -b and no budget, but it is still running");
    assert!(!status.success(), "expected non-zero exit, got {status:?}\nstdout:\n{out}");
    assert!(
        out.contains("max-storage-bytes"),
        "expected the storage-budget error message; stdout:\n{out}"
    );
}

/// A loopback port nothing is listening on, as of now. The server logs the port
/// it was *given*, not the one it bound, so `-p 0` leaves a test nothing to
/// connect to. Not one the system gives out itself (from 32768 on Linux, 49152
/// on macOS), to the servers here with `-p 0` among others, nor one another test
/// here was given.
///
/// And not while a process is started (`spawn`). On macOS a socket is made
/// before it's closed to children, so one started just then keeps the listener,
/// and the port, for as long as it runs.
fn free_port() -> u16 {
    use std::hash::{BuildHasher, RandomState};
    let mut given = GIVEN.lock().unwrap();
    std::iter::repeat_with(|| 10_000 + (RandomState::new().hash_one(0) % 22_000) as u16)
        .filter(|&port| given.insert(port))
        .find(|&port| std::net::TcpListener::bind(("127.0.0.1", port)).is_ok())
        .unwrap()
}

/// Send one protocol line and read the one-line reply.
fn roundtrip(conn: &mut std::net::TcpStream, line: &str) -> std::io::Result<String> {
    use std::io::{BufRead, Write};
    conn.write_all(format!("{line}\r\n").as_bytes())?;
    let mut reply = String::new();
    std::io::BufReader::new(conn.try_clone()?).read_line(&mut reply)?;
    Ok(reply)
}

#[test]
fn server_survives_log_output_losing_its_reader() {
    // The crash: started as `tuber server -V ... 2>&1 | <reader>` and the reader
    // went away. tracing-subscriber's default `log_internal_errors` answers a
    // failed stdout write with `eprintln!`, which panics when stderr is the same
    // dead pipe; the panic hook's own `error!` then repeats that inside the
    // hook, and std aborts the process on the nested panic.
    let port = free_port().to_string();
    let mut cmd = Command::new(bin());
    cmd.args(["server", "-l", "127.0.0.1", "-p", &port, "-V"])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    for e in PERSIST_ENVS {
        cmd.env_remove(e);
    }
    let mut child = spawn(&mut cmd);

    // Wait for the startup line to begin, so logging is known to work before
    // we break it.
    let mut first = [0u8; 1];
    child
        .stdout
        .as_mut()
        .unwrap()
        .read_exact(&mut first)
        .expect("startup log line");

    let mut conn = (0..50)
        .find_map(|_| {
            std::net::TcpStream::connect(("127.0.0.1", port.parse::<u16>().unwrap()))
                .ok()
                .or_else(|| {
                    std::thread::sleep(Duration::from_millis(20));
                    None
                })
        })
        .expect("connect to server");
    conn.set_read_timeout(Some(Duration::from_secs(2))).unwrap();

    // Close the read ends of both pipes: every log write from here is EPIPE.
    drop(child.stdout.take());
    drop(child.stderr.take());

    // `drain` and `undrain` each emit an info! event on the way to replying.
    let drain = roundtrip(&mut conn, "drain");
    let undrain = roundtrip(&mut conn, "undrain");
    std::thread::sleep(Duration::from_millis(100));
    let status = child.try_wait().expect("try_wait");
    let _ = child.kill();
    let _ = child.wait();

    assert!(
        status.is_none(),
        "server died once its log pipe lost its reader: {status:?}"
    );
    assert_eq!(drain.expect("drain reply"), "DRAINING\r\n");
    assert_eq!(undrain.expect("undrain reply"), "NOT_DRAINING\r\n");
}

/// Start `tuber server -V <args>` and return its log, asserting it kept running.
fn running_server_log(envs: &[(&str, &str)], args: &[&str]) -> String {
    let mut all_args = vec!["-V"];
    all_args.extend_from_slice(args);
    let (early, out) = settle(spawn_server(envs, &all_args));
    assert!(early.is_none(), "{args:?} {envs:?}: exited early ({early:?})\n{out}");
    out
}

#[test]
fn tcp_keepalive_is_on_by_default_and_configurable() {
    let out = running_server_log(&[], &[]);
    assert!(out.contains("tcp-keepalive=60s"), "{out}");
    let out = running_server_log(&[], &["--tcp-keepalive", "0"]);
    assert!(out.contains("tcp-keepalive=off"), "{out}");
    let out = running_server_log(&[("TUBER_TCP_KEEPALIVE", "30")], &[]);
    assert!(out.contains("tcp-keepalive=30s"), "{out}");
}

#[test]
fn tcp_keepalive_beyond_the_kernel_limit_is_refused_at_startup() {
    // Linux caps TCP_KEEPIDLE at 32767 s. Past that every accepted socket
    // would fail to configure, so refuse the flag rather than run without.
    let (early, _) = settle(spawn_server(&[], &["--tcp-keepalive", "40000"]));
    assert!(early.is_some_and(|s| !s.success()), "{early:?}");
}

#[test]
fn a_zone_the_host_database_lacks_comes_from_the_bundled_copy() {
    // Debian trixie and Ubuntu 24.04 ship /usr/share/zoneinfo but moved the
    // legacy names, US/Pacific among them, to tzdata-legacy. A host database
    // holding only UTC stands in for one like that.
    let zoneinfo = tempfile::tempdir().unwrap();
    std::fs::copy("/usr/share/zoneinfo/UTC", zoneinfo.path().join("UTC"))
        .expect("copy the host's UTC zone");
    let port = free_port().to_string();
    let mut cmd = Command::new(bin());
    cmd.args(["server", "-l", "127.0.0.1", "-p", &port])
        .env("TZDIR", zoneinfo.path())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    for e in PERSIST_ENVS {
        cmd.env_remove(e);
    }
    let mut child = spawn(&mut cmd);
    let mut conn = (0..50)
        .find_map(|_| {
            std::net::TcpStream::connect(("127.0.0.1", port.parse::<u16>().unwrap()))
                .ok()
                .or_else(|| {
                    std::thread::sleep(Duration::from_millis(20));
                    None
                })
        })
        .expect("connect to server");
    conn.set_read_timeout(Some(Duration::from_secs(2))).unwrap();

    let begin = roundtrip(&mut conn, "schedule-begin app");
    let put = roundtrip(
        &mut conn,
        "schedule-put ping jobs 0 0 60 2 0 9 * * * US/Pacific\r\n{}",
    );
    let _ = child.kill();
    let _ = child.wait();
    assert_eq!(begin.unwrap(), "SYNCING app\r\n");
    assert_eq!(put.unwrap(), "STAGED\r\n");
}

/// Start `tuber server -l <listen> --metrics-port <mport> <args>`, and say
/// whether `/metrics` answers on each of `probes`, once it answers on the
/// first (or doesn't within a second).
#[cfg(target_os = "linux")]
fn metrics_answer_on(listen: &str, mport: u16, args: &[&str], probes: &[&str]) -> Vec<bool> {
    let port = free_port().to_string();
    let mp = mport.to_string();
    let mut cmd = Command::new(bin());
    cmd.args(["server", "-l", listen, "-p", &port, "--metrics-port", &mp])
        .args(args)
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    for e in PERSIST_ENVS {
        cmd.env_remove(e);
    }
    cmd.env_remove("TUBER_METRICS_PORT");
    cmd.env_remove("TUBER_METRICS_LISTEN");
    let mut child = spawn(&mut cmd);
    let scrape = |addr: &str| -> bool {
        use std::io::{BufRead, Write};
        let Ok(mut s) = std::net::TcpStream::connect((addr, mport)) else {
            return false;
        };
        s.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        let mut status = String::new();
        let sent = s.write_all(b"GET /metrics HTTP/1.1\r\nHost: t\r\n\r\n");
        sent.is_ok()
            && std::io::BufReader::new(s).read_line(&mut status).is_ok()
            && status.starts_with("HTTP/1.1 200")
    };
    let first = (0..50).any(|_| {
        scrape(probes[0]) || {
            std::thread::sleep(Duration::from_millis(20));
            false
        }
    });
    let mut seen = vec![first];
    seen.extend(probes[1..].iter().map(|a| scrape(a)));
    let _ = child.kill();
    let _ = child.wait();
    seen
}

#[cfg(target_os = "linux")]
#[test]
fn metrics_listen_keeps_metrics_off_the_protocol_address() {
    // Metrics bound wherever -l did, so `-l 0.0.0.0` put them on every
    // interface with no way to keep them in. All of 127/8 is loopback on
    // Linux, so 127.0.0.2 stands in for the public address.
    let mport = free_port();
    let seen = metrics_answer_on(
        "127.0.0.2",
        mport,
        &["--metrics-listen", "127.0.0.1"],
        &["127.0.0.1", "127.0.0.2"],
    );
    assert_eq!(seen, [true, false], "on 127.0.0.1, not on 127.0.0.2");

    // Without it, metrics stay where -l is, as before.
    let mport = free_port();
    let seen = metrics_answer_on("127.0.0.2", mport, &[], &["127.0.0.2", "127.0.0.1"]);
    assert_eq!(seen, [true, false], "on 127.0.0.2, not on 127.0.0.1");
}

/// `tuber check` exits 2 for "would lose data", so a usage error, which
/// clap exits 2 for, exits 3 there: the check couldn't run. Help is still 0,
/// and other subcommands keep clap's 2.
#[test]
fn check_usage_errors_exit_3_not_would_lose_data() {
    let run = |args: &[&str]| {
        let mut cmd = Command::new(bin());
        cmd.args(args).stdout(Stdio::null()).stderr(Stdio::null());
        for e in PERSIST_ENVS {
            cmd.env_remove(e);
        }
        spawn(&mut cmd).wait().unwrap().code()
    };
    assert_eq!(
        run(&["check", "-b", "/nonexistent"]),
        Some(3),
        "no --scratch"
    );
    assert_eq!(run(&["check", "--no-such-flag"]), Some(3));
    assert_eq!(run(&["check", "--help"]), Some(0));
    assert_eq!(run(&["server", "--no-such-flag"]), Some(2));
}

/// `tuber wal dump` exits 0 when every record reads, 1 for damage, and 2
/// for a segment it can't read, as for a usage error.
#[test]
fn wal_dump_exits_by_what_it_found() {
    let fixture = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/wal-v10/binlog.000002"
    );
    let dump = |args: &[&str]| {
        let mut cmd = Command::new(bin());
        cmd.args(["wal", "dump"])
            .args(args)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        let out = spawn(&mut cmd).wait_with_output().unwrap();
        (out.status.code(), String::from_utf8(out.stdout).unwrap())
    };
    let (code, text) = dump(&[fixture]);
    assert_eq!(code, Some(0));
    assert!(text.ends_with(": 31 records\n"), "{text}");

    let dir = tempfile::tempdir().unwrap();
    let mut data = std::fs::read(fixture).unwrap();
    data[680] ^= 0x10;
    let corrupt = dir.path().join("binlog.000002.corrupt");
    std::fs::write(&corrupt, data).unwrap();
    let (code, text) = dump(&["--json", corrupt.to_str().unwrap()]);
    assert_eq!(code, Some(1));
    assert!(text.contains(r#","offset":628,"type":"damaged","bytes":99,"error":"bad-crc"}"#));

    assert_eq!(dump(&["/nonexistent/binlog.000001"]).0, Some(2));
    assert_eq!(dump(&[]).0, Some(2), "no segment");
}
