//! The HTTP front (`--http-port`, `--http-listen`): a client asks for
//! `GET /tuber` with `Upgrade: tuber`, and after the `101` speaks the protocol
//! on the same connection, to the same server as the plain port.

use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt};
use tuber::client::{ReserveResult, TuberClient};

const UPGRADE: &str =
    "GET /tuber HTTP/1.1\r\nHost: q\r\nConnection: Upgrade\r\nUpgrade: tuber\r\n\r\n";

/// A server in this process with an HTTP front: its queue's address, and its
/// HTTP front's.
async fn start() -> (String, String) {
    let queue = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addrs = (
        queue.local_addr().unwrap().to_string(),
        http.local_addr().unwrap().to_string(),
    );
    tokio::spawn(tuber::server::run_with_http_listener(queue, http));
    // The front answers before the server serves, `/tuber` with a 503.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while !get(&addrs.1, "GET /status HTTP/1.1")
        .await
        .starts_with("HTTP/1.1 200 ")
    {
        assert!(std::time::Instant::now() < deadline, "never served");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    addrs
}

/// The command sent hard behind the request, in the same write, is the
/// protocol's: the server mustn't lose it reading the request.
#[tokio::test]
async fn a_client_upgrades_and_speaks_the_protocol() {
    let (_, http) = start().await;
    let mut conn = tokio::net::TcpStream::connect(&http).await.unwrap();
    conn.write_all(format!("{UPGRADE}use orders\r\n").as_bytes())
        .await
        .unwrap();
    let mut reader = tokio::io::BufReader::new(conn);
    let mut head = String::new();
    loop {
        let mut line = String::new();
        reader.read_line(&mut line).await.unwrap();
        if line == "\r\n" {
            break;
        }
        head.push_str(&line);
    }
    assert!(
        head.starts_with("HTTP/1.1 101 Switching Protocols\r\n"),
        "{head}"
    );
    assert!(head.contains("\r\nUpgrade: tuber\r\n"), "{head}");
    let mut reply = String::new();
    reader.read_line(&mut reply).await.unwrap();
    assert_eq!(reply, "USING orders\r\n");
}

/// tuber's own client takes an `http://` address, and it's the same queue.
#[tokio::test]
async fn the_client_puts_over_http_and_a_plain_connection_reserves_it() {
    let (queue, http) = start().await;
    let mut over_http = TuberClient::connect(&format!("http://{http}"))
        .await
        .unwrap();
    over_http.use_tube("http").await.unwrap();
    let put = over_http
        .put(0, 0, 60, b"by http", None, None, None, None)
        .await
        .unwrap();
    assert!(put.starts_with("INSERTED "), "{put}");

    let mut plain = TuberClient::connect(&queue).await.unwrap();
    plain.watch("http").await.unwrap();
    match plain.reserve_with_timeout(1).await.unwrap() {
        ReserveResult::Reserved { body, .. } => assert_eq!(body, b"by http"),
        _ => panic!("nothing reserved"),
    }
}

#[tokio::test]
async fn the_client_reports_a_refused_upgrade() {
    let (_, http) = start().await;
    let refused = TuberClient::connect(&format!("http://{http}/mirror"))
        .await
        .err()
        .expect("refused");
    assert_eq!(
        refused.to_string(),
        format!("http://{http}/mirror answered 404 Not Found")
    );
}

/// `/status` and `/metrics` are answered on the front as on the metrics
/// port, so a proxy in front can decide who reaches each.
#[tokio::test]
async fn the_front_answers_status_and_metrics() {
    let (_, http) = start().await;
    let status = get(&http, "GET /status HTTP/1.1").await;
    assert!(status.starts_with("HTTP/1.1 200 OK\r\n"), "{status}");
    assert!(status.contains(r#"{"state":"primary""#), "{status}");

    let metrics = get(&http, "GET /metrics HTTP/1.1").await;
    assert!(metrics.starts_with("HTTP/1.1 200 OK\r\n"), "{metrics}");
    assert!(metrics.contains("\ntuber_"), "{metrics}");

    let unknown = get(&http, "GET /nope HTTP/1.1").await;
    assert!(unknown.starts_with("HTTP/1.1 404 "), "{unknown}");
}

/// Send `request_line` to `addr` with a `Host`, and read the whole answer.
async fn get(addr: &str, request_line: &str) -> String {
    let mut conn = tokio::net::TcpStream::connect(addr).await.unwrap();
    conn.write_all(format!("{request_line}\r\nHost: q\r\n\r\n").as_bytes())
        .await
        .unwrap();
    let mut reply = String::new();
    tokio::io::AsyncReadExt::read_to_string(&mut conn, &mut reply)
        .await
        .unwrap();
    reply
}

/// The real binary, with `--http-listen unix:<path>`: the flags reach the
/// server, the front opens with the queue, and closes with it.
#[test]
fn the_http_front_listens_on_a_unix_socket() {
    let dir = tempfile::tempdir().unwrap();
    let queue = dir.path().join("q.sock");
    let http = dir.path().join("http.sock");
    let mut server = Server(
        tuber(dir.path())
            .args(["server", "-l"])
            .arg(format!("unix:{}", queue.display()))
            .arg("--http-listen")
            .arg(format!("unix:{}", http.display()))
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );
    assert!(
        eventually(|| upgrades(&http)),
        "no upgrade on {}: {:?}",
        http.display(),
        server.0.try_wait()
    );
    // SAFETY: plain kill(2) of a child that hasn't been waited for.
    unsafe { libc::kill(server.0.id() as libc::pid_t, libc::SIGTERM) };
    assert!(server.0.wait().unwrap().success());
    assert!(!http.exists(), "the HTTP front's socket is left behind");
}

/// A refused credential won't be accepted on a second try, so `tuber work`
/// stops at once rather than retrying for minutes.
#[test]
fn work_stops_at_once_on_a_401() {
    let proxy = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = proxy.local_addr().unwrap();
    std::thread::spawn(move || {
        for conn in proxy.incoming() {
            let Ok(mut conn) = conn else { return };
            let mut head = String::new();
            let mut reader = BufReader::new(conn.try_clone().unwrap());
            while reader.read_line(&mut head).unwrap_or(0) > 2 {
                head.clear();
            }
            let _ = conn.write_all(b"HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\n\r\n");
        }
    });
    let dir = tempfile::tempdir().unwrap();
    let started = Instant::now();
    let out = tuber(dir.path())
        .args(["work", "-a", &format!("http://{addr}")])
        .output()
        .unwrap();
    assert!(!out.status.success());
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "{:?}",
        started.elapsed()
    );
    let said = String::from_utf8_lossy(&out.stderr);
    assert!(
        said.contains("answered 401 Unauthorized; not trying again"),
        "{said}"
    );
}

/// A web page can have a browser POST to any address it can reach, and used to
/// have the body's lines run as commands on the queue's port: a `put` there was
/// a job for `tuber work` to run. The connection closes before the body, at the
/// request line, or for a method of the page's own making (which DNS rebinding
/// lets it send) at the `Host:` every request has. One reply goes first, which
/// is how a client given the wrong port knows it.
#[tokio::test]
async fn an_http_request_on_the_queue_port_runs_nothing() {
    let (queue, _) = start().await;
    let body = "x\r\nput 0 0 60 5\r\nhello\r\n";
    let refused = "UNKNOWN_COMMAND\r\n";
    for (line, replies) in [
        ("POST / HTTP/1.1", refused.to_string()),
        ("GET /tuber HTTP/1.1", refused.to_string()),
        ("x / HTTP/1.1", refused.repeat(2)),
        // A command in its own right, of the key `HTTP/1.1` in the tube `/`.
        ("stats-idp / HTTP/1.1", format!("NOT_FOUND\r\n{refused}")),
    ] {
        let mut conn = tokio::net::TcpStream::connect(&queue).await.unwrap();
        let request = format!(
            "{line}\r\nHost: {queue}\r\nOrigin: https://example.com\r\n\
             Content-Type: text/plain\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        conn.write_all(request.as_bytes()).await.unwrap();
        let mut said = String::new();
        // It ends, as the server closes the connection.
        tokio::time::timeout(Duration::from_secs(5), conn.read_to_string(&mut said))
            .await
            .unwrap_or_else(|_| panic!("{line}: left open"))
            .unwrap();
        assert_eq!(said, replies, "{line}");
    }

    let mut plain = TuberClient::connect(&queue).await.unwrap();
    let stats = plain.stats().await.unwrap();
    assert!(stats.contains("\ntotal-jobs: 0\n"), "{stats}");
}

/// Each port given for the other can't work however often it's tried, so
/// `tuber work` stops at once. The plain port given for the HTTP one used to
/// reconnect every 2 s for good, since each connect succeeds.
#[tokio::test]
async fn work_stops_at_once_on_the_wrong_port() {
    let (queue, http) = start().await;
    let dir = tempfile::tempdir().unwrap();
    for (addr, says) in [
        (
            format!("http://{queue}"),
            format!("give it as {queue}, without http://"),
        ),
        (
            http.clone(),
            "that's tuber's HTTP port, so give it as http://".into(),
        ),
    ] {
        let mut work = tokio::process::Command::from(tuber(dir.path()));
        let started = Instant::now();
        let out = work.args(["work", "-a", &addr]).output().await.unwrap();
        assert!(!out.status.success(), "{addr}");
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "{addr}: {:?}",
            started.elapsed()
        );
        let said = String::from_utf8_lossy(&out.stderr);
        assert!(
            said.contains(&says) && said.contains("not trying again"),
            "{addr}: {said}"
        );
    }
}

#[test]
fn an_http_listen_address_without_a_port_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let out = tuber(dir.path())
        .args([
            "server",
            "-l",
            "127.0.0.1",
            "-p",
            "0",
            "--http-listen",
            "127.0.0.1",
        ])
        .output()
        .unwrap();
    assert!(!out.status.success());
    // The server logs on stdout.
    let said = String::from_utf8_lossy(&out.stdout);
    assert!(said.contains("needs an --http-port"), "{said}");
}

/// Whether the server at `socket` takes an upgrade and then answers a
/// command.
fn upgrades(socket: &Path) -> bool {
    let Ok(mut conn) = UnixStream::connect(socket) else {
        return false;
    };
    conn.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    if conn
        .write_all(format!("{UPGRADE}list-tube-used\r\n").as_bytes())
        .is_err()
    {
        return false;
    }
    let mut reader = BufReader::new(conn);
    let mut lines = Vec::new();
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line).unwrap_or(0) == 0 {
            return false;
        }
        let done = !lines.is_empty() && line.starts_with("USING");
        lines.push(line);
        if done {
            break;
        }
    }
    lines[0].starts_with("HTTP/1.1 101 ") && lines.last().unwrap() == "USING default\r\n"
}

const BIN: &str = env!("CARGO_BIN_EXE_tuber");

/// A `tuber` command run in `dir`, with none of the `TUBER_*` vars `cargo
/// test` may have inherited.
fn tuber(dir: &Path) -> Command {
    let mut cmd = Command::new(BIN);
    cmd.current_dir(dir).stdin(Stdio::null());
    for (var, _) in std::env::vars_os() {
        let name = var.to_string_lossy();
        if name.starts_with("TUBER_") || name == "BEANSTALKD_URL" {
            cmd.env_remove(&var);
        }
    }
    cmd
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

/// A running server, killed on drop.
struct Server(Child);

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
