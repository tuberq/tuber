use std::time::Duration;

use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::task::JoinHandle;

// ---------------------------------------------------------------------------
// Test infrastructure
// ---------------------------------------------------------------------------

struct TestServer {
    port: u16,
    handle: JoinHandle<()>,
}

impl TestServer {
    async fn start() -> Self {
        Self::start_with_max_job_size(65535).await
    }

    async fn start_with_max_job_size(max_job_size: u32) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();

        let handle = tokio::spawn(async move {
            tuber::server::run_with_listener(listener, max_job_size, None, None)
                .await
                .ok();
        });

        TestServer { port, handle }
    }

    async fn start_with_max_connections(max_connections: usize) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();

        let handle = tokio::spawn(async move {
            tuber::server::run_with_listener_max_connections(listener, 65535, max_connections)
                .await
                .ok();
        });

        TestServer { port, handle }
    }

    async fn start_with_idle_timeout(idle_timeout: Duration) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();

        let handle = tokio::spawn(async move {
            tuber::server::run_with_listener_idle_timeout(listener, 65535, idle_timeout)
                .await
                .ok();
        });

        TestServer { port, handle }
    }

    async fn start_with_tcp_keepalive(idle: Option<Duration>) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();

        let handle = tokio::spawn(async move {
            tuber::server::run_with_listener_tcp_keepalive(listener, 65535, idle)
                .await
                .ok();
        });

        TestServer { port, handle }
    }

    async fn start_with_max_jobs_size(max_jobs_size: u64) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();

        let handle = tokio::spawn(async move {
            tuber::server::run_with_listener_limited(
                listener,
                65535,
                Some(max_jobs_size),
                None,
                None,
                false, // no WAL → no migration to gate
                None,
            )
            .await
            .ok();
        });

        TestServer { port, handle }
    }

    async fn connect(&self) -> TestConn {
        let stream = TcpStream::connect(("127.0.0.1", self.port)).await.unwrap();
        stream.set_nodelay(true).unwrap();
        let (reader, writer) = stream.into_split();
        TestConn {
            reader: BufReader::new(reader),
            writer,
        }
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

struct TestConn {
    reader: BufReader<tokio::net::tcp::OwnedReadHalf>,
    writer: tokio::net::tcp::OwnedWriteHalf,
}

impl TestConn {
    async fn mustsend(&mut self, s: &str) {
        self.writer.write_all(s.as_bytes()).await.unwrap();
    }

    /// Send raw bytes (used for crafting put bodies that contain arbitrary,
    /// possibly non-UTF-8 or command-like, content).
    async fn mustsend_bytes(&mut self, b: &[u8]) {
        self.writer.write_all(b).await.unwrap();
    }

    /// Read a full line (ending with \r\n) and assert it equals `expected`.
    async fn ckresp(&mut self, expected: &str) {
        let line = self.readline().await;
        assert_eq!(expected, line, "expected {:?}, got {:?}", expected, line);
    }

    /// Read a full line and assert it contains `sub`.
    async fn ckrespsub(&mut self, sub: &str) {
        let line = self.readline().await;
        assert!(line.contains(sub), "{:?} not found in {:?}", sub, line);
    }

    /// Read a line terminated by \r\n, with a 5-second timeout.
    async fn readline(&mut self) -> String {
        let mut buf = String::new();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                self.reader.read_line(&mut buf).await.unwrap();
                if buf.ends_with("\r\n") {
                    break;
                }
            }
        })
        .await
        .expect("readline timed out after 5s");
        buf
    }

    /// Assert the server closes this connection within `within`. Used by the
    /// idle-pruning tests: a pruned connection is closed with no reply, so the
    /// only thing the client observes is EOF.
    async fn expect_closed(&mut self, within: Duration) {
        let mut buf = [0u8; 64];
        let n = tokio::time::timeout(within, self.reader.read(&mut buf))
            .await
            .expect("connection should have been closed")
            .unwrap();
        assert_eq!(n, 0, "expected EOF, got {n} bytes: {:?}", &buf[..n]);
    }

    /// Assert the server does *not* close this connection for `quiet`. The
    /// inverse of `expect_closed`, for the cases pruning must leave alone.
    async fn expect_still_open(&mut self, quiet: Duration) {
        let mut buf = [0u8; 64];
        if let Ok(res) = tokio::time::timeout(quiet, self.reader.read(&mut buf)).await {
            let n = res.unwrap();
            panic!(
                "connection was closed or sent data while it should have been left \
                 alone (read {n} bytes: {:?})",
                &buf[..n]
            );
        }
    }

    /// Read an OK <len>\r\n<body>\r\n response and return the full response
    /// (both lines concatenated).
    async fn read_ok_body(&mut self) -> String {
        let header = self.readline().await;
        assert!(header.starts_with("OK "), "expected OK, got {:?}", header);
        let len: usize = header
            .trim_end()
            .strip_prefix("OK ")
            .unwrap()
            .parse()
            .unwrap();
        let mut body_buf = vec![0u8; len + 2]; // +2 for trailing \r\n
        tokio::time::timeout(
            Duration::from_secs(5),
            self.reader.read_exact(&mut body_buf),
        )
        .await
        .expect("read_ok_body timed out")
        .unwrap();
        String::from_utf8_lossy(&body_buf[..len]).to_string()
    }

    /// Convenience: put a job and return the inserted ID.
    async fn put_job(&mut self, pri: u32, delay: u32, ttr: u32, body: &str) -> u64 {
        let cmd = format!("put {} {} {} {}\r\n", pri, delay, ttr, body.len());
        self.mustsend(&cmd).await;
        self.mustsend(&format!("{}\r\n", body)).await;
        let line = self.readline().await;
        let after = line
            .strip_prefix("INSERTED ")
            .unwrap_or_else(|| panic!("expected INSERTED, got {:?}", line))
            .trim();
        after.split_whitespace().next().unwrap().parse().unwrap()
    }

    /// Convenience: put a job, reserve it, and return the job ID.
    async fn put_and_reserve(&mut self, pri: u32, delay: u32, ttr: u32, body: &str) -> u64 {
        let id = self.put_job(pri, delay, ttr, body).await;
        self.mustsend("reserve-with-timeout 0\r\n").await;
        let line = self.readline().await;
        assert!(
            line.starts_with("RESERVED "),
            "expected RESERVED, got {:?}",
            line
        );
        self.readline().await; // consume body line
        id
    }

    /// Read a RESERVED_BATCH response and return (id, body_string) pairs.
    async fn read_reserve_batch(&mut self) -> Vec<(u64, String)> {
        let header = self.readline().await;
        let n: usize = header
            .trim_end()
            .strip_prefix("RESERVED_BATCH ")
            .unwrap_or_else(|| panic!("expected RESERVED_BATCH, got {:?}", header))
            .parse()
            .unwrap();
        let mut jobs = Vec::with_capacity(n);
        for _ in 0..n {
            let rline = self.readline().await;
            let parts: Vec<&str> = rline.split_whitespace().collect();
            assert_eq!(parts[0], "RESERVED", "expected RESERVED, got {:?}", rline);
            let id: u64 = parts[1].parse().unwrap();
            let bytes: usize = parts[2].parse().unwrap();
            let mut buf = vec![0u8; bytes + 2];
            tokio::time::timeout(Duration::from_secs(5), self.reader.read_exact(&mut buf))
                .await
                .expect("read body timed out")
                .unwrap();
            buf.truncate(bytes);
            let body = String::from_utf8(buf).unwrap();
            jobs.push((id, body));
        }
        jobs
    }
}

// ---------------------------------------------------------------------------
// Batch 1: Basic protocol tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_unknown_command() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.mustsend("nont10knowncommand\r\n").await;
    c.ckresp("UNKNOWN_COMMAND\r\n").await;
}

#[tokio::test]
async fn test_peek_ok() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.mustsend("put 0 0 1 1\r\n").await;
    c.mustsend("a\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    c.mustsend("peek 1\r\n").await;
    c.ckresp("FOUND 1 1\r\n").await;
    c.ckresp("a\r\n").await;
}

#[tokio::test]
async fn test_peek_not_found() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.mustsend("put 0 0 1 1\r\n").await;
    c.mustsend("a\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    c.mustsend("peek 2\r\n").await;
    c.ckresp("NOT_FOUND\r\n").await;
    c.mustsend("peek 18446744073709551615\r\n").await;
    c.ckresp("NOT_FOUND\r\n").await;
}

#[tokio::test]
async fn test_peek_bad_format() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.mustsend("peek 18446744073709551616\r\n").await; // UINT64_MAX+1
    c.ckresp("BAD_FORMAT\r\n").await;
    c.mustsend("peek 184467440737095516160000000000000000000000000000\r\n")
        .await;
    c.ckresp("BAD_FORMAT\r\n").await;
    c.mustsend("peek foo111\r\n").await;
    c.ckresp("BAD_FORMAT\r\n").await;
    c.mustsend("peek 111foo\r\n").await;
    c.ckresp("BAD_FORMAT\r\n").await;
}

#[tokio::test]
async fn test_touch_bad_format() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.mustsend("touch a111\r\n").await;
    c.ckresp("BAD_FORMAT\r\n").await;
    c.mustsend("touch 111a\r\n").await;
    c.ckresp("BAD_FORMAT\r\n").await;
    c.mustsend("touch !@#!@#\r\n").await;
    c.ckresp("BAD_FORMAT\r\n").await;
}

#[tokio::test]
async fn test_touch_not_found() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.mustsend("touch 1\r\n").await;
    c.ckresp("NOT_FOUND\r\n").await;
    c.mustsend("touch 100000000000000\r\n").await;
    c.ckresp("NOT_FOUND\r\n").await;
}

#[tokio::test]
async fn test_bury_bad_format() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.mustsend("bury 111abc 2\r\n").await;
    c.ckresp("BAD_FORMAT\r\n").await;
    c.mustsend("bury 111\r\n").await;
    c.ckresp("BAD_FORMAT\r\n").await;
    c.mustsend("bury 111 222abc\r\n").await;
    c.ckresp("BAD_FORMAT\r\n").await;
}

#[tokio::test]
async fn test_kickjob_bad_format() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.mustsend("kick-job a111\r\n").await;
    c.ckresp("BAD_FORMAT\r\n").await;
    c.mustsend("kick-job 111a\r\n").await;
    c.ckresp("BAD_FORMAT\r\n").await;
    c.mustsend("kick-job !@#!@#\r\n").await;
    c.ckresp("BAD_FORMAT\r\n").await;
}

#[tokio::test]
async fn test_delete_ready_job() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.mustsend("put 0 0 0 0\r\n").await;
    c.mustsend("\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;
    c.mustsend("delete 1\r\n").await;
    c.ckresp("DELETED\r\n").await;
}

#[tokio::test]
async fn test_delete_bad_format() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.mustsend("delete 18446744073709551616\r\n").await;
    c.ckresp("BAD_FORMAT\r\n").await;
    c.mustsend("delete 184467440737095516160000000000000000000000000000\r\n")
        .await;
    c.ckresp("BAD_FORMAT\r\n").await;
    c.mustsend("delete foo111\r\n").await;
    c.ckresp("BAD_FORMAT\r\n").await;
    c.mustsend("delete 111foo\r\n").await;
    c.ckresp("BAD_FORMAT\r\n").await;
}

#[tokio::test]
async fn test_release_bad_format() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // bad id
    c.mustsend("release 18446744073709551616 1 1\r\n").await;
    c.ckresp("BAD_FORMAT\r\n").await;
    c.mustsend("release 184467440737095516160000000000000000000000000000 1 1\r\n")
        .await;
    c.ckresp("BAD_FORMAT\r\n").await;
    c.mustsend("release foo111\r\n").await;
    c.ckresp("BAD_FORMAT\r\n").await;
    c.mustsend("release 111foo\r\n").await;
    c.ckresp("BAD_FORMAT\r\n").await;

    // bad priority
    c.mustsend("release 18446744073709551615 abc 1\r\n").await;
    c.ckresp("BAD_FORMAT\r\n").await;

    // bad duration
    c.mustsend("release 18446744073709551615 1 abc\r\n").await;
    c.ckresp("BAD_FORMAT\r\n").await;
}

#[tokio::test]
async fn test_release_not_found() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.mustsend("release 1 1 1\r\n").await;
    c.ckresp("NOT_FOUND\r\n").await;
}

#[tokio::test]
async fn test_underscore_tube() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.mustsend("use x_y\r\n").await;
    c.ckresp("USING x_y\r\n").await;
}

#[tokio::test]
async fn test_two_commands_one_packet() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.mustsend("use a\r\nuse b\r\n").await;
    c.ckresp("USING a\r\n").await;
    c.ckresp("USING b\r\n").await;
}

#[tokio::test]
async fn test_too_big_job() {
    let srv = TestServer::start_with_max_job_size(10).await;
    let mut c = srv.connect().await;
    c.mustsend("put 0 0 0 11\r\n").await;
    c.mustsend("delete 9999\r\n").await;
    c.mustsend("put 0 0 0 1\r\n").await;
    c.mustsend("x\r\n").await;
    c.ckresp("JOB_TOO_BIG\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;
}

#[tokio::test]
async fn test_job_size_invalid() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.mustsend("put 0 0 0 4294967296\r\n").await;
    c.mustsend("put 0 0 0 10b\r\n").await;
    c.mustsend("put 0 0 0 --!@#$%^&&**()0b\r\n").await;
    c.mustsend("put 0 0 0 1\r\n").await;
    c.mustsend("x\r\n").await;
    c.ckresp("BAD_FORMAT\r\n").await;
    c.ckresp("BAD_FORMAT\r\n").await;
    c.ckresp("BAD_FORMAT\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;
}

#[tokio::test]
async fn test_negative_delay() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.mustsend("put 512 -1 100 0\r\n").await;
    c.ckresp("BAD_FORMAT\r\n").await;
}

#[tokio::test]
async fn test_garbage_priority() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.mustsend("put -1kkdj9djjkd9 0 100 1\r\n").await;
    c.mustsend("a\r\n").await;
    c.ckresp("BAD_FORMAT\r\n").await;
}

#[tokio::test]
async fn test_negative_priority() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.mustsend("put -1 0 100 1\r\n").await;
    c.mustsend("a\r\n").await;
    c.ckresp("BAD_FORMAT\r\n").await;
}

#[tokio::test]
async fn test_max_priority() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.mustsend("put 4294967295 0 100 1\r\n").await;
    c.mustsend("a\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;
}

#[tokio::test]
async fn test_too_big_priority() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.mustsend("put 4294967296 0 100 1\r\n").await;
    c.mustsend("a\r\n").await;
    c.ckresp("BAD_FORMAT\r\n").await;
}

#[tokio::test]
async fn test_zero_delay() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.mustsend("put 0 0 1 0\r\n").await;
    c.mustsend("\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;
}

#[tokio::test]
async fn test_list_tubes() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    c.mustsend("watch w\r\n").await;
    c.ckresp("WATCHING 2\r\n").await;

    c.mustsend("use u\r\n").await;
    c.ckresp("USING u\r\n").await;

    c.mustsend("list-tubes\r\n").await;
    let body = c.read_ok_body().await;
    assert!(body.contains("default"), "expected 'default' in list-tubes");
    assert!(body.contains("w"), "expected 'w' in list-tubes");
    assert!(body.contains("u"), "expected 'u' in list-tubes");

    c.mustsend("list-tube-used\r\n").await;
    c.ckresp("USING u\r\n").await;

    c.mustsend("list-tubes-watched\r\n").await;
    let body = c.read_ok_body().await;
    assert!(body.contains("default"));
    assert!(body.contains("w"));

    c.mustsend("ignore default\r\n").await;
    c.ckresp("WATCHING 1\r\n").await;

    c.mustsend("list-tubes-watched\r\n").await;
    let body = c.read_ok_body().await;
    assert!(body.contains("w"));
    assert!(!body.contains("default"));

    c.mustsend("ignore w\r\n").await;
    c.ckresp("NOT_IGNORED\r\n").await;
}

#[tokio::test]
async fn test_use_tube_long_name() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    let name200 = "0".repeat(200);
    // 200 chars is okay
    c.mustsend(&format!("use {}\r\n", name200)).await;
    c.ckresp(&format!("USING {}\r\n", name200)).await;
    // 201 chars is too much
    c.mustsend(&format!("use {}Z\r\n", name200)).await;
    c.ckresp("BAD_FORMAT\r\n").await;
}

#[tokio::test]
async fn test_reserve_mode_fifo() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.mustsend("reserve-mode fifo\r\n").await;
    c.ckresp("RESERVE_MODE fifo\r\n").await;
}

#[tokio::test]
async fn test_reserve_mode_weighted() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.mustsend("reserve-mode weighted\r\n").await;
    c.ckresp("RESERVE_MODE weighted\r\n").await;
}

#[tokio::test]
async fn test_reserve_mode_bad_format() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.mustsend("reserve-mode blah\r\n").await;
    c.ckresp("BAD_FORMAT\r\n").await;
    c.mustsend("reserve-mode \r\n").await;
    c.ckresp("BAD_FORMAT\r\n").await;
}

/// The fields go after the byte count, so the body is read as before. The
/// line splits on spaces: tube names and tag keys can't hold one, or `=`.
#[tokio::test]
async fn test_reserve_meta() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.mustsend("reserve-meta on\r\n").await;
    c.ckresp("RESERVE_META on\r\n").await;
    c.mustsend("use fetch\r\nwatch fetch\r\n").await;
    c.ckresp("USING fetch\r\n").await;
    c.ckresp("WATCHING 2\r\n").await;
    c.mustsend("put 100 0 120 5 grp:import\r\nhello\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;
    c.mustsend("reserve\r\n").await;
    c.ckresp(
        "RESERVED 1 5 tube=fetch pri=100 delay=0 ttr=120 age=0 time-ready=0 reserves=1 timeouts=0 \
         disconnects=0 loss-streak=0 releases=0 buries=0 kicks=0 releases-since-kick=0 group=import\r\n",
    )
    .await;
    c.ckresp("hello\r\n").await;

    c.mustsend("release 1 100 0\r\nreserve-meta off\r\nreserve\r\n")
        .await;
    c.ckresp("RELEASED\r\n").await;
    c.ckresp("RESERVE_META off\r\n").await;
    c.ckresp("RESERVED 1 5\r\n").await;
    c.ckresp("hello\r\n").await;
}

#[tokio::test]
async fn test_reserve_meta_on_reserve_batch() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.mustsend("reserve-meta on\r\n").await;
    c.ckresp("RESERVE_META on\r\n").await;
    c.put_job(0, 0, 60, "a").await;
    c.put_job(0, 0, 60, "b").await;
    c.mustsend("reserve-batch 2\r\n").await;
    c.ckresp("RESERVED_BATCH 2\r\n").await;
    for (id, body) in [(1, "a"), (2, "b")] {
        c.ckresp(&format!(
            "RESERVED {id} 1 tube=default pri=0 delay=0 ttr=60 age=0 time-ready=0 reserves=1 timeouts=0 \
             disconnects=0 loss-streak=0 releases=0 buries=0 kicks=0 releases-since-kick=0\r\n"
        ))
        .await;
        c.ckresp(&format!("{body}\r\n")).await;
    }
}

#[tokio::test]
async fn test_reserve_meta_bad_format() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.mustsend("reserve-meta yes\r\n").await;
    c.ckresp("BAD_FORMAT\r\n").await;
    c.mustsend("reserve-meta\r\n").await;
    c.ckresp("BAD_FORMAT\r\n").await;
}

#[tokio::test]
async fn test_watch_with_weight() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.mustsend("watch foo 4\r\n").await;
    c.ckresp("WATCHING 2\r\n").await;
    // Re-watch updates weight (no new tube)
    c.mustsend("watch foo 2\r\n").await;
    c.ckresp("WATCHING 2\r\n").await;
}

#[tokio::test]
async fn test_watch_weight_default() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.mustsend("watch bar\r\n").await;
    c.ckresp("WATCHING 2\r\n").await;
}

#[tokio::test]
async fn test_watch_weight_zero() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.mustsend("watch foo 0\r\n").await;
    c.ckresp("BAD_FORMAT\r\n").await;
}

#[tokio::test]
async fn test_watch_weight_too_large() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.mustsend("watch foo 10000\r\n").await;
    c.ckresp("BAD_FORMAT\r\n").await;
}

// ---------------------------------------------------------------------------
// Batch 2: Job lifecycle tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_peek_delayed() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.mustsend("peek-delayed\r\n").await;
    c.ckresp("NOT_FOUND\r\n").await;

    c.mustsend("put 0 0 1 1\r\n").await;
    c.mustsend("A\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;
    c.mustsend("put 0 99 1 1\r\n").await;
    c.mustsend("B\r\n").await;
    c.ckresp("INSERTED 2\r\n").await;
    c.mustsend("put 0 1 1 1\r\n").await;
    c.mustsend("C\r\n").await;
    c.ckresp("INSERTED 3\r\n").await;

    c.mustsend("peek-delayed\r\n").await;
    c.ckresp("FOUND 3 1\r\n").await;
    c.ckresp("C\r\n").await;

    c.mustsend("delete 3\r\n").await;
    c.ckresp("DELETED\r\n").await;

    c.mustsend("peek-delayed\r\n").await;
    c.ckresp("FOUND 2 1\r\n").await;
    c.ckresp("B\r\n").await;

    c.mustsend("delete 2\r\n").await;
    c.ckresp("DELETED\r\n").await;

    c.mustsend("peek-delayed\r\n").await;
    c.ckresp("NOT_FOUND\r\n").await;
}

#[tokio::test]
async fn test_peek_buried_kick() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.mustsend("put 0 0 1 1\r\n").await;
    c.mustsend("A\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    // cannot bury unreserved job
    c.mustsend("bury 1 0\r\n").await;
    c.ckresp("NOT_FOUND\r\n").await;
    c.mustsend("peek-buried\r\n").await;
    c.ckresp("NOT_FOUND\r\n").await;

    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 1 1\r\n").await;
    c.ckresp("A\r\n").await;

    // now we can bury
    c.mustsend("bury 1 0\r\n").await;
    c.ckresp("BURIED\r\n").await;
    c.mustsend("peek-buried\r\n").await;
    c.ckresp("FOUND 1 1\r\n").await;
    c.ckresp("A\r\n").await;

    // kick and verify the job is ready
    c.mustsend("kick 1\r\n").await;
    c.ckresp("KICKED 1\r\n").await;
    c.mustsend("peek-buried\r\n").await;
    c.ckresp("NOT_FOUND\r\n").await;
    c.mustsend("peek-ready\r\n").await;
    c.ckresp("FOUND 1 1\r\n").await;
    c.ckresp("A\r\n").await;

    // nothing is left to kick
    c.mustsend("kick 1\r\n").await;
    c.ckresp("KICKED 0\r\n").await;
}

#[tokio::test]
async fn test_kickjob_buried() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.mustsend("put 0 0 1 1\r\n").await;
    c.mustsend("A\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    c.mustsend("reserve\r\n").await;
    c.ckresp("RESERVED 1 1\r\n").await;
    c.ckresp("A\r\n").await;
    c.mustsend("bury 1 0\r\n").await;
    c.ckresp("BURIED\r\n").await;

    c.mustsend("kick-job 100\r\n").await;
    c.ckresp("NOT_FOUND\r\n").await;
    c.mustsend("kick-job 1\r\n").await;
    c.ckresp("KICKED\r\n").await;
    c.mustsend("kick-job 1\r\n").await;
    c.ckresp("NOT_FOUND\r\n").await;
}

#[tokio::test]
async fn test_kickjob_delayed() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.mustsend("put 0 0 1 1\r\n").await;
    c.mustsend("A\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;
    c.mustsend("put 0 10 1 1\r\n").await;
    c.mustsend("B\r\n").await;
    c.ckresp("INSERTED 2\r\n").await;

    c.mustsend("kick-job 1\r\n").await;
    c.ckresp("NOT_FOUND\r\n").await;
    c.mustsend("kick-job 2\r\n").await;
    c.ckresp("KICKED\r\n").await;
    c.mustsend("kick-job 2\r\n").await;
    c.ckresp("NOT_FOUND\r\n").await;
}

#[tokio::test]
async fn test_stats_job_format() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.mustsend("stats-job 111ABC\r\n").await;
    c.ckresp("BAD_FORMAT\r\n").await;
    c.mustsend("stats-job 111 222\r\n").await;
    c.ckresp("BAD_FORMAT\r\n").await;
    c.mustsend("stats-job 111\r\n").await;
    c.ckresp("NOT_FOUND\r\n").await;
}

#[tokio::test]
async fn test_stats_tube_format() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    c.mustsend("use tubea\r\n").await;
    c.ckresp("USING tubea\r\n").await;
    c.mustsend("put 0 0 0 1\r\n").await;
    c.mustsend("x\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;
    c.mustsend("delete 1\r\n").await;
    c.ckresp("DELETED\r\n").await;

    c.mustsend("stats-tube tubea\r\n").await;
    let body = c.read_ok_body().await;
    assert!(
        body.contains("name: \"tubea\""),
        "name missing from stats-tube"
    );
    assert!(
        body.contains("current-jobs-ready: 0"),
        "current-jobs-ready missing"
    );
    assert!(body.contains("total-jobs: 1"), "total-jobs missing");
}

#[tokio::test]
async fn test_ttr_large() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    let id1 = c.put_job(0, 0, 120, "a").await;
    let id2 = c.put_job(0, 0, 5000, "a").await;

    c.mustsend(&format!("stats-job {}\r\n", id1)).await;
    let body1 = c.read_ok_body().await;
    assert!(body1.contains("ttr: 120"));

    c.mustsend(&format!("stats-job {}\r\n", id2)).await;
    let body2 = c.read_ok_body().await;
    assert!(body2.contains("ttr: 5000"));
}

#[tokio::test]
async fn test_ttr_small() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    let id = c.put_job(0, 0, 0, "a").await;
    c.mustsend(&format!("stats-job {}\r\n", id)).await;
    let body = c.read_ok_body().await;
    assert!(body.contains("ttr: 1"), "ttr should be 1, got: {}", body);
}

#[tokio::test]
async fn test_reserve_job_ready() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    c.mustsend("put 0 0 1 1\r\n").await;
    c.mustsend("A\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;
    c.mustsend("put 0 0 1 1\r\n").await;
    c.mustsend("B\r\n").await;
    c.ckresp("INSERTED 2\r\n").await;

    c.mustsend("reserve-job 2\r\n").await;
    c.ckresp("RESERVED 2 1\r\n").await;
    c.ckresp("B\r\n").await;

    // Non-existing job
    c.mustsend("reserve-job 3\r\n").await;
    c.ckresp("NOT_FOUND\r\n").await;

    // id=1 was not reserved
    c.mustsend("release 1 1 0\r\n").await;
    c.ckresp("NOT_FOUND\r\n").await;

    c.mustsend("release 2 1 0\r\n").await;
    c.ckresp("RELEASED\r\n").await;
}

#[tokio::test]
async fn test_reserve_job_delayed() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    c.mustsend("put 0 100 1 1\r\n").await;
    c.mustsend("A\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;
    c.mustsend("put 0 100 1 1\r\n").await;
    c.mustsend("B\r\n").await;
    c.ckresp("INSERTED 2\r\n").await;
    c.mustsend("put 0 100 1 1\r\n").await;
    c.mustsend("C\r\n").await;
    c.ckresp("INSERTED 3\r\n").await;

    c.mustsend("reserve-job 2\r\n").await;
    c.ckresp("RESERVED 2 1\r\n").await;
    c.ckresp("B\r\n").await;

    c.mustsend("release 2 1 0\r\n").await;
    c.ckresp("RELEASED\r\n").await;

    // verify that job was released in ready state
    c.mustsend("stats-job 2\r\n").await;
    let body = c.read_ok_body().await;
    assert!(body.contains("state: ready"));
}

#[tokio::test]
async fn test_reserve_job_buried() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // put, reserve and bury
    c.mustsend("put 0 0 1 1\r\n").await;
    c.mustsend("A\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;
    c.mustsend("reserve-job 1\r\n").await;
    c.ckresp("RESERVED 1 1\r\n").await;
    c.ckresp("A\r\n").await;
    c.mustsend("bury 1 1\r\n").await;
    c.ckresp("BURIED\r\n").await;

    // put, reserve and bury
    c.mustsend("put 0 0 1 1\r\n").await;
    c.mustsend("B\r\n").await;
    c.ckresp("INSERTED 2\r\n").await;
    c.mustsend("reserve-job 2\r\n").await;
    c.ckresp("RESERVED 2 1\r\n").await;
    c.ckresp("B\r\n").await;
    c.mustsend("bury 2 1\r\n").await;
    c.ckresp("BURIED\r\n").await;

    // reserve by ids
    c.mustsend("reserve-job 2\r\n").await;
    c.ckresp("RESERVED 2 1\r\n").await;
    c.ckresp("B\r\n").await;
    c.mustsend("reserve-job 1\r\n").await;
    c.ckresp("RESERVED 1 1\r\n").await;
    c.ckresp("A\r\n").await;

    // release back and check if jobs are ready
    c.mustsend("release 1 1 0\r\n").await;
    c.ckresp("RELEASED\r\n").await;
    c.mustsend("release 2 1 0\r\n").await;
    c.ckresp("RELEASED\r\n").await;
    c.mustsend("stats-job 1\r\n").await;
    let body1 = c.read_ok_body().await;
    assert!(body1.contains("state: ready"));
    c.mustsend("stats-job 2\r\n").await;
    let body2 = c.read_ok_body().await;
    assert!(body2.contains("state: ready"));
}

#[tokio::test]
async fn test_reserve_job_already_reserved() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    c.mustsend("put 0 0 1 1\r\n").await;
    c.mustsend("A\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    c.mustsend("reserve-job 1\r\n").await;
    c.ckresp("RESERVED 1 1\r\n").await;
    c.ckresp("A\r\n").await;

    // Job should not be reserved twice
    c.mustsend("reserve-job 1\r\n").await;
    c.ckresp("NOT_FOUND\r\n").await;
}

// ---------------------------------------------------------------------------
// Batch 3: Multi-connection & timing tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_multi_tube() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.mustsend("use abc\r\n").await;
    c.ckresp("USING abc\r\n").await;
    c.mustsend("put 999999 0 0 0\r\n").await;
    c.mustsend("\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;
    c.mustsend("use def\r\n").await;
    c.ckresp("USING def\r\n").await;
    c.mustsend("put 99 0 0 0\r\n").await;
    c.mustsend("\r\n").await;
    c.ckresp("INSERTED 2\r\n").await;
    c.mustsend("watch abc\r\n").await;
    c.ckresp("WATCHING 2\r\n").await;
    c.mustsend("watch def\r\n").await;
    c.ckresp("WATCHING 3\r\n").await;
    c.mustsend("reserve\r\n").await;
    c.ckresp("RESERVED 2 0\r\n").await;
}

#[tokio::test]
async fn test_reserve_timeout_two_conns() {
    let srv = TestServer::start().await;
    let mut c0 = srv.connect().await;
    let mut c1 = srv.connect().await;
    c0.mustsend("watch foo\r\n").await;
    c0.ckresp("WATCHING 2\r\n").await;
    c0.mustsend("reserve-with-timeout 1\r\n").await;
    c1.mustsend("watch foo\r\n").await;
    c1.ckresp("WATCHING 2\r\n").await;
    // c0 should time out after ~1s
    c0.ckresp("TIMED_OUT\r\n").await;
}

#[tokio::test]
async fn test_close_releases_job() {
    let srv = TestServer::start().await;
    let mut cons = srv.connect().await;
    let mut prod = srv.connect().await;
    cons.mustsend("reserve-with-timeout 1\r\n").await;

    prod.mustsend("put 0 0 100 1\r\n").await;
    prod.mustsend("a\r\n").await;
    prod.ckresp("INSERTED 1\r\n").await;

    cons.ckresp("RESERVED 1 1\r\n").await;
    cons.ckresp("a\r\n").await;

    prod.mustsend("stats-job 1\r\n").await;
    let body = prod.read_ok_body().await;
    assert!(body.contains("state: reserved"));

    // Drop the consumer connection - should release the job
    drop(cons);

    // Job should be released quickly (< 1s)
    prod.mustsend("reserve-with-timeout 1\r\n").await;
    prod.ckresp("RESERVED 1 1\r\n").await;
    prod.ckresp("a\r\n").await;
}

#[tokio::test]
async fn test_quit_releases_job() {
    let srv = TestServer::start().await;
    let mut cons = srv.connect().await;
    let mut prod = srv.connect().await;
    cons.mustsend("reserve-with-timeout 1\r\n").await;

    prod.mustsend("put 0 0 100 1\r\n").await;
    prod.mustsend("a\r\n").await;
    prod.ckresp("INSERTED 1\r\n").await;

    cons.ckresp("RESERVED 1 1\r\n").await;
    cons.ckresp("a\r\n").await;

    prod.mustsend("stats-job 1\r\n").await;
    let body = prod.read_ok_body().await;
    assert!(body.contains("state: reserved"));

    // Quit consumer - should release the job
    cons.mustsend("quit\r\n").await;

    // Job should be released quickly (< 1s)
    prod.mustsend("reserve-with-timeout 1\r\n").await;
    prod.ckresp("RESERVED 1 1\r\n").await;
    prod.ckresp("a\r\n").await;
}

#[tokio::test]
async fn test_delete_reserved_by_other() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.mustsend("put 0 0 1 1\r\n").await;
    c.mustsend("a\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    let mut o = srv.connect().await;
    o.mustsend("reserve\r\n").await;
    o.ckresp("RESERVED 1 1\r\n").await;
    o.ckresp("a\r\n").await;

    c.mustsend("delete 1\r\n").await;
    c.ckresp("NOT_FOUND\r\n").await;
}

#[tokio::test]
async fn test_small_delay() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.mustsend("put 0 1 1 0\r\n").await;
    c.mustsend("\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;
}

#[tokio::test]
async fn test_delayed_to_ready() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.mustsend("put 0 1 1 0\r\n").await;
    c.mustsend("\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    c.mustsend("stats-tube default\r\n").await;
    let body = c.read_ok_body().await;
    assert!(body.contains("current-jobs-ready: 0"));
    assert!(body.contains("current-jobs-delayed: 1"));
    assert!(body.contains("total-jobs: 1"));

    // Wait for the delay to expire
    tokio::time::sleep(Duration::from_millis(1100)).await;

    c.mustsend("stats-tube default\r\n").await;
    let body = c.read_ok_body().await;
    assert!(
        body.contains("current-jobs-ready: 1"),
        "delayed job should be ready now: {}",
        body
    );
    assert!(body.contains("current-jobs-delayed: 0"));
}

#[tokio::test]
async fn test_pause_tube() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.mustsend("put 0 0 0 1\r\n").await;
    c.mustsend("x\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    let start = std::time::Instant::now();
    c.mustsend("pause-tube default 1\r\n").await;
    c.ckresp("PAUSED\r\n").await;
    c.mustsend("reserve\r\n").await;
    c.ckresp("RESERVED 1 1\r\n").await;
    c.ckresp("x\r\n").await;
    let elapsed = start.elapsed();
    assert!(
        elapsed >= Duration::from_secs(1),
        "pause-tube should delay reserve by 1s, elapsed {:?}",
        elapsed
    );
}

#[tokio::test]
async fn test_unpause_tube() {
    let srv = TestServer::start().await;
    let mut c0 = srv.connect().await;
    let mut c1 = srv.connect().await;

    c0.mustsend("put 0 0 0 0\r\n").await;
    c0.mustsend("\r\n").await;
    c0.ckresp("INSERTED 1\r\n").await;

    c0.mustsend("pause-tube default 86400\r\n").await;
    c0.ckresp("PAUSED\r\n").await;

    c1.mustsend("reserve\r\n").await;

    let unpaused_at = std::time::Instant::now();
    c0.mustsend("pause-tube default 0\r\n").await;
    c0.ckresp("PAUSED\r\n").await;

    // c1 should get the job immediately after unpause. `delay 0` used to be
    // floored to one second, which this test tolerated because it only
    // required "eventually" — hence the wall-clock bound.
    c1.ckresp("RESERVED 1 0\r\n").await;
    c1.ckresp("\r\n").await;
    let elapsed = unpaused_at.elapsed();
    assert!(
        elapsed < Duration::from_millis(250),
        "unpause should be immediate, took {elapsed:?}"
    );

    // ...and the tube must read as fully unpaused, not paused for 1s.
    c0.mustsend("stats-tube default\r\n").await;
    let body = c0.read_ok_body().await;
    assert!(body.contains("pause: 0\n"), "expected pause: 0 in {body}");
    assert!(body.contains("pause-time-left: 0\n"));
}

/// A pause outlives the jobs that were in the tube when it was set.
///
/// The idle reaper collects any non-default tube that is empty and
/// unused, and the pause lives nowhere but the `Tube` struct — so
/// draining a paused tube used to discard the pause within one 100 ms
/// tick. That breaks the ordinary "pause this tube while we investigate,
/// let in-flight work finish" workflow: the pause disappears exactly when
/// the last job does, and the next put is reservable immediately with no
/// indication anything was lost.
#[tokio::test]
async fn test_pause_survives_tube_draining() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    c.mustsend("use maint\r\n").await;
    c.ckresp("USING maint\r\n").await;
    c.mustsend("put 0 0 60 4\r\n").await;
    c.mustsend("work\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    c.mustsend("pause-tube maint 86400\r\n").await;
    c.ckresp("PAUSED\r\n").await;

    // Drain it, then stop using it, so the pause is the only thing left
    // holding the tube open — exactly the state the reaper collected.
    c.mustsend("delete 1\r\n").await;
    c.ckresp("DELETED\r\n").await;
    c.mustsend("use default\r\n").await;
    c.ckresp("USING default\r\n").await;

    // Several reaper ticks.
    tokio::time::sleep(Duration::from_millis(400)).await;

    c.mustsend("stats-tube maint\r\n").await;
    let body = c.read_ok_body().await;
    assert!(
        body.contains("pause: 86400\n"),
        "drained tube lost its pause: {body}"
    );

    // The pause must still be enforced against work arriving afterwards —
    // the reason this matters beyond the stats output.
    c.mustsend("use maint\r\n").await;
    c.ckresp("USING maint\r\n").await;
    c.mustsend("put 0 0 60 3\r\n").await;
    c.mustsend("new\r\n").await;
    c.ckresp("INSERTED 2\r\n").await;

    c.mustsend("watch maint\r\n").await;
    c.ckresp("WATCHING 2\r\n").await;
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("TIMED_OUT\r\n").await;
}

#[tokio::test]
async fn test_reserve_ttr_deadline_soon() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    c.mustsend("put 0 0 1 1\r\n").await;
    c.mustsend("a\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    c.mustsend("reserve-with-timeout 1\r\n").await;
    c.ckresp("RESERVED 1 1\r\n").await;
    c.ckresp("a\r\n").await;

    // After 0.2s the job should still be reserved
    tokio::time::sleep(Duration::from_millis(200)).await;
    c.mustsend("stats-job 1\r\n").await;
    let body = c.read_ok_body().await;
    assert!(body.contains("state: reserved"));

    c.mustsend("reserve-with-timeout 1\r\n").await;
    c.ckresp("DEADLINE_SOON\r\n").await;

    // Job should still be reserved
    c.mustsend("stats-job 1\r\n").await;
    let body = c.read_ok_body().await;
    assert!(body.contains("state: reserved"));

    // Release and check it's ready
    c.mustsend("release 1 0 0\r\n").await;
    c.ckresp("RELEASED\r\n").await;
    c.mustsend("stats-job 1\r\n").await;
    let body = c.read_ok_body().await;
    assert!(body.contains("state: ready"));
}

#[tokio::test]
async fn test_reserve_job_ttr_deadline_soon() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    c.mustsend("put 0 5 1 1\r\n").await;
    c.mustsend("a\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    c.mustsend("stats-job 1\r\n").await;
    let body = c.read_ok_body().await;
    assert!(body.contains("state: delayed"));

    c.mustsend("reserve-job 1\r\n").await;
    c.ckresp("RESERVED 1 1\r\n").await;
    c.ckresp("a\r\n").await;

    // After 0.1s the job should still be reserved
    tokio::time::sleep(Duration::from_millis(100)).await;
    c.mustsend("stats-job 1\r\n").await;
    let body = c.read_ok_body().await;
    assert!(body.contains("state: reserved"));

    c.mustsend("reserve-with-timeout 1\r\n").await;
    c.ckresp("DEADLINE_SOON\r\n").await;

    // Job should still be reserved
    c.mustsend("stats-job 1\r\n").await;
    let body = c.read_ok_body().await;
    assert!(body.contains("state: reserved"));

    // Wait for TTR to expire and check auto-release
    tokio::time::sleep(Duration::from_millis(1000)).await;
    // put a dummy job to trigger tick processing
    c.mustsend("put 0 0 1 1\r\n").await;
    c.mustsend("B\r\n").await;
    c.ckresp("INSERTED 2\r\n").await;
    // check that ID=1 gets released
    c.mustsend("stats-job 1\r\n").await;
    let body = c.read_ok_body().await;
    assert!(body.contains("state: ready"));
}

#[tokio::test]
async fn test_weighted_reserve_empty() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.mustsend("reserve-mode weighted\r\n").await;
    c.ckresp("RESERVE_MODE weighted\r\n").await;

    c.mustsend("watch empty 1\r\n").await;
    c.ckresp("WATCHING 2\r\n").await;

    // Put a job in default tube
    c.mustsend("put 0 0 120 1\r\n").await;
    c.mustsend("a\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    // Reserve should come from default (only tube with jobs)
    c.mustsend("reserve\r\n").await;
    c.ckresp("RESERVED 1 1\r\n").await;
    c.ckresp("a\r\n").await;
}

#[tokio::test]
async fn test_weighted_reserve_distribution() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.mustsend("reserve-mode weighted\r\n").await;
    c.ckresp("RESERVE_MODE weighted\r\n").await;

    c.mustsend("use high\r\n").await;
    c.ckresp("USING high\r\n").await;

    // Put many jobs in "high" tube
    for i in 0..100 {
        c.mustsend("put 0 0 120 1\r\n").await;
        c.mustsend("h\r\n").await;
        c.ckresp(&format!("INSERTED {}\r\n", i + 1)).await;
    }

    c.mustsend("use low\r\n").await;
    c.ckresp("USING low\r\n").await;

    for i in 0..100 {
        c.mustsend("put 0 0 120 1\r\n").await;
        c.mustsend("l\r\n").await;
        c.ckresp(&format!("INSERTED {}\r\n", 100 + i + 1)).await;
    }

    // Watch high:4 low:1, then ignore default
    c.mustsend("watch high 4\r\n").await;
    c.ckresp("WATCHING 2\r\n").await;
    c.mustsend("watch low 1\r\n").await;
    c.ckresp("WATCHING 3\r\n").await;
    c.mustsend("ignore default\r\n").await;
    c.ckresp("WATCHING 2\r\n").await;

    let mut high_ct = 0;
    let mut low_ct = 0;
    for _ in 0..100 {
        c.mustsend("reserve\r\n").await;
        let _header = c.readline().await; // "RESERVED <id> 1\r\n"
        let body = c.readline().await; // "h\r\n" or "l\r\n"
        if body.starts_with('h') {
            high_ct += 1;
        } else if body.starts_with('l') {
            low_ct += 1;
        }
    }
    // With 4:1 ratio, expect ~80 high, ~20 low. Use wide bounds.
    assert!(high_ct > 50, "high_ct={} should be > 50", high_ct);
    assert!(low_ct > 2, "low_ct={} should be > 2", low_ct);
}

// ---------------------------------------------------------------------------
// Batch 4: Put extension fields (idp, grp, aft, con)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_put_with_idempotency_key() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.mustsend("put 0 0 1 1 idp:abc123\r\n").await;
    c.mustsend("a\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    c.mustsend("stats-job 1\r\n").await;
    let body = c.read_ok_body().await;
    assert!(
        body.contains("idempotency-key: \"abc123\""),
        "body: {}",
        body
    );
    assert!(
        body.contains("group: \"\"\n"),
        "group should be empty, body: {}",
        body
    );
}

#[tokio::test]
async fn test_put_with_all_extensions() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.mustsend("put 0 0 1 1 idp:k1 grp:g1 aft:g0 con:c1\r\n")
        .await;
    c.mustsend("a\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    c.mustsend("stats-job 1\r\n").await;
    let body = c.read_ok_body().await;
    assert!(body.contains("idempotency-key: \"k1\""), "body: {}", body);
    assert!(body.contains("group: \"g1\""), "body: {}", body);
    assert!(body.contains("after-group: \"g0\""), "body: {}", body);
    assert!(body.contains("concurrency-key: \"c1\""), "body: {}", body);
}

#[tokio::test]
async fn test_put_with_extensions_order_independent() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.mustsend("put 0 0 1 1 con:c1 idp:k1\r\n").await;
    c.mustsend("a\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    c.mustsend("stats-job 1\r\n").await;
    let body = c.read_ok_body().await;
    assert!(body.contains("idempotency-key: \"k1\""), "body: {}", body);
    assert!(body.contains("concurrency-key: \"c1\""), "body: {}", body);
}

#[tokio::test]
async fn test_put_with_unknown_tag_rejected() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.mustsend("put 0 0 1 1 foo:bar\r\n").await;
    c.mustsend("a\r\n").await;
    c.ckresp("BAD_FORMAT\r\n").await;
}

#[tokio::test]
async fn test_put_with_invalid_key_rejected() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.mustsend("put 0 0 1 1 idp:-bad\r\n").await;
    c.mustsend("a\r\n").await;
    c.ckresp("BAD_FORMAT\r\n").await;
}

#[tokio::test]
async fn test_put_without_extensions_still_works() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.mustsend("put 0 0 1 1\r\n").await;
    c.mustsend("a\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    c.mustsend("stats-job 1\r\n").await;
    let body = c.read_ok_body().await;
    assert!(body.contains("idempotency-key: \"\"\n"), "body: {}", body);
}

// ---------------------------------------------------------------------------
// Phase 5: Stats format, SIGUSR1, verbose flag
// ---------------------------------------------------------------------------

/// `stats` says how many threads the runtime has and how long they, and the
/// engine, have been busy, and `/metrics` has the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stats_say_how_busy_the_threads_and_the_engine_are() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    for id in 1..=100 {
        c.mustsend("put 0 0 60 1\r\nx\r\n").await;
        c.ckresp(&format!("INSERTED {id}\r\n")).await;
    }
    c.mustsend("stats\r\n").await;
    let body = c.read_ok_body().await;
    let field = |name: &str| -> f64 {
        let prefix = format!("{name}: ");
        body.lines()
            .find_map(|l| l.strip_prefix(prefix.as_str()))
            .unwrap_or_else(|| panic!("no {name} in {body}"))
            .parse()
            .unwrap()
    };
    assert_eq!(field("threads"), 2.0);
    assert!(field("threads-busy-seconds") > 0.0, "{body}");
    assert!(field("engine-busy-seconds") > 0.0, "{body}");
    for percent in ["threads-busy-percent", "engine-busy-percent"] {
        assert!((0.0..=100.0).contains(&field(percent)), "{body}");
    }

    let ml = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mport = ml.local_addr().unwrap().port();
    let baddr = format!("127.0.0.1:{}", srv.port);
    tokio::spawn(async move {
        tuber::metrics::serve_with_listener(ml, baddr).await.ok();
    });
    let mut s = TcpStream::connect(("127.0.0.1", mport)).await.unwrap();
    s.write_all(b"GET /metrics HTTP/1.1\r\nHost: t\r\n\r\n")
        .await
        .unwrap();
    let mut resp = Vec::new();
    s.read_to_end(&mut resp).await.unwrap();
    let resp = String::from_utf8(resp).unwrap();
    assert!(resp.contains("\ntuber_threads 2\n"), "{resp}");
    for counter in [
        "tuber_threads_busy_seconds_total",
        "tuber_engine_busy_seconds_total",
    ] {
        assert!(
            resp.contains(&format!("# TYPE {counter} counter\n{counter} ")),
            "{resp}"
        );
    }
}

#[tokio::test]
async fn test_stats_format_complete() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    c.mustsend("stats\r\n").await;
    let body = c.read_ok_body().await;

    // All C-expected fields must be present
    let expected_fields = [
        "current-jobs-urgent:",
        "current-jobs-ready:",
        "current-jobs-reserved:",
        "current-jobs-delayed:",
        "current-jobs-buried:",
        "cmd-put:",
        "cmd-peek:",
        "cmd-peek-ready:",
        "cmd-peek-delayed:",
        "cmd-peek-buried:",
        "cmd-peek-reserved:",
        "cmd-reserve:",
        "cmd-reserve-with-timeout:",
        "cmd-delete:",
        "cmd-release:",
        "cmd-use:",
        "cmd-watch:",
        "cmd-ignore:",
        "cmd-bury:",
        "cmd-kick:",
        "cmd-touch:",
        "cmd-stats:",
        "cmd-stats-job:",
        "cmd-stats-tube:",
        "cmd-list-tubes:",
        "cmd-list-tube-used:",
        "cmd-list-tubes-watched:",
        "cmd-pause-tube:",
        "job-timeouts:",
        "job-disconnects:",
        "job-loss-buries:",
        "total-jobs:",
        "total-jobs-created:",
        "current-groups-stuck:",
        "max-job-size:",
        "current-tubes:",
        "current-connections:",
        "current-producers:",
        "current-workers:",
        "current-waiting:",
        "total-connections:",
        "pid:",
        "version:",
        "rusage-utime:",
        "rusage-stime:",
        "uptime:",
        "binlog-oldest-index:",
        "binlog-current-index:",
        "binlog-records-migrated:",
        "binlog-records-written:",
        "binlog-max-size:",
        "binlog-enabled:",
        "binlog-file-count:",
        "binlog-total-bytes:",
        "binlog-generation:",
        "rusage-maxrss:",
        "threads:",
        "threads-busy-percent:",
        "engine-busy-percent:",
        "threads-busy-seconds:",
        "engine-busy-seconds:",
        "draining:",
        "id:",
        "hostname:",
        "os:",
        "platform:",
    ];

    for field in &expected_fields {
        assert!(
            body.contains(field),
            "missing field '{}' in stats:\n{}",
            field,
            body
        );
    }

    // rusage-utime/stime should match N.NNNNNN pattern
    for line in body.lines() {
        if line.starts_with("rusage-utime:") || line.starts_with("rusage-stime:") {
            let val = line.split(':').nth(1).unwrap().trim();
            let parts: Vec<&str> = val.split('.').collect();
            assert_eq!(
                parts.len(),
                2,
                "rusage value should be N.NNNNNN, got: {}",
                val
            );
            assert_eq!(
                parts[1].len(),
                6,
                "rusage fractional should be 6 digits, got: {}",
                val
            );
        }
    }

    // The text fields are quoted, so YAML keeps them strings.
    let quoted = |line: &str| {
        let val = line.split_once(": ").unwrap().1;
        val.strip_prefix('"')
            .and_then(|v| v.strip_suffix('"'))
            .unwrap_or_else(|| panic!("should be quoted: '{}'", line))
            .to_string()
    };

    // id should be 16-char hex
    for line in body.lines() {
        if line.starts_with("id:") {
            let val = quoted(line);
            assert_eq!(val.len(), 16, "id should be 16 chars, got: '{}'", val);
            assert!(
                val.chars().all(|c| c.is_ascii_hexdigit()),
                "id should be hex, got: '{}'",
                val
            );
        }
    }

    // hostname, os, platform should be non-empty
    for field in &["hostname:", "os:", "platform:"] {
        for line in body.lines() {
            if line.starts_with(field) {
                assert!(!quoted(line).is_empty(), "{} should be non-empty", field);
            }
        }
    }

    // No --name: an empty string, not a bare (null) value.
    assert!(body.contains("\nname: \"\"\n"), "stats:\n{}", body);

    // binlog-* fields should be 0 when WAL disabled
    assert!(
        body.contains("binlog-oldest-index: 0"),
        "binlog-oldest-index should be 0"
    );
    assert!(
        body.contains("binlog-current-index: 0"),
        "binlog-current-index should be 0"
    );
    assert!(
        body.contains("binlog-max-size: 0"),
        "binlog-max-size should be 0"
    );
    assert!(
        body.contains("binlog-file-count: 0"),
        "binlog-file-count should be 0 when WAL disabled"
    );
    assert!(
        body.contains("binlog-total-bytes: 0"),
        "binlog-total-bytes should be 0 when WAL disabled"
    );
    assert!(
        body.contains("binlog-generation: 0"),
        "binlog-generation should be 0 when WAL disabled"
    );

    // rusage-maxrss should be a non-negative integer
    for line in body.lines() {
        if line.starts_with("rusage-maxrss:") {
            let val: i64 = line
                .split(':')
                .nth(1)
                .unwrap()
                .trim()
                .parse()
                .expect("rusage-maxrss should be an integer");
            assert!(
                val >= 0,
                "rusage-maxrss should be non-negative, got: {}",
                val
            );
        }
    }
}

#[tokio::test]
async fn test_stats_field_ordering() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    c.mustsend("stats\r\n").await;
    let body = c.read_ok_body().await;

    // Verify key fields appear in C-compatible order by checking line positions
    let ordered_fields = [
        "\ncurrent-jobs-urgent:",
        "\npid:",
        "\nversion:",
        "\nrusage-utime:",
        "\nrusage-stime:",
        "\nuptime:",
        "\nbinlog-oldest-index:",
        "\ndraining:",
        "\nid:",
        "\nhostname:",
        "\nos:",
        "\nplatform:",
    ];

    let mut last_pos = 0;
    for field in &ordered_fields {
        let pos = body
            .find(field)
            .unwrap_or_else(|| panic!("field '{}' not found", field));
        assert!(
            pos >= last_pos,
            "field '{}' (pos {}) should come after previous field (pos {})",
            field,
            pos,
            last_pos
        );
        last_pos = pos;
    }
}

/// SIGUSR1 drain mode test. This test sends SIGUSR1 to the current process,
/// which affects all engine tasks running in the same process. Run in isolation.
#[tokio::test]
#[ignore] // Run with: cargo test test_sigusr1_drain_mode -- --ignored
async fn test_sigusr1_drain_mode() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // Get the server PID from stats
    c.mustsend("stats\r\n").await;
    let body = c.read_ok_body().await;
    let pid: i32 = body
        .lines()
        .find(|l| l.starts_with("pid:"))
        .unwrap()
        .split(':')
        .nth(1)
        .unwrap()
        .trim()
        .parse()
        .unwrap();

    // Verify not draining initially
    assert!(
        body.contains("draining: false"),
        "should not be draining initially"
    );

    // Send SIGUSR1
    unsafe { libc::kill(pid, libc::SIGUSR1) };

    // Give signal time to be processed
    tokio::time::sleep(Duration::from_millis(200)).await;

    // put should return DRAINING
    c.mustsend("put 0 0 1 1\r\n").await;
    c.mustsend("a\r\n").await;
    c.ckresp("DRAINING\r\n").await;

    // stats should show draining: true
    c.mustsend("stats\r\n").await;
    let body = c.read_ok_body().await;
    assert!(
        body.contains("draining: true"),
        "should be draining after SIGUSR1"
    );
}

#[tokio::test]
async fn test_stats_job_file_field() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    let id = c.put_job(0, 0, 1, "a").await;

    c.mustsend(&format!("stats-job {}\r\n", id)).await;
    let body = c.read_ok_body().await;
    // Without WAL, file should be 0
    assert!(
        body.contains("file: 0"),
        "file should be 0 without WAL, got: {}",
        body
    );
}

// ---------------------------------------------------------------------------
// flush-tube tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_flush_tube_basic() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // Put 3 ready jobs
    c.put_job(0, 0, 1, "a").await;
    c.put_job(0, 0, 1, "b").await;
    c.put_job(0, 0, 1, "c").await;

    c.mustsend("flush-tube default\r\n").await;
    c.ckresp("FLUSHED 3\r\n").await;

    // Verify tube is empty
    c.mustsend("stats-tube default\r\n").await;
    let body = c.read_ok_body().await;
    assert!(body.contains("current-jobs-ready: 0"), "ready should be 0");
}

#[tokio::test]
async fn test_flush_tube_mixed_states() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // 1 buried job: put, reserve, bury
    let id = c.put_and_reserve(0, 0, 120, "bury_me").await;
    c.mustsend(&format!("bury {} 0\r\n", id)).await;
    c.ckresp("BURIED\r\n").await;

    // 1 ready job
    c.put_job(0, 0, 1, "ready").await;

    // 1 delayed job
    c.put_job(0, 3600, 1, "delayed").await;

    c.mustsend("flush-tube default\r\n").await;
    c.ckresp("FLUSHED 3\r\n").await;

    // Verify all queues empty
    c.mustsend("stats-tube default\r\n").await;
    let body = c.read_ok_body().await;
    assert!(body.contains("current-jobs-ready: 0"), "ready should be 0");
    assert!(
        body.contains("current-jobs-delayed: 0"),
        "delayed should be 0"
    );
    assert!(
        body.contains("current-jobs-buried: 0"),
        "buried should be 0"
    );
}

#[tokio::test]
async fn test_flush_tube_absent_tube_is_flushed_zero() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // flush-tube is a tuber extension: an absent tube flushes nothing
    // (idempotent FLUSHED 0), it does not return NOT_FOUND.
    c.mustsend("flush-tube nonexistent\r\n").await;
    c.ckresp("FLUSHED 0\r\n").await;
}

#[tokio::test]
async fn test_flush_tube_empty() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // Use the tube to create it
    c.mustsend("use default\r\n").await;
    c.ckresp("USING default\r\n").await;

    c.mustsend("flush-tube default\r\n").await;
    c.ckresp("FLUSHED 0\r\n").await;
}

#[tokio::test]
async fn test_flush_tube_with_reserved() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // Put 2 jobs, reserve 1
    c.put_job(0, 0, 120, "job1").await;
    c.put_job(0, 0, 120, "job2").await;

    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.readline().await; // RESERVED line
    c.readline().await; // body line

    // Now we have 1 reserved + 1 ready
    c.mustsend("flush-tube default\r\n").await;
    c.ckresp("FLUSHED 2\r\n").await;

    // Verify tube is empty
    c.mustsend("stats-tube default\r\n").await;
    let body = c.read_ok_body().await;
    assert!(body.contains("current-jobs-ready: 0"), "ready should be 0");
    assert!(
        body.contains("current-jobs-reserved: 0"),
        "reserved should be 0"
    );
}

// ---------------------------------------------------------------------------
// flush-buried tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_flush_buried_basic() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // Bury a job: put, reserve, bury.
    let id = c.put_and_reserve(0, 0, 120, "bury_me").await;
    c.mustsend(&format!("bury {} 0\r\n", id)).await;
    c.ckresp("BURIED\r\n").await;

    c.mustsend("flush-buried default\r\n").await;
    c.ckresp("FLUSHED 1\r\n").await;

    c.mustsend("stats-tube default\r\n").await;
    let body = c.read_ok_body().await;
    assert!(
        body.contains("current-jobs-buried: 0"),
        "buried should be 0"
    );

    // The job is gone for good.
    c.mustsend("peek-buried\r\n").await;
    c.ckresp("NOT_FOUND\r\n").await;
}

#[tokio::test]
async fn test_flush_buried_only_buried_removed() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // One buried job.
    let id = c.put_and_reserve(0, 0, 120, "bury_me").await;
    c.mustsend(&format!("bury {} 0\r\n", id)).await;
    c.ckresp("BURIED\r\n").await;

    // One ready job that must survive.
    c.put_job(0, 0, 1, "keep_me").await;

    c.mustsend("flush-buried default\r\n").await;
    c.ckresp("FLUSHED 1\r\n").await;

    c.mustsend("stats-tube default\r\n").await;
    let body = c.read_ok_body().await;
    assert!(
        body.contains("current-jobs-buried: 0"),
        "buried should be 0"
    );
    assert!(
        body.contains("current-jobs-ready: 1"),
        "ready job should survive"
    );

    // The ready job is still reservable.
    c.mustsend("reserve-with-timeout 0\r\n").await;
    let line = c.readline().await;
    assert!(line.starts_with("RESERVED "), "expected RESERVED, got {line}");
    c.readline().await; // body line
}

#[tokio::test]
async fn test_flush_buried_absent_tube_is_flushed_zero() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // Mirrors flush-tube: absent tube → FLUSHED 0, not NOT_FOUND.
    c.mustsend("flush-buried nonexistent\r\n").await;
    c.ckresp("FLUSHED 0\r\n").await;
}

#[tokio::test]
async fn test_flush_buried_empty() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // Tube exists with a ready job but nothing buried.
    c.put_job(0, 0, 1, "ready").await;

    c.mustsend("flush-buried default\r\n").await;
    c.ckresp("FLUSHED 0\r\n").await;
}

#[tokio::test]
async fn test_flush_buried_bad_format() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // Invalid tube name (contains a space) hits the parser's BadFormat path.
    c.mustsend("flush-buried bad name\r\n").await;
    c.ckresp("BAD_FORMAT\r\n").await;
}

// ---------------------------------------------------------------------------
// Idempotency key tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_idempotency_basic() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // First put with idempotency key
    c.mustsend("put 0 0 60 5 idp:key1\r\n").await;
    c.mustsend("hello\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    // Second put with same key on same tube → same ID with state
    c.mustsend("put 0 0 60 5 idp:key1\r\n").await;
    c.mustsend("world\r\n").await;
    c.ckresp("INSERTED 1 READY\r\n").await;
}

#[tokio::test]
async fn test_idempotency_different_keys() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    c.mustsend("put 0 0 60 5 idp:key1\r\n").await;
    c.mustsend("hello\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    c.mustsend("put 0 0 60 5 idp:key2\r\n").await;
    c.mustsend("world\r\n").await;
    c.ckresp("INSERTED 2\r\n").await;
}

#[tokio::test]
async fn test_idempotency_different_tubes() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // Put on default tube
    c.mustsend("put 0 0 60 5 idp:key1\r\n").await;
    c.mustsend("hello\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    // Switch tube and put with same key → different ID
    c.mustsend("use other\r\n").await;
    c.ckresp("USING other\r\n").await;

    c.mustsend("put 0 0 60 5 idp:key1\r\n").await;
    c.mustsend("world\r\n").await;
    c.ckresp("INSERTED 2\r\n").await;
}

#[tokio::test]
async fn test_idempotency_after_delete() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    c.mustsend("put 0 0 60 5 idp:key1\r\n").await;
    c.mustsend("hello\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    c.mustsend("delete 1\r\n").await;
    c.ckresp("DELETED\r\n").await;

    // After delete, same key should create new job
    c.mustsend("put 0 0 60 5 idp:key1\r\n").await;
    c.mustsend("world\r\n").await;
    c.ckresp("INSERTED 2\r\n").await;
}

#[tokio::test]
async fn test_idempotency_buried_job() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    c.mustsend("put 0 0 60 5 idp:key1\r\n").await;
    c.mustsend("hello\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    // Reserve and bury
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 1 5\r\n").await;
    c.ckresp("hello\r\n").await;

    c.mustsend("bury 1 0\r\n").await;
    c.ckresp("BURIED\r\n").await;

    // Asking for the work again kicks it, with the body it had
    c.mustsend("put 0 0 60 5 idp:key1\r\n").await;
    c.mustsend("world\r\n").await;
    c.ckresp("INSERTED 1 KICKED\r\n").await;
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 1 5\r\n").await;
    c.ckresp("hello\r\n").await;
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("TIMED_OUT\r\n").await;
}

#[tokio::test]
async fn test_idempotency_delayed_job() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    c.mustsend("put 0 3600 60 5 idp:key1\r\n").await;
    c.mustsend("hello\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    // Dedup works for delayed job
    c.mustsend("put 0 0 60 5 idp:key1\r\n").await;
    c.mustsend("world\r\n").await;
    c.ckresp("INSERTED 1 DELAYED\r\n").await;
}

#[tokio::test]
async fn test_idempotency_reserved_job() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    c.mustsend("put 0 0 60 5 idp:key1\r\n").await;
    c.mustsend("hello\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    // Reserve the job
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 1 5\r\n").await;
    c.ckresp("hello\r\n").await;

    // Dedup still works for reserved job
    c.mustsend("put 0 0 60 5 idp:key1\r\n").await;
    c.mustsend("world\r\n").await;
    c.ckresp("INSERTED 1 RESERVED\r\n").await;
}

#[tokio::test]
async fn test_idempotency_flush_clears_keys() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    c.mustsend("put 0 0 60 5 idp:key1\r\n").await;
    c.mustsend("hello\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    // Flush the tube
    c.mustsend("flush-tube default\r\n").await;
    c.ckresp("FLUSHED 1\r\n").await;

    // Key should be freed, new job gets new ID
    c.mustsend("put 0 0 60 5 idp:key1\r\n").await;
    c.mustsend("world\r\n").await;
    c.ckresp("INSERTED 2\r\n").await;
}

/// Dedups are counted per tube by the state of the job they hit. One against
/// a buried job kicks it, so a recurring put that keeps hitting one is work
/// that fails every time.
#[tokio::test]
async fn test_idempotency_dedups_counted_by_state() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    c.mustsend("put 0 0 60 5 idp:key1\r\n").await;
    c.mustsend("hello\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;
    c.mustsend("put 0 0 60 5 idp:key1\r\n").await;
    c.mustsend("world\r\n").await;
    c.ckresp("INSERTED 1 READY\r\n").await;

    for _ in 0..2 {
        c.mustsend("reserve-with-timeout 0\r\n").await;
        c.ckresp("RESERVED 1 5\r\n").await;
        c.ckresp("hello\r\n").await;
        c.mustsend("bury 1 0\r\n").await;
        c.ckresp("BURIED\r\n").await;
        c.mustsend("put 0 0 60 5 idp:key1\r\n").await;
        c.mustsend("world\r\n").await;
        c.ckresp("INSERTED 1 KICKED\r\n").await;
    }

    // A hit on a cooldown tombstone is a dedup too.
    c.mustsend("put 0 0 60 5 idp:key2:60\r\n").await;
    c.mustsend("hello\r\n").await;
    c.ckresp("INSERTED 2\r\n").await;
    c.mustsend("delete 2\r\n").await;
    c.ckresp("DELETED\r\n").await;
    c.mustsend("put 0 0 60 5 idp:key2:60\r\n").await;
    c.mustsend("world\r\n").await;
    c.ckresp("INSERTED 2 DELETED\r\n").await;

    c.mustsend("stats-tube default\r\n").await;
    let body = c.read_ok_body().await;
    for line in [
        "total-deduped-ready: 1\n",
        "total-deduped-reserved: 0\n",
        "total-deduped-delayed: 0\n",
        "total-deduped-buried: 2\n",
        "total-deduped-deleted: 1\n",
    ] {
        assert!(body.contains(line), "missing {line:?} in: {body}");
    }
}

// ---------------------------------------------------------------------------
// Job processing stats tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_stats_tube_processing_reserve_delete() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // Put, reserve, then delete a job
    let id = c.put_and_reserve(0, 0, 60, "x").await;

    c.mustsend(&format!("delete {}\r\n", id)).await;
    c.ckresp("DELETED\r\n").await;

    c.mustsend("stats-tube default\r\n").await;
    let body = c.read_ok_body().await;
    assert!(
        body.contains("total-reserves: 1"),
        "total-reserves missing: {}",
        body
    );
    assert!(
        body.contains("processing-time-samples: 1"),
        "processing-time-samples missing: {}",
        body
    );
    // EWMA should be non-zero (job was reserved for some duration)
    assert!(
        !body.contains("processing-time-ewma: 0.000000"),
        "ewma should be non-zero: {}",
        body
    );
}

#[tokio::test]
async fn test_stats_tube_delete_ready_no_ewma() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // Put and immediately delete (from ready state, never reserved)
    let id = c.put_job(0, 0, 60, "x").await;

    c.mustsend(&format!("delete {}\r\n", id)).await;
    c.ckresp("DELETED\r\n").await;

    c.mustsend("stats-tube default\r\n").await;
    let body = c.read_ok_body().await;
    assert!(
        body.contains("total-reserves: 0"),
        "total-reserves should be 0: {}",
        body
    );
    assert!(
        body.contains("processing-time-samples: 0"),
        "samples should be 0: {}",
        body
    );
    assert!(
        body.contains("processing-time-ewma: 0.000000"),
        "ewma should be 0: {}",
        body
    );
}

#[tokio::test]
async fn test_stats_tube_bury_counter() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // Put, reserve, then bury
    let id = c.put_and_reserve(0, 0, 60, "x").await;

    c.mustsend(&format!("bury {} 0\r\n", id)).await;
    c.ckresp("BURIED\r\n").await;

    c.mustsend("stats-tube default\r\n").await;
    let body = c.read_ok_body().await;
    assert!(
        body.contains("total-buries: 1"),
        "total-buries missing: {}",
        body
    );
    // EWMA unchanged (bury doesn't count as successful completion)
    assert!(
        body.contains("processing-time-samples: 0"),
        "samples should be 0 after bury: {}",
        body
    );
}

#[tokio::test]
async fn test_stats_job_time_reserved() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    let id = c.put_and_reserve(0, 0, 60, "x").await;

    c.mustsend(&format!("stats-job {}\r\n", id)).await;
    let body = c.read_ok_body().await;
    assert!(
        body.contains("time-reserved: 0"),
        "time-reserved missing: {}",
        body
    );
}

// ---------------------------------------------------------------------------
// Job group (grp:/aft:) tests
// ---------------------------------------------------------------------------

/// After-job fires immediately when group has no pending members (empty group).
#[tokio::test]
async fn test_group_after_fires_immediately_empty_group() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // Put an after-job for a group that has no members
    c.mustsend("put 0 0 60 1 aft:batch-1\r\n").await;
    c.mustsend("x\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    // Should be immediately ready since there are no pending group members
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 1 1\r\n").await;
    c.ckresp("x\r\n").await;
}

/// After-job is held until all group members are deleted.
#[tokio::test]
async fn test_group_after_held_until_complete() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // Put two child jobs in the group
    c.mustsend("put 0 0 60 1 grp:batch-1\r\n").await;
    c.mustsend("a\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    c.mustsend("put 0 0 60 1 grp:batch-1\r\n").await;
    c.mustsend("b\r\n").await;
    c.ckresp("INSERTED 2\r\n").await;

    // Put after-job (should be held)
    c.mustsend("put 0 0 60 1 aft:batch-1\r\n").await;
    c.mustsend("z\r\n").await;
    c.ckresp("INSERTED 3\r\n").await;

    // Reserve and delete first child
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 1 1\r\n").await;
    c.ckresp("a\r\n").await;
    c.mustsend("delete 1\r\n").await;
    c.ckresp("DELETED\r\n").await;

    // After-job should still not be available (one child remains)
    // The only reservable job should be child 2
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 2 1\r\n").await;
    c.ckresp("b\r\n").await;
    c.mustsend("delete 2\r\n").await;
    c.ckresp("DELETED\r\n").await;

    // Now the after-job should be ready
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 3 1\r\n").await;
    c.ckresp("z\r\n").await;
}

/// An `aft:` job its group holds is in no queue: not the tube's delay heap,
/// so not `current-jobs-delayed`. It was in no count at all.
#[tokio::test]
async fn test_held_aft_jobs_are_counted() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.mustsend("use htube\r\n").await;
    c.ckresp("USING htube\r\n").await;
    c.mustsend("put 0 0 60 1 grp:g\r\n").await;
    c.mustsend("a\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;
    c.mustsend("put 0 0 60 1 aft:g\r\n").await;
    c.mustsend("z\r\n").await;
    c.ckresp("INSERTED 2\r\n").await;

    c.mustsend("stats\r\n").await;
    let body = c.read_ok_body().await;
    assert!(body.contains("current-jobs-held: 1\n"), "{body}");
    assert!(body.contains("current-jobs-delayed: 0\n"), "{body}");
    c.mustsend("stats-tube htube\r\n").await;
    let body = c.read_ok_body().await;
    assert!(body.contains("current-jobs-held: 1\n"), "{body}");
    assert!(body.contains("current-jobs-delayed: 0\n"), "{body}");

    let ml = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mport = ml.local_addr().unwrap().port();
    let baddr = format!("127.0.0.1:{}", srv.port);
    tokio::spawn(async move {
        tuber::metrics::serve_with_listener(ml, baddr).await.ok();
    });
    let mut s = TcpStream::connect(("127.0.0.1", mport)).await.unwrap();
    s.write_all(b"GET /metrics HTTP/1.1\r\nHost: t\r\n\r\n")
        .await
        .unwrap();
    let mut resp = Vec::new();
    s.read_to_end(&mut resp).await.unwrap();
    let resp = String::from_utf8(resp).unwrap();
    assert!(resp.contains("\ntuber_jobs_held 1\n"), "{resp}");
    assert!(
        resp.contains("\ntuber_tube_held_jobs{tube=\"htube\"} 1\n"),
        "{resp}"
    );

    // The group completes and releases it.
    c.mustsend("watch htube\r\n").await;
    c.ckresp("WATCHING 2\r\n").await;
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 1 1\r\n").await;
    c.ckresp("a\r\n").await;
    c.mustsend("delete 1\r\n").await;
    c.ckresp("DELETED\r\n").await;
    c.mustsend("stats-tube htube\r\n").await;
    let body = c.read_ok_body().await;
    assert!(body.contains("current-jobs-held: 0\n"), "{body}");
    assert!(body.contains("current-jobs-ready: 1\n"), "{body}");
}

/// Buried job blocks group completion.
#[tokio::test]
async fn test_group_buried_blocks_completion() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // Put a child job
    c.mustsend("put 0 0 60 1 grp:batch-2\r\n").await;
    c.mustsend("a\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    // Put after-job
    c.mustsend("put 0 0 60 1 aft:batch-2\r\n").await;
    c.mustsend("z\r\n").await;
    c.ckresp("INSERTED 2\r\n").await;

    // Reserve and bury the child
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 1 1\r\n").await;
    c.ckresp("a\r\n").await;
    c.mustsend("bury 1 0\r\n").await;
    c.ckresp("BURIED\r\n").await;

    // After-job should not be available (child is buried)
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("TIMED_OUT\r\n").await;

    // Kick the buried job back to ready
    c.mustsend("kick 1\r\n").await;
    c.ckresp("KICKED 1\r\n").await;

    // After-job still not ready (child is back to ready, not deleted)
    // Reserve child first
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 1 1\r\n").await;
    c.ckresp("a\r\n").await;

    // Delete the child — now group should complete
    c.mustsend("delete 1\r\n").await;
    c.ckresp("DELETED\r\n").await;

    // After-job should now be ready
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 2 1\r\n").await;
    c.ckresp("z\r\n").await;
}

/// `reserve-job` on a buried group member must decrement the group's
/// buried count (like kick does). Regression test: the count leaked, so
/// the group never completed and its after-jobs were held forever.
#[tokio::test]
async fn test_reserve_job_buried_group_member_unblocks_group() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    c.mustsend("put 0 0 60 1 grp:g-rj\r\n").await;
    c.mustsend("a\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    c.mustsend("put 0 0 60 1 aft:g-rj\r\n").await;
    c.mustsend("z\r\n").await;
    c.ckresp("INSERTED 2\r\n").await;

    // Bury the member, then pull it back with reserve-job
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 1 1\r\n").await;
    c.ckresp("a\r\n").await;
    c.mustsend("bury 1 0\r\n").await;
    c.ckresp("BURIED\r\n").await;

    c.mustsend("reserve-job 1\r\n").await;
    c.ckresp("RESERVED 1 1\r\n").await;
    c.ckresp("a\r\n").await;

    // Deleting the member completes the group; the after-job must fire
    c.mustsend("delete 1\r\n").await;
    c.ckresp("DELETED\r\n").await;

    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 2 1\r\n").await;
    c.ckresp("z\r\n").await;
}

/// Re-burying after `reserve-job` must not double-count the group's
/// buried total: bury → reserve-job → bury → kick has to net out to zero.
#[tokio::test]
async fn test_reserve_job_rebury_group_member_counts_once() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    c.mustsend("put 0 0 60 1 grp:g-rb\r\n").await;
    c.mustsend("a\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    c.mustsend("put 0 0 60 1 aft:g-rb\r\n").await;
    c.mustsend("z\r\n").await;
    c.ckresp("INSERTED 2\r\n").await;

    // Bury, un-bury via reserve-job, bury again
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 1 1\r\n").await;
    c.ckresp("a\r\n").await;
    c.mustsend("bury 1 0\r\n").await;
    c.ckresp("BURIED\r\n").await;
    c.mustsend("reserve-job 1\r\n").await;
    c.ckresp("RESERVED 1 1\r\n").await;
    c.ckresp("a\r\n").await;
    c.mustsend("bury 1 0\r\n").await;
    c.ckresp("BURIED\r\n").await;

    // Kick it back to ready, then finish it
    c.mustsend("kick 1\r\n").await;
    c.ckresp("KICKED 1\r\n").await;
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 1 1\r\n").await;
    c.ckresp("a\r\n").await;
    c.mustsend("delete 1\r\n").await;
    c.ckresp("DELETED\r\n").await;

    // Group is complete — the after-job must fire
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 2 1\r\n").await;
    c.ckresp("z\r\n").await;
}

/// Multiple after-jobs per group.
#[tokio::test]
async fn test_group_multiple_after_jobs() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // One child
    c.mustsend("put 0 0 60 1 grp:batch-3\r\n").await;
    c.mustsend("a\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    // Two after-jobs
    c.mustsend("put 0 0 60 1 aft:batch-3\r\n").await;
    c.mustsend("y\r\n").await;
    c.ckresp("INSERTED 2\r\n").await;

    c.mustsend("put 0 0 60 1 aft:batch-3\r\n").await;
    c.mustsend("z\r\n").await;
    c.ckresp("INSERTED 3\r\n").await;

    // Reserve and delete child
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 1 1\r\n").await;
    c.ckresp("a\r\n").await;
    c.mustsend("delete 1\r\n").await;
    c.ckresp("DELETED\r\n").await;

    // Both after-jobs should now be ready
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 2 1\r\n").await;
    c.ckresp("y\r\n").await;

    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 3 1\r\n").await;
    c.ckresp("z\r\n").await;
}

/// Chaining: after-job for group A is also a member of group B.
#[tokio::test]
async fn test_group_chaining() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // Group A child
    c.mustsend("put 0 0 60 1 grp:grpA\r\n").await;
    c.mustsend("a\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    // After grpA, member of grpB (chaining)
    c.mustsend("put 0 0 60 1 aft:grpA grp:grpB\r\n").await;
    c.mustsend("b\r\n").await;
    c.ckresp("INSERTED 2\r\n").await;

    // After grpB
    c.mustsend("put 0 0 60 1 aft:grpB\r\n").await;
    c.mustsend("c\r\n").await;
    c.ckresp("INSERTED 3\r\n").await;

    // Delete child of grpA — should release job 2 (aft:grpA)
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 1 1\r\n").await;
    c.ckresp("a\r\n").await;
    c.mustsend("delete 1\r\n").await;
    c.ckresp("DELETED\r\n").await;

    // Job 2 should now be ready (aft:grpA completed)
    // But job 3 should still be held (grpB has pending member: job 2)
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 2 1\r\n").await;
    c.ckresp("b\r\n").await;

    // Job 3 not yet available
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("TIMED_OUT\r\n").await;

    // Delete job 2 — grpB completes, job 3 should be released
    c.mustsend("delete 2\r\n").await;
    c.ckresp("DELETED\r\n").await;

    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 3 1\r\n").await;
    c.ckresp("c\r\n").await;
}

/// Adding children to a group after an after-job is already waiting.
#[tokio::test]
async fn test_group_add_children_after_after_job() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // Put one child
    c.mustsend("put 0 0 60 1 grp:batch-4\r\n").await;
    c.mustsend("a\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    // Put after-job (held: 1 pending)
    c.mustsend("put 0 0 60 1 aft:batch-4\r\n").await;
    c.mustsend("z\r\n").await;
    c.ckresp("INSERTED 2\r\n").await;

    // Add another child to the group
    c.mustsend("put 0 0 60 1 grp:batch-4\r\n").await;
    c.mustsend("b\r\n").await;
    c.ckresp("INSERTED 3\r\n").await;

    // Delete first child — after-job still held (second child pending)
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 1 1\r\n").await;
    c.ckresp("a\r\n").await;
    c.mustsend("delete 1\r\n").await;
    c.ckresp("DELETED\r\n").await;

    // Reserve second child
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 3 1\r\n").await;
    c.ckresp("b\r\n").await;
    c.mustsend("delete 3\r\n").await;
    c.ckresp("DELETED\r\n").await;

    // Now after-job should be ready
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 2 1\r\n").await;
    c.ckresp("z\r\n").await;
}

/// Stats-job shows group and after-group fields.
#[tokio::test]
async fn test_group_stats_job_fields() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    c.mustsend("put 0 0 60 1 grp:mygrp aft:othergrp\r\n").await;
    c.mustsend("x\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    c.mustsend("stats-job 1\r\n").await;
    let body = c.read_ok_body().await;
    assert!(body.contains("group: \"mygrp\""), "group missing: {}", body);
    assert!(
        body.contains("after-group: \"othergrp\""),
        "after-group missing: {}",
        body
    );
}

/// Deleting a held after-job must remove its ID from GroupState::waiting_jobs
/// so the group can be cleaned up. Without the fix, the group leaks forever.
#[tokio::test]
async fn test_delete_held_after_job_cleans_waiting_jobs() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // Create a group job so the group exists with pending=1
    c.mustsend("put 0 0 60 1 grp:g1\r\n").await;
    c.mustsend("a\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    // Create an after-job for g1 — it should be held (delayed, no deadline)
    c.mustsend("put 0 0 60 1 aft:g1\r\n").await;
    c.mustsend("z\r\n").await;
    c.ckresp("INSERTED 2\r\n").await;

    // The after-job should NOT be reservable yet
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 1 1\r\n").await;
    c.ckresp("a\r\n").await;

    // Delete the held after-job (job 2) — this is the bug scenario
    c.mustsend("delete 2\r\n").await;
    c.ckresp("DELETED\r\n").await;

    // Delete the group job (job 1) to complete the group
    c.mustsend("delete 1\r\n").await;
    c.ckresp("DELETED\r\n").await;

    // Now create a NEW after-job for the same group.
    // If the bug is present, g1's waiting_jobs still contains the deleted job 2,
    // so is_idle() returns false and the group is never cleaned up — meaning
    // the new after-job would be held forever instead of firing immediately.
    c.mustsend("put 0 0 60 1 aft:g1\r\n").await;
    c.mustsend("y\r\n").await;
    c.ckresp("INSERTED 3\r\n").await;

    // The new after-job should fire immediately (group g1 is complete and idle)
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 3 1\r\n").await;
    c.ckresp("y\r\n").await;
}

/// A job can't wait for its own group: it counts itself as pending, so it
/// would be held forever. The put is refused as a cycle and its body drained.
#[tokio::test]
async fn test_put_after_its_own_group_is_bad_format() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    c.mustsend("put 0 0 60 1 grp:self aft:self\r\na\r\n").await;
    c.ckresp("BAD_FORMAT CYCLE\r\n").await;
    c.mustsend("put 0 0 60 1\r\nb\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;
}

/// `stats-job <id>`'s `state:` value.
async fn job_state(c: &mut TestConn, id: u64) -> String {
    c.mustsend(&format!("stats-job {id}\r\n")).await;
    let body = c.read_ok_body().await;
    body.lines()
        .find_map(|l| l.strip_prefix("state: "))
        .unwrap_or_else(|| panic!("no state in {body:?}"))
        .to_string()
}

/// `kick` skips an aft: job with a delay while its group is incomplete, and
/// still kicks the plain delayed job behind it. The skipped job keeps its
/// delay and is kickable once the group completes.
#[tokio::test]
async fn test_kick_skips_delayed_after_job_until_group_completes() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    c.mustsend("put 0 0 60 1 grp:kb\r\na\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;
    c.mustsend("put 0 30 60 1 aft:kb\r\nz\r\n").await;
    c.ckresp("INSERTED 2\r\n").await;
    c.mustsend("put 0 30 60 1\r\nd\r\n").await;
    c.ckresp("INSERTED 3\r\n").await;

    c.mustsend("kick 5\r\n").await;
    c.ckresp("KICKED 1\r\n").await;
    assert_eq!(job_state(&mut c, 2).await, "delayed");
    assert_eq!(job_state(&mut c, 3).await, "ready");

    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 1 1\r\n").await;
    c.ckresp("a\r\n").await;
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 3 1\r\n").await;
    c.ckresp("d\r\n").await;
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("TIMED_OUT\r\n").await;

    // Completing the group makes the after-job kickable.
    c.mustsend("delete 1\r\n").await;
    c.ckresp("DELETED\r\n").await;
    c.mustsend("kick 5\r\n").await;
    c.ckresp("KICKED 1\r\n").await;
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 2 1\r\n").await;
    c.ckresp("z\r\n").await;
}

/// `kick-job` on an after-job held for its group is NOT_FOUND, as
/// `reserve-job` is, and leaves it held rather than making it ready.
#[tokio::test]
async fn test_kick_job_refuses_held_after_job() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    c.mustsend("put 0 0 60 1 grp:kj\r\na\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;
    c.mustsend("put 0 0 60 1 aft:kj\r\nz\r\n").await;
    c.ckresp("INSERTED 2\r\n").await;

    c.mustsend("kick-job 2\r\n").await;
    c.ckresp("NOT_FOUND\r\n").await;
    assert_eq!(job_state(&mut c, 2).await, "delayed");

    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 1 1\r\n").await;
    c.ckresp("a\r\n").await;
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("TIMED_OUT\r\n").await;

    // Completing the group releases it as usual.
    c.mustsend("delete 1\r\n").await;
    c.ckresp("DELETED\r\n").await;
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 2 1\r\n").await;
    c.ckresp("z\r\n").await;
}

/// `kick-job` on an after-job with a delay is NOT_FOUND while its group is
/// incomplete, and kicks it once the group completes.
#[tokio::test]
async fn test_kick_job_refuses_delayed_after_job_until_group_completes() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    c.mustsend("put 0 0 60 1 grp:kd\r\na\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;
    c.mustsend("put 0 30 60 1 aft:kd\r\nz\r\n").await;
    c.ckresp("INSERTED 2\r\n").await;

    c.mustsend("kick-job 2\r\n").await;
    c.ckresp("NOT_FOUND\r\n").await;
    assert_eq!(job_state(&mut c, 2).await, "delayed");

    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 1 1\r\n").await;
    c.ckresp("a\r\n").await;
    c.mustsend("delete 1\r\n").await;
    c.ckresp("DELETED\r\n").await;

    c.mustsend("kick-job 2\r\n").await;
    c.ckresp("KICKED\r\n").await;
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 2 1\r\n").await;
    c.ckresp("z\r\n").await;
}

/// An after-job is held only until its group first completes. Once released,
/// new members of the group don't hold it again: `kick`, `kick-job` and
/// `reserve-job` take it, buried or ready, as they would any other job.
#[tokio::test]
async fn test_released_after_job_is_not_held_when_its_group_reopens() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // An after-job for an empty group is released at once. Then the group
    // gets a member.
    c.mustsend("put 0 0 60 1 aft:ro\r\nz\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;
    c.mustsend("put 0 0 60 1 grp:ro\r\na\r\n").await;
    c.ckresp("INSERTED 2\r\n").await;

    c.mustsend("reserve-job 1\r\n").await;
    c.ckresp("RESERVED 1 1\r\n").await;
    c.ckresp("z\r\n").await;
    c.mustsend("bury 1 0\r\n").await;
    c.ckresp("BURIED\r\n").await;

    // With a plain delayed job behind it, `kick` takes the buried one.
    c.mustsend("put 0 30 60 1\r\nd\r\n").await;
    c.ckresp("INSERTED 3\r\n").await;

    c.mustsend("kick 5\r\n").await;
    c.ckresp("KICKED 1\r\n").await;
    assert_eq!(job_state(&mut c, 1).await, "ready");
    assert_eq!(job_state(&mut c, 3).await, "delayed");

    c.mustsend("reserve-job 1\r\n").await;
    c.ckresp("RESERVED 1 1\r\n").await;
    c.ckresp("z\r\n").await;
    c.mustsend("bury 1 0\r\n").await;
    c.ckresp("BURIED\r\n").await;
    c.mustsend("kick-job 1\r\n").await;
    c.ckresp("KICKED\r\n").await;

    c.mustsend("reserve-job 1\r\n").await;
    c.ckresp("RESERVED 1 1\r\n").await;
    c.ckresp("z\r\n").await;
    c.mustsend("bury 1 0\r\n").await;
    c.ckresp("BURIED\r\n").await;
    c.mustsend("reserve-job 1\r\n").await;
    c.ckresp("RESERVED 1 1\r\n").await;
    c.ckresp("z\r\n").await;
}

// ---------------------------------------------------------------------------
// Concurrency key (con:) tests
// ---------------------------------------------------------------------------

/// Basic concurrency enforcement: reserve first con:key job succeeds, second is hidden.
#[tokio::test]
async fn test_concurrency_basic_enforcement() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // Put two jobs with same concurrency key
    c.mustsend("put 0 0 60 1 con:mykey\r\n").await;
    c.mustsend("a\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    c.mustsend("put 0 0 60 1 con:mykey\r\n").await;
    c.mustsend("b\r\n").await;
    c.ckresp("INSERTED 2\r\n").await;

    // Reserve first succeeds
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 1 1\r\n").await;
    c.ckresp("a\r\n").await;

    // Second is blocked — no ready jobs visible
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("TIMED_OUT\r\n").await;

    // Delete first, second becomes available
    c.mustsend("delete 1\r\n").await;
    c.ckresp("DELETED\r\n").await;

    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 2 1\r\n").await;
    c.ckresp("b\r\n").await;
}

/// Different concurrency keys don't interfere with each other.
#[tokio::test]
async fn test_concurrency_different_keys() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    c.mustsend("put 0 0 60 1 con:keyA\r\n").await;
    c.mustsend("a\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    c.mustsend("put 0 0 60 1 con:keyB\r\n").await;
    c.mustsend("b\r\n").await;
    c.ckresp("INSERTED 2\r\n").await;

    // Both can be reserved simultaneously
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 1 1\r\n").await;
    c.ckresp("a\r\n").await;

    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 2 1\r\n").await;
    c.ckresp("b\r\n").await;
}

/// Release frees the concurrency slot.
#[tokio::test]
async fn test_concurrency_release_frees_slot() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    c.mustsend("put 0 0 60 1 con:mykey\r\n").await;
    c.mustsend("a\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    c.mustsend("put 0 0 60 1 con:mykey\r\n").await;
    c.mustsend("b\r\n").await;
    c.ckresp("INSERTED 2\r\n").await;

    // Reserve first
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 1 1\r\n").await;
    c.ckresp("a\r\n").await;

    // Release first (back to ready with no delay)
    c.mustsend("release 1 0 0\r\n").await;
    c.ckresp("RELEASED\r\n").await;

    // Now another con:mykey job is reservable (job 1 is back to ready but not reserved)
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 1 1\r\n").await;
    c.ckresp("a\r\n").await;
}

/// Bury frees the concurrency slot.
#[tokio::test]
async fn test_concurrency_bury_frees_slot() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    c.mustsend("put 0 0 60 1 con:mykey\r\n").await;
    c.mustsend("a\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    c.mustsend("put 0 0 60 1 con:mykey\r\n").await;
    c.mustsend("b\r\n").await;
    c.ckresp("INSERTED 2\r\n").await;

    // Reserve and bury first
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 1 1\r\n").await;
    c.ckresp("a\r\n").await;

    c.mustsend("bury 1 0\r\n").await;
    c.ckresp("BURIED\r\n").await;

    // Second becomes reservable
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 2 1\r\n").await;
    c.ckresp("b\r\n").await;
}

/// reserve-job respects concurrency: returns NOT_FOUND when key is taken.
#[tokio::test]
async fn test_concurrency_reserve_job_blocked() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    c.mustsend("put 0 0 60 1 con:mykey\r\n").await;
    c.mustsend("a\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    c.mustsend("put 0 0 60 1 con:mykey\r\n").await;
    c.mustsend("b\r\n").await;
    c.ckresp("INSERTED 2\r\n").await;

    // Reserve first
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 1 1\r\n").await;
    c.ckresp("a\r\n").await;

    // Try to reserve-job the second one by ID — blocked
    c.mustsend("reserve-job 2\r\n").await;
    c.ckresp("NOT_FOUND\r\n").await;
}

/// Jobs without con: are unaffected by concurrency enforcement.
#[tokio::test]
async fn test_concurrency_no_key_unaffected() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // Put a con: job and a plain job
    c.mustsend("put 0 0 60 1 con:mykey\r\n").await;
    c.mustsend("a\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    c.mustsend("put 0 0 60 1\r\n").await;
    c.mustsend("b\r\n").await;
    c.ckresp("INSERTED 2\r\n").await;

    c.mustsend("put 0 0 60 1 con:mykey\r\n").await;
    c.mustsend("c\r\n").await;
    c.ckresp("INSERTED 3\r\n").await;

    // Reserve con:mykey job
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 1 1\r\n").await;
    c.ckresp("a\r\n").await;

    // Plain job (no con:) is still reservable despite con:mykey being taken
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 2 1\r\n").await;
    c.ckresp("b\r\n").await;

    // Third job (con:mykey) is blocked
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("TIMED_OUT\r\n").await;
}

/// Stats-job shows concurrency-key field.
#[tokio::test]
async fn test_concurrency_stats_job_field() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    c.mustsend("put 0 0 60 1 con:testkey\r\n").await;
    c.mustsend("x\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    c.mustsend("stats-job 1\r\n").await;
    let body = c.read_ok_body().await;
    assert!(
        body.contains("concurrency-key: \"testkey\""),
        "concurrency-key missing: {}",
        body
    );
}

/// Global stats shows current-concurrency-keys count.
#[tokio::test]
async fn test_concurrency_stats_global() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // Initially 0 concurrency keys active
    c.mustsend("stats\r\n").await;
    let body = c.read_ok_body().await;
    assert!(
        body.contains("current-concurrency-keys: 0"),
        "expected 0 keys: {}",
        body
    );

    // Put and reserve a con: job
    c.mustsend("put 0 0 60 1 con:k1\r\n").await;
    c.mustsend("x\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 1 1\r\n").await;
    c.ckresp("x\r\n").await;

    c.mustsend("stats\r\n").await;
    let body = c.read_ok_body().await;
    assert!(
        body.contains("current-concurrency-keys: 1"),
        "expected 1 key: {}",
        body
    );

    // Delete the job, key should be freed
    c.mustsend("delete 1\r\n").await;
    c.ckresp("DELETED\r\n").await;

    c.mustsend("stats\r\n").await;
    let body = c.read_ok_body().await;
    assert!(
        body.contains("current-concurrency-keys: 0"),
        "expected 0 keys after delete: {}",
        body
    );
}

/// Disconnect frees concurrency slot.
#[tokio::test]
async fn test_concurrency_disconnect_frees_slot() {
    let srv = TestServer::start().await;

    // Put two con:mykey jobs
    let mut c1 = srv.connect().await;
    c1.mustsend("put 0 0 60 1 con:mykey\r\n").await;
    c1.mustsend("a\r\n").await;
    c1.ckresp("INSERTED 1\r\n").await;

    c1.mustsend("put 0 0 60 1 con:mykey\r\n").await;
    c1.mustsend("b\r\n").await;
    c1.ckresp("INSERTED 2\r\n").await;

    // Reserve on c1
    c1.mustsend("reserve-with-timeout 0\r\n").await;
    c1.ckresp("RESERVED 1 1\r\n").await;
    c1.ckresp("a\r\n").await;

    // Drop c1 (disconnect) — should release the slot
    drop(c1);
    // Small delay to let the server process the disconnect
    tokio::time::sleep(Duration::from_millis(200)).await;

    // New connection should be able to reserve
    let mut c2 = srv.connect().await;
    c2.mustsend("reserve-with-timeout 0\r\n").await;
    // Either job 1 (re-enqueued) or job 2 could be returned
    let line = c2.readline().await;
    assert!(
        line.starts_with("RESERVED "),
        "expected RESERVED after disconnect, got: {}",
        line
    );
}

/// The review's repro: 300 con:A jobs ahead of 5 untagged ones. With A held,
/// every other worker should get an untagged job, not TIMED_OUT.
#[tokio::test]
async fn test_concurrency_deep_backlog_does_not_starve_other_jobs() {
    let srv = TestServer::start().await;
    let mut producer = srv.connect().await;
    for _ in 0..300 {
        producer.mustsend("put 0 0 60 1 con:A\r\na\r\n").await;
        producer.ckrespsub("INSERTED ").await;
    }
    for _ in 0..5 {
        producer.put_job(0, 0, 60, "b").await;
    }

    let mut workers = Vec::new();
    for _ in 0..4 {
        workers.push(srv.connect().await);
    }
    let mut got = Vec::new();
    for w in &mut workers {
        w.mustsend("reserve-with-timeout 0\r\n").await;
        got.push(w.readline().await);
        if got.last().unwrap().starts_with("RESERVED ") {
            w.readline().await;
        }
    }
    assert_eq!(
        got,
        [
            "RESERVED 1 1\r\n",
            "RESERVED 301 1\r\n",
            "RESERVED 302 1\r\n",
            "RESERVED 303 1\r\n"
        ]
    );
}

// ---------------------------------------------------------------------------
// Cross-tube group tests
// ---------------------------------------------------------------------------

/// Group members can span multiple tubes; after-job fires when all are deleted.
#[tokio::test]
async fn test_group_cross_tube() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // Put child on tube "alpha"
    c.mustsend("use alpha\r\n").await;
    c.ckresp("USING alpha\r\n").await;
    c.mustsend("put 0 0 60 1 grp:cross\r\n").await;
    c.mustsend("a\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    // Put child on tube "beta"
    c.mustsend("use beta\r\n").await;
    c.ckresp("USING beta\r\n").await;
    c.mustsend("put 0 0 60 1 grp:cross\r\n").await;
    c.mustsend("b\r\n").await;
    c.ckresp("INSERTED 2\r\n").await;

    // Put after-job on tube "gamma"
    c.mustsend("use gamma\r\n").await;
    c.ckresp("USING gamma\r\n").await;
    c.mustsend("put 0 0 60 1 aft:cross\r\n").await;
    c.mustsend("z\r\n").await;
    c.ckresp("INSERTED 3\r\n").await;

    // Watch all tubes
    c.mustsend("watch alpha\r\n").await;
    c.ckresp("WATCHING 2\r\n").await;
    c.mustsend("watch beta\r\n").await;
    c.ckresp("WATCHING 3\r\n").await;
    c.mustsend("watch gamma\r\n").await;
    c.ckresp("WATCHING 4\r\n").await;

    // Reserve and delete child from alpha
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 1 1\r\n").await;
    c.ckresp("a\r\n").await;
    c.mustsend("delete 1\r\n").await;
    c.ckresp("DELETED\r\n").await;

    // After-job should still be held (child on beta remains)
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 2 1\r\n").await;
    c.ckresp("b\r\n").await;
    c.mustsend("delete 2\r\n").await;
    c.ckresp("DELETED\r\n").await;

    // Now the after-job on gamma should be ready
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 3 1\r\n").await;
    c.ckresp("z\r\n").await;
}

/// One field of `stats-group <name>`.
async fn group_stat(c: &mut TestConn, group: &str, field: &str) -> String {
    c.mustsend(&format!("stats-group {group}\r\n")).await;
    let body = c.read_ok_body().await;
    body.lines()
        .find_map(|l| l.strip_prefix(&format!("{field}: ")))
        .unwrap_or_else(|| panic!("no {field} in {body:?}"))
        .to_string()
}

/// A put that would make two groups wait on each other is refused: neither
/// could ever complete. It takes no id, joins no group and keeps no idp:
/// key, and the job it would have deadlocked still runs.
#[tokio::test]
async fn test_put_that_closes_a_group_cycle_is_refused() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    c.mustsend("put 0 0 60 1 grp:cycleA\r\nx\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;
    c.mustsend("put 0 0 60 1 grp:cycleB\r\ny\r\n").await;
    c.ckresp("INSERTED 2\r\n").await;

    // Job 3 waits on cycleB, so cycleA can't complete before cycleB does.
    c.mustsend("put 0 0 60 1 grp:cycleA aft:cycleB\r\na\r\n")
        .await;
    c.ckresp("INSERTED 3\r\n").await;

    // This one would make cycleB wait on cycleA as well.
    c.mustsend("put 0 0 60 1 idp:k grp:cycleB aft:cycleA\r\nb\r\n")
        .await;
    c.ckresp("BAD_FORMAT CYCLE\r\n").await;
    assert_eq!(group_stat(&mut c, "cycleB", "delayed").await, "0");
    c.mustsend("put 0 0 60 1 idp:k\r\nc\r\n").await;
    c.ckresp("INSERTED 4\r\n").await;

    // cycleB completes, which releases job 3.
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 1 1\r\n").await;
    c.ckresp("x\r\n").await;
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 2 1\r\n").await;
    c.ckresp("y\r\n").await;
    c.mustsend("delete 2\r\n").await;
    c.ckresp("DELETED\r\n").await;
    assert_eq!(job_state(&mut c, 3).await, "ready");
}

/// An aft: job with a delay is held when it comes due if its group is
/// incomplete then, so it counts toward a cycle from the start, even when
/// the group it waits on had no jobs at its put.
#[tokio::test]
async fn test_a_delayed_aft_job_counts_toward_a_cycle() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    c.mustsend("put 0 60 60 1 grp:x aft:y\r\na\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;
    c.mustsend("put 0 0 60 1 grp:y aft:x\r\nb\r\n").await;
    c.ckresp("BAD_FORMAT CYCLE\r\n").await;
    c.mustsend("put 0 5 60 1 grp:y aft:x\r\nb\r\n").await;
    c.ckresp("BAD_FORMAT CYCLE\r\n").await;
}

/// x waits on y and y on z, so z can't wait on x.
#[tokio::test]
async fn test_a_cycle_through_three_groups_is_refused() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    for (id, g) in [(1, "x"), (2, "y"), (3, "z")] {
        c.mustsend(&format!("put 0 0 60 1 grp:{g}\r\ns\r\n")).await;
        c.ckresp(&format!("INSERTED {id}\r\n")).await;
    }
    c.mustsend("put 0 0 60 1 grp:x aft:y\r\na\r\n").await;
    c.ckresp("INSERTED 4\r\n").await;
    c.mustsend("put 0 0 60 1 grp:y aft:z\r\na\r\n").await;
    c.ckresp("INSERTED 5\r\n").await;
    c.mustsend("put 0 0 60 1 grp:z aft:x\r\na\r\n").await;
    c.ckresp("BAD_FORMAT CYCLE\r\n").await;

    // Waiting on the chain from outside it is fine.
    c.mustsend("put 0 0 60 1 grp:w aft:x\r\na\r\n").await;
    c.ckresp("INSERTED 6\r\n").await;
}

/// Only an aft: job that hasn't been let go yet ties its group to another.
/// One released by its group, kicked, or reserved no longer does. Two paths
/// to the same group are not a cycle, though a way back from it is.
#[tokio::test]
async fn test_group_waits_that_are_not_cycles_are_accepted() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // Released by its group: job 2 waited on y until job 1 was deleted.
    c.mustsend("put 0 0 60 1 grp:y\r\ns\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;
    c.mustsend("put 9 0 60 1 grp:x aft:y\r\na\r\n").await;
    c.ckresp("INSERTED 2\r\n").await;
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 1 1\r\n").await;
    c.ckresp("s\r\n").await;
    c.mustsend("delete 1\r\n").await;
    c.ckresp("DELETED\r\n").await;
    c.mustsend("put 0 0 60 1 grp:y aft:x\r\nb\r\n").await;
    c.ckresp("INSERTED 3\r\n").await;

    // Kicked before it came due.
    c.mustsend("put 0 60 60 1 grp:p aft:q\r\na\r\n").await;
    c.ckresp("INSERTED 4\r\n").await;
    c.mustsend("kick-job 4\r\n").await;
    c.ckresp("KICKED\r\n").await;
    c.mustsend("put 0 0 60 1 grp:q aft:p\r\nb\r\n").await;
    c.ckresp("INSERTED 5\r\n").await;

    // Reserved by id before it came due.
    c.mustsend("put 0 60 60 1 grp:m aft:n\r\na\r\n").await;
    c.ckresp("INSERTED 6\r\n").await;
    c.mustsend("reserve-job 6\r\n").await;
    c.ckresp("RESERVED 6 1\r\n").await;
    c.ckresp("a\r\n").await;
    c.mustsend("put 0 0 60 1 grp:n aft:m\r\nb\r\n").await;
    c.ckresp("INSERTED 7\r\n").await;

    // A diamond: d waits on e and f, which both wait on g.
    for (id, line) in [
        (8, "grp:d aft:e"),
        (9, "grp:d aft:f"),
        (10, "grp:e aft:g"),
        (11, "grp:f aft:g"),
        (12, "grp:h aft:d"),
    ] {
        c.mustsend(&format!("put 0 60 60 1 {line}\r\na\r\n")).await;
        c.ckresp(&format!("INSERTED {id}\r\n")).await;
    }
    c.mustsend("put 0 60 60 1 grp:g aft:h\r\na\r\n").await;
    c.ckresp("BAD_FORMAT CYCLE\r\n").await;
}

// ---------------------------------------------------------------------------
// Concurrency key: kick interaction
// ---------------------------------------------------------------------------

/// Kick on a buried con: job does not leave the concurrency slot taken.
#[tokio::test]
async fn test_concurrency_kick_frees_and_re_reserves() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    c.mustsend("put 0 0 60 1 con:kkey\r\n").await;
    c.mustsend("a\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    c.mustsend("put 0 0 60 1 con:kkey\r\n").await;
    c.mustsend("b\r\n").await;
    c.ckresp("INSERTED 2\r\n").await;

    // Reserve and bury job 1
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 1 1\r\n").await;
    c.ckresp("a\r\n").await;
    c.mustsend("bury 1 0\r\n").await;
    c.ckresp("BURIED\r\n").await;

    // Job 2 should now be reservable (bury freed the slot)
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 2 1\r\n").await;
    c.ckresp("b\r\n").await;
    c.mustsend("delete 2\r\n").await;
    c.ckresp("DELETED\r\n").await;

    // Kick the buried job back to ready
    c.mustsend("kick 1\r\n").await;
    c.ckresp("KICKED 1\r\n").await;

    // Job 1 should be reservable again
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 1 1\r\n").await;
    c.ckresp("a\r\n").await;
}

// ---------------------------------------------------------------------------
// Drain mode: reserve/delete still work
// ---------------------------------------------------------------------------

/// In drain mode, reserve and delete still work — only put is blocked.
#[tokio::test]
async fn test_drain_mode_reserve_and_delete_work() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // Put a job before draining
    c.mustsend("put 0 0 60 1\r\n").await;
    c.mustsend("a\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    // Enter drain mode via protocol command
    c.mustsend("drain\r\n").await;
    c.ckresp("DRAINING\r\n").await;

    // put should fail
    c.mustsend("put 0 0 60 1\r\n").await;
    c.mustsend("b\r\n").await;
    c.ckresp("DRAINING\r\n").await;

    // reserve should still work
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 1 1\r\n").await;
    c.ckresp("a\r\n").await;

    // delete should still work
    c.mustsend("delete 1\r\n").await;
    c.ckresp("DELETED\r\n").await;

    // bury, kick, stats, etc. should all still work
    c.mustsend("stats\r\n").await;
    let body = c.read_ok_body().await;
    assert!(body.contains("draining: true"));
}

/// undrain exits drain mode and resumes accepting puts.
#[tokio::test]
async fn test_undrain_mode() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // Enter drain mode
    c.mustsend("drain\r\n").await;
    c.ckresp("DRAINING\r\n").await;

    // put should fail
    c.mustsend("put 0 0 60 1\r\n").await;
    c.mustsend("a\r\n").await;
    c.ckresp("DRAINING\r\n").await;

    // Exit drain mode
    c.mustsend("undrain\r\n").await;
    c.ckresp("NOT_DRAINING\r\n").await;

    // put should work again
    c.mustsend("put 0 0 60 1\r\n").await;
    c.mustsend("b\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    // stats should show draining: false
    c.mustsend("stats\r\n").await;
    let body = c.read_ok_body().await;
    assert!(body.contains("draining: false"));
}

// ---------------------------------------------------------------------------
// reserve-job edge cases
// ---------------------------------------------------------------------------

/// reserve-job on nonexistent job returns NOT_FOUND.
#[tokio::test]
async fn test_reserve_job_not_found() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    c.mustsend("reserve-job 999\r\n").await;
    c.ckresp("NOT_FOUND\r\n").await;
}

/// reserve-job on a deleted job returns NOT_FOUND.
#[tokio::test]
async fn test_reserve_job_deleted() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    let id = c.put_and_reserve(0, 0, 60, "a").await;

    c.mustsend(&format!("delete {}\r\n", id)).await;
    c.ckresp("DELETED\r\n").await;

    c.mustsend(&format!("reserve-job {}\r\n", id)).await;
    c.ckresp("NOT_FOUND\r\n").await;
}

// ---------------------------------------------------------------------------
// flush-tube interaction with groups and concurrency
// ---------------------------------------------------------------------------

/// flush-tube clears group pending counts so after-jobs fire.
#[tokio::test]
async fn test_flush_tube_clears_group_state() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // Put group children on default tube
    c.mustsend("put 0 0 60 1 grp:flushgrp\r\n").await;
    c.mustsend("a\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    c.mustsend("put 0 0 60 1 grp:flushgrp\r\n").await;
    c.mustsend("b\r\n").await;
    c.ckresp("INSERTED 2\r\n").await;

    // Put after-job on a different tube so flush doesn't delete it
    c.mustsend("use other\r\n").await;
    c.ckresp("USING other\r\n").await;
    c.mustsend("put 0 0 60 1 aft:flushgrp\r\n").await;
    c.mustsend("z\r\n").await;
    c.ckresp("INSERTED 3\r\n").await;

    // Flush the default tube (deletes the group children)
    c.mustsend("flush-tube default\r\n").await;
    c.ckresp("FLUSHED 2\r\n").await;

    // Watch the other tube — after-job should now be ready
    c.mustsend("watch other\r\n").await;
    c.ckresp("WATCHING 2\r\n").await;
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 3 1\r\n").await;
    c.ckresp("z\r\n").await;
}

/// flush-tube clears concurrency key reservations.
#[tokio::test]
async fn test_flush_tube_clears_concurrency_keys() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // Put two con: jobs
    c.mustsend("put 0 0 60 1 con:fkey\r\n").await;
    c.mustsend("a\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    c.mustsend("put 0 0 60 1 con:fkey\r\n").await;
    c.mustsend("b\r\n").await;
    c.ckresp("INSERTED 2\r\n").await;

    // Reserve first (blocks second)
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 1 1\r\n").await;
    c.ckresp("a\r\n").await;

    // Flush — should clear everything including the concurrency state
    c.mustsend("flush-tube default\r\n").await;
    c.ckresp("FLUSHED 2\r\n").await;

    // Stats should show 0 concurrency keys
    c.mustsend("stats\r\n").await;
    let body = c.read_ok_body().await;
    assert!(
        body.contains("current-concurrency-keys: 0"),
        "concurrency keys should be cleared after flush: {}",
        body
    );
}

// ---------------------------------------------------------------------------
// Weighted reserve: mode switching
// ---------------------------------------------------------------------------

/// Switching between weighted and FIFO modes within the same connection.
#[tokio::test]
async fn test_reserve_mode_switch() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // Start in FIFO (default), switch to weighted, switch back
    c.mustsend("reserve-mode weighted\r\n").await;
    c.ckresp("RESERVE_MODE weighted\r\n").await;

    c.mustsend("reserve-mode fifo\r\n").await;
    c.ckresp("RESERVE_MODE fifo\r\n").await;

    // Put a job and verify FIFO reserve still works
    c.put_and_reserve(0, 0, 60, "a").await;
}

// ---------------------------------------------------------------------------
// Reserve-with-timeout: real waiting behavior
// ---------------------------------------------------------------------------

/// Waiter blocks, then receives a job when one is put.
#[tokio::test]
async fn test_reserve_timeout_waiter_wakes_on_put() {
    let srv = TestServer::start().await;
    let mut consumer = srv.connect().await;
    let mut producer = srv.connect().await;

    // Consumer starts waiting (3s timeout — plenty of room)
    consumer.mustsend("reserve-with-timeout 3\r\n").await;

    // Small delay to ensure the consumer is registered as a waiter
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Producer puts a job — should wake the consumer
    producer.mustsend("put 0 0 60 5\r\n").await;
    producer.mustsend("hello\r\n").await;
    producer.ckresp("INSERTED 1\r\n").await;

    // Consumer should receive the job (not TIMED_OUT)
    consumer.ckresp("RESERVED 1 5\r\n").await;
    consumer.ckresp("hello\r\n").await;
}

/// Waiter times out when no job arrives.
#[tokio::test]
async fn test_reserve_timeout_expires() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    let start = tokio::time::Instant::now();
    c.mustsend("reserve-with-timeout 1\r\n").await;
    c.ckresp("TIMED_OUT\r\n").await;
    let elapsed = start.elapsed();

    // Should have waited ~1s, not returned instantly
    assert!(
        elapsed >= Duration::from_millis(900),
        "timed out too fast: {:?}",
        elapsed
    );
    assert!(
        elapsed < Duration::from_millis(2000),
        "timed out too slow: {:?}",
        elapsed
    );
}

/// Multiple waiters: first-come-first-served when a job arrives.
#[tokio::test]
async fn test_reserve_timeout_multiple_waiters() {
    let srv = TestServer::start().await;
    let mut c1 = srv.connect().await;
    let mut c2 = srv.connect().await;
    let mut prod = srv.connect().await;

    // Both consumers start waiting
    c1.mustsend("reserve-with-timeout 5\r\n").await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    c2.mustsend("reserve-with-timeout 5\r\n").await;
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Put two jobs back-to-back — each waiter should get one
    prod.mustsend("put 0 0 60 3\r\n").await;
    prod.mustsend("one\r\n").await;
    prod.ckresp("INSERTED 1\r\n").await;
    prod.mustsend("put 0 0 60 3\r\n").await;
    prod.mustsend("two\r\n").await;
    prod.ckresp("INSERTED 2\r\n").await;

    c1.ckresp("RESERVED 1 3\r\n").await;
    c1.ckresp("one\r\n").await;

    c2.ckresp("RESERVED 2 3\r\n").await;
    c2.ckresp("two\r\n").await;
}

/// Waiter on a specific tube gets woken only by jobs on that tube.
#[tokio::test]
async fn test_reserve_timeout_tube_specific() {
    let srv = TestServer::start().await;
    let mut consumer = srv.connect().await;
    let mut producer = srv.connect().await;

    // Consumer watches only "jobs" tube, ignores default
    consumer.mustsend("watch jobs\r\n").await;
    consumer.ckresp("WATCHING 2\r\n").await;
    consumer.mustsend("ignore default\r\n").await;
    consumer.ckresp("WATCHING 1\r\n").await;
    consumer.mustsend("reserve-with-timeout 2\r\n").await;

    tokio::time::sleep(Duration::from_millis(100)).await;

    // Put on default tube — should NOT wake the consumer
    producer.mustsend("put 0 0 60 5\r\n").await;
    producer.mustsend("wrong\r\n").await;
    producer.ckresp("INSERTED 1\r\n").await;

    // Verify consumer is still waiting (no response yet)
    let no_response = tokio::time::timeout(Duration::from_millis(300), consumer.readline()).await;
    assert!(no_response.is_err(), "consumer should still be waiting");

    // Put on "jobs" tube — should wake the consumer
    producer.mustsend("use jobs\r\n").await;
    producer.ckresp("USING jobs\r\n").await;
    producer.mustsend("put 0 0 60 5\r\n").await;
    producer.mustsend("right\r\n").await;
    producer.ckresp("INSERTED 2\r\n").await;

    consumer.ckresp("RESERVED 2 5\r\n").await;
    consumer.ckresp("right\r\n").await;
}

/// Delayed job becomes ready while waiter is blocking — waiter should receive it.
#[tokio::test]
async fn test_reserve_timeout_delayed_job_wakes_waiter() {
    let srv = TestServer::start().await;
    let mut consumer = srv.connect().await;
    let mut producer = srv.connect().await;

    // Consumer starts waiting
    consumer.mustsend("reserve-with-timeout 3\r\n").await;

    tokio::time::sleep(Duration::from_millis(50)).await;

    // Producer puts a job with 1s delay
    producer.mustsend("put 0 1 60 7\r\n").await;
    producer.mustsend("delayed\r\n").await;
    producer.ckresp("INSERTED 1\r\n").await;

    // Consumer should get it after ~1s when the delay expires
    let start = tokio::time::Instant::now();
    consumer.ckresp("RESERVED 1 7\r\n").await;
    consumer.ckresp("delayed\r\n").await;
    let elapsed = start.elapsed();

    assert!(
        elapsed >= Duration::from_millis(800),
        "got delayed job too fast: {:?}",
        elapsed
    );
}

// ---------------------------------------------------------------------------
// Command error paths and missing coverage
// ---------------------------------------------------------------------------

// --- touch ---

#[tokio::test]
async fn test_touch_reserved_job() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    let id = c.put_and_reserve(0, 0, 2, "hello").await;

    // Touch should succeed on our own reserved job
    c.mustsend(&format!("touch {}\r\n", id)).await;
    c.ckresp("TOUCHED\r\n").await;
}

#[tokio::test]
async fn test_touch_not_reserved_by_us() {
    let srv = TestServer::start().await;
    let mut c1 = srv.connect().await;
    let mut c2 = srv.connect().await;

    let id = c1.put_and_reserve(0, 0, 60, "a").await;

    // c2 tries to touch — should fail (not reserved by c2)
    c2.mustsend(&format!("touch {}\r\n", id)).await;
    c2.ckresp("NOT_FOUND\r\n").await;
}

#[tokio::test]
async fn test_touch_ready_job() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    let id = c.put_job(0, 0, 60, "a").await;

    // Touch a ready (not reserved) job — should fail
    c.mustsend(&format!("touch {}\r\n", id)).await;
    c.ckresp("NOT_FOUND\r\n").await;
}

// --- touch-all ---

#[tokio::test]
async fn test_touch_all_no_reserved_jobs() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    c.mustsend("touch-all\r\n").await;
    c.ckresp("TOUCHED_ALL 0\r\n").await;
}

#[tokio::test]
async fn test_touch_all_touches_whole_batch() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    for i in 0..5u32 {
        c.put_job(0, 0, 60, &format!("j{i}")).await;
    }
    c.mustsend("reserve-batch 5\r\n").await;
    assert_eq!(c.read_reserve_batch().await.len(), 5);

    c.mustsend("touch-all\r\n").await;
    c.ckresp("TOUCHED_ALL 5\r\n").await;
}

/// The property that makes touch-all safe: jobs the worker has already
/// returned are gone from its reserved set, so they can't be re-extended.
#[tokio::test]
async fn test_touch_all_skips_returned_jobs() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    for i in 0..4u32 {
        c.put_job(0, 0, 60, &format!("j{i}")).await;
    }
    c.mustsend("reserve-batch 4\r\n").await;
    let jobs = c.read_reserve_batch().await;
    assert_eq!(jobs.len(), 4);

    // Return three jobs by three different routes; each should leave the set.
    c.mustsend(&format!("delete {}\r\n", jobs[0].0)).await;
    c.ckresp("DELETED\r\n").await;
    c.mustsend(&format!("release {} 0 0\r\n", jobs[1].0)).await;
    c.ckresp("RELEASED\r\n").await;
    c.mustsend(&format!("bury {} 0\r\n", jobs[2].0)).await;
    c.ckresp("BURIED\r\n").await;

    c.mustsend("touch-all\r\n").await;
    c.ckresp("TOUCHED_ALL 1\r\n").await;
}

#[tokio::test]
async fn test_touch_all_only_own_jobs() {
    let srv = TestServer::start().await;
    let mut c1 = srv.connect().await;
    let mut c2 = srv.connect().await;

    c1.put_and_reserve(0, 0, 60, "a").await;
    c1.put_and_reserve(0, 0, 60, "b").await;
    c2.put_and_reserve(0, 0, 60, "c").await;

    c2.mustsend("touch-all\r\n").await;
    c2.ckresp("TOUCHED_ALL 1\r\n").await;
    c1.mustsend("touch-all\r\n").await;
    c1.ckresp("TOUCHED_ALL 2\r\n").await;
}

/// touch-all must actually move the deadline, not just count jobs. ttr is 3s,
/// so without the heartbeat at 1s the job would have expired by 3.5s and the
/// final `touch` would 404 — see the paired control test below.
#[tokio::test]
async fn test_touch_all_prevents_ttr_expiry() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    let id = c.put_and_reserve(0, 0, 3, "keepalive").await;

    // 3s ttr heartbeated at 1s: ~2s of slack for process startup, the 100ms
    // tick granularity and the round trip. A tighter margin (1s ttr touched at
    // 700ms) turns a loaded CI box into a spurious TOUCHED_ALL 0 / NOT_FOUND.
    tokio::time::sleep(Duration::from_millis(1000)).await;
    c.mustsend("touch-all\r\n").await;
    c.ckresp("TOUCHED_ALL 1\r\n").await;

    // 3.5s after the reserve, so only the heartbeat can be keeping it alive.
    tokio::time::sleep(Duration::from_millis(2500)).await;
    c.mustsend(&format!("touch {}\r\n", id)).await;
    c.ckresp("TOUCHED\r\n").await;
}

/// Control for the test above: same ttr and total elapsed, no heartbeat.
#[tokio::test]
async fn test_reserved_job_expires_without_touch_all() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    let id = c.put_and_reserve(0, 0, 3, "expires").await;

    tokio::time::sleep(Duration::from_millis(3500)).await;
    c.mustsend(&format!("touch {}\r\n", id)).await;
    c.ckresp("NOT_FOUND\r\n").await;
}

/// Regression test for the per-connection `min_deadline` bound. A connection
/// already holding a long-TTR job has a bound far in the future; reserving a
/// short-TTR job must lower it, or `tick` would skip this connection for the
/// full 60s and the short job would never expire.
#[tokio::test]
async fn test_short_ttr_job_expires_behind_long_ttr_job() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    let long = c.put_and_reserve(0, 0, 60, "long").await;
    // Let a tick (100ms) establish the bound from the long job alone —
    // otherwise both reserves land before the first tick and the bound is
    // computed over both, masking a missing update in do_reserve_inner.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let short = c.put_and_reserve(0, 0, 1, "short").await;

    tokio::time::sleep(Duration::from_millis(1400)).await;

    // The short job must have timed out and returned to the queue...
    c.mustsend(&format!("touch {}\r\n", short)).await;
    c.ckresp("NOT_FOUND\r\n").await;
    // ...while the long one is untouched.
    c.mustsend(&format!("touch {}\r\n", long)).await;
    c.ckresp("TOUCHED\r\n").await;
}

/// Expiry must still fire after a touch-all has pushed the bound forward.
#[tokio::test]
async fn test_expiry_still_fires_after_touch_all() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    let id = c.put_and_reserve(0, 0, 1, "j").await;

    c.mustsend("touch-all\r\n").await;
    c.ckresp("TOUCHED_ALL 1\r\n").await;

    // Heartbeat extended it by 1s; stop heartbeating and it must still expire.
    tokio::time::sleep(Duration::from_millis(1400)).await;
    c.mustsend(&format!("touch {}\r\n", id)).await;
    c.ckresp("NOT_FOUND\r\n").await;
}

/// A job returned by the worker leaves the reserved set without invalidating
/// the cached bound (removal can only raise the true minimum). The remaining
/// jobs must still expire on schedule.
#[tokio::test]
async fn test_expiry_correct_after_partial_return() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    let keep = c.put_and_reserve(0, 0, 1, "keep").await;
    let drop_id = c.put_and_reserve(0, 0, 60, "drop").await;

    c.mustsend(&format!("delete {}\r\n", drop_id)).await;
    c.ckresp("DELETED\r\n").await;

    tokio::time::sleep(Duration::from_millis(1400)).await;
    c.mustsend(&format!("touch {}\r\n", keep)).await;
    c.ckresp("NOT_FOUND\r\n").await;
}

#[tokio::test]
async fn test_touch_all_rejects_arguments() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    c.mustsend("touch-all 1\r\n").await;
    c.ckresp("UNKNOWN_COMMAND\r\n").await;
}

// --- bury ---

#[tokio::test]
async fn test_bury_not_found() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // Bury a non-existent job
    c.mustsend("bury 999 0\r\n").await;
    c.ckresp("NOT_FOUND\r\n").await;
}

#[tokio::test]
async fn test_bury_ready_job() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    let id = c.put_job(0, 0, 60, "a").await;

    // Bury a ready (not reserved) job — should fail
    c.mustsend(&format!("bury {} 0\r\n", id)).await;
    c.ckresp("NOT_FOUND\r\n").await;
}

#[tokio::test]
async fn test_bury_reserved_job() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    let id = c.put_and_reserve(0, 0, 60, "data").await;

    c.mustsend(&format!("bury {} 100\r\n", id)).await;
    c.ckresp("BURIED\r\n").await;

    // Verify state via stats-job
    c.mustsend(&format!("stats-job {}\r\n", id)).await;
    let body = c.read_ok_body().await;
    assert!(body.contains("state: buried"), "expected buried: {}", body);
    assert!(body.contains("pri: 100"), "expected pri 100: {}", body);
}

#[tokio::test]
async fn test_bury_not_reserved_by_us() {
    let srv = TestServer::start().await;
    let mut c1 = srv.connect().await;
    let mut c2 = srv.connect().await;

    let id = c1.put_and_reserve(0, 0, 60, "a").await;

    // c2 tries to bury c1's job — should fail
    c2.mustsend(&format!("bury {} 0\r\n", id)).await;
    c2.ckresp("NOT_FOUND\r\n").await;
}

// --- release ---

#[tokio::test]
async fn test_release_reserved_job() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    let id = c.put_and_reserve(0, 0, 60, "data").await;

    // Release with new priority and no delay
    c.mustsend(&format!("release {} 50 0\r\n", id)).await;
    c.ckresp("RELEASED\r\n").await;

    // Should be reservable again
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckrespsub("RESERVED").await;
    c.readline().await; // body
}

#[tokio::test]
async fn test_release_with_delay() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    let id = c.put_and_reserve(0, 0, 60, "data").await;

    // Release with 1s delay
    c.mustsend(&format!("release {} 0 1\r\n", id)).await;
    c.ckresp("RELEASED\r\n").await;

    // Should be delayed — not immediately reservable
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("TIMED_OUT\r\n").await;

    // Verify state
    c.mustsend(&format!("stats-job {}\r\n", id)).await;
    let body = c.read_ok_body().await;
    assert!(
        body.contains("state: delayed"),
        "expected delayed: {}",
        body
    );
}

#[tokio::test]
async fn test_release_not_reserved_by_us() {
    let srv = TestServer::start().await;
    let mut c1 = srv.connect().await;
    let mut c2 = srv.connect().await;

    let id = c1.put_and_reserve(0, 0, 60, "a").await;

    // c2 tries to release c1's job — should fail
    c2.mustsend(&format!("release {} 0 0\r\n", id)).await;
    c2.ckresp("NOT_FOUND\r\n").await;
}

// --- delete ---

#[tokio::test]
async fn test_delete_not_found() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    c.mustsend("delete 999\r\n").await;
    c.ckresp("NOT_FOUND\r\n").await;
}

#[tokio::test]
async fn test_delete_buried_job() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    let id = c.put_and_reserve(0, 0, 60, "a").await;

    c.mustsend(&format!("bury {} 0\r\n", id)).await;
    c.ckresp("BURIED\r\n").await;

    // Delete a buried job — should succeed
    c.mustsend(&format!("delete {}\r\n", id)).await;
    c.ckresp("DELETED\r\n").await;

    c.mustsend(&format!("stats-job {}\r\n", id)).await;
    c.ckresp("NOT_FOUND\r\n").await;
}

#[tokio::test]
async fn test_delete_delayed_job() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    let id = c.put_job(0, 3600, 60, "a").await;

    // Delete a delayed job — should succeed
    c.mustsend(&format!("delete {}\r\n", id)).await;
    c.ckresp("DELETED\r\n").await;
}

// --- kick-job ---

#[tokio::test]
async fn test_kickjob_not_found() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    c.mustsend("kick-job 999\r\n").await;
    c.ckresp("NOT_FOUND\r\n").await;
}

#[tokio::test]
async fn test_kickjob_ready_job() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    let id = c.put_job(0, 0, 60, "a").await;

    // Kick a ready job — should fail (already ready)
    c.mustsend(&format!("kick-job {}\r\n", id)).await;
    c.ckresp("NOT_FOUND\r\n").await;
}

// --- kick (bulk) ---

#[tokio::test]
async fn test_kick_buried_jobs() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // Put and bury 3 jobs
    for i in 0..3u8 {
        c.put_job(0, 0, 60, &i.to_string()).await;
    }
    for _ in 0..3 {
        c.mustsend("reserve-with-timeout 0\r\n").await;
        c.ckrespsub("RESERVED").await;
        c.readline().await; // body
    }
    // Bury the 3 reserved jobs
    for id in 1..=3 {
        c.mustsend(&format!("bury {} 0\r\n", id)).await;
        c.ckresp("BURIED\r\n").await;
    }

    // Kick 2 of the 3
    c.mustsend("kick 2\r\n").await;
    c.ckresp("KICKED 2\r\n").await;

    // One should still be buried
    c.mustsend("stats-tube default\r\n").await;
    let body = c.read_ok_body().await;
    assert!(
        body.contains("current-jobs-buried: 1"),
        "expected 1 buried: {}",
        body
    );
}

// --- list-tube-used / list-tubes-watched ---

#[tokio::test]
async fn test_list_tube_used_default() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // Default tube is "default"
    c.mustsend("list-tube-used\r\n").await;
    c.ckresp("USING default\r\n").await;

    // Switch tube
    c.mustsend("use mytube\r\n").await;
    c.ckresp("USING mytube\r\n").await;

    c.mustsend("list-tube-used\r\n").await;
    c.ckresp("USING mytube\r\n").await;
}

#[tokio::test]
async fn test_list_tubes_watched_default() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // Default: watching only "default"
    c.mustsend("list-tubes-watched\r\n").await;
    let body = c.read_ok_body().await;
    assert!(body.contains("default"), "expected default: {}", body);

    // Watch another tube
    c.mustsend("watch extra\r\n").await;
    c.ckresp("WATCHING 2\r\n").await;

    c.mustsend("list-tubes-watched\r\n").await;
    let body = c.read_ok_body().await;
    assert!(body.contains("default"), "expected default: {}", body);
    assert!(body.contains("extra"), "expected extra: {}", body);
}

// --- stats-job error paths ---

#[tokio::test]
async fn test_stats_job_not_found() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    c.mustsend("stats-job 999\r\n").await;
    c.ckresp("NOT_FOUND\r\n").await;
}

// --- stats-tube error paths ---

#[tokio::test]
async fn test_stats_tube_not_found() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    c.mustsend("stats-tube nonexistent\r\n").await;
    c.ckresp("NOT_FOUND\r\n").await;
}

// --- pause-tube error paths ---

#[tokio::test]
async fn test_pause_tube_not_found() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    c.mustsend("pause-tube nonexistent 5\r\n").await;
    c.ckresp("NOT_FOUND\r\n").await;
}

#[tokio::test]
async fn test_pause_tube_bad_format() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    c.mustsend("pause-tube\r\n").await;
    c.ckresp("BAD_FORMAT\r\n").await;

    c.mustsend("pause-tube default\r\n").await;
    c.ckresp("BAD_FORMAT\r\n").await;

    c.mustsend("pause-tube default abc\r\n").await;
    c.ckresp("BAD_FORMAT\r\n").await;
}

// --- peek error paths ---

#[tokio::test]
async fn test_peek_ready_empty() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    c.mustsend("peek-ready\r\n").await;
    c.ckresp("NOT_FOUND\r\n").await;
}

#[tokio::test]
async fn test_peek_delayed_empty() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    c.mustsend("peek-delayed\r\n").await;
    c.ckresp("NOT_FOUND\r\n").await;
}

#[tokio::test]
async fn test_peek_buried_empty() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    c.mustsend("peek-buried\r\n").await;
    c.ckresp("NOT_FOUND\r\n").await;
}

// ---------------------------------------------------------------------------
// peek-reserved tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_peek_reserved() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // Put a job, reserve it, then peek-reserved should find it
    c.mustsend("put 0 0 120 5\r\n").await;
    c.mustsend("hello\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 1 5\r\n").await;
    c.ckresp("hello\r\n").await;

    c.mustsend("peek-reserved\r\n").await;
    c.ckresp("FOUND 1 5\r\n").await;
    c.ckresp("hello\r\n").await;

    // Delete the job, peek-reserved should return NOT_FOUND
    c.mustsend("delete 1\r\n").await;
    c.ckresp("DELETED\r\n").await;

    c.mustsend("peek-reserved\r\n").await;
    c.ckresp("NOT_FOUND\r\n").await;
}

#[tokio::test]
async fn test_peek_reserved_empty() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    c.mustsend("peek-reserved\r\n").await;
    c.ckresp("NOT_FOUND\r\n").await;
}

#[tokio::test]
async fn test_peek_reserved_multi_tube() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // Put and reserve a job on tube "a"
    c.mustsend("use a\r\n").await;
    c.ckresp("USING a\r\n").await;
    c.mustsend("put 0 0 120 1\r\n").await;
    c.mustsend("A\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;
    c.mustsend("watch a\r\n").await;
    c.ckresp("WATCHING 2\r\n").await;
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 1 1\r\n").await;
    c.ckresp("A\r\n").await;

    // Put and reserve a job on tube "b"
    c.mustsend("use b\r\n").await;
    c.ckresp("USING b\r\n").await;
    c.mustsend("put 0 0 120 1\r\n").await;
    c.mustsend("B\r\n").await;
    c.ckresp("INSERTED 2\r\n").await;
    c.mustsend("watch b\r\n").await;
    c.ckresp("WATCHING 3\r\n").await;
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 2 1\r\n").await;
    c.ckresp("B\r\n").await;

    // peek-reserved while using tube "b" should find job 2, not job 1
    c.mustsend("peek-reserved\r\n").await;
    c.ckresp("FOUND 2 1\r\n").await;
    c.ckresp("B\r\n").await;

    // Switch to tube "a", should find job 1
    c.mustsend("use a\r\n").await;
    c.ckresp("USING a\r\n").await;
    c.mustsend("peek-reserved\r\n").await;
    c.ckresp("FOUND 1 1\r\n").await;
    c.ckresp("A\r\n").await;
}

// ---------------------------------------------------------------------------
// Idempotency TTL cooldown tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_idempotency_ttl_cooldown() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // Put with idp:key1:5 (5 second cooldown)
    c.mustsend("put 0 0 60 5 idp:key1:5\r\n").await;
    c.mustsend("hello\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    // Reserve and delete
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 1 5\r\n").await;
    c.ckresp("hello\r\n").await;
    c.mustsend("delete 1\r\n").await;
    c.ckresp("DELETED\r\n").await;

    // Re-put within cooldown → returns original ID with DELETED state
    c.mustsend("put 0 0 60 5 idp:key1:5\r\n").await;
    c.mustsend("world\r\n").await;
    c.ckresp("INSERTED 1 DELETED\r\n").await;
}

#[tokio::test]
async fn test_idempotency_ttl_expired() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // Put with idp:key1:1 (1 second cooldown)
    c.mustsend("put 0 0 60 5 idp:key1:1\r\n").await;
    c.mustsend("hello\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    // Reserve and delete
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 1 5\r\n").await;
    c.ckresp("hello\r\n").await;
    c.mustsend("delete 1\r\n").await;
    c.ckresp("DELETED\r\n").await;

    // Wait for cooldown to expire
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;

    // Re-put after cooldown → new ID
    c.mustsend("put 0 0 60 5 idp:key1:1\r\n").await;
    c.mustsend("world\r\n").await;
    c.ckresp("INSERTED 2\r\n").await;
}

#[tokio::test]
async fn test_idempotency_no_ttl_unchanged() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // Put with idp:key1 (no TTL, backwards compat)
    c.mustsend("put 0 0 60 5 idp:key1\r\n").await;
    c.mustsend("hello\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    // Reserve and delete
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 1 5\r\n").await;
    c.ckresp("hello\r\n").await;
    c.mustsend("delete 1\r\n").await;
    c.ckresp("DELETED\r\n").await;

    // Re-put immediately → new ID (no cooldown)
    c.mustsend("put 0 0 60 5 idp:key1\r\n").await;
    c.mustsend("world\r\n").await;
    c.ckresp("INSERTED 2\r\n").await;
}

#[tokio::test]
async fn test_idempotency_ttl_flush_clears() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // Put with cooldown
    c.mustsend("put 0 0 60 5 idp:key1:60\r\n").await;
    c.mustsend("hello\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    // Reserve, delete (starts cooldown)
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 1 5\r\n").await;
    c.ckresp("hello\r\n").await;
    c.mustsend("delete 1\r\n").await;
    c.ckresp("DELETED\r\n").await;

    // Flush tube clears cooldowns
    c.mustsend("flush-tube default\r\n").await;
    c.ckresp("FLUSHED 0\r\n").await;

    // Re-put → new ID (cooldown cleared by flush)
    c.mustsend("put 0 0 60 5 idp:key1:60\r\n").await;
    c.mustsend("world\r\n").await;
    c.ckresp("INSERTED 2\r\n").await;
}

#[tokio::test]
async fn test_deadline_soon_proactive_wake() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // Put a job with TTR=2
    c.mustsend("put 0 0 2 1\r\n").await;
    c.mustsend("a\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    // Reserve it immediately
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 1 1\r\n").await;
    c.ckresp("a\r\n").await;

    // Now start a long reserve-with-timeout. The server should proactively
    // wake us with DEADLINE_SOON when the reserved job enters the 1-second
    // safety margin (~1 second from now), NOT wait for the 10-second timeout.
    c.mustsend("reserve-with-timeout 10\r\n").await;

    // We should get DEADLINE_SOON well before 5 seconds (the readline timeout).
    // With TTR=2, deadline_soon triggers after ~1 second.
    let start = std::time::Instant::now();
    c.ckresp("DEADLINE_SOON\r\n").await;
    let elapsed = start.elapsed();

    // Should have been woken proactively in ~1-2 seconds, not 10
    assert!(
        elapsed < Duration::from_secs(5),
        "expected proactive wake within 5s, took {:?}",
        elapsed
    );
}

// ---------------------------------------------------------------------------
// reserve-batch tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_reserve_batch_basic() {
    let s = TestServer::start().await;
    let mut c = s.connect().await;

    // Put 5 jobs with ascending priority
    for i in 0..5u32 {
        c.put_job(i, 0, 120, &format!("job{i}")).await;
    }

    c.mustsend("reserve-batch 5\r\n").await;
    let jobs = c.read_reserve_batch().await;
    assert_eq!(jobs.len(), 5);
    // Should be in priority order
    for (i, (_id, body)) in jobs.iter().enumerate() {
        assert_eq!(body, &format!("job{i}"));
    }
}

#[tokio::test]
async fn test_reserve_batch_partial() {
    let s = TestServer::start().await;
    let mut c = s.connect().await;

    c.put_job(0, 0, 120, "a").await;
    c.put_job(0, 0, 120, "b").await;
    c.put_job(0, 0, 120, "c").await;

    c.mustsend("reserve-batch 10\r\n").await;
    let jobs = c.read_reserve_batch().await;
    assert_eq!(jobs.len(), 3);
}

#[tokio::test]
async fn test_reserve_batch_empty() {
    let s = TestServer::start().await;
    let mut c = s.connect().await;

    c.mustsend("reserve-batch 5\r\n").await;
    let jobs = c.read_reserve_batch().await;
    assert_eq!(jobs.len(), 0);
}

#[tokio::test]
async fn test_reserve_batch_timeout_zero_poll() {
    // `reserve-batch <count> 0` is an explicit non-blocking poll: returns an
    // empty batch immediately on an empty queue.
    let s = TestServer::start().await;
    let mut c = s.connect().await;

    c.mustsend("reserve-batch 5 0\r\n").await;
    let jobs = c.read_reserve_batch().await;
    assert_eq!(jobs.len(), 0);
}

#[tokio::test]
async fn test_reserve_batch_immediate_when_ready() {
    // With jobs already queued, a blocking batch reserve drains what's ready
    // and returns immediately without waiting for the timeout.
    let s = TestServer::start().await;
    let mut c = s.connect().await;

    c.put_job(0, 0, 120, "a").await;
    c.put_job(0, 0, 120, "b").await;
    c.put_job(0, 0, 120, "c").await;

    c.mustsend("reserve-batch 5 30\r\n").await;
    let jobs = c.read_reserve_batch().await;
    assert_eq!(jobs.len(), 3);
}

#[tokio::test]
async fn test_reserve_batch_timeout_empty_returns_empty_batch() {
    // On timeout with nothing available, a blocking batch reserve replies with
    // an empty RESERVED_BATCH (not TIMED_OUT), keeping the response uniform.
    let s = TestServer::start().await;
    let mut c = s.connect().await;

    c.mustsend("reserve-batch 5 1\r\n").await;
    let jobs = c.read_reserve_batch().await;
    assert_eq!(jobs.len(), 0);
}

#[tokio::test]
async fn test_reserve_batch_blocks_then_wakes() {
    // A blocking batch reserve parks when empty and is woken by a later put.
    let s = TestServer::start().await;
    let mut c0 = s.connect().await;
    let mut c1 = s.connect().await;

    c0.mustsend("watch foo\r\n").await;
    c0.ckresp("WATCHING 2\r\n").await;
    c0.mustsend("ignore default\r\n").await;
    c0.ckresp("WATCHING 1\r\n").await;

    // Park c0 with a generous timeout, then produce into foo from c1.
    c0.mustsend("reserve-batch 5 30\r\n").await;
    c1.mustsend("use foo\r\n").await;
    c1.ckresp("USING foo\r\n").await;
    c1.put_job(0, 0, 120, "hello").await;

    let jobs = c0.read_reserve_batch().await;
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].1, "hello");
}

#[tokio::test]
async fn test_reserve_batch_deadline_soon_wake() {
    // A connection holding a near-TTR reserved job and blocked on a batch
    // reserve must be woken with DEADLINE_SOON (not an empty batch), mirroring
    // reserve-with-timeout — the signal to service the expiring job is an
    // out-of-band interrupt, not an answer to the reserve.
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // Reserve a job with TTR=2 so it enters the 1-second safety margin soon.
    c.mustsend("put 0 0 2 1\r\n").await;
    c.mustsend("a\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 1 1\r\n").await;
    c.ckresp("a\r\n").await;

    // Block on a batch reserve with a generous timeout; deadline_soon should
    // preempt it well before the 30s timeout.
    c.mustsend("reserve-batch 5 30\r\n").await;
    let start = std::time::Instant::now();
    c.ckresp("DEADLINE_SOON\r\n").await;
    assert!(
        start.elapsed() < Duration::from_secs(5),
        "expected proactive DEADLINE_SOON wake within 5s"
    );
}

#[tokio::test]
async fn test_reserve_batch_waiter_stats_accounting() {
    // A parked batch waiter is counted in current-waiting while blocked, and
    // the count returns to zero once it times out.
    let s = TestServer::start().await;
    let mut c0 = s.connect().await;
    let mut probe = s.connect().await;

    c0.mustsend("reserve-batch 5 1\r\n").await;
    // Give the engine a moment to register the waiter.
    tokio::time::sleep(Duration::from_millis(100)).await;
    probe.mustsend("stats\r\n").await;
    let body = probe.read_ok_body().await;
    assert!(
        body.contains("current-waiting: 1"),
        "expected one waiter, got: {body}"
    );

    // c0 times out with an empty batch; the waiter is then removed.
    let jobs = c0.read_reserve_batch().await;
    assert_eq!(jobs.len(), 0);
    probe.mustsend("stats\r\n").await;
    let body = probe.read_ok_body().await;
    assert!(
        body.contains("current-waiting: 0"),
        "expected zero waiters after timeout, got: {body}"
    );
}

#[tokio::test]
async fn test_reserve_batch_priority_order() {
    let s = TestServer::start().await;
    let mut c = s.connect().await;

    // Insert in reverse priority order
    let id3 = c.put_job(30, 0, 120, "low").await;
    let id1 = c.put_job(10, 0, 120, "high").await;
    let id2 = c.put_job(20, 0, 120, "mid").await;

    c.mustsend("reserve-batch 3\r\n").await;
    let jobs = c.read_reserve_batch().await;
    assert_eq!(jobs.len(), 3);
    assert_eq!(jobs[0].0, id1);
    assert_eq!(jobs[1].0, id2);
    assert_eq!(jobs[2].0, id3);
}

#[tokio::test]
async fn test_reserve_batch_concurrency_key() {
    let s = TestServer::start().await;
    let mut c = s.connect().await;

    // Put 5 jobs with concurrency limit of 2
    for i in 0..5u32 {
        let cmd = "put 0 0 120 3 con:key:2\r\n".to_string();
        c.mustsend(&cmd).await;
        c.mustsend(&format!("jb{i}\r\n")).await;
        c.ckrespsub("INSERTED").await;
    }

    c.mustsend("reserve-batch 5\r\n").await;
    let jobs = c.read_reserve_batch().await;
    assert_eq!(jobs.len(), 2, "concurrency limit should cap at 2");
}

#[tokio::test]
async fn test_reserve_batch_multi_tube() {
    let s = TestServer::start().await;
    let mut c = s.connect().await;

    // Put jobs in two tubes
    c.mustsend("use tube1\r\n").await;
    c.ckresp("USING tube1\r\n").await;
    c.put_job(10, 0, 120, "t1").await;

    c.mustsend("use tube2\r\n").await;
    c.ckresp("USING tube2\r\n").await;
    c.put_job(5, 0, 120, "t2").await;

    // Watch both tubes
    c.mustsend("watch tube1\r\n").await;
    c.ckrespsub("WATCHING").await;
    c.mustsend("watch tube2\r\n").await;
    c.ckrespsub("WATCHING").await;

    c.mustsend("reserve-batch 5\r\n").await;
    let jobs = c.read_reserve_batch().await;
    assert_eq!(jobs.len(), 2);
    // tube2 job has lower priority (5 < 10), should come first
    assert_eq!(jobs[0].1, "t2");
    assert_eq!(jobs[1].1, "t1");
}

#[tokio::test]
async fn test_reserve_batch_bad_format() {
    let s = TestServer::start().await;
    let mut c = s.connect().await;

    c.mustsend("reserve-batch 0\r\n").await;
    c.ckresp("BAD_FORMAT\r\n").await;

    c.mustsend("reserve-batch 1001\r\n").await;
    c.ckresp("BAD_FORMAT\r\n").await;

    c.mustsend("reserve-batch abc\r\n").await;
    c.ckresp("BAD_FORMAT\r\n").await;
}

#[tokio::test]
async fn test_reserve_batch_count_one() {
    let s = TestServer::start().await;
    let mut c = s.connect().await;

    let id = c.put_job(0, 0, 120, "single").await;

    c.mustsend("reserve-batch 1\r\n").await;
    let jobs = c.read_reserve_batch().await;
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].0, id);
    assert_eq!(jobs[0].1, "single");
}

// ---------------------------------------------------------------------------
// delete-batch tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_delete_batch_basic() {
    let s = TestServer::start().await;
    let mut c = s.connect().await;

    // Put and reserve 3 jobs
    c.put_job(0, 0, 120, "a").await;
    c.put_job(0, 0, 120, "b").await;
    c.put_job(0, 0, 120, "c").await;

    c.mustsend("reserve-batch 3\r\n").await;
    let jobs = c.read_reserve_batch().await;
    let ids: Vec<u64> = jobs.iter().map(|(id, _)| *id).collect();

    let cmd = format!("delete-batch {} {} {}\r\n", ids[0], ids[1], ids[2]);
    c.mustsend(&cmd).await;
    c.ckresp("DELETED_BATCH 3 0\r\n").await;
}

#[tokio::test]
async fn test_delete_batch_mixed_found_not_found() {
    let s = TestServer::start().await;
    let mut c = s.connect().await;

    let id = c.put_and_reserve(0, 0, 120, "x").await;

    let cmd = format!("delete-batch {} 99999 88888\r\n", id);
    c.mustsend(&cmd).await;
    c.ckresp("DELETED_BATCH 1 2\r\n").await;
}

#[tokio::test]
async fn test_delete_batch_all_not_found() {
    let s = TestServer::start().await;
    let mut c = s.connect().await;

    c.mustsend("delete-batch 1 2 3\r\n").await;
    c.ckresp("DELETED_BATCH 0 3\r\n").await;
}

#[tokio::test]
async fn test_delete_batch_ready_jobs() {
    let s = TestServer::start().await;
    let mut c = s.connect().await;

    let id1 = c.put_job(0, 0, 120, "a").await;
    let id2 = c.put_job(0, 0, 120, "b").await;

    // Delete ready jobs (no reserve needed)
    let cmd = format!("delete-batch {} {}\r\n", id1, id2);
    c.mustsend(&cmd).await;
    c.ckresp("DELETED_BATCH 2 0\r\n").await;

    // Verify they're gone
    c.mustsend(&format!("peek {}\r\n", id1)).await;
    c.ckresp("NOT_FOUND\r\n").await;
}

#[tokio::test]
async fn test_delete_batch_other_conn_reserved() {
    let s = TestServer::start().await;
    let mut c1 = s.connect().await;
    let mut c2 = s.connect().await;

    let id = c1.put_and_reserve(0, 0, 120, "mine").await;

    // c2 can't delete c1's reserved job
    let cmd = format!("delete-batch {}\r\n", id);
    c2.mustsend(&cmd).await;
    c2.ckresp("DELETED_BATCH 0 1\r\n").await;
}

#[tokio::test]
async fn test_delete_batch_bad_format() {
    let s = TestServer::start().await;
    let mut c = s.connect().await;

    // No IDs
    c.mustsend("delete-batch \r\n").await;
    c.ckresp("BAD_FORMAT\r\n").await;

    // Non-numeric
    c.mustsend("delete-batch abc\r\n").await;
    c.ckresp("BAD_FORMAT\r\n").await;

    // Negative
    c.mustsend("delete-batch -1\r\n").await;
    c.ckresp("BAD_FORMAT\r\n").await;
}

#[tokio::test]
async fn test_delete_batch_single_id() {
    let s = TestServer::start().await;
    let mut c = s.connect().await;

    let id = c.put_and_reserve(0, 0, 120, "solo").await;

    let cmd = format!("delete-batch {}\r\n", id);
    c.mustsend(&cmd).await;
    c.ckresp("DELETED_BATCH 1 0\r\n").await;
}

#[tokio::test]
async fn test_delete_batch_after_reserve_batch() {
    let s = TestServer::start().await;
    let mut c = s.connect().await;

    // Put 5 jobs
    for i in 0..5u32 {
        c.put_job(i, 0, 120, &format!("job{i}")).await;
    }

    // Reserve all via batch
    c.mustsend("reserve-batch 5\r\n").await;
    let jobs = c.read_reserve_batch().await;
    assert_eq!(jobs.len(), 5);

    // Delete all via batch
    let id_strs: Vec<String> = jobs.iter().map(|(id, _)| id.to_string()).collect();
    let cmd = format!("delete-batch {}\r\n", id_strs.join(" "));
    c.mustsend(&cmd).await;
    c.ckresp("DELETED_BATCH 5 0\r\n").await;

    // Verify tube is empty
    c.mustsend("reserve-batch 1\r\n").await;
    let jobs = c.read_reserve_batch().await;
    assert_eq!(jobs.len(), 0);
}

// ---------------------------------------------------------------------------
// Fuzz / garbage input tests
// ---------------------------------------------------------------------------

/// Fire a bunch of garbage lines at the server and make sure it stays alive.
#[tokio::test]
async fn test_fuzz_garbage_commands() {
    let server = TestServer::start().await;

    let garbage_inputs: Vec<&[u8]> = vec![
        // Empty / whitespace
        b"\r\n",
        b"\n",
        b"   \r\n",
        b"\t\t\r\n",
        // Random bytes
        b"\xff\xfe\xfd\r\n",
        b"\x00\x00\x00\r\n",
        // Partial commands
        b"pu\r\n",
        b"reser\r\n",
        b"d\r\n",
        // Commands with absurd arguments
        b"put 99999999999999999999 0 0 0\r\n",
        b"delete 99999999999999999999999999999\r\n",
        b"reserve-with-timeout 99999999999999999\r\n",
        b"kick 99999999999999999999999\r\n",
        // Negative-looking numbers
        b"put -1 -1 -1 -1\r\n",
        b"delete -1\r\n",
        b"release -1 -1 -1\r\n",
        // Commands with too many args
        b"delete 1 2 3 4 5\r\n",
        b"reserve extra args here\r\n",
        b"stats extra\r\n",
        // Very long tube name
        b"use AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA\r\n",
        // Special characters in tube names
        b"use \x01\x02\x03\r\n",
        b"use ../../../etc/passwd\r\n",
        b"watch '; DROP TABLE tubes;--\r\n",
        // Embedded NUL bytes
        b"put 0 0 10\x005\r\n",
        b"use \x00default\r\n",
        // Unicode / multi-byte
        b"use \xc3\xa9\xc3\xa0\xc3\xbc\r\n",
        b"put \xe2\x80\x8b 0 0 5\r\n",
        // Protocol confusion
        b"GET / HTTP/1.1\r\n",
        b"HELO smtp.example.com\r\n",
        b"EHLO\r\n",
        // Repeated commands mashed together (no newlines between)
        b"put 0 0 10 5put 0 0 10 5\r\n",
        // Just the command prefix with nothing else
        b"put \r\n",
        b"put\r\n",
        b"use \r\n",
        b"use\r\n",
        b"watch \r\n",
        b"watch\r\n",
        b"ignore \r\n",
        b"delete \r\n",
        b"release \r\n",
        b"bury \r\n",
        b"kick \r\n",
        b"touch \r\n",
        b"peek \r\n",
        b"stats-job \r\n",
        b"stats-tube \r\n",
        b"pause-tube \r\n",
        b"flush-tube \r\n",
        b"reserve-batch \r\n",
        // Extension tags with garbage
        b"put 0 0 10 5 idp:\r\n",
        b"put 0 0 10 5 grp:\r\n",
        b"put 0 0 10 5 aft:\r\n",
        b"put 0 0 10 5 con:\r\n",
        b"put 0 0 10 5 con:key:0\r\n",
        b"put 0 0 10 5 con:key:-1\r\n",
        b"put 0 0 10 5 con:key:99999999999999\r\n",
        b"put 0 0 10 5 idp:key:abc\r\n",
        // Tab-separated instead of space
        b"put\t0\t0\t10\t5\r\n",
        // Carriage return only (no line feed)
        b"stats\r",
    ];

    // Send all garbage on a single connection and verify the server responds
    // to each with an error (not a crash).
    let mut conn = server.connect().await;

    for input in &garbage_inputs {
        // Some inputs contain invalid UTF-8 which will cause read_line to error,
        // closing the connection. We handle that by reconnecting.
        conn.writer.write_all(input).await.unwrap();
    }

    // After all garbage, the server should still accept new connections
    // and process valid commands.
    let mut fresh = server.connect().await;
    fresh.mustsend("stats\r\n").await;
    let resp = fresh.read_ok_body().await;
    assert!(
        resp.contains("current-jobs-ready"),
        "server still healthy after garbage"
    );
}

/// Fire garbage that looks like put commands with mismatched body sizes.
#[tokio::test]
async fn test_fuzz_put_body_mismatch() {
    let server = TestServer::start().await;

    let cases: Vec<(&str, &[u8])> = vec![
        // Claim 5 bytes but send 0
        ("put 0 0 10 5\r\n", b"\r\n"),
        // Claim 5 bytes but send 100
        ("put 0 0 10 5\r\n", b"this is way more than five bytes of data, way way more!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!\r\n"),
        // Claim 0 bytes
        ("put 0 0 10 0\r\n", b"\r\n"),
        // Body without trailing \r\n
        ("put 0 0 10 5\r\n", b"hello"),
        // Body with only \n (no \r)
        ("put 0 0 10 5\r\n", b"hello\n"),
    ];

    for (cmd, body) in &cases {
        // Each case might break the connection, so reconnect each time
        let mut conn = server.connect().await;
        conn.writer.write_all(cmd.as_bytes()).await.unwrap();
        conn.writer.write_all(body).await.unwrap();
        // Read whatever response we get (or timeout, which is fine)
        let _ = tokio::time::timeout(Duration::from_millis(500), conn.readline()).await;
    }

    // Server should still be alive
    let mut fresh = server.connect().await;
    fresh.mustsend("stats\r\n").await;
    let resp = fresh.read_ok_body().await;
    assert!(
        resp.contains("current-jobs-ready"),
        "server survived body mismatches"
    );
}

/// Rapid connect/disconnect without sending anything.
#[tokio::test]
async fn test_fuzz_rapid_connect_disconnect() {
    let server = TestServer::start().await;

    for _ in 0..100 {
        let stream = TcpStream::connect(("127.0.0.1", server.port))
            .await
            .unwrap();
        drop(stream);
    }

    // Server should still work
    let mut conn = server.connect().await;
    conn.mustsend("stats\r\n").await;
    let resp = conn.read_ok_body().await;
    assert!(
        resp.contains("current-jobs-ready"),
        "server survived rapid connect/disconnect"
    );
}

/// Send many concurrent connections with garbage.
#[tokio::test]
async fn test_fuzz_concurrent_garbage() {
    let server = TestServer::start().await;

    let mut handles = Vec::new();
    for i in 0..20 {
        let port = server.port;
        handles.push(tokio::spawn(async move {
            let stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
            let (_, mut writer) = stream.into_split();
            // Each connection sends different garbage
            for j in 0..50 {
                let garbage = format!("garbage_{}_{}_{}\r\n", i, j, "X".repeat(j % 100));
                let _ = writer.write_all(garbage.as_bytes()).await;
            }
        }));
    }

    for h in handles {
        let _ = h.await;
    }

    // Server should still work
    let mut conn = server.connect().await;
    conn.mustsend("stats\r\n").await;
    let resp = conn.read_ok_body().await;
    assert!(
        resp.contains("current-jobs-ready"),
        "server survived concurrent garbage"
    );
}

/// Interleave valid and invalid commands to test state machine robustness.
#[tokio::test]
async fn test_fuzz_interleaved_valid_invalid() {
    let server = TestServer::start().await;
    let mut conn = server.connect().await;

    // Valid: use a tube
    conn.mustsend("use test_fuzz\r\n").await;
    conn.ckresp("USING test_fuzz\r\n").await;

    // Garbage
    conn.mustsend("not_a_command\r\n").await;
    conn.ckresp("UNKNOWN_COMMAND\r\n").await;

    // Valid: put a job
    conn.mustsend("put 0 0 120 5\r\nhello\r\n").await;
    conn.ckrespsub("INSERTED").await;

    // Bad format
    conn.mustsend("put abc\r\n").await;
    conn.ckresp("BAD_FORMAT\r\n").await;

    // Valid: peek (FOUND has a body: "FOUND <id> <bytes>\r\n<body>\r\n")
    conn.mustsend("peek-ready\r\n").await;
    let resp = conn.readline().await;
    assert!(resp.starts_with("FOUND "), "peek-ready should find the job");
    let _body = conn.readline().await; // consume body line

    // More garbage
    conn.mustsend("delete\r\n").await; // missing id — "delete" without space is not matched by strip_prefix("delete ")
    conn.ckresp("UNKNOWN_COMMAND\r\n").await;

    conn.mustsend("delete not_a_number\r\n").await;
    conn.ckresp("BAD_FORMAT\r\n").await;

    // Valid: stats still works
    conn.mustsend("stats\r\n").await;
    let resp = conn.read_ok_body().await;
    assert!(
        resp.contains("current-jobs-ready: 1"),
        "job should still be there"
    );
}

/// Test that put with bytes=u32::MAX doesn't crash (OOM protection).
#[tokio::test]
async fn test_fuzz_put_huge_body_size() {
    // Use a small max_job_size to ensure rejection
    let server = TestServer::start_with_max_job_size(1024).await;
    let mut conn = server.connect().await;

    // Try to put with claimed size of 2GB — the server should reject before allocating
    conn.mustsend("put 0 0 10 2000000000\r\n").await;
    let resp = tokio::time::timeout(Duration::from_secs(2), conn.readline()).await;
    // Either JOB_TOO_BIG or connection closed is acceptable — crash is not
    match resp {
        Ok(line) => {
            assert!(
                line.contains("JOB_TOO_BIG") || line.contains("BAD_FORMAT"),
                "expected rejection, got: {:?}",
                line
            );
        }
        Err(_) => {
            // Timeout — acceptable, server is protecting itself
        }
    }

    // Server should still be alive
    let mut fresh = server.connect().await;
    fresh.mustsend("stats\r\n").await;
    let resp = fresh.read_ok_body().await;
    assert!(
        resp.contains("current-jobs-ready"),
        "server survived huge body size request"
    );
}

/// Test that put with body exceeding max_job_size is rejected but connection stays open.
#[tokio::test]
async fn test_put_oversized_body_keeps_connection() {
    let server = TestServer::start_with_max_job_size(10).await;
    let mut conn = server.connect().await;

    // Send a put with 20 bytes (over the 10-byte limit)
    conn.mustsend("put 0 0 120 20\r\n").await;
    conn.ckresp("JOB_TOO_BIG\r\n").await;

    // Send the body anyway (server should drain it)
    conn.mustsend("01234567890123456789\r\n").await;

    // Connection should still work for subsequent commands
    conn.mustsend("stats\r\n").await;
    let resp = conn.read_ok_body().await;
    assert!(
        resp.contains("current-jobs-ready"),
        "connection still works after oversized put"
    );
}

/// The connection ceiling refuses new connections instead of letting the
/// process run into EMFILE, and a refusal frees its slot again once the peer
/// disconnects. Uses an explicit cap so the test doesn't depend on the host's
/// `ulimit -n`.
#[tokio::test]
async fn test_max_connections_refuses_over_ceiling() {
    use tokio::io::AsyncReadExt;

    let server = TestServer::start_with_max_connections(3).await;

    // Fill the ceiling. Each of these must be fully usable.
    let mut held = Vec::new();
    for i in 0..3 {
        let mut c = server.connect().await;
        c.mustsend("stats\r\n").await;
        let body = c.read_ok_body().await;
        assert!(
            body.contains(&format!("current-connections: {}", i + 1)),
            "connection {} should be counted: {body}",
            i + 1
        );
        held.push(c);
    }

    // The fourth is accepted by the kernel, then closed by the server without a
    // reply — so the read returns EOF rather than data.
    let mut over = tokio::net::TcpStream::connect(("127.0.0.1", server.port))
        .await
        .expect("kernel accepts; the server is what refuses");
    let mut buf = [0u8; 64];
    let n = tokio::time::timeout(Duration::from_secs(5), over.read(&mut buf))
        .await
        .expect("refused connection should be closed promptly")
        .unwrap();
    assert_eq!(n, 0, "expected EOF on a refused connection, got {n} bytes");

    // Existing connections are unaffected, and the refusal was counted.
    held[0].mustsend("stats\r\n").await;
    let body = held[0].read_ok_body().await;
    assert!(
        body.contains("connections-refused: 1"),
        "refusal should be counted: {body}"
    );
    assert!(
        body.contains("max-connections: 3"),
        "ceiling should be reported: {body}"
    );

    // Dropping a held connection frees its slot for a new client.
    held.pop();
    tokio::time::sleep(Duration::from_millis(300)).await;
    let mut fresh = server.connect().await;
    fresh.mustsend("stats\r\n").await;
    let body = fresh.read_ok_body().await;
    assert!(
        body.contains("current-connections: 3"),
        "a freed slot should be reusable: {body}"
    );
}

// ---------------------------------------------------------------------------
// Idle pruning
// ---------------------------------------------------------------------------

/// One idle period for the pruning tests. Long enough that ordinary scheduling
/// jitter can't be mistaken for an idle client, short enough to keep the suite
/// quick.
const IDLE_PERIOD: Duration = Duration::from_secs(1);

/// Comfortably more than one idle period — used both as the deadline for
/// "should be closed by now" and as the quiet window for "should have been left
/// alone", so a connection that survives this has survived at least two checks.
const PAST_IDLE: Duration = Duration::from_millis(2500);

/// The cheapest way to hold a connection slot hostage: connect and send
/// nothing at all. Such a connection has no `ConnState` on the server (that is
/// created lazily on first command), so it is invisible to anything that
/// inspects connection state — the timer has to live in the connection's own
/// task to catch it.
#[tokio::test]
async fn test_silent_connection_is_pruned() {
    let server = TestServer::start_with_idle_timeout(IDLE_PERIOD).await;

    let mut silent = server.connect().await;
    silent.expect_closed(PAST_IDLE).await;

    // The close is counted, and the configured period is reported so an
    // operator can tell pruning is on without checking the process args.
    let mut probe = server.connect().await;
    probe.mustsend("stats\r\n").await;
    let body = probe.read_ok_body().await;
    assert!(
        body.contains("connections-pruned: 1"),
        "prune should be counted: {body}"
    );
    assert!(
        body.contains("conn-idle-timeout: 1"),
        "period should be reported: {body}"
    );
}

/// The case that makes a naive idle timeout dangerous: a worker that reserved a
/// job and is now *running* it sends nothing for as long as the work takes.
/// Closing it would release the job back to the queue and present as a random
/// worker death, so the engine vetoes the prune.
#[tokio::test]
async fn test_connection_holding_reserved_job_is_not_pruned() {
    let server = TestServer::start_with_idle_timeout(IDLE_PERIOD).await;

    let mut worker = server.connect().await;
    let id = worker.put_and_reserve(0, 0, 120, "slow work").await;

    // Silent for several periods while "working".
    worker.expect_still_open(PAST_IDLE).await;

    // Still the same connection, still holding the same job.
    worker.mustsend(&format!("delete {id}\r\n")).await;
    worker.ckresp("DELETED\r\n").await;

    worker.mustsend("stats\r\n").await;
    let body = worker.read_ok_body().await;
    assert!(
        body.contains("connections-pruned: 0"),
        "a busy worker must not be pruned: {body}"
    );
}

/// A worker parked in a blocking `reserve` is silent but entirely legitimate —
/// and it is the normal steady state for a worker pool on a quiet queue. It is
/// excluded structurally rather than by predicate: the task is blocked awaiting
/// the engine's reply, not reading, so its idle timer cannot fire at all.
#[tokio::test]
async fn test_parked_reserve_is_not_pruned() {
    let server = TestServer::start_with_idle_timeout(IDLE_PERIOD).await;

    let mut worker = server.connect().await;
    worker.mustsend("reserve\r\n").await;

    // No reply and no close, however long the queue stays empty.
    worker.expect_still_open(PAST_IDLE).await;

    // And the parked reserve is still live: a job put now is handed to it.
    let mut producer = server.connect().await;
    let id = producer.put_job(0, 0, 120, "late").await;
    let line = worker.readline().await;
    assert_eq!(
        line,
        format!("RESERVED {id} 4\r\n"),
        "parked reserve should still be served"
    );
}

/// A connection sending bytes but never completing a command. The deadline runs
/// from the last completed command, not from the last byte, so dribbling can't
/// hold a slot open indefinitely by resetting the timer.
#[tokio::test]
async fn test_incomplete_command_line_is_pruned() {
    let server = TestServer::start_with_idle_timeout(IDLE_PERIOD).await;

    let mut conn = server.connect().await;
    conn.mustsend("stat").await; // no newline: the command never completes
    conn.expect_closed(PAST_IDLE).await;
}

/// A `put` header commits the connection to a body. Without the deadline
/// covering the body read too, one header followed by silence would be a
/// one-line bypass of the entire idle timeout.
#[tokio::test]
async fn test_put_header_without_body_is_pruned() {
    let server = TestServer::start_with_idle_timeout(IDLE_PERIOD).await;

    let mut conn = server.connect().await;
    conn.mustsend("put 0 0 120 5\r\n").await;
    conn.expect_closed(PAST_IDLE).await;
}

/// A connection that keeps working is left alone across many periods' worth of
/// wall clock, because each completed command restarts the deadline.
#[tokio::test]
async fn test_active_connection_is_not_pruned() {
    let server = TestServer::start_with_idle_timeout(IDLE_PERIOD).await;

    let mut conn = server.connect().await;
    for _ in 0..5 {
        tokio::time::sleep(Duration::from_millis(400)).await;
        conn.mustsend("stats\r\n").await;
        let body = conn.read_ok_body().await;
        assert!(
            body.contains("connections-pruned: 0"),
            "an active connection must not be pruned: {body}"
        );
    }
}

/// A `put` whose declared `<bytes>` is shorter than the body actually sent
/// desynchronises the stream: the excess has an unknown length, so there is no
/// way to find the next command boundary. tuber answers EXPECTED_CRLF and then
/// closes, rather than resuming the parse loop and executing the remainder of
/// the body as commands (beanstalkd resumes; this is a deliberate divergence).
///
/// Without the close, a client that miscounts bytes — UTF-16 `.length`,
/// `String#length` instead of `#bytesize` — hands whoever controls the job
/// payload a command-injection primitive.
#[tokio::test]
async fn test_under_declared_body_closes_instead_of_executing_remainder() {
    let server = TestServer::start().await;
    let mut conn = server.connect().await;

    // Establish a job so the injected `delete 1` would visibly succeed if the
    // remainder were ever parsed as a command.
    conn.mustsend("put 0 0 120 5\r\nHELLO\r\n").await;
    conn.ckresp("INSERTED 1\r\n").await;

    // Declare 2 bytes, send 5 plus a trailing command. The trailer check reads
    // "AA" where \r\n should be, so this is a framing error; everything after
    // it ("A\r\ndelete 1\r\n") must never reach the dispatcher.
    conn.mustsend_bytes(b"put 0 0 120 2\r\nAAAAA\r\ndelete 1\r\n")
        .await;
    conn.ckresp("EXPECTED_CRLF\r\n").await;

    // The connection is closed: reads hit EOF rather than UNKNOWN_COMMAND
    // (from the stray "A") followed by DELETED (from the injected command).
    let mut buf = String::new();
    let n = tokio::time::timeout(Duration::from_secs(5), conn.reader.read_line(&mut buf))
        .await
        .expect("server should close promptly after a framing error")
        .unwrap();
    assert_eq!(n, 0, "expected EOF after EXPECTED_CRLF, got {buf:?}");

    // The job is untouched — proof the injected `delete 1` never ran — and the
    // rejected put stored nothing.
    let mut c2 = server.connect().await;
    c2.mustsend("reserve-with-timeout 1\r\n").await;
    c2.ckresp("RESERVED 1 5\r\n").await;
    c2.ckresp("HELLO\r\n").await;
}

/// Test that a legitimate put with long extension keys works within the line limit.
#[tokio::test]
async fn test_fuzz_long_put_with_extensions() {
    let server = TestServer::start().await;
    let mut conn = server.connect().await;

    // 200-char keys (max tube/key name length). The after-group differs
    // from the group: a job can't wait on its own group.
    let long_key = "a".repeat(200);
    let other_key = "b".repeat(200);
    let cmd =
        format!("put 0 0 120 5 idp:{long_key} grp:{long_key} aft:{other_key} con:{long_key}\r\n");
    // This is ~891 bytes — should be under the 1024 limit
    assert!(
        cmd.len() < 1024,
        "test setup: cmd should fit in MAX_LINE_LEN"
    );

    conn.mustsend(&cmd).await;
    conn.mustsend("hello\r\n").await;
    conn.ckrespsub("INSERTED").await;
}

/// Test that a line over MAX_LINE_LEN (1024) gets rejected.
#[tokio::test]
async fn test_fuzz_line_over_max_rejected() {
    let server = TestServer::start().await;
    let mut conn = server.connect().await;

    // Send a 1100-byte line — over the 1024 limit
    let long_cmd = format!("use {}\r\n", "B".repeat(1090));
    conn.writer.write_all(long_cmd.as_bytes()).await.unwrap();

    // Should get BAD_FORMAT (and connection closed)
    let result = tokio::time::timeout(Duration::from_secs(2), conn.readline()).await;
    match result {
        Ok(line) => {
            assert!(
                line.contains("BAD_FORMAT"),
                "expected BAD_FORMAT, got: {:?}",
                line
            );
        }
        Err(_) => {
            // Timeout — also acceptable
        }
    }
}

/// Test that a very long line without newline gets rejected (not OOM).
#[tokio::test]
async fn test_fuzz_very_long_line_no_newline() {
    let server = TestServer::start().await;

    let stream = TcpStream::connect(("127.0.0.1", server.port))
        .await
        .unwrap();
    stream.set_nodelay(true).unwrap();
    let (reader, mut writer) = stream.into_split();
    let mut reader = BufReader::new(reader);

    // Send 1KB of 'A' with no newline — should exceed MAX_LINE_LEN (224 bytes)
    let long_line = "A".repeat(1000);
    writer.write_all(long_line.as_bytes()).await.unwrap();

    // Server should respond with BAD_FORMAT and close the connection
    let mut buf = String::new();
    let result = tokio::time::timeout(Duration::from_secs(2), reader.read_line(&mut buf)).await;
    match result {
        Ok(Ok(_)) => {
            assert!(
                buf.contains("BAD_FORMAT"),
                "expected BAD_FORMAT, got: {:?}",
                buf
            );
        }
        Ok(Err(_)) | Err(_) => {
            // Connection closed or timeout — also acceptable
        }
    }

    // Server should still be alive for other connections
    let mut fresh = server.connect().await;
    fresh.mustsend("stats\r\n").await;
    let resp = fresh.read_ok_body().await;
    assert!(
        resp.contains("current-jobs-ready"),
        "server survived long line attack"
    );
}

// ---------------------------------------------------------------------------
// Hanging up while parked in reserve
// ---------------------------------------------------------------------------

/// Poll global `stats` until `pred` holds; false if it still doesn't after 2 s.
/// A disconnect is handled asynchronously, so counters settle a moment after
/// the client goes.
async fn stats_settle(c: &mut TestConn, mut pred: impl FnMut(&str) -> bool) -> bool {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        c.mustsend("stats\r\n").await;
        if pred(&c.read_ok_body().await) {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Open `n` connections watching only `tube`, each parked in a blocking
/// `reserve`. Dropping one is what a worker killed mid-wait looks like.
async fn park_workers(srv: &TestServer, tube: &str, n: usize) -> Vec<TestConn> {
    let mut conns = Vec::new();
    for _ in 0..n {
        let mut c = srv.connect().await;
        c.mustsend(&format!("watch {tube}\r\nignore default\r\n")).await;
        c.ckresp("WATCHING 2\r\n").await;
        c.ckresp("WATCHING 1\r\n").await;
        c.mustsend("reserve\r\n").await;
        conns.push(c);
    }
    conns
}

/// A worker that dies while parked in `reserve` must not stay registered. The
/// connection task used to await the engine's reply without reading the
/// socket, so it never saw the EOF: each such client kept its connection slot,
/// fd and waiter entry until a job came along. Idle pruning exempts parked
/// waiters, so nothing else reclaimed them either.
#[tokio::test]
async fn test_hangup_while_parked_frees_the_connection() {
    let srv = TestServer::start().await;
    let ghosts = park_workers(&srv, "ghost", 5).await;
    let mut obs = srv.connect().await;
    assert!(
        stats_settle(&mut obs, |b| b.contains("current-waiting: 5")).await,
        "all five should park"
    );

    drop(ghosts);
    let mut last = String::new();
    let settled = stats_settle(&mut obs, |b| {
        last = b.to_string();
        b.contains("current-waiting: 0") && b.contains("current-connections: 1")
    })
    .await;
    assert!(settled, "hung-up waiters are still registered:\n{last}");
}

/// The job that arrives after the hang-ups must reach the live worker on its
/// first reserve. It used to be handed to each dead waiter in turn: the write
/// into the closed socket succeeded, the next read saw EOF, and the job went
/// back to ready for the next one.
#[tokio::test]
async fn test_job_after_hangups_goes_straight_to_a_live_worker() {
    let srv = TestServer::start().await;
    let ghosts = park_workers(&srv, "ghost", 5).await;
    let mut obs = srv.connect().await;
    assert!(stats_settle(&mut obs, |b| b.contains("current-waiting: 5")).await);

    drop(ghosts);
    let mut worker = park_workers(&srv, "ghost", 1).await.pop().unwrap();
    // Not asserted: with the bug the five never leave, and the job's reserve
    // count below is the clearer failure.
    stats_settle(&mut obs, |b| b.contains("current-waiting: 1")).await;

    obs.mustsend("use ghost\r\n").await;
    obs.ckresp("USING ghost\r\n").await;
    let id = obs.put_job(0, 0, 60, "x").await;
    worker.ckresp(&format!("RESERVED {id} 1\r\n")).await;
    worker.ckresp("x\r\n").await;

    obs.mustsend(&format!("stats-job {id}\r\n")).await;
    let body = obs.read_ok_body().await;
    assert!(body.contains("reserves: 1\n"), "{body}");
}

/// A client that half-closes while parked can still read, and gets TIMED_OUT
/// at once, as beanstalkd answers it — not after the full timeout. This is
/// `printf 'reserve-with-timeout 30\r\n' | nc -N`.
#[tokio::test]
async fn test_half_close_while_parked_times_out_at_once() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.mustsend("reserve-with-timeout 30\r\n").await;
    c.writer.shutdown().await.unwrap();
    c.ckresp("TIMED_OUT\r\n").await;
    c.expect_closed(Duration::from_secs(2)).await;
}

/// The same for a long-polling `reserve-batch`, whose empty answer is
/// `RESERVED_BATCH 0`.
#[tokio::test]
async fn test_half_close_while_parked_in_reserve_batch_returns_empty_batch() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.mustsend("reserve-batch 5 30\r\n").await;
    c.writer.shutdown().await.unwrap();
    c.ckresp("RESERVED_BATCH 0\r\n").await;
    c.expect_closed(Duration::from_secs(2)).await;
}

/// Bytes a client sends while parked are its next command, not a hang-up:
/// they stay buffered and run once the reserve is answered.
#[tokio::test]
async fn test_command_sent_while_parked_runs_after_the_reserve() {
    let srv = TestServer::start().await;
    let mut w = srv.connect().await;
    w.mustsend("reserve\r\n").await;
    let mut obs = srv.connect().await;
    assert!(stats_settle(&mut obs, |b| b.contains("current-waiting: 1")).await);

    w.mustsend("use foo\r\n").await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    let id = obs.put_job(0, 0, 60, "x").await;
    w.ckresp(&format!("RESERVED {id} 1\r\n")).await;
    w.ckresp("x\r\n").await;
    w.ckresp("USING foo\r\n").await;
}

// ---------------------------------------------------------------------------
// TCP keepalive
// ---------------------------------------------------------------------------

/// The server's end of `c`. The test server runs in this process, so its
/// accepted socket is one of our own fds; find it by its address pair.
/// Linux-only: walks /proc/self/fd.
#[cfg(target_os = "linux")]
fn server_side_socket(c: &TestConn) -> std::os::fd::OwnedFd {
    use std::os::fd::BorrowedFd;
    let want_local = c.reader.get_ref().peer_addr().unwrap();
    let want_peer = c.reader.get_ref().local_addr().unwrap();
    for entry in std::fs::read_dir("/proc/self/fd").unwrap() {
        let Some(fd) = entry.unwrap().file_name().to_str().and_then(|s| s.parse().ok()) else {
            continue;
        };
        // A stale fd from the listing just fails these lookups and is skipped.
        let borrowed = unsafe { BorrowedFd::borrow_raw(fd) };
        let sock = socket2::SockRef::from(&borrowed);
        let local = sock.local_addr().ok().and_then(|a| a.as_socket());
        let peer = sock.peer_addr().ok().and_then(|a| a.as_socket());
        if local == Some(want_local) && peer == Some(want_peer) {
            return borrowed.try_clone_to_owned().unwrap();
        }
    }
    panic!("no server-side socket for {want_peer} -> {want_local}");
}

/// Accepted sockets get TCP keepalive, so a peer that vanishes without a FIN
/// or RST (host crash, partition, a middlebox dropping the flow) is noticed:
/// after 60 s of silence, 6 probes 10 s apart. Without it a parked worker on
/// such a peer stays registered forever, since nothing is ever sent to fail.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn test_accepted_sockets_have_tcp_keepalive_by_default() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    // A reply means the socket has been accepted and configured.
    c.mustsend("list-tube-used\r\n").await;
    c.ckresp("USING default\r\n").await;

    let fd = server_side_socket(&c);
    let sock = socket2::SockRef::from(&fd);
    assert!(sock.keepalive().unwrap(), "SO_KEEPALIVE is off");
    assert_eq!(sock.tcp_keepalive_time().unwrap(), Duration::from_secs(60));
    assert_eq!(
        sock.tcp_keepalive_interval().unwrap(),
        Duration::from_secs(10)
    );
    assert_eq!(sock.tcp_keepalive_retries().unwrap(), 6);

    c.mustsend("stats\r\n").await;
    let body = c.read_ok_body().await;
    assert!(body.contains("tcp-keepalive: 60\n"), "{body}");
}

/// `--tcp-keepalive 0` leaves accepted sockets without it.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn test_tcp_keepalive_off_leaves_sockets_alone() {
    let srv = TestServer::start_with_tcp_keepalive(None).await;
    let mut c = srv.connect().await;
    c.mustsend("list-tube-used\r\n").await;
    c.ckresp("USING default\r\n").await;

    let fd = server_side_socket(&c);
    assert!(!socket2::SockRef::from(&fd).keepalive().unwrap());

    c.mustsend("stats\r\n").await;
    let body = c.read_ok_body().await;
    assert!(body.contains("tcp-keepalive: 0\n"), "{body}");
}

// ---------------------------------------------------------------------------
// Concurrency limit > 1, group+concurrency combos, idempotency+group combos
// ---------------------------------------------------------------------------

/// Concurrency limit greater than one: con:api:2 allows 2 concurrent reserves.
#[tokio::test]
async fn test_concurrency_limit_greater_than_one() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // Put 3 jobs with con:api:2 (limit 2)
    c.mustsend("put 0 0 60 1 con:api:2\r\n").await;
    c.mustsend("a\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    c.mustsend("put 0 0 60 1 con:api:2\r\n").await;
    c.mustsend("b\r\n").await;
    c.ckresp("INSERTED 2\r\n").await;

    c.mustsend("put 0 0 60 1 con:api:2\r\n").await;
    c.mustsend("c\r\n").await;
    c.ckresp("INSERTED 3\r\n").await;

    // Reserve first two (both succeed, limit is 2)
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 1 1\r\n").await;
    c.ckresp("a\r\n").await;

    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 2 1\r\n").await;
    c.ckresp("b\r\n").await;

    // Third is blocked — limit of 2 reached
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("TIMED_OUT\r\n").await;

    // Delete first reserved job, freeing a slot
    c.mustsend("delete 1\r\n").await;
    c.ckresp("DELETED\r\n").await;

    // Third job is now available
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 3 1\r\n").await;
    c.ckresp("c\r\n").await;
}

/// Group members with a concurrency key: concurrency blocks even within a group.
#[tokio::test]
async fn test_group_member_with_concurrency_key() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // Put 2 group members with con:api (default limit 1)
    c.mustsend("put 0 0 60 1 grp:batch con:api\r\n").await;
    c.mustsend("a\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    c.mustsend("put 0 0 60 1 grp:batch con:api\r\n").await;
    c.mustsend("b\r\n").await;
    c.ckresp("INSERTED 2\r\n").await;

    // Put after-job
    c.mustsend("put 0 0 60 1 aft:batch\r\n").await;
    c.mustsend("z\r\n").await;
    c.ckresp("INSERTED 3\r\n").await;

    // Reserve first group member (succeeds, con:api slot taken)
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 1 1\r\n").await;
    c.ckresp("a\r\n").await;

    // Second group member blocked by concurrency
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("TIMED_OUT\r\n").await;

    // Delete first job, freeing con:api slot
    c.mustsend("delete 1\r\n").await;
    c.ckresp("DELETED\r\n").await;

    // Second group member now available
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 2 1\r\n").await;
    c.ckresp("b\r\n").await;

    // Delete second group member — group completes
    c.mustsend("delete 2\r\n").await;
    c.ckresp("DELETED\r\n").await;

    // After-job becomes ready
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 3 1\r\n").await;
    c.ckresp("z\r\n").await;
}

/// After-job with concurrency key: group completes but after-job is blocked by concurrency.
#[tokio::test]
async fn test_after_job_with_concurrency_key() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // Put a plain job with con:held first and reserve it (takes the slot)
    c.mustsend("put 0 0 60 7 con:held\r\n").await;
    c.mustsend("blocker\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 1 7\r\n").await;
    c.ckresp("blocker\r\n").await;

    // Put a group child
    c.mustsend("put 0 0 60 5 grp:batch\r\n").await;
    c.mustsend("child\r\n").await;
    c.ckresp("INSERTED 2\r\n").await;

    // Put after-job that also has con:held
    c.mustsend("put 0 0 60 5 aft:batch con:held\r\n").await;
    c.mustsend("after\r\n").await;
    c.ckresp("INSERTED 3\r\n").await;

    // Reserve and delete the group child — group completes
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 2 5\r\n").await;
    c.ckresp("child\r\n").await;
    c.mustsend("delete 2\r\n").await;
    c.ckresp("DELETED\r\n").await;

    // After-job should be blocked by con:held (blocker still reserved)
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("TIMED_OUT\r\n").await;

    // Delete the blocker — frees con:held slot
    c.mustsend("delete 1\r\n").await;
    c.ckresp("DELETED\r\n").await;

    // After-job now available
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 3 5\r\n").await;
    c.ckresp("after\r\n").await;
}

/// Concurrency enforcement is global across tubes.
#[tokio::test]
async fn test_concurrency_cross_tube() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // Put job on tubeA with con:shared
    c.mustsend("use tubeA\r\n").await;
    c.ckresp("USING tubeA\r\n").await;
    c.mustsend("put 0 0 60 1 con:shared\r\n").await;
    c.mustsend("a\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    // Put job on tubeB with con:shared
    c.mustsend("use tubeB\r\n").await;
    c.ckresp("USING tubeB\r\n").await;
    c.mustsend("put 0 0 60 1 con:shared\r\n").await;
    c.mustsend("b\r\n").await;
    c.ckresp("INSERTED 2\r\n").await;

    // Watch both tubes
    c.mustsend("watch tubeA\r\n").await;
    c.ckresp("WATCHING 2\r\n").await;
    c.mustsend("watch tubeB\r\n").await;
    c.ckresp("WATCHING 3\r\n").await;

    // Reserve first → succeeds
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 1 1\r\n").await;
    c.ckresp("a\r\n").await;

    // Reserve second → TIMED_OUT (global concurrency)
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("TIMED_OUT\r\n").await;
}

/// Idempotency dedup within a group: duplicate put returns same ID and does not inflate pending count.
#[tokio::test]
async fn test_group_idempotency_duplicate() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // Put first job with grp and idp
    c.mustsend("put 0 0 60 5 grp:batch idp:key1\r\n").await;
    c.mustsend("first\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    // Put duplicate with same grp and idp → returns same ID with state
    c.mustsend("put 0 0 60 6 grp:batch idp:key1\r\n").await;
    c.mustsend("second\r\n").await;
    c.ckresp("INSERTED 1 READY\r\n").await;

    // stats-group should show one ready member (the dup did not create a 2nd)
    c.mustsend("stats-group batch\r\n").await;
    let body = c.read_ok_body().await;
    assert!(
        body.contains("ready: 1"),
        "expected ready: 1, got: {:?}",
        body
    );
    assert!(
        !body.contains("ready: 2"),
        "duplicate should not have created a 2nd member, got: {:?}",
        body
    );
}

/// Deleting an after-job while the group is still pending does not cause issues.
#[tokio::test]
async fn test_delete_after_job_while_group_pending() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // Put group child
    c.mustsend("put 0 0 60 5 grp:batch\r\n").await;
    c.mustsend("child\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    // Put after-job
    c.mustsend("put 0 0 60 5 aft:batch\r\n").await;
    c.mustsend("after\r\n").await;
    c.ckresp("INSERTED 2\r\n").await;

    // Delete the after-job directly (it's in delayed/waiting state)
    c.mustsend("delete 2\r\n").await;
    c.ckresp("DELETED\r\n").await;

    // Reserve and delete the child normally
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 1 5\r\n").await;
    c.ckresp("child\r\n").await;
    c.mustsend("delete 1\r\n").await;
    c.ckresp("DELETED\r\n").await;

    // No more jobs — should not crash
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("TIMED_OUT\r\n").await;

    // Verify server still works with a normal job
    c.mustsend("put 0 0 60 2\r\n").await;
    c.mustsend("ok\r\n").await;
    c.ckresp("INSERTED 3\r\n").await;

    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 3 2\r\n").await;
    c.ckresp("ok\r\n").await;
}

/// Release with delay frees the concurrency slot so other jobs can be reserved.
#[tokio::test]
async fn test_concurrency_release_with_delay() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // Put 2 jobs with con:api
    c.mustsend("put 0 0 60 1 con:api\r\n").await;
    c.mustsend("a\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    c.mustsend("put 0 0 60 1 con:api\r\n").await;
    c.mustsend("b\r\n").await;
    c.ckresp("INSERTED 2\r\n").await;

    // Reserve first
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 1 1\r\n").await;
    c.ckresp("a\r\n").await;

    // Release with 1 second delay
    c.mustsend("release 1 0 1\r\n").await;
    c.ckresp("RELEASED\r\n").await;

    // Immediately try reserve — should get second job (delayed job doesn't hold slot)
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 2 1\r\n").await;
    c.ckresp("b\r\n").await;
}

#[tokio::test]
async fn test_close_releases_tube_reserved_counter() {
    let srv = TestServer::start().await;
    let mut prod = srv.connect().await;
    let mut cons = srv.connect().await;

    // Put a job
    prod.mustsend("put 0 0 100 1\r\n").await;
    prod.mustsend("a\r\n").await;
    prod.ckresp("INSERTED 1\r\n").await;

    // Reserve it
    cons.mustsend("reserve-with-timeout 0\r\n").await;
    cons.ckresp("RESERVED 1 1\r\n").await;
    cons.ckresp("a\r\n").await;

    // Verify tube stats show 1 reserved
    prod.mustsend("stats-tube default\r\n").await;
    let body = prod.read_ok_body().await;
    assert!(
        body.contains("current-jobs-reserved: 1"),
        "should have 1 reserved, got: {}",
        body
    );

    // Drop consumer — server should release the job and decrement tube reserved_ct
    drop(cons);
    tokio::time::sleep(Duration::from_millis(200)).await;

    // Verify tube stats show 0 reserved
    prod.mustsend("stats-tube default\r\n").await;
    let body = prod.read_ok_body().await;
    assert!(
        body.contains("current-jobs-reserved: 0"),
        "should have 0 reserved after disconnect, got: {}",
        body
    );
}

/// One field of a YAML stats body, or None if it has no such field.
fn stat_field(body: &str, key: &str) -> Option<String> {
    body.lines()
        .find_map(|l| l.strip_prefix(&format!("{key}: ")))
        .map(str::to_string)
}

/// Poll `stats-job` until the job is in `state`. A disconnect is handled
/// asynchronously, so the job comes back a moment after the client goes.
async fn until_job_state(c: &mut TestConn, id: u64, state: &str) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        let now = job_state(c, id).await;
        if now == state {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "job {id} still {now}, not {state}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// A job lost because its worker's connection closed is counted as a TTR
/// expiry is: per job, per tube, server-wide, and in /metrics. A `quit`
/// counts the same; a job the worker released before it went doesn't.
#[tokio::test]
async fn test_disconnect_counted_like_a_timeout() {
    let srv = TestServer::start().await;
    let mut prod = srv.connect().await;
    prod.mustsend("use lost\r\n").await;
    prod.ckresp("USING lost\r\n").await;
    let held = prod.put_job(0, 0, 100, "a").await;
    let released = prod.put_job(0, 0, 100, "b").await;

    // A worker takes both, gives one back, and its connection drops.
    let mut w1 = srv.connect().await;
    w1.mustsend(&format!("reserve-job {held}\r\n")).await;
    w1.ckresp(&format!("RESERVED {held} 1\r\n")).await;
    w1.ckresp("a\r\n").await;
    w1.mustsend(&format!("reserve-job {released}\r\n")).await;
    w1.ckresp(&format!("RESERVED {released} 1\r\n")).await;
    w1.ckresp("b\r\n").await;
    w1.mustsend(&format!("release {released} 0 0\r\n")).await;
    w1.ckresp("RELEASED\r\n").await;
    drop(w1);
    until_job_state(&mut prod, held, "ready").await;

    // Another worker takes it again and quits.
    let mut w2 = srv.connect().await;
    w2.mustsend(&format!("reserve-job {held}\r\n")).await;
    w2.ckresp(&format!("RESERVED {held} 1\r\n")).await;
    w2.ckresp("a\r\n").await;
    w2.mustsend("quit\r\n").await;
    until_job_state(&mut prod, held, "delayed").await;

    prod.mustsend(&format!("stats-job {held}\r\n")).await;
    let body = prod.read_ok_body().await;
    assert_eq!(
        stat_field(&body, "disconnects").as_deref(),
        Some("2"),
        "{body}"
    );
    assert_eq!(
        stat_field(&body, "timeouts").as_deref(),
        Some("0"),
        "{body}"
    );

    prod.mustsend(&format!("stats-job {released}\r\n")).await;
    let body = prod.read_ok_body().await;
    assert_eq!(
        stat_field(&body, "disconnects").as_deref(),
        Some("0"),
        "{body}"
    );

    prod.mustsend("stats-tube lost\r\n").await;
    let body = prod.read_ok_body().await;
    assert_eq!(
        stat_field(&body, "total-disconnects").as_deref(),
        Some("2"),
        "{body}"
    );
    assert_eq!(
        stat_field(&body, "total-timeouts").as_deref(),
        Some("0"),
        "{body}"
    );

    prod.mustsend("stats\r\n").await;
    let body = prod.read_ok_body().await;
    assert_eq!(
        stat_field(&body, "job-disconnects").as_deref(),
        Some("2"),
        "{body}"
    );

    let ml = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mport = ml.local_addr().unwrap().port();
    let baddr = format!("127.0.0.1:{}", srv.port);
    tokio::spawn(async move {
        tuber::metrics::serve_with_listener(ml, baddr).await.ok();
    });
    let mut s = TcpStream::connect(("127.0.0.1", mport)).await.unwrap();
    s.write_all(b"GET /metrics HTTP/1.1\r\nHost: t\r\n\r\n")
        .await
        .unwrap();
    let mut resp = Vec::new();
    s.read_to_end(&mut resp).await.unwrap();
    let resp = String::from_utf8(resp).unwrap();
    assert!(
        resp.lines().any(|l| l == "tuber_job_disconnects_total 2"),
        "{resp}"
    );
}

/// GET /metrics from a metrics server pointed at `srv`.
async fn scrape_metrics(srv: &TestServer) -> String {
    let ml = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mport = ml.local_addr().unwrap().port();
    let baddr = format!("127.0.0.1:{}", srv.port);
    tokio::spawn(async move {
        tuber::metrics::serve_with_listener(ml, baddr).await.ok();
    });
    let mut s = TcpStream::connect(("127.0.0.1", mport)).await.unwrap();
    s.write_all(b"GET /metrics HTTP/1.1\r\nHost: t\r\n\r\n")
        .await
        .unwrap();
    let mut resp = Vec::new();
    s.read_to_end(&mut resp).await.unwrap();
    String::from_utf8(resp).unwrap()
}

/// /metrics counts lost reservations per tube too, so a dashboard can say
/// which tube's jobs hang their workers and which crash them, not only that
/// something somewhere did.
#[tokio::test]
async fn test_lost_reservations_per_tube_in_metrics() {
    let srv = TestServer::start().await;
    let mut prod = srv.connect().await;

    // In `hangs`, a worker sits on its job until the TTR runs out.
    prod.mustsend("use hangs\r\n").await;
    prod.ckresp("USING hangs\r\n").await;
    let hung = prod.put_job(0, 0, 1, "h").await;
    let mut hanging = srv.connect().await;
    hanging.mustsend(&format!("reserve-job {hung}\r\n")).await;
    hanging.ckresp(&format!("RESERVED {hung} 1\r\n")).await;
    hanging.ckresp("h\r\n").await;
    until_job_state(&mut prod, hung, "ready").await;

    // In `crashes`, a worker's connection drops while it holds its job.
    prod.mustsend("use crashes\r\n").await;
    prod.ckresp("USING crashes\r\n").await;
    let crashed = prod.put_job(0, 0, 100, "c").await;
    let mut crashing = srv.connect().await;
    crashing
        .mustsend(&format!("reserve-job {crashed}\r\n"))
        .await;
    crashing.ckresp(&format!("RESERVED {crashed} 1\r\n")).await;
    crashing.ckresp("c\r\n").await;
    drop(crashing);
    until_job_state(&mut prod, crashed, "ready").await;

    let resp = scrape_metrics(&srv).await;
    for line in [
        "tuber_tube_timeouts_total{tube=\"hangs\"} 1",
        "tuber_tube_disconnects_total{tube=\"hangs\"} 0",
        "tuber_tube_timeouts_total{tube=\"crashes\"} 0",
        "tuber_tube_disconnects_total{tube=\"crashes\"} 1",
    ] {
        assert!(resp.lines().any(|l| l == line), "no {line:?} in\n{resp}");
    }
    drop(hanging);
}

/// A job that keeps crashing its worker is buried, and /metrics says so, for
/// an alert.
#[tokio::test]
async fn test_a_job_that_crashes_five_workers_is_buried() {
    let srv = TestServer::start().await;
    let mut prod = srv.connect().await;
    prod.mustsend("use crashes\r\n").await;
    prod.ckresp("USING crashes\r\n").await;
    let id = prod.put_job(0, 0, 100, "c").await;
    for state in ["ready", "delayed", "delayed", "delayed", "buried"] {
        let mut worker = srv.connect().await;
        worker.mustsend(&format!("reserve-job {id}\r\n")).await;
        worker.ckresp(&format!("RESERVED {id} 1\r\n")).await;
        worker.ckresp("c\r\n").await;
        drop(worker);
        until_job_state(&mut prod, id, state).await;
    }

    prod.mustsend(&format!("stats-job {id}\r\n")).await;
    let body = prod.read_ok_body().await;
    assert_eq!(stat_field(&body, "loss-streak").as_deref(), Some("5"));
    prod.mustsend("stats-tube crashes\r\n").await;
    let body = prod.read_ok_body().await;
    assert_eq!(stat_field(&body, "total-loss-buries").as_deref(), Some("1"));
    let resp = scrape_metrics(&srv).await;
    for line in [
        "tuber_job_loss_buries_total 1",
        "tuber_tube_loss_buries_total{tube=\"crashes\"} 1",
    ] {
        assert!(resp.lines().any(|l| l == line), "no {line:?} in\n{resp}");
    }
}

// --- idle tube reaping ---

#[tokio::test]
async fn test_idle_tubes_reaped() {
    let srv = TestServer::start().await;

    // Scope the connection so it drops (disconnects) before we check reaping
    {
        let mut c = srv.connect().await;
        c.mustsend("use ephemeral\r\n").await;
        c.ckresp("USING ephemeral\r\n").await;

        // Put and delete a job so the tube exists but ends up empty
        c.mustsend("put 0 0 60 4\r\n").await;
        c.mustsend("test\r\n").await;
        let resp = c.readline().await;
        let id = resp.trim().strip_prefix("INSERTED ").unwrap().to_string();

        c.mustsend(&format!("delete {}\r\n", id)).await;
        c.ckresp("DELETED\r\n").await;

        // Tube should still be visible while connection is using it
        c.mustsend("list-tubes\r\n").await;
        let body = c.read_ok_body().await;
        assert!(body.contains("ephemeral"), "tube should exist while in use");

        // Switch away so using_ct drops to 0
        c.mustsend("use default\r\n").await;
        c.ckresp("USING default\r\n").await;
    }
    // Connection dropped — watching_ct and using_ct should be 0

    // Wait for at least one tick (100ms interval) to reap the idle tube
    tokio::time::sleep(Duration::from_millis(300)).await;

    let mut c2 = srv.connect().await;
    c2.mustsend("list-tubes\r\n").await;
    let body = c2.read_ok_body().await;
    assert!(
        !body.contains("ephemeral"),
        "idle tube should have been reaped, got: {}",
        body
    );
    assert!(
        body.contains("default"),
        "default tube should never be reaped, got: {}",
        body
    );
}

/// A tube whose only live job is reserved must survive idle-tube GC, and the
/// job must be reservable again after release. Regression test: reserved jobs
/// live in conn.reserved_jobs rather than any tube structure, so the tube
/// looked idle, was reaped, and release re-enqueued into a void.
#[tokio::test]
async fn test_tube_with_reserved_job_survives_gc() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // Produce into "ghost", then stop using it
    c.mustsend("use ghost\r\n").await;
    c.ckresp("USING ghost\r\n").await;
    c.mustsend("put 0 0 60 4\r\n").await;
    c.mustsend("test\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;
    c.mustsend("use default\r\n").await;
    c.ckresp("USING default\r\n").await;

    // Reserve the job, then ignore the tube — nothing in the tube's own
    // structures references it anymore, only the reserved job
    c.mustsend("watch ghost\r\n").await;
    c.ckresp("WATCHING 2\r\n").await;
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 1 4\r\n").await;
    c.ckresp("test\r\n").await;
    c.mustsend("ignore ghost\r\n").await;
    c.ckresp("WATCHING 1\r\n").await;

    // Let idle-tube GC run a few ticks
    tokio::time::sleep(Duration::from_millis(300)).await;

    c.mustsend("list-tubes\r\n").await;
    let body = c.read_ok_body().await;
    assert!(
        body.contains("ghost"),
        "tube with a reserved job must survive GC, got: {}",
        body
    );

    // Release must land the job in a live ready heap...
    c.mustsend("release 1 0 0\r\n").await;
    c.ckresp("RELEASED\r\n").await;

    // ...so it can be reserved again
    c.mustsend("watch ghost\r\n").await;
    c.ckresp("WATCHING 2\r\n").await;
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 1 4\r\n").await;
    c.ckresp("test\r\n").await;
    c.mustsend("delete 1\r\n").await;
    c.ckresp("DELETED\r\n").await;
}

/// Same setup as above, but the reserved job is buried after the GC window:
/// the bury must land in a live buried list so kick can find it.
#[tokio::test]
async fn test_bury_after_tube_gc_window_still_kickable() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    c.mustsend("use ghost\r\n").await;
    c.ckresp("USING ghost\r\n").await;
    c.mustsend("put 0 0 60 4\r\n").await;
    c.mustsend("test\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;
    c.mustsend("use default\r\n").await;
    c.ckresp("USING default\r\n").await;

    c.mustsend("watch ghost\r\n").await;
    c.ckresp("WATCHING 2\r\n").await;
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 1 4\r\n").await;
    c.ckresp("test\r\n").await;
    c.mustsend("ignore ghost\r\n").await;
    c.ckresp("WATCHING 1\r\n").await;

    tokio::time::sleep(Duration::from_millis(300)).await;

    c.mustsend("bury 1 0\r\n").await;
    c.ckresp("BURIED\r\n").await;

    c.mustsend("use ghost\r\n").await;
    c.ckresp("USING ghost\r\n").await;
    c.mustsend("kick 10\r\n").await;
    c.ckresp("KICKED 1\r\n").await;

    c.mustsend("watch ghost\r\n").await;
    c.ckresp("WATCHING 2\r\n").await;
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 1 4\r\n").await;
    c.ckresp("test\r\n").await;
}

/// A tube whose only live job is held for an incomplete after-group must
/// survive idle-tube GC: held jobs exist only in GroupState::waiting_jobs,
/// so the tube looks idle, and group completion would otherwise promote the
/// job into a deleted tube.
#[tokio::test]
async fn test_tube_with_held_after_job_survives_gc() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // Group member in default keeps the group incomplete
    c.mustsend("put 0 0 60 1 grp:g-held\r\n").await;
    c.mustsend("a\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    // Held after-job in an otherwise idle tube
    c.mustsend("use heldtube\r\n").await;
    c.ckresp("USING heldtube\r\n").await;
    c.mustsend("put 0 0 60 1 aft:g-held\r\n").await;
    c.mustsend("z\r\n").await;
    c.ckresp("INSERTED 2\r\n").await;
    c.mustsend("use default\r\n").await;
    c.ckresp("USING default\r\n").await;

    tokio::time::sleep(Duration::from_millis(300)).await;

    c.mustsend("list-tubes\r\n").await;
    let body = c.read_ok_body().await;
    assert!(
        body.contains("heldtube"),
        "tube with a group-held job must survive GC, got: {}",
        body
    );

    // Complete the group; the held job must land in a live ready heap
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 1 1\r\n").await;
    c.ckresp("a\r\n").await;
    c.mustsend("delete 1\r\n").await;
    c.ckresp("DELETED\r\n").await;

    c.mustsend("watch heldtube\r\n").await;
    c.ckresp("WATCHING 2\r\n").await;
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 2 1\r\n").await;
    c.ckresp("z\r\n").await;
}

#[tokio::test]
async fn test_stats_tube_new_fields_present() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // Put, reserve, delete to populate stats
    let id = c.put_and_reserve(0, 0, 60, "x").await;
    c.mustsend(&format!("delete {}\r\n", id)).await;
    c.ckresp("DELETED\r\n").await;

    c.mustsend("stats-tube default\r\n").await;
    let body = c.read_ok_body().await;

    for field in &[
        "processing-time-fast-threshold:",
        "processing-time-ewma-fast:",
        "processing-time-samples-fast:",
        "processing-time-ewma-slow:",
        "processing-time-samples-slow:",
        "processing-time-p50:",
        "processing-time-p95:",
        "processing-time-p99:",
        "bury-rate:",
        "oldest-ready-id:",
        "oldest-ready-age:",
        "oldest-delayed-age:",
        "oldest-buried-age:",
    ] {
        assert!(
            body.contains(field),
            "{} missing from stats-tube: {}",
            field,
            body
        );
    }
}

#[tokio::test]
async fn test_stats_tube_oldest_ready_tracks_head() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // Empty tube: oldest-ready-id and oldest-ready-age both 0.
    c.mustsend("stats-tube default\r\n").await;
    let body = c.read_ok_body().await;
    assert!(body.contains("oldest-ready-id: 0"), "{}", body);
    assert!(body.contains("oldest-ready-age: 0"), "{}", body);

    // After a put, oldest-ready-id matches the inserted job and age is small.
    let id = c.put_job(0, 0, 60, "x").await;
    c.mustsend("stats-tube default\r\n").await;
    let body = c.read_ok_body().await;
    assert!(
        body.contains(&format!("oldest-ready-id: {}", id)),
        "expected oldest-ready-id {} in: {}",
        id,
        body
    );
}

#[tokio::test]
async fn test_stats_tube_fast_ewma() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // Reserve and immediately delete — processing time will be microseconds (< 100ms threshold)
    let id = c.put_and_reserve(0, 0, 60, "x").await;
    c.mustsend(&format!("delete {}\r\n", id)).await;
    c.ckresp("DELETED\r\n").await;

    c.mustsend("stats-tube default\r\n").await;
    let body = c.read_ok_body().await;

    assert!(
        body.contains("processing-time-samples-fast: 1"),
        "fast sample should be 1: {}",
        body
    );
    assert!(
        body.contains("processing-time-samples-slow: 0"),
        "slow sample should be 0: {}",
        body
    );
    assert!(
        !body.contains("processing-time-ewma-fast: 0.000000"),
        "fast ewma should be non-zero: {}",
        body
    );
    assert!(
        body.contains("processing-time-ewma-slow: 0.000000"),
        "slow ewma should be zero: {}",
        body
    );
}

#[tokio::test]
async fn test_stats_tube_slow_ewma_and_percentiles() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // Reserve and sleep >100ms to land in the slow bucket
    let id = c.put_and_reserve(0, 0, 60, "x").await;
    tokio::time::sleep(Duration::from_millis(150)).await;
    c.mustsend(&format!("delete {}\r\n", id)).await;
    c.ckresp("DELETED\r\n").await;

    c.mustsend("stats-tube default\r\n").await;
    let body = c.read_ok_body().await;

    assert!(
        body.contains("processing-time-samples-slow: 1"),
        "slow sample should be 1: {}",
        body
    );
    assert!(
        body.contains("processing-time-samples-fast: 0"),
        "fast sample should be 0: {}",
        body
    );
    assert!(
        !body.contains("processing-time-ewma-slow: 0.000000"),
        "slow ewma should be non-zero: {}",
        body
    );
    // Percentiles should be non-zero with a slow sample
    assert!(
        !body.contains("processing-time-p50: 0.000000"),
        "p50 should be non-zero: {}",
        body
    );
    assert!(
        !body.contains("processing-time-p95: 0.000000"),
        "p95 should be non-zero: {}",
        body
    );
    assert!(
        !body.contains("processing-time-p99: 0.000000"),
        "p99 should be non-zero: {}",
        body
    );
}

#[tokio::test]
async fn test_stats_tube_percentiles_fallback_to_fast() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // Fast jobs only — percentiles should fall back to fast ring buffer
    let id = c.put_and_reserve(0, 0, 60, "x").await;
    c.mustsend(&format!("delete {}\r\n", id)).await;
    c.ckresp("DELETED\r\n").await;

    c.mustsend("stats-tube default\r\n").await;
    let body = c.read_ok_body().await;

    // With no slow samples, percentiles come from fast ring — should be non-zero
    assert!(
        !body.contains("processing-time-p50: 0.000000"),
        "p50 should be non-zero with fast jobs: {}",
        body
    );
}

#[tokio::test]
async fn test_stats_tube_bury_rate() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // Reserve and bury 1 job
    let id1 = c.put_and_reserve(0, 0, 60, "a").await;
    c.mustsend(&format!("bury {} 0\r\n", id1)).await;
    c.ckresp("BURIED\r\n").await;

    // Reserve and delete 1 job
    let id2 = c.put_and_reserve(0, 0, 60, "b").await;
    c.mustsend(&format!("delete {}\r\n", id2)).await;
    c.ckresp("DELETED\r\n").await;

    c.mustsend("stats-tube default\r\n").await;
    let body = c.read_ok_body().await;

    // 1 bury / 2 reserves = 0.5
    assert!(
        body.contains("bury-rate: 0.500000"),
        "bury-rate should be 0.5: {}",
        body
    );
}

#[tokio::test]
async fn test_stats_tube_bury_rate_zero() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // No reserves at all — bury rate should be 0
    c.put_job(0, 0, 60, "x").await;

    c.mustsend("stats-tube default\r\n").await;
    let body = c.read_ok_body().await;

    assert!(
        body.contains("bury-rate: 0.000000"),
        "bury-rate should be 0 with no reserves: {}",
        body
    );
}

/// Parse a f64 value from a YAML stats body for a given key.
fn parse_stat_f64(body: &str, key: &str) -> f64 {
    body.lines()
        .find(|l| l.trim().starts_with(key))
        .unwrap_or_else(|| panic!("{} not found in: {}", key, body))
        .split_once(':')
        .unwrap()
        .1
        .trim()
        .parse::<f64>()
        .unwrap()
}

#[tokio::test]
async fn test_stats_tube_ewma_values_plausible() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // 3 fast jobs (immediate delete) + 3 slow jobs (200ms each)
    for _ in 0..3 {
        let id = c.put_and_reserve(0, 0, 60, "fast").await;
        c.mustsend(&format!("delete {}\r\n", id)).await;
        c.ckresp("DELETED\r\n").await;
    }
    for _ in 0..3 {
        let id = c.put_and_reserve(0, 0, 60, "slow").await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        c.mustsend(&format!("delete {}\r\n", id)).await;
        c.ckresp("DELETED\r\n").await;
    }

    c.mustsend("stats-tube default\r\n").await;
    let body = c.read_ok_body().await;

    let ewma_fast = parse_stat_f64(&body, "processing-time-ewma-fast:");
    let ewma_slow = parse_stat_f64(&body, "processing-time-ewma-slow:");
    let samples_fast = parse_stat_f64(&body, "processing-time-samples-fast:") as u64;
    let samples_slow = parse_stat_f64(&body, "processing-time-samples-slow:") as u64;

    assert_eq!(samples_fast, 3, "expected 3 fast samples: {}", body);
    assert_eq!(samples_slow, 3, "expected 3 slow samples: {}", body);

    // Fast EWMA should be well under 100ms
    assert!(
        ewma_fast < 0.1,
        "fast ewma {:.6} should be < 0.1s: {}",
        ewma_fast,
        body
    );

    // Slow EWMA should be roughly 200ms (between 150ms and 400ms to allow for scheduling jitter)
    assert!(
        ewma_slow > 0.15 && ewma_slow < 0.4,
        "slow ewma {:.6} should be ~0.2s: {}",
        ewma_slow,
        body
    );
}

#[tokio::test]
async fn test_stats_tube_percentiles_with_varied_times() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // Create slow jobs with varying sleep times to test percentile ordering
    let sleep_times = [120, 150, 200, 250, 300];
    for ms in &sleep_times {
        let id = c.put_and_reserve(0, 0, 60, "x").await;
        tokio::time::sleep(Duration::from_millis(*ms)).await;
        c.mustsend(&format!("delete {}\r\n", id)).await;
        c.ckresp("DELETED\r\n").await;
    }

    c.mustsend("stats-tube default\r\n").await;
    let body = c.read_ok_body().await;

    let p50 = parse_stat_f64(&body, "processing-time-p50:");
    let p95 = parse_stat_f64(&body, "processing-time-p95:");
    let p99 = parse_stat_f64(&body, "processing-time-p99:");

    // p50 <= p95 <= p99
    assert!(
        p50 <= p95 && p95 <= p99,
        "percentiles should be ordered: p50={:.6} p95={:.6} p99={:.6}: {}",
        p50,
        p95,
        p99,
        body
    );

    // All should be in the 100ms-500ms range (with scheduling jitter margin)
    assert!(
        p50 > 0.1 && p50 < 0.5,
        "p50 {:.6} should be ~0.2s: {}",
        p50,
        body
    );
    assert!(
        p99 > 0.1 && p99 < 0.6,
        "p99 {:.6} should be ~0.3s: {}",
        p99,
        body
    );
}

#[tokio::test]
async fn test_stats_tube_bimodal_split() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // Simulate bimodal: 5 instant jobs + 2 slow (250ms) jobs
    for _ in 0..5 {
        let id = c.put_and_reserve(0, 0, 60, "fast").await;
        c.mustsend(&format!("delete {}\r\n", id)).await;
        c.ckresp("DELETED\r\n").await;
    }
    for _ in 0..2 {
        let id = c.put_and_reserve(0, 0, 60, "slow").await;
        tokio::time::sleep(Duration::from_millis(250)).await;
        c.mustsend(&format!("delete {}\r\n", id)).await;
        c.ckresp("DELETED\r\n").await;
    }

    c.mustsend("stats-tube default\r\n").await;
    let body = c.read_ok_body().await;

    let ewma_fast = parse_stat_f64(&body, "processing-time-ewma-fast:");
    let ewma_slow = parse_stat_f64(&body, "processing-time-ewma-slow:");
    let ewma_overall = parse_stat_f64(&body, "processing-time-ewma:");
    let samples_fast = parse_stat_f64(&body, "processing-time-samples-fast:") as u64;
    let samples_slow = parse_stat_f64(&body, "processing-time-samples-slow:") as u64;

    assert_eq!(samples_fast, 5);
    assert_eq!(samples_slow, 2);

    // The overall EWMA blends both — it should be between the fast and slow EWMAs
    assert!(
        ewma_overall > ewma_fast && ewma_overall < ewma_slow,
        "overall ewma {:.6} should be between fast {:.6} and slow {:.6}: {}",
        ewma_overall,
        ewma_fast,
        ewma_slow,
        body
    );

    // The split EWMAs should be far apart (orders of magnitude)
    assert!(
        ewma_slow / ewma_fast > 100.0,
        "slow/fast ratio should be large: slow={:.6} fast={:.6}: {}",
        ewma_slow,
        ewma_fast,
        body
    );
}

#[tokio::test]
async fn test_stats_tube_queue_time_fields_present() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    let id = c.put_and_reserve(0, 0, 60, "x").await;
    c.mustsend(&format!("delete {}\r\n", id)).await;
    c.ckresp("DELETED\r\n").await;

    c.mustsend("stats-tube default\r\n").await;
    let body = c.read_ok_body().await;

    for field in &[
        "queue-time-ewma:",
        "queue-time-min:",
        "queue-time-max:",
        "queue-time-samples:",
    ] {
        assert!(
            body.contains(field),
            "{} missing from stats-tube: {}",
            field,
            body
        );
    }
}

#[tokio::test]
async fn test_stats_tube_queue_time_immediate_reserve() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // Put and immediately reserve — queue time should be near zero
    let id = c.put_and_reserve(0, 0, 60, "x").await;
    c.mustsend(&format!("delete {}\r\n", id)).await;
    c.ckresp("DELETED\r\n").await;

    c.mustsend("stats-tube default\r\n").await;
    let body = c.read_ok_body().await;

    let ewma = parse_stat_f64(&body, "queue-time-ewma:");
    let samples = parse_stat_f64(&body, "queue-time-samples:") as u64;

    assert_eq!(samples, 1, "queue-time-samples should be 1: {}", body);
    assert!(
        ewma < 0.1,
        "queue-time-ewma {:.6} should be near zero for immediate reserve: {}",
        ewma,
        body
    );
}

#[tokio::test]
async fn test_stats_tube_queue_time_delayed_reserve() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // Put a job, wait 200ms, then reserve — queue time should reflect the wait
    c.put_job(0, 0, 60, "x").await;
    tokio::time::sleep(Duration::from_millis(200)).await;

    c.mustsend("reserve-with-timeout 0\r\n").await;
    let line = c.readline().await;
    assert!(line.starts_with("RESERVED "), "expected RESERVED: {}", line);
    c.readline().await; // consume body

    c.mustsend("stats-tube default\r\n").await;
    let body = c.read_ok_body().await;

    let ewma = parse_stat_f64(&body, "queue-time-ewma:");
    let samples = parse_stat_f64(&body, "queue-time-samples:") as u64;

    assert_eq!(samples, 1, "queue-time-samples should be 1: {}", body);
    // Queue time should be ~200ms (between 150ms and 400ms with jitter)
    assert!(
        ewma > 0.15 && ewma < 0.4,
        "queue-time-ewma {:.6} should be ~0.2s: {}",
        ewma,
        body
    );
}

/// A put's delay isn't time in the queue, nor is a release's, or the time a
/// worker held the job.
#[tokio::test]
async fn test_stats_tube_time_ready_leaves_out_delays() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    c.put_job(0, 1, 60, "x").await;
    for _ in 0..2 {
        c.mustsend("reserve-with-timeout 5\r\n").await;
        c.ckresp("RESERVED 1 1\r\n").await;
        c.ckresp("x\r\n").await;
        c.mustsend("release 1 0 1\r\n").await;
        c.ckresp("RELEASED\r\n").await;
    }

    c.mustsend("stats-tube default\r\n").await;
    let body = c.read_ok_body().await;
    assert_eq!(parse_stat_f64(&body, "time-ready-samples:"), 2.0, "{body}");
    let sum = parse_stat_f64(&body, "time-ready-sum:");
    assert!(sum < 0.5, "time-ready-sum {sum:.6} includes a delay: {body}");
}

#[tokio::test]
async fn test_stats_tube_queue_time_no_reserves() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // Put a job but don't reserve — queue-time should be zero
    c.put_job(0, 0, 60, "x").await;

    c.mustsend("stats-tube default\r\n").await;
    let body = c.read_ok_body().await;

    assert!(
        body.contains("queue-time-ewma: 0.000000"),
        "queue-time-ewma should be 0 with no reserves: {}",
        body
    );
    assert!(
        body.contains("queue-time-samples: 0"),
        "queue-time-samples should be 0: {}",
        body
    );
}

// ---------------------------------------------------------------------------
// --max-jobs-size memory limit
// ---------------------------------------------------------------------------

/// What a job with no tags is charged, without `-b`.
fn job_cost(body: usize) -> u64 {
    tuber::memory::job_cost(tuber::memory::body_to_store(body, false), None)
}

#[tokio::test]
async fn test_max_jobs_size_rejects_put_over_budget() {
    // Budget for exactly one 100-byte job. A second must get OUT_OF_MEMORY.
    let srv = TestServer::start_with_max_jobs_size(job_cost(100)).await;
    let mut c = srv.connect().await;

    // First put fits.
    c.mustsend("put 0 0 60 100\r\n").await;
    c.mustsend(&format!("{}\r\n", "a".repeat(100))).await;
    c.ckrespsub("INSERTED ").await;

    // Second put is rejected.
    c.mustsend("put 0 0 60 100\r\n").await;
    c.mustsend(&format!("{}\r\n", "b".repeat(100))).await;
    c.ckresp("OUT_OF_MEMORY\r\n").await;

    // Delete the first job, freeing the budget.
    c.mustsend("delete 1\r\n").await;
    c.ckresp("DELETED\r\n").await;

    // Now another put succeeds.
    c.mustsend("put 0 0 60 100\r\n").await;
    c.mustsend(&format!("{}\r\n", "c".repeat(100))).await;
    c.ckrespsub("INSERTED ").await;
}

#[tokio::test]
async fn test_max_jobs_size_allows_reserve_release_at_capacity() {
    // Fill to exactly the limit, then confirm reserve/release/bury/kick/delete
    // never return OUT_OF_MEMORY.
    let srv = TestServer::start_with_max_jobs_size(job_cost(100)).await;
    let mut c = srv.connect().await;

    c.mustsend("put 0 0 60 100\r\n").await;
    c.mustsend(&format!("{}\r\n", "x".repeat(100))).await;
    c.ckrespsub("INSERTED ").await;

    // Reserve at capacity — must succeed.
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckrespsub("RESERVED ").await;
    c.readline().await; // consume body line

    // Release at capacity — must succeed.
    c.mustsend("release 1 0 0\r\n").await;
    c.ckresp("RELEASED\r\n").await;

    // Reserve again.
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckrespsub("RESERVED ").await;
    c.readline().await;

    // Bury at capacity — must succeed.
    c.mustsend("bury 1 0\r\n").await;
    c.ckresp("BURIED\r\n").await;

    // Kick at capacity — must succeed.
    c.mustsend("kick 1\r\n").await;
    c.ckresp("KICKED 1\r\n").await;
}

#[tokio::test]
async fn test_max_jobs_size_stats_fields_present() {
    let srv = TestServer::start_with_max_jobs_size(10_000).await;
    let mut c = srv.connect().await;

    c.mustsend("stats\r\n").await;
    let body = c.read_ok_body().await;

    assert!(
        body.contains("max-jobs-size: 10000"),
        "max-jobs-size missing or wrong: {body}"
    );
    assert!(
        body.contains("current-jobs-size: 0"),
        "current-jobs-size should start at 0: {body}"
    );

    // Put one job, its body small enough to take no more.
    c.put_job(0, 0, 60, "hello").await;
    c.mustsend("stats\r\n").await;
    let body2 = c.read_ok_body().await;
    assert!(
        body2.contains(&format!("current-jobs-size: {}\n", tuber::memory::JOB)),
        "current-jobs-size after one put should be one job's: {body2}"
    );
}

#[tokio::test]
async fn test_max_jobs_size_none_is_unlimited() {
    // A `None` budget means unlimited: stats reports the 0 sentinel and put
    // is never rejected by the memory check. Note this is the *library*
    // default; the CLI defaults --max-jobs-size to 1 GiB and maps an explicit
    // `0` back to None to reach this path.
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    c.mustsend("stats\r\n").await;
    let body = c.read_ok_body().await;
    assert!(
        body.contains("max-jobs-size: 0"),
        "unlimited should show max-jobs-size: 0, got: {body}"
    );

    // 100 puts should all succeed on an unlimited server.
    for i in 0..100 {
        c.put_job(0, 0, 60, &format!("job-{i}")).await;
    }
}

// Regression guard for the process_queue waiter-scan amplification:
// with W parked waiters and N ready jobs sharing a saturated con: key,
// the pre-fix server did O(W × N) heap scans per delete. At W=32 and
// N=2500 that translated to single-digit ops/sec and a multi-minute
// drain; the post-fix server scans each tube once per outer pass and
// finishes in seconds.
#[tokio::test]
async fn test_many_waiters_concurrency_keyed_drain() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    const WORKERS: usize = 32;
    const N_JOBS: usize = 2500;
    const KEYS: usize = 5;
    const TUBE: &str = "many-waiters-con";

    let server = TestServer::start().await;
    let port = server.port;

    // Putter: insert all jobs across KEYS con-keys (limit 1 each).
    let mut putter = server.connect().await;
    putter.mustsend(&format!("use {}\r\n", TUBE)).await;
    putter.ckrespsub(&format!("USING {}", TUBE)).await;
    for i in 0..N_JOBS {
        let body = format!("j{i}");
        let cmd = format!(
            "put 0 0 60 {} con:k{}:1\r\n",
            body.len(),
            i % KEYS
        );
        putter.mustsend(&cmd).await;
        putter.mustsend(&format!("{}\r\n", body)).await;
        putter.ckrespsub("INSERTED ").await;
    }

    let consumed = Arc::new(AtomicUsize::new(0));
    let mut handles = Vec::with_capacity(WORKERS);

    for _ in 0..WORKERS {
        let consumed = consumed.clone();
        handles.push(tokio::spawn(async move {
            let stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
            stream.set_nodelay(true).unwrap();
            let (reader, writer) = stream.into_split();
            let mut conn = TestConn {
                reader: BufReader::new(reader),
                writer,
            };

            conn.mustsend(&format!("watch {}\r\n", TUBE)).await;
            conn.readline().await;
            conn.mustsend("ignore default\r\n").await;
            conn.readline().await;

            loop {
                conn.mustsend("reserve-with-timeout 1\r\n").await;
                let line = conn.readline().await;
                if line.starts_with("TIMED_OUT") || line.starts_with("DEADLINE_SOON") {
                    break;
                }
                assert!(line.starts_with("RESERVED "), "{:?}", line);
                let parts: Vec<&str> = line.split_whitespace().collect();
                let id: u64 = parts[1].parse().unwrap();
                let body_len: usize = parts[2].parse().unwrap();
                let mut body_buf = vec![0u8; body_len + 2];
                conn.reader.read_exact(&mut body_buf).await.unwrap();

                conn.mustsend(&format!("delete {}\r\n", id)).await;
                let line = conn.readline().await;
                assert!(line.starts_with("DELETED"), "{:?}", line);
                consumed.fetch_add(1, Ordering::Relaxed);
            }
        }));
    }

    let start = std::time::Instant::now();
    let drain = async {
        for h in handles {
            h.await.unwrap();
        }
    };
    tokio::time::timeout(Duration::from_secs(30), drain)
        .await
        .expect("drain did not complete within 30s — process_queue scan amplification");
    let elapsed = start.elapsed();

    assert_eq!(
        consumed.load(Ordering::Relaxed),
        N_JOBS,
        "expected to drain {} jobs",
        N_JOBS
    );
    assert!(
        elapsed < Duration::from_secs(30),
        "drain took {:?}, expected under 30s",
        elapsed
    );
}

// --- metrics endpoint ---

/// /metrics must emit valid Prometheus text exposition. Regression test:
/// the tuber_info line emitted `version=tuber 0.7.1` (unquoted label
/// value with a space), which makes Prometheus reject the whole scrape.
#[tokio::test]
async fn test_metrics_exposition_format() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // Some activity so global and per-tube series have data
    c.mustsend("use mtube\r\n").await;
    c.ckresp("USING mtube\r\n").await;
    c.mustsend("put 0 0 60 3 idp:k\r\n").await;
    c.mustsend("abc\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;
    c.mustsend("put 0 0 60 3 idp:k\r\n").await;
    c.mustsend("abc\r\n").await;
    c.ckresp("INSERTED 1 READY\r\n").await;

    // Metrics server on an ephemeral port, pointed at the queue
    let ml = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mport = ml.local_addr().unwrap().port();
    let baddr = format!("127.0.0.1:{}", srv.port);
    tokio::spawn(async move {
        tuber::metrics::serve_with_listener(ml, baddr).await.ok();
    });

    let mut s = TcpStream::connect(("127.0.0.1", mport)).await.unwrap();
    s.write_all(b"GET /metrics HTTP/1.1\r\nHost: t\r\n\r\n")
        .await
        .unwrap();
    let mut resp = Vec::new();
    s.read_to_end(&mut resp).await.unwrap();
    let resp = String::from_utf8(resp).unwrap();

    assert!(
        resp.starts_with("HTTP/1.1 200 OK"),
        "got: {}",
        resp.lines().next().unwrap_or("")
    );
    let body = resp.split_once("\r\n\r\n").expect("no HTTP body").1;

    // Walk a label set (`k="v",k="v"`) and panic on anything that isn't
    // a quoted, escaped label value.
    fn assert_valid_labels(labels: &str, line: &str) {
        let mut chars = labels.chars();
        loop {
            let mut saw_key = false;
            loop {
                match chars.next() {
                    Some('=') => break,
                    Some(ch) if ch.is_ascii_alphanumeric() || ch == '_' => saw_key = true,
                    other => panic!("bad label key char {other:?} in: {line}"),
                }
            }
            assert!(saw_key, "empty label key in: {line}");
            assert_eq!(chars.next(), Some('"'), "unquoted label value in: {line}");
            loop {
                match chars.next() {
                    Some('\\') => {
                        chars.next();
                    }
                    Some('"') => break,
                    Some(_) => {}
                    None => panic!("unterminated label value in: {line}"),
                }
            }
            match chars.next() {
                Some(',') => continue,
                None => break,
                Some(ch) => panic!("unexpected {ch:?} after label value in: {line}"),
            }
        }
    }

    for line in body.lines() {
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let (series, value) = line
            .rsplit_once(' ')
            .unwrap_or_else(|| panic!("bad sample line: {line}"));
        assert!(
            value.parse::<f64>().is_ok(),
            "non-numeric sample value in: {line}"
        );
        if let Some((name, rest)) = series.split_once('{') {
            assert!(
                !name.is_empty()
                    && name
                        .chars()
                        .all(|ch| ch.is_ascii_alphanumeric() || ch == '_' || ch == ':'),
                "bad metric name in: {line}"
            );
            let labels = rest
                .strip_suffix('}')
                .unwrap_or_else(|| panic!("unclosed label set in: {line}"));
            assert_valid_labels(labels, line);
        }
    }

    // The specific lines that were broken / matter most
    let info = body
        .lines()
        .find(|l| l.starts_with("tuber_info{"))
        .expect("tuber_info missing");
    assert!(
        info.contains("version=\"tuber "),
        "version label must be quoted: {info}"
    );
    assert!(
        body.contains("tuber_tube_ready_jobs{tube=\"mtube\"} 1"),
        "per-tube gauge missing: {body}"
    );
    for series in [
        "tuber_tube_longest_time_ready_seconds{tube=\"mtube\"} ",
        "tuber_tube_longest_time_reserved_seconds{tube=\"mtube\"} 0",
        "# TYPE tuber_tube_short_of_workers_seconds_total counter",
        "tuber_tube_short_of_workers_seconds_total{tube=\"mtube\"} ",
        "# TYPE tuber_tube_time_ready_seconds histogram",
        "tuber_tube_time_ready_seconds_bucket{tube=\"mtube\",le=\"0.001\"} 0\n",
        "tuber_tube_time_ready_seconds_bucket{tube=\"mtube\",le=\"86400\"} 0\n",
        "tuber_tube_time_ready_seconds_bucket{tube=\"mtube\",le=\"+Inf\"} 0\n",
        "tuber_tube_time_reserved_seconds_sum{tube=\"mtube\"} 0.000000\n",
        "tuber_tube_time_reserved_seconds_count{tube=\"mtube\"} 0\n",
        "tuber_tube_deduped_total{tube=\"mtube\",state=\"ready\"} 1",
        "tuber_tube_deduped_total{tube=\"mtube\",state=\"buried\"} 0",
    ] {
        assert!(body.contains(series), "missing {series}: {body}");
    }
    // Left to stats-tube.
    assert!(!body.contains("tuber_tube_time_total"), "{body}");
    assert!(body.contains("tuber_jobs_ready 1"), "global gauge missing");
}

// ---------------------------------------------------------------------------
// Regression: `put` with a bad extension tag must not desync the protocol.
//
// `parse_put` validates the idp:/grp:/aft:/con: tags *after* it has parsed the
// declared <bytes>. On BAD_FORMAT the server must still drain the inbound body,
// otherwise the client's payload is read as commands — a request-smuggling bug
// (review item #2). These tests assert the body is consumed instead.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_put_bad_tag_does_not_smuggle_command() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // A real, ready job we will try to destroy via a smuggled command.
    let id = c.put_job(0, 0, 100, "keep-me").await;
    assert_eq!(id, 1);

    // A put with an invalid extension tag. Its body is exactly `delete 1` (8
    // bytes); if the body isn't drained, the server reads `delete 1\r\n` as a
    // command and destroys job 1.
    let smuggled = b"delete 1";
    c.mustsend(&format!("put 0 0 100 {} bogus:tag\r\n", smuggled.len()))
        .await;
    c.mustsend_bytes(smuggled).await;
    c.mustsend("\r\n").await;
    c.ckresp("BAD_FORMAT\r\n").await;

    // Job 1 must still exist. On the buggy server the next line read here is
    // `DELETED\r\n` (the response to the smuggled delete), not `FOUND ...`.
    c.mustsend("peek 1\r\n").await;
    c.ckresp("FOUND 1 7\r\n").await;
    c.ckresp("keep-me\r\n").await;
}

/// A tag given twice is refused like any bad tag, its body taken with it.
#[tokio::test]
async fn test_put_repeated_tag_is_refused() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    let id = c.put_job(0, 0, 100, "keep-me").await;
    assert_eq!(id, 1);

    c.mustsend("put 0 0 100 8 con:a con:b\r\ndelete 1\r\n").await;
    c.ckresp("BAD_FORMAT\r\n").await;
    c.mustsend("peek 1\r\n").await;
    c.ckresp("FOUND 1 7\r\n").await;
    c.ckresp("keep-me\r\n").await;
}

/// `list-groups` and `stats-idp` over the wire.
#[tokio::test]
async fn test_list_groups_and_stats_idp() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.mustsend("list-groups\r\n").await;
    assert_eq!(c.read_ok_body().await.trim_end(), "---");
    c.mustsend("stats-idp default k\r\n").await;
    c.ckresp("NOT_FOUND\r\n").await;

    c.mustsend("put 0 0 60 1 grp:batch idp:k\r\na\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;
    c.mustsend("list-groups\r\n").await;
    assert_eq!(c.read_ok_body().await.trim_end(), "---\n- batch");
    c.mustsend("stats-idp default k\r\n").await;
    let body = c.read_ok_body().await;
    assert!(body.contains("\nid: 1\nstate: ready\n"), "{body:?}");
}

#[tokio::test]
async fn test_put_bad_tag_body_never_executed_fuzz() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // Sentinel job: every iteration confirms it still exists, proving no body
    // content was ever interpreted as a command.
    let id = c.put_job(0, 0, 1000, "sentinel").await;
    assert_eq!(id, 1);

    // Adversarial fragments a desynced parser would happily execute.
    let fragments: [&[u8]; 7] = [
        b"delete 1\r\n",
        b"flush-tube default\r\n",
        b"drain\r\n",
        b"quit\r\n",
        b"put 0 0 10 3\r\nXXX\r\n",
        b"\r\n",
        b"reserve\r\n",
    ];

    // Deterministic xorshift64 PRNG (no external crate, reproducible).
    let mut rng: u64 = 0x9E3779B97F4A7C15;
    let next = |rng: &mut u64| -> u64 {
        let mut x = *rng;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        *rng = x;
        x
    };

    for iter in 0..200u32 {
        // Build a random body: a mix of dangerous fragments, raw bytes
        // (including CR/LF and NUL), of a random total length up to ~300.
        let target = (next(&mut rng) % 300) as usize;
        let mut body: Vec<u8> = Vec::with_capacity(target + 16);
        while body.len() < target {
            match next(&mut rng) % 4 {
                0 => {
                    let f = fragments[(next(&mut rng) as usize) % fragments.len()];
                    body.extend_from_slice(f);
                }
                _ => body.push((next(&mut rng) & 0xff) as u8),
            }
        }

        // Vary which invalid tag we use so we exercise each tag branch.
        let bad_tag = match iter % 5 {
            0 => "bogus:tag", // unknown tag prefix
            1 => "idp:",      // empty key
            2 => "idp:-bad",  // invalid key (leading '-')
            3 => "con:api:0", // zero concurrency limit
            _ => "grp:",      // empty key
        };

        c.mustsend(&format!("put 0 0 100 {} {}\r\n", body.len(), bad_tag))
            .await;
        c.mustsend_bytes(&body).await;
        c.mustsend("\r\n").await;
        c.ckresp("BAD_FORMAT\r\n").await;

        // The connection must still be in sync: the sentinel is intact and
        // peekable. A desync surfaces here as a wrong response or a timeout.
        c.mustsend("peek 1\r\n").await;
        c.ckrespsub("FOUND 1 8").await; // "sentinel" is 8 bytes
        c.ckresp("sentinel\r\n").await;
    }
}

// Regression tests for the server/protocol review findings.

/// flush-tube must also remove `aft:`-held jobs. They live only in the group's
/// waiting list (not the ready/delay/buried heaps), so a naive flush left them
/// behind — and completing the group afterwards promoted the survivor straight
/// back into the "flushed" tube.
#[tokio::test]
async fn test_flush_tube_removes_held_after_job() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // One group child (ready) and one after-job held on that group.
    c.mustsend("put 0 0 60 1 grp:batch\r\n").await;
    c.mustsend("a\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    c.mustsend("put 0 0 60 1 aft:batch\r\n").await;
    c.mustsend("z\r\n").await;
    c.ckresp("INSERTED 2\r\n").await;

    // Both the ready child and the held after-job must be flushed.
    c.mustsend("flush-tube default\r\n").await;
    c.ckresp("FLUSHED 2\r\n").await;

    // Nothing may be resurrected: completing the (now empty) group must not
    // promote a held job back into the tube.
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("TIMED_OUT\r\n").await;
}

/// A non-UTF-8 command line must be answered with UNKNOWN_COMMAND and keep the
/// connection alive, not silently drop it (byte-oriented beanstalkd responds).
#[tokio::test]
async fn test_non_utf8_command_is_unknown_command() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    c.mustsend_bytes(b"\xff\xfe\r\n").await;
    c.ckresp("UNKNOWN_COMMAND\r\n").await;

    // Connection survives: a valid command still works.
    c.mustsend("use default\r\n").await;
    c.ckresp("USING default\r\n").await;
}

/// A `con:` limit registered by a job that is deleted before it is ever
/// reserved must not leak. Previously the eager put-time registration left a
/// stale (and, via `.max`, higher) limit behind, letting later same-key jobs
/// run wider than their own declared limit.
#[tokio::test]
async fn test_concurrency_limit_not_leaked_by_unreserved_delete() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // A high-limit job for key "shared" that is never reserved, just deleted.
    c.mustsend("put 0 0 60 1 con:shared:5\r\n").await;
    c.mustsend("a\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;
    c.mustsend("delete 1\r\n").await;
    c.ckresp("DELETED\r\n").await;

    // Two default-limit (1) jobs on the same key.
    c.mustsend("put 0 0 60 1 con:shared\r\n").await;
    c.mustsend("b\r\n").await;
    c.ckresp("INSERTED 2\r\n").await;
    c.mustsend("put 0 0 60 1 con:shared\r\n").await;
    c.mustsend("c\r\n").await;
    c.ckresp("INSERTED 3\r\n").await;

    // Reserve one — it holds the single slot for "shared".
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 2 1\r\n").await;
    c.ckresp("b\r\n").await;

    // The second must be concurrency-blocked (limit 1), not widened to the
    // leaked limit of 5.
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("TIMED_OUT\r\n").await;
}

/// An idempotent re-put that upgrades priority across the urgent threshold must
/// only bump `current-jobs-urgent` when the job is Ready. Upgrading a Reserved
/// job used to inflate the counter (and double-count once it became ready).
#[tokio::test]
async fn test_urgent_ct_stable_on_reserved_reput_upgrade() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // Non-urgent job (pri 2000 >= 1024) with an idempotency key.
    c.mustsend("put 2000 0 60 1 idp:k1\r\n").await;
    c.mustsend("a\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    // Reserve it, so the re-put upgrades a *Reserved* (non-Ready) job.
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 1 1\r\n").await;
    c.ckresp("a\r\n").await;

    // Re-put with urgent priority (0 < 1024): dedups to the reserved job and
    // upgrades its priority.
    c.mustsend("put 0 0 60 1 idp:k1\r\n").await;
    c.mustsend("b\r\n").await;
    c.ckresp("INSERTED 1 RESERVED 0\r\n").await;

    // The reserved job is not Ready, so it must not count as urgent.
    c.mustsend("stats-tube default\r\n").await;
    let body = c.read_ok_body().await;
    assert!(
        body.contains("current-jobs-urgent: 0"),
        "reserved job must not be counted urgent, got:\n{body}"
    );
}

// --- TuberClient::touch_all (library client, not raw protocol) ---

/// The `touch_all` client method parses `TOUCHED_ALL <n>` into a count. Covered
/// here rather than via `cmd_work`, whose worker holds exactly one job at a time
/// and is correctly served by `touch <id>` (which can report a *lost*
/// reservation; `touch-all` would just return 0).
#[tokio::test]
async fn test_client_touch_all_returns_held_count() {
    use tuber::client::TuberClient;

    let srv = TestServer::start().await;
    let addr = format!("127.0.0.1:{}", srv.port);
    let mut client = TuberClient::connect(&addr).await.unwrap();

    // Nothing held yet.
    assert_eq!(client.touch_all().await.unwrap(), 0);

    for _ in 0..3 {
        client
            .put(0, 0, 60, b"j", None, None, None, None)
            .await
            .unwrap();
    }
    let batch = client.reserve_batch(3).await.unwrap();
    assert_eq!(batch.len(), 3);

    assert_eq!(client.touch_all().await.unwrap(), 3);

    // Returning one job drops it out of the heartbeat set.
    client.delete(batch[0].0).await.unwrap();
    assert_eq!(client.touch_all().await.unwrap(), 2);
}

// ---------------------------------------------------------------------------
// put-batch
// ---------------------------------------------------------------------------

/// A `put-batch` command: its line and frame, from (job line, body) pairs.
fn put_batch_cmd(jobs: &[(&str, &[u8])]) -> Vec<u8> {
    let mut frame = Vec::new();
    for (line, body) in jobs {
        frame.extend_from_slice(line.as_bytes());
        frame.extend_from_slice(b"\r\n");
        frame.extend_from_slice(body);
        frame.extend_from_slice(b"\r\n");
    }
    let mut cmd = format!("put-batch {} {}\r\n", jobs.len(), frame.len()).into_bytes();
    cmd.extend_from_slice(&frame);
    cmd
}

#[tokio::test]
async fn test_put_batch_basic() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.mustsend("use batch\r\n").await;
    c.ckresp("USING batch\r\n").await;
    c.mustsend_bytes(&put_batch_cmd(&[
        ("0 0 60 5", b"hello"),
        ("0 0 60 0 idp:k", b""),
        ("0 0 60 3 idp:k", b"dup"),
        ("0 0 60 9", b"a\r\nb\r\nc\r\n"),
    ]))
    .await;
    c.ckresp("INSERTED_BATCH 4\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;
    c.ckresp("INSERTED 2\r\n").await;
    c.ckresp("INSERTED 2 READY\r\n").await;
    c.ckresp("INSERTED 3\r\n").await;

    c.mustsend("watch batch\r\nreserve-batch 10\r\n").await;
    c.ckresp("WATCHING 2\r\n").await;
    let jobs = c.read_reserve_batch().await;
    let got: Vec<(u64, &str)> = jobs.iter().map(|(id, b)| (*id, b.as_str())).collect();
    assert_eq!(got, [(1, "hello"), (2, ""), (3, "a\r\nb\r\nc\r\n")]);
}

/// A refused frame is consumed whole, nothing is put, and the connection
/// carries on: a body that reads as a command never runs as one.
#[tokio::test]
async fn test_put_batch_refused_frame_keeps_the_connection() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    let id = c.put_job(0, 0, 60, "keep").await;
    let injected = format!("x\r\ndelete {id}\r\n");
    let cases: Vec<(Vec<u8>, &str)> = vec![
        // A bad job line after a good one.
        (
            put_batch_cmd(&[("0 0 60 1", b"a"), ("0 0 60 x", b"b")]),
            "BAD_FORMAT\r\n",
        ),
        // A body shorter than it says, its excess a command: bytes left
        // over in the frame, or the CRLF not where the length puts it.
        (
            put_batch_cmd(&[("0 0 60 1", injected.as_bytes())]),
            "BAD_FORMAT\r\n",
        ),
        (
            put_batch_cmd(&[("0 0 60 1", format!("y{injected}").as_bytes())]),
            "EXPECTED_CRLF\r\n",
        ),
        // A job in its own aft: group.
        (
            put_batch_cmd(&[("0 0 60 1 grp:g aft:g", b"a")]),
            "BAD_FORMAT CYCLE\r\n",
        ),
        // Over --max-job-size (65535 here).
        (
            put_batch_cmd(&[("0 0 60 65536", &vec![b'x'; 65536])]),
            "JOB_TOO_BIG\r\n",
        ),
    ];
    for (cmd, want) in cases {
        c.mustsend_bytes(&cmd).await;
        c.ckresp(want).await;
    }
    // A count the frame doesn't hold, and a count out of range: the frame
    // is still drained.
    let mut short = put_batch_cmd(&[("0 0 60 1", b"a")]);
    short[10] = b'2'; // "put-batch 1 ..." -> "put-batch 2 ..."
    c.mustsend_bytes(&short).await;
    c.ckresp("BAD_FORMAT\r\n").await;
    let frame = injected.replace('x', "0 0 60 0\r\n");
    c.mustsend(&format!("put-batch 0 {}\r\n{frame}", frame.len()))
        .await;
    c.ckresp("BAD_FORMAT\r\n").await;
    c.mustsend(&format!("put-batch 1001 {}\r\n{frame}", frame.len()))
        .await;
    c.ckresp("BAD_FORMAT\r\n").await;

    // Still in step, and nothing was put or deleted.
    c.mustsend("stats-job 1\r\n").await;
    assert!(c.read_ok_body().await.contains("state: ready"));
    c.mustsend("stats-tube default\r\n").await;
    assert!(c.read_ok_body().await.contains("total-jobs: 1\n"));
}

/// A put-batch line with no frame length gives no way to find the next
/// command, so the connection closes rather than read the frame as commands.
#[tokio::test]
async fn test_put_batch_without_a_frame_length_closes() {
    let srv = TestServer::start().await;
    for line in ["put-batch 2\r\n", "put-batch\r\n", "put-batch 2 x\r\n"] {
        let mut c = srv.connect().await;
        c.mustsend(line).await;
        c.ckresp("BAD_FORMAT\r\n").await;
        c.expect_closed(Duration::from_secs(2)).await;
    }
}

/// A put-batch line with a tab after the verb, rather than a space, is
/// refused, but its frame is still drained, as a `put` line's body is; with
/// a NUL there it gives no frame length, so the connection closes. Either
/// way the frame never runs as commands.
#[tokio::test]
async fn test_put_batch_line_not_split_by_a_space() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    let id = c.put_job(0, 0, 60, "keep").await;
    let frame = format!("0 0 60 10\r\ndelete {id}\r\n");

    c.mustsend(&format!("put-batch\t1 {}\r\n{frame}", frame.len()))
        .await;
    c.ckresp("UNKNOWN_COMMAND\r\n").await;
    c.mustsend("stats-job 1\r\n").await;
    assert!(c.read_ok_body().await.contains("state: ready"));

    let mut c = srv.connect().await;
    c.mustsend(&format!("put-batch\x001 {}\r\n{frame}", frame.len()))
        .await;
    c.ckresp("BAD_FORMAT\r\n").await;
    c.expect_closed(Duration::from_secs(2)).await;

    let mut c = srv.connect().await;
    c.mustsend("stats-job 1\r\n").await;
    assert!(c.read_ok_body().await.contains("state: ready"));
}

/// A frame larger than the buffer's first chunk, arriving in pieces that
/// don't line up with the buffer's growth, comes through intact.
#[tokio::test]
async fn test_put_batch_frame_arriving_in_pieces() {
    let srv = TestServer::start_with_max_job_size(1024 * 1024).await;
    let mut c = srv.connect().await;
    let bodies: Vec<String> = [100_000, 300_000, 50_000]
        .iter()
        .enumerate()
        .map(|(i, &len)| {
            let pattern = format!("{i}abcdefghijklmnopqrstuvwxyz");
            pattern.chars().cycle().take(len).collect()
        })
        .collect();
    let lines: Vec<String> = bodies
        .iter()
        .map(|b| format!("0 0 60 {}", b.len()))
        .collect();
    let jobs: Vec<(&str, &[u8])> = lines
        .iter()
        .zip(&bodies)
        .map(|(l, b)| (l.as_str(), b.as_bytes()))
        .collect();
    let cmd = put_batch_cmd(&jobs);
    for piece in cmd.chunks(70_001) {
        c.mustsend_bytes(piece).await;
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    c.ckresp("INSERTED_BATCH 3\r\n").await;
    for id in 1..=3 {
        c.ckresp(&format!("INSERTED {id}\r\n")).await;
    }
    c.mustsend("reserve-batch 3\r\n").await;
    let got: Vec<String> = c
        .read_reserve_batch()
        .await
        .into_iter()
        .map(|(_, b)| b)
        .collect();
    assert!(got == bodies, "bodies differ");
}

/// A frame over the limit is answered JOB_TOO_BIG and drained unread.
#[tokio::test]
async fn test_put_batch_frame_over_the_limit() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    let bytes = 16 * 1024 * 1024 + 1;
    c.mustsend(&format!("put-batch 1 {bytes}\r\n")).await;
    let filler = vec![b'x'; bytes];
    let (mut reader, mut writer) = (c.reader, c.writer);
    let send = tokio::spawn(async move {
        writer.write_all(&filler).await.unwrap();
        writer.write_all(b"list-tube-used\r\n").await.unwrap();
        writer
    });
    let mut line = String::new();
    reader.read_line(&mut line).await.unwrap();
    assert_eq!(line, "JOB_TOO_BIG\r\n");
    line.clear();
    reader.read_line(&mut line).await.unwrap();
    assert_eq!(line, "USING default\r\n");
    send.await.unwrap();
}

#[tokio::test]
async fn test_stats_reports_the_batch_limits() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.mustsend("stats\r\n").await;
    let body = c.read_ok_body().await;
    for field in [
        "max-put-batch: 1000\n",
        "max-put-batch-bytes: 16777216\n",
        "max-reserve-batch: 1000\n",
        "max-reserve-batch-bytes: 16777216\n",
        "max-delete-batch: 1000\n",
    ] {
        assert!(body.contains(field), "{field:?} not in {body}");
    }
}

/// Each batch command counts once in its own `cmd-*-batch`, and its jobs
/// count as the single commands they stand in for: each job a `put-batch`
/// tried, each job a `reserve-batch` handed over (a parked one too), and
/// each id a `delete-batch` named.
#[tokio::test]
async fn test_stats_counts_batches_and_their_jobs() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    // 26 bytes: two jobs, each "0 0 60 1\r\n" and a one-byte body and CRLF.
    c.mustsend("put-batch 2 26\r\n0 0 60 1\r\na\r\n0 0 60 1\r\nb\r\n")
        .await;
    c.ckresp("INSERTED_BATCH 2\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;
    c.ckresp("INSERTED 2\r\n").await;
    c.mustsend("put 0 0 60 1\r\nc\r\n").await;
    c.ckresp("INSERTED 3\r\n").await;

    c.mustsend("reserve-batch 10\r\n").await;
    c.ckresp("RESERVED_BATCH 3\r\n").await;
    for (id, body) in [(1, "a"), (2, "b"), (3, "c")] {
        c.ckresp(&format!("RESERVED {id} 1\r\n")).await;
        c.ckresp(&format!("{body}\r\n")).await;
    }
    c.mustsend("reserve-batch 10\r\n").await;
    c.ckresp("RESERVED_BATCH 0\r\n").await;

    // A parked batch, served by the next put-batch whether it parks first or
    // not: the batch is served once all of it is in.
    let mut worker = srv.connect().await;
    worker.mustsend("reserve-batch 10 5\r\n").await;
    c.mustsend("put-batch 2 26\r\n0 0 60 1\r\nd\r\n0 0 60 1\r\ne\r\n")
        .await;
    c.ckresp("INSERTED_BATCH 2\r\n").await;
    c.ckresp("INSERTED 4\r\n").await;
    c.ckresp("INSERTED 5\r\n").await;
    worker.ckresp("RESERVED_BATCH 2\r\n").await;
    for (id, body) in [(4, "d"), (5, "e")] {
        worker.ckresp(&format!("RESERVED {id} 1\r\n")).await;
        worker.ckresp(&format!("{body}\r\n")).await;
    }

    c.mustsend("delete-batch 1 2 3 99\r\n").await;
    c.ckresp("DELETED_BATCH 3 1\r\n").await;

    c.mustsend("stats\r\n").await;
    let body = c.read_ok_body().await;
    for field in [
        "\ncmd-put: 5\n",
        "\ncmd-put-batch: 2\n",
        "\ncmd-reserve: 5\n",
        "\ncmd-reserve-batch: 3\n",
        "\ncmd-delete: 4\n",
        "\ncmd-delete-batch: 1\n",
    ] {
        assert!(body.contains(field), "{field:?} not in {body}");
    }
}

/// With a job size over 16 MiB, the byte limits rise to fit one such job.
#[tokio::test]
async fn test_batch_byte_limits_follow_a_large_max_job_size() {
    let srv = TestServer::start_with_max_job_size(32 * 1024 * 1024).await;
    let mut c = srv.connect().await;
    c.mustsend("stats\r\n").await;
    let body = c.read_ok_body().await;
    for field in ["max-put-batch-bytes", "max-reserve-batch-bytes"] {
        let line = format!("\n{field}: {}\n", 32 * 1024 * 1024 + 1536);
        assert!(body.contains(&line), "{line:?} not in {body}");
    }
}
