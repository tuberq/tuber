mod common;

use std::path::{Path, PathBuf};
use std::process::Stdio;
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
    wal_dir: PathBuf,
}

impl TestServer {
    async fn start_with_wal(dir: &Path) -> Self {
        Self::start_with_wal_and_max_job_size(dir, 65535).await
    }

    async fn start_with_wal_and_max_job_size(dir: &Path, max_job_size: u32) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let wal_dir = dir.to_path_buf();
        let wal_dir_clone = wal_dir.clone();

        let handle = tokio::spawn(async move {
            tuber::server::run_with_listener(
                listener,
                max_job_size,
                Some(wal_dir_clone.as_path()),
                None,
            )
            .await
            .ok();
        });

        // Give the server a moment to start
        tokio::time::sleep(Duration::from_millis(50)).await;

        TestServer {
            port,
            handle,
            wal_dir,
        }
    }

    /// Start with an explicit `--max-storage-bytes` budget. Used to
    /// exercise the disk-budget enforcement (`OUT_OF_STORAGE`).
    async fn start_with_wal_and_storage_budget(dir: &Path, max_storage_bytes: u64) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let wal_dir = dir.to_path_buf();
        let wal_dir_clone = wal_dir.clone();

        let handle = tokio::spawn(async move {
            tuber::server::run_with_listener_limited(
                listener,
                65535,
                None,
                Some(max_storage_bytes),
                Some(wal_dir_clone.as_path()),
                true, // migrate legacy WALs in tests by default
                None,
            )
            .await
            .ok();
        });

        // Give the server a moment to start
        tokio::time::sleep(Duration::from_millis(50)).await;

        TestServer {
            port,
            handle,
            wal_dir,
        }
    }

    /// Start with an explicit `max_jobs_size` budget.
    async fn try_start_with_wal_and_max_jobs_size(
        dir: &Path,
        max_jobs_size: u64,
    ) -> Result<Self, std::io::Error> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let wal_dir = dir.to_path_buf();
        let wal_dir_clone = wal_dir.clone();

        // Startup error (e.g. replay over budget) is delivered via the oneshot;
        // the spawned task reports it before we even try to connect.
        let (err_tx, err_rx) = tokio::sync::oneshot::channel();
        let handle = tokio::spawn(async move {
            let result = tuber::server::run_with_listener_limited(
                listener,
                65535,
                Some(max_jobs_size),
                Some(1024 * 1024 * 1024), // generous default budget; this test exercises max_jobs_size, not storage
                Some(wal_dir_clone.as_path()),
                true, // tests can carry pre-v5 fixtures; allow migration
                None,
            )
            .await;
            let _ = err_tx.send(result);
        });

        // Give the server a moment to either come up or fail replay.
        tokio::time::sleep(Duration::from_millis(100)).await;

        // If the task has already finished with an error, surface it.
        if handle.is_finished() {
            match err_rx.await {
                Ok(Err(e)) => return Err(e),
                Ok(Ok(())) => {}
                Err(_) => {}
            }
        }

        Ok(TestServer {
            port,
            handle,
            wal_dir,
        })
    }

    /// Start with `--sync-interval 0` (strictest durability). Used by the
    /// group-commit throughput test — verifies batching keeps the ceiling
    /// well above the per-put-fsync floor.
    async fn start_with_wal_sync_zero(dir: &Path) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let wal_dir = dir.to_path_buf();
        let wal_dir_clone = wal_dir.clone();

        let handle = tokio::spawn(async move {
            tuber::server::run_with_listener_sync_zero(listener, 65535, wal_dir_clone.as_path())
                .await
                .ok();
        });

        tokio::time::sleep(Duration::from_millis(50)).await;

        TestServer {
            port,
            handle,
            wal_dir,
        }
    }

    /// Try to start with a specific `migrate_wal` setting, surfacing the
    /// startup error if any. Used by the legacy-WAL refusal tests.
    async fn try_start_with_migrate_wal(
        dir: &Path,
        migrate_wal: bool,
    ) -> Result<Self, std::io::Error> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let wal_dir = dir.to_path_buf();
        let wal_dir_clone = wal_dir.clone();

        let (err_tx, err_rx) = tokio::sync::oneshot::channel();
        let handle = tokio::spawn(async move {
            let result = tuber::server::run_with_listener_limited(
                listener,
                65535,
                None,
                Some(1024 * 1024 * 1024), // generous default budget; legacy-WAL tests don't exercise storage
                Some(wal_dir_clone.as_path()),
                migrate_wal,
                None,
            )
            .await;
            let _ = err_tx.send(result);
        });

        tokio::time::sleep(Duration::from_millis(100)).await;

        if handle.is_finished() {
            match err_rx.await {
                Ok(Err(e)) => return Err(e),
                Ok(Ok(())) => {}
                Err(_) => {}
            }
        }

        Ok(TestServer {
            port,
            handle,
            wal_dir,
        })
    }

    async fn connect(&self) -> TestConn {
        // Retry connection a few times (server may still be starting)
        let mut last_err = None;
        for _ in 0..20 {
            match TcpStream::connect(("127.0.0.1", self.port)).await {
                Ok(stream) => {
                    stream.set_nodelay(true).unwrap();
                    let (reader, writer) = stream.into_split();
                    return TestConn {
                        reader: BufReader::new(reader),
                        writer,
                    };
                }
                Err(e) => {
                    last_err = Some(e);
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
        }
        panic!("could not connect after retries: {:?}", last_err);
    }

    fn shutdown(self) -> PathBuf {
        self.handle.abort();
        self.wal_dir.clone()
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
    async fn to(port: u16) -> Self {
        let stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        let (read_half, writer) = stream.into_split();
        TestConn {
            reader: BufReader::new(read_half),
            writer,
        }
    }

    async fn mustsend(&mut self, s: &str) {
        self.writer.write_all(s.as_bytes()).await.unwrap();
    }

    async fn ckresp(&mut self, expected: &str) {
        let line = self.readline().await;
        assert_eq!(expected, line, "expected {:?}, got {:?}", expected, line);
    }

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

    async fn read_ok_body(&mut self) -> String {
        let header = self.readline().await;
        assert!(header.starts_with("OK "), "expected OK, got {:?}", header);
        let len: usize = header
            .trim_end()
            .strip_prefix("OK ")
            .unwrap()
            .parse()
            .unwrap();
        let mut body_buf = vec![0u8; len + 2];
        tokio::time::timeout(
            Duration::from_secs(5),
            self.reader.read_exact(&mut body_buf),
        )
        .await
        .expect("read_ok_body timed out")
        .unwrap();
        String::from_utf8_lossy(&body_buf[..len]).to_string()
    }
}

// ---------------------------------------------------------------------------
// WAL integration tests
// ---------------------------------------------------------------------------

/// Test 1: Basic put, restart, peek finds job, delete works
#[tokio::test]
async fn test_binlog_basic() {
    let dir = tempfile::tempdir().unwrap();

    // Start server, put a job
    let srv = TestServer::start_with_wal(dir.path()).await;
    let mut c = srv.connect().await;

    c.mustsend("put 10 0 60 5\r\n").await;
    c.mustsend("hello\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    // Shutdown
    drop(c);
    let wal_dir = srv.shutdown();

    // Wait for shutdown
    tokio::time::sleep(Duration::from_millis(200)).await;

    // Restart
    let srv2 = TestServer::start_with_wal(&wal_dir).await;
    let mut c2 = srv2.connect().await;

    // Job should still exist
    c2.mustsend("peek 1\r\n").await;
    c2.ckresp("FOUND 1 5\r\n").await;
    c2.ckresp("hello\r\n").await;

    // Delete should work
    c2.mustsend("delete 1\r\n").await;
    c2.ckresp("DELETED\r\n").await;

    // After delete, peek should not find it
    c2.mustsend("peek 1\r\n").await;
    c2.ckresp("NOT_FOUND\r\n").await;
}

/// Test 2: Put, reserve, bury, restart, peek-buried finds it
#[tokio::test]
async fn test_binlog_bury() {
    let dir = tempfile::tempdir().unwrap();

    let srv = TestServer::start_with_wal(dir.path()).await;
    let mut c = srv.connect().await;

    c.mustsend("put 10 0 60 5\r\n").await;
    c.mustsend("hello\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 1 5\r\n").await;
    c.ckresp("hello\r\n").await;

    c.mustsend("bury 1 10\r\n").await;
    c.ckresp("BURIED\r\n").await;

    drop(c);
    let wal_dir = srv.shutdown();
    tokio::time::sleep(Duration::from_millis(200)).await;

    let srv2 = TestServer::start_with_wal(&wal_dir).await;
    let mut c2 = srv2.connect().await;

    c2.mustsend("peek-buried\r\n").await;
    c2.ckresp("FOUND 1 5\r\n").await;
    c2.ckresp("hello\r\n").await;
}

/// Buried jobs keep their FIFO (oldest-bury-first) order across a
/// restart: peek-buried/kick must walk the pre-restart bury order, not
/// the hash order the replayed job table happens to iterate in.
#[tokio::test]
async fn test_binlog_buried_order_survives_restart() {
    let dir = tempfile::tempdir().unwrap();

    let srv = TestServer::start_with_wal(dir.path()).await;
    let mut c = srv.connect().await;

    // Six jobs, all reserved by this connection.
    for _ in 0..6 {
        c.mustsend("put 10 0 60 5\r\n").await;
        c.mustsend("hello\r\n").await;
    }
    for id in 1..=6 {
        c.ckresp(&format!("INSERTED {id}\r\n")).await;
    }
    for id in 1..=6 {
        c.mustsend("reserve-with-timeout 0\r\n").await;
        c.ckresp(&format!("RESERVED {id} 5\r\n")).await;
        c.ckresp("hello\r\n").await;
    }

    // Bury in an order distinct from id order.
    let bury_order = [5u64, 2, 6, 1, 4, 3];
    for id in bury_order {
        c.mustsend(&format!("bury {id} 10\r\n")).await;
        c.ckresp("BURIED\r\n").await;
    }

    drop(c);
    let wal_dir = srv.shutdown();
    tokio::time::sleep(Duration::from_millis(200)).await;

    let srv2 = TestServer::start_with_wal(&wal_dir).await;
    let mut c2 = srv2.connect().await;

    // Walk the buried FIFO: the front must always be the oldest bury.
    for id in bury_order {
        c2.mustsend("peek-buried\r\n").await;
        c2.ckresp(&format!("FOUND {id} 5\r\n")).await;
        c2.ckresp("hello\r\n").await;
        c2.mustsend("kick 1\r\n").await;
        c2.ckresp("KICKED 1\r\n").await;
    }
    c2.mustsend("peek-buried\r\n").await;
    c2.ckresp("NOT_FOUND\r\n").await;
}

/// A put that kicks a buried job is a change like any other: after a restart
/// the job is still ready, or delayed as the put asked, at the priority the
/// put raised it to. The rest keep their places.
#[tokio::test]
async fn test_binlog_a_buried_job_kicked_by_a_put_stays_kicked() {
    let dir = tempfile::tempdir().unwrap();
    let srv = TestServer::start_with_wal(dir.path()).await;
    let mut c = srv.connect().await;
    for id in 1..=4 {
        c.mustsend(&format!("put 10 0 60 1 idp:k{id}\r\nx\r\n"))
            .await;
        c.ckresp(&format!("INSERTED {id}\r\n")).await;
        c.mustsend(&format!("reserve-job {id}\r\n")).await;
        c.ckresp(&format!("RESERVED {id} 1\r\n")).await;
        c.ckresp("x\r\n").await;
        c.mustsend(&format!("bury {id} 10 reason=Oops\r\n")).await;
        c.ckresp("BURIED\r\n").await;
    }
    c.mustsend("put 5 0 60 1 idp:k1\r\ny\r\n").await;
    c.ckresp("INSERTED 1 KICKED 5\r\n").await;
    c.mustsend("put 10 3600 60 1 idp:k3\r\ny\r\n").await;
    c.ckresp("INSERTED 3 KICKED\r\n").await;
    drop(c);
    srv.shutdown();
    tokio::time::sleep(Duration::from_millis(200)).await;

    let srv = TestServer::start_with_wal(dir.path()).await;
    let mut c = srv.connect().await;
    for (id, state, pri) in [(1, "ready", 5), (3, "delayed", 10)] {
        c.mustsend(&format!("stats-job {id}\r\n")).await;
        let body = c.read_ok_body().await;
        for line in [
            format!("state: {state}\n"),
            format!("pri: {pri}\n"),
            "kicks: 1\n".into(),
            "buries: 1\n".into(),
            "bury-reason: \"\"\n".into(),
        ] {
            assert!(body.contains(&line), "missing {line:?} in: {body}");
        }
    }
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 1 1\r\n").await;
    c.ckresp("x\r\n").await;
    for id in [2, 4] {
        c.mustsend("peek-buried\r\n").await;
        c.ckresp(&format!("FOUND {id} 1\r\n")).await;
        c.ckresp("x\r\n").await;
        c.mustsend("kick 1\r\n").await;
        c.ckresp("KICKED 1\r\n").await;
    }
}

/// And once compaction has rewritten some of them, in whatever order, with
/// more buried after.
#[tokio::test]
async fn test_binlog_buried_order_survives_compaction() {
    let dir = tempfile::tempdir().unwrap();
    let srv = TestServer::start_with_wal(dir.path()).await;
    let mut c = srv.connect().await;
    let mut bury_order: Vec<u64> = (1..=12).map(|i| i * 5 % 13).collect();
    let bury = async |c: &mut TestConn, id: u64| {
        c.mustsend(&format!("reserve-job {id}\r\n")).await;
        c.ckresp(&format!("RESERVED {id} 1\r\n")).await;
        c.ckresp("x\r\n").await;
        c.mustsend(&format!("bury {id} 0\r\n")).await;
        c.ckresp("BURIED\r\n").await;
    };
    for id in 1..=14 {
        c.mustsend("put 0 0 60 1\r\nx\r\n").await;
        c.ckresp(&format!("INSERTED {id}\r\n")).await;
    }
    for &id in &bury_order {
        bury(&mut c, id).await;
    }
    drop(c);
    srv.shutdown();
    tokio::time::sleep(Duration::from_millis(200)).await;

    // Each start opens a segment, and compaction empties the one before it.
    for (segment, id) in [(1, 13), (2, 14)] {
        let srv = TestServer::start_with_wal(dir.path()).await;
        let mut c = srv.connect().await;
        assert!(wal_segment_collected(dir.path(), segment).await);
        bury(&mut c, id).await;
        bury_order.push(id);
        drop(c);
        srv.shutdown();
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    let srv = TestServer::start_with_wal(dir.path()).await;
    let mut c = srv.connect().await;
    let mut order = Vec::new();
    for _ in &bury_order {
        c.mustsend("peek-buried\r\n").await;
        let line = c.readline().await;
        order.push(line.split(' ').nth(1).unwrap().parse::<u64>().unwrap());
        c.ckresp("x\r\n").await;
        c.mustsend("kick 1\r\n").await;
        c.ckresp("KICKED 1\r\n").await;
    }
    assert_eq!(order, bury_order);
}

/// flush-buried deletes buried jobs durably: bury two jobs, flush-buried,
/// restart, and confirm nothing comes back (and external bodies are reclaimed).
#[tokio::test]
async fn test_binlog_flush_buried() {
    let dir = tempfile::tempdir().unwrap();

    let srv = TestServer::start_with_wal(dir.path()).await;
    let mut c = srv.connect().await;

    // Bury two jobs.
    for _ in 0..2 {
        c.mustsend("put 10 0 60 5\r\n").await;
        c.mustsend("hello\r\n").await;
    }
    c.ckresp("INSERTED 1\r\n").await;
    c.ckresp("INSERTED 2\r\n").await;

    for id in 1..=2 {
        c.mustsend("reserve-with-timeout 0\r\n").await;
        c.ckresp(&format!("RESERVED {id} 5\r\n")).await;
        c.ckresp("hello\r\n").await;
        c.mustsend(&format!("bury {id} 10\r\n")).await;
        c.ckresp("BURIED\r\n").await;
    }

    c.mustsend("flush-buried default\r\n").await;
    c.ckresp("FLUSHED 2\r\n").await;

    drop(c);
    let wal_dir = srv.shutdown();
    tokio::time::sleep(Duration::from_millis(200)).await;

    let srv2 = TestServer::start_with_wal(&wal_dir).await;
    let mut c2 = srv2.connect().await;

    // Nothing buried survived the restart.
    c2.mustsend("peek-buried\r\n").await;
    c2.ckresp("NOT_FOUND\r\n").await;
    c2.mustsend("stats-tube default\r\n").await;
    let body = c2.read_ok_body().await;
    assert!(
        body.contains("current-jobs-buried: 0"),
        "buried should be 0 after restart, body: {body}"
    );
}

/// Test 3: Put to named tube, release with new pri, restart, verify state
#[tokio::test]
async fn test_binlog_read() {
    let dir = tempfile::tempdir().unwrap();

    let srv = TestServer::start_with_wal(dir.path()).await;
    let mut c = srv.connect().await;

    c.mustsend("use mytube\r\n").await;
    c.ckresp("USING mytube\r\n").await;

    c.mustsend("put 100 0 60 4\r\n").await;
    c.mustsend("data\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    c.mustsend("watch mytube\r\n").await;
    c.ckresp("WATCHING 2\r\n").await;

    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 1 4\r\n").await;
    c.ckresp("data\r\n").await;

    // Release with new priority
    c.mustsend("release 1 50 0\r\n").await;
    c.ckresp("RELEASED\r\n").await;

    drop(c);
    let wal_dir = srv.shutdown();
    tokio::time::sleep(Duration::from_millis(200)).await;

    let srv2 = TestServer::start_with_wal(&wal_dir).await;
    let mut c2 = srv2.connect().await;

    c2.mustsend("stats-job 1\r\n").await;
    let body = c2.read_ok_body().await;
    assert!(body.contains("state: ready"), "body: {}", body);
    assert!(body.contains("pri: 50"), "body: {}", body);
    assert!(body.contains("tube: \"mytube\""), "body: {}", body);
}

/// Test 4: Small max_file_size, put many jobs, verify multiple files created
#[tokio::test]
async fn test_binlog_size_limit() {
    let dir = tempfile::tempdir().unwrap();

    // Use a very small max_file_size (we can't set it via the public API directly,
    // but we can verify WAL files are created by checking the directory)
    let srv = TestServer::start_with_wal(dir.path()).await;
    let mut c = srv.connect().await;

    // Put several jobs
    for i in 0..20 {
        let body = format!("job-body-{:04}", i);
        c.mustsend(&format!("put 0 0 60 {}\r\n", body.len())).await;
        c.mustsend(&format!("{}\r\n", body)).await;
        c.ckresp(&format!("INSERTED {}\r\n", i + 1)).await;
    }

    // Verify WAL files exist
    let wal_files: Vec<_> = std::fs::read_dir(dir.path())
        .unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| e.file_name().to_string_lossy().starts_with("binlog."))
        .collect();
    assert!(
        !wal_files.is_empty(),
        "expected WAL files in {:?}",
        dir.path()
    );

    drop(c);
    let wal_dir = srv.shutdown();
    tokio::time::sleep(Duration::from_millis(200)).await;

    // Restart and verify all jobs survived
    let srv2 = TestServer::start_with_wal(&wal_dir).await;
    let mut c2 = srv2.connect().await;

    for i in 0..20 {
        c2.mustsend(&format!("peek {}\r\n", i + 1)).await;
        let line = c2.readline().await;
        assert!(
            line.starts_with(&format!("FOUND {}", i + 1)),
            "expected FOUND for job {}, got {:?}",
            i + 1,
            line
        );
        let _ = c2.readline().await; // body
    }
}

/// Test 5: Put 96 jobs, delete all, verify no crash
#[tokio::test]
async fn test_binlog_allocation() {
    let dir = tempfile::tempdir().unwrap();

    let srv = TestServer::start_with_wal(dir.path()).await;
    let mut c = srv.connect().await;

    for i in 0..96 {
        c.mustsend("put 0 0 60 1\r\n").await;
        c.mustsend("x\r\n").await;
        c.ckresp(&format!("INSERTED {}\r\n", i + 1)).await;
    }

    for i in 0..96 {
        c.mustsend(&format!("delete {}\r\n", i + 1)).await;
        c.ckresp("DELETED\r\n").await;
    }

    // Server should still work
    c.mustsend("put 0 0 60 1\r\n").await;
    c.mustsend("y\r\n").await;
    c.ckresp("INSERTED 97\r\n").await;
}

/// Test 6: Reserved job replays as ready
#[tokio::test]
async fn test_binlog_reserved_replayed_as_ready() {
    let dir = tempfile::tempdir().unwrap();

    let srv = TestServer::start_with_wal(dir.path()).await;
    let mut c = srv.connect().await;

    c.mustsend("put 0 0 60 4\r\n").await;
    c.mustsend("data\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 1 4\r\n").await;
    c.ckresp("data\r\n").await;

    // Job is now reserved. Restart without releasing.
    drop(c);
    let wal_dir = srv.shutdown();
    tokio::time::sleep(Duration::from_millis(200)).await;

    let srv2 = TestServer::start_with_wal(&wal_dir).await;
    let mut c2 = srv2.connect().await;

    // Job should be replayed as ready (not reserved)
    c2.mustsend("stats-job 1\r\n").await;
    let body = c2.read_ok_body().await;
    assert!(body.contains("state: ready"), "body: {}", body);
}

/// Test 7: Delayed job survives restart
#[tokio::test]
async fn test_binlog_delayed_job() {
    let dir = tempfile::tempdir().unwrap();

    let srv = TestServer::start_with_wal(dir.path()).await;
    let mut c = srv.connect().await;

    c.mustsend("put 0 3600 60 4\r\n").await;
    c.mustsend("data\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    drop(c);
    let wal_dir = srv.shutdown();
    tokio::time::sleep(Duration::from_millis(200)).await;

    let srv2 = TestServer::start_with_wal(&wal_dir).await;
    let mut c2 = srv2.connect().await;

    c2.mustsend("stats-job 1\r\n").await;
    let body = c2.read_ok_body().await;
    assert!(body.contains("state: delayed"), "body: {}", body);
}

/// Test 8: Put with extension fields, restart, stats-job shows them
#[tokio::test]
async fn test_binlog_extension_fields() {
    let dir = tempfile::tempdir().unwrap();

    let srv = TestServer::start_with_wal(dir.path()).await;
    let mut c = srv.connect().await;

    c.mustsend("put 0 0 60 4 idp:mykey grp:g1 aft:g0 con:c1\r\n")
        .await;
    c.mustsend("data\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    drop(c);
    let wal_dir = srv.shutdown();
    tokio::time::sleep(Duration::from_millis(200)).await;

    let srv2 = TestServer::start_with_wal(&wal_dir).await;
    let mut c2 = srv2.connect().await;

    c2.mustsend("stats-job 1\r\n").await;
    let body = c2.read_ok_body().await;
    assert!(
        body.contains("idempotency-key: \"mykey\""),
        "body: {}",
        body
    );
    assert!(body.contains("group: \"g1\""), "body: {}", body);
    assert!(body.contains("after-group: \"g0\""), "body: {}", body);
    assert!(body.contains("concurrency-key: \"c1\""), "body: {}", body);
}

/// Test 9: Multiple puts and deletes, restart preserves only surviving jobs
#[tokio::test]
async fn test_binlog_put_delete_restart() {
    let dir = tempfile::tempdir().unwrap();

    let srv = TestServer::start_with_wal(dir.path()).await;
    let mut c = srv.connect().await;

    // Put 5 jobs
    for i in 1..=5 {
        let body = format!("body{}", i);
        c.mustsend(&format!("put 0 0 60 {}\r\n", body.len())).await;
        c.mustsend(&format!("{}\r\n", body)).await;
        c.ckresp(&format!("INSERTED {}\r\n", i)).await;
    }

    // Delete jobs 2 and 4
    c.mustsend("delete 2\r\n").await;
    c.ckresp("DELETED\r\n").await;
    c.mustsend("delete 4\r\n").await;
    c.ckresp("DELETED\r\n").await;

    drop(c);
    let wal_dir = srv.shutdown();
    tokio::time::sleep(Duration::from_millis(200)).await;

    let srv2 = TestServer::start_with_wal(&wal_dir).await;
    let mut c2 = srv2.connect().await;

    // Jobs 1, 3, 5 should exist
    for &id in &[1, 3, 5] {
        c2.mustsend(&format!("peek {}\r\n", id)).await;
        let line = c2.readline().await;
        assert!(
            line.starts_with(&format!("FOUND {}", id)),
            "expected FOUND for job {}, got {:?}",
            id,
            line
        );
        let _ = c2.readline().await;
    }

    // Jobs 2, 4 should not exist
    for &id in &[2, 4] {
        c2.mustsend(&format!("peek {}\r\n", id)).await;
        c2.ckresp("NOT_FOUND\r\n").await;
    }

    // Next job ID should be 6
    c2.mustsend("put 0 0 60 1\r\n").await;
    c2.mustsend("x\r\n").await;
    c2.ckresp("INSERTED 6\r\n").await;
}

/// `total-jobs-created` comes from the job-id high-water mark, which the WAL
/// keeps: a restart keeps the count, though every job was deleted.
#[tokio::test]
async fn total_jobs_created_survives_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let srv = TestServer::start_with_wal(dir.path()).await;
    let mut c = srv.connect().await;
    for id in 1..=3 {
        c.mustsend("put 0 0 60 1\r\nx\r\n").await;
        c.ckresp(&format!("INSERTED {id}\r\n")).await;
        c.mustsend(&format!("delete {id}\r\n")).await;
        c.ckresp("DELETED\r\n").await;
    }
    c.mustsend("stats\r\n").await;
    assert_eq!(stat(&c.read_ok_body().await, "total-jobs-created"), 3);
    drop(c);
    let wal_dir = srv.shutdown();
    tokio::time::sleep(Duration::from_millis(200)).await;

    let srv = TestServer::start_with_wal(&wal_dir).await;
    let mut c = srv.connect().await;
    c.mustsend("stats\r\n").await;
    let stats = c.read_ok_body().await;
    assert_eq!(stat(&stats, "current-jobs-ready"), 0);
    assert_eq!(stat(&stats, "total-jobs-created"), 3);
    c.mustsend("put 0 0 60 1\r\nx\r\n").await;
    c.ckresp("INSERTED 4\r\n").await;
    c.mustsend("stats\r\n").await;
    assert_eq!(stat(&c.read_ok_body().await, "total-jobs-created"), 4);
    let metrics = common::scrape(srv.port).await;
    assert!(
        metrics.contains("\ntuber_jobs_created_total 4\n"),
        "{metrics}"
    );
}

/// A group a buried job holds up is still stuck after a restart, and
/// `stats-group` names its buried jobs in the order they were buried.
#[tokio::test]
async fn a_stuck_group_is_still_stuck_after_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let srv = TestServer::start_with_wal(dir.path()).await;
    let mut c = srv.connect().await;
    for id in 1..=2 {
        c.mustsend("put 0 0 60 1 grp:g\r\nx\r\n").await;
        c.ckresp(&format!("INSERTED {id}\r\n")).await;
    }
    c.mustsend("put 0 0 60 1 aft:g\r\nx\r\n").await;
    c.ckresp("INSERTED 3\r\n").await;
    for id in [2, 1] {
        c.mustsend(&format!("reserve-job {id}\r\n")).await;
        c.ckresp(&format!("RESERVED {id} 1\r\n")).await;
        c.ckresp("x\r\n").await;
        c.mustsend(&format!("bury {id} 0\r\n")).await;
        c.ckresp("BURIED\r\n").await;
    }
    drop(c);
    let wal_dir = srv.shutdown();
    tokio::time::sleep(Duration::from_millis(200)).await;

    let srv = TestServer::start_with_wal(&wal_dir).await;
    let mut c = srv.connect().await;
    c.mustsend("stats\r\n").await;
    assert_eq!(stat(&c.read_ok_body().await, "current-groups-stuck"), 1);
    c.mustsend("stats-group g\r\n").await;
    let group = c.read_ok_body().await;
    assert!(group.contains("\nburied-jobs: [2, 1]\n"), "{group}");
    assert_eq!(stat(&group, "waiting-jobs"), 1);
    let metrics = common::scrape(srv.port).await;
    assert!(metrics.contains("\ntuber_groups_stuck 1\n"), "{metrics}");
}

/// Test 10: Kick survives restart
#[tokio::test]
async fn test_binlog_kick_restart() {
    let dir = tempfile::tempdir().unwrap();

    let srv = TestServer::start_with_wal(dir.path()).await;
    let mut c = srv.connect().await;

    // Put, reserve, bury
    c.mustsend("put 10 0 60 5\r\n").await;
    c.mustsend("hello\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 1 5\r\n").await;
    c.ckresp("hello\r\n").await;

    c.mustsend("bury 1 10\r\n").await;
    c.ckresp("BURIED\r\n").await;

    // Kick it back to ready
    c.mustsend("kick-job 1\r\n").await;
    c.ckresp("KICKED\r\n").await;

    drop(c);
    let wal_dir = srv.shutdown();
    tokio::time::sleep(Duration::from_millis(200)).await;

    let srv2 = TestServer::start_with_wal(&wal_dir).await;
    let mut c2 = srv2.connect().await;

    // Should be ready after restart
    c2.mustsend("stats-job 1\r\n").await;
    let body = c2.read_ok_body().await;
    assert!(body.contains("state: ready"), "body: {}", body);
}

/// Test 11: Idempotency key survives WAL replay
#[tokio::test]
async fn test_wal_replay_idempotency() {
    let dir = tempfile::tempdir().unwrap();

    let srv = TestServer::start_with_wal(dir.path()).await;
    let mut c = srv.connect().await;

    c.mustsend("put 0 0 60 5 idp:key1\r\n").await;
    c.mustsend("hello\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    drop(c);
    let wal_dir = srv.shutdown();
    tokio::time::sleep(Duration::from_millis(200)).await;

    // Restart server — idempotency index should be rebuilt from WAL
    let srv2 = TestServer::start_with_wal(&wal_dir).await;
    let mut c2 = srv2.connect().await;

    // Same key should return same ID with state
    c2.mustsend("put 0 0 60 5 idp:key1\r\n").await;
    c2.mustsend("world\r\n").await;
    c2.ckresp("INSERTED 1 READY\r\n").await;

    // Different key should get new ID
    c2.mustsend("put 0 0 60 5 idp:key2\r\n").await;
    c2.mustsend("other\r\n").await;
    c2.ckresp("INSERTED 2\r\n").await;
}

/// Test 12: Concurrency limit >1 survives WAL replay
///
/// Limits are registered lazily, on reserve, after a restart as at put
/// time: the first reserve's acquire_concurrency_key records limit 3 along
/// with count 1, so the second reserve's check sees 1 < 3. Restore must not
/// register them up front (see test_restored_con_limit_does_not_outlive_its_job).
#[tokio::test]
async fn test_wal_replay_concurrency_limit() {
    let dir = tempfile::tempdir().unwrap();

    let srv = TestServer::start_with_wal(dir.path()).await;
    let mut c = srv.connect().await;

    // Put 3 jobs with con:api:3 (limit 3)
    for i in 1..=3 {
        let body = format!("{}", i);
        c.mustsend(&format!("put 0 0 60 {} con:api:3\r\n", body.len()))
            .await;
        c.mustsend(&format!("{}\r\n", body)).await;
        c.ckresp(&format!("INSERTED {}\r\n", i)).await;
    }

    // Before restart: reserve 1 job so count=1, then verify 2nd is still allowed
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 1 1\r\n").await;
    c.ckresp("1\r\n").await;

    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 2 1\r\n").await;
    c.ckresp("2\r\n").await;

    // Release both so all 3 are ready for restart
    c.mustsend("release 1 0 0\r\n").await;
    c.ckresp("RELEASED\r\n").await;
    c.mustsend("release 2 0 0\r\n").await;
    c.ckresp("RELEASED\r\n").await;

    drop(c);
    let wal_dir = srv.shutdown();
    tokio::time::sleep(Duration::from_millis(200)).await;

    // Restart — concurrency_limits is now empty
    let srv2 = TestServer::start_with_wal(&wal_dir).await;
    let mut c2 = srv2.connect().await;

    // Reserve first job — this always works (count=0 < default limit=1)
    // acquire_concurrency_key sets count=1, limit=3
    c2.mustsend("reserve-with-timeout 0\r\n").await;
    let line = c2.readline().await;
    assert!(
        line.starts_with("RESERVED"),
        "expected RESERVED, got {:?}",
        line
    );
    let _ = c2.readline().await;

    // Reserve second job — BUG: without the fix, is_concurrency_blocked sees
    // count=1 >= limit=1 (default) and blocks, even though limit should be 3.
    // With the fix, limit is correctly restored to 3 so count=1 < 3 passes.
    c2.mustsend("reserve-with-timeout 0\r\n").await;
    let line = c2.readline().await;
    assert!(
        line.starts_with("RESERVED"),
        "expected second RESERVED after restart, got {:?} (concurrency limit not restored)",
        line
    );
    let _ = c2.readline().await;

    // Reserve third — should also succeed (count=2 < limit=3)
    c2.mustsend("reserve-with-timeout 0\r\n").await;
    let line = c2.readline().await;
    assert!(
        line.starts_with("RESERVED"),
        "expected third RESERVED after restart, got {:?}",
        line
    );
    let _ = c2.readline().await;
}

/// A start whose jobs come to more than --max-jobs-size serves them, and
/// refuses puts until they fit, as a server that fills up while it runs does.
/// It used to refuse to start, which left no way to drain the queue.
#[tokio::test]
async fn test_binlog_starts_over_the_memory_budget_and_drains() {
    let dir = tempfile::tempdir().unwrap();

    let srv = TestServer::start_with_wal(dir.path()).await;
    let mut c = srv.connect().await;
    for i in 0..5 {
        c.mustsend("put 0 0 60 100\r\n").await;
        c.mustsend(&format!("{}\r\n", "x".repeat(100))).await;
        c.ckresp(&format!("INSERTED {}\r\n", i + 1)).await;
    }
    drop(c);
    let wal_dir = srv.shutdown();
    tokio::time::sleep(Duration::from_millis(200)).await;

    let job = job_cost(100);
    let srv = TestServer::try_start_with_wal_and_max_jobs_size(&wal_dir, 2 * job + job / 10)
        .await
        .expect("a start over budget should serve");
    let mut c = srv.connect().await;
    let body = {
        c.mustsend("stats\r\n").await;
        c.read_ok_body().await
    };
    assert!(body.contains("current-jobs-ready: 5"), "{body}");
    assert_eq!(stat(&body, "current-jobs-size"), 5 * job);

    // Over budget, a put is refused and everything else works.
    for id in 1..=4 {
        c.mustsend("put 0 0 60 1\r\nx\r\n").await;
        c.ckresp("OUT_OF_MEMORY\r\n").await;
        c.mustsend("reserve\r\n").await;
        c.ckresp(&format!("RESERVED {id} 100\r\n")).await;
        c.ckresp(&format!("{}\r\n", "x".repeat(100))).await;
        c.mustsend(&format!("delete {id}\r\n")).await;
        c.ckresp("DELETED\r\n").await;
    }

    // One job left: there's room again.
    c.mustsend("put 0 0 60 1\r\nx\r\n").await;
    c.ckresp("INSERTED 6\r\n").await;
}

/// A server filled to --max-jobs-size stays within it, whatever the limit
/// leaves over. With `-b`, bodies of up to 256 bytes stay in memory and are
/// charged for, but the put check left them out, so the last put could go over.
#[tokio::test]
async fn test_binlog_puts_stay_within_the_memory_budget() {
    // Room for ten jobs and none, part or nearly all of another.
    let job = job_cost(100);
    for over in [0, job_cost(0) - 1, job_cost(0), job - 1] {
        let limit = 10 * job + over;
        let dir = tempfile::tempdir().unwrap();
        let srv = TestServer::try_start_with_wal_and_max_jobs_size(dir.path(), limit)
            .await
            .unwrap();
        let mut c = srv.connect().await;
        for id in 1..=10 {
            c.mustsend(&format!("put 0 0 60 100\r\n{}\r\n", "x".repeat(100)))
                .await;
            c.ckresp(&format!("INSERTED {id}\r\n")).await;
        }
        c.mustsend(&format!("put 0 0 60 100\r\n{}\r\n", "x".repeat(100)))
            .await;
        c.ckresp("OUT_OF_MEMORY\r\n").await;
        c.mustsend("stats\r\n").await;
        let body = c.read_ok_body().await;
        assert_eq!(stat(&body, "current-jobs-size"), 10 * job, "{limit}");
    }
}

/// What a job with no tags is charged, its body kept in memory.
fn job_cost(body: usize) -> u64 {
    tuber::memory::job_cost(tuber::memory::body_to_store(body, true), None)
}

/// With `-b`, a body over 256 bytes is in TOAST, so it's charged for its
/// place in the index and no more.
#[tokio::test]
async fn test_binlog_a_body_in_toast_is_not_in_the_memory_budget() {
    let dir = tempfile::tempdir().unwrap();
    let srv = TestServer::try_start_with_wal_and_max_jobs_size(dir.path(), 500)
        .await
        .unwrap();
    let mut c = srv.connect().await;
    c.mustsend(&format!("put 0 0 60 5000\r\n{}\r\n", "x".repeat(5000)))
        .await;
    c.ckresp("INSERTED 1\r\n").await;
    c.mustsend("put 0 0 60 1\r\nx\r\n").await;
    c.ckresp("OUT_OF_MEMORY\r\n").await;
}

/// Test: Kicked job preserves its priority through WAL replay.
#[tokio::test]
async fn test_binlog_kick_preserves_priority() {
    let dir = tempfile::tempdir().unwrap();

    let srv = TestServer::start_with_wal(dir.path()).await;
    let mut c = srv.connect().await;

    c.mustsend("put 100 0 60 5\r\n").await;
    c.mustsend("hello\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 1 5\r\n").await;
    c.ckresp("hello\r\n").await;

    // Bury with a *different* priority (50)
    c.mustsend("bury 1 50\r\n").await;
    c.ckresp("BURIED\r\n").await;

    // Kick it back to ready
    c.mustsend("kick-job 1\r\n").await;
    c.ckresp("KICKED\r\n").await;

    drop(c);
    let wal_dir = srv.shutdown();
    tokio::time::sleep(Duration::from_millis(200)).await;

    let srv2 = TestServer::start_with_wal(&wal_dir).await;
    let mut c2 = srv2.connect().await;

    c2.mustsend("stats-job 1\r\n").await;
    let body = c2.read_ok_body().await;
    assert!(body.contains("state: ready"), "body: {}", body);
    assert!(
        body.contains("pri: 50"),
        "kicked job should preserve its priority (50): {}",
        body
    );
}

/// Test: Auto-released (timed-out) job preserves its priority through WAL replay.
#[tokio::test]
async fn test_binlog_timeout_preserves_priority() {
    let dir = tempfile::tempdir().unwrap();

    let srv = TestServer::start_with_wal(dir.path()).await;
    let mut c = srv.connect().await;

    // ttr = 1 second
    c.mustsend("put 100 0 1 5\r\n").await;
    c.mustsend("hello\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("RESERVED 1 5\r\n").await;
    c.ckresp("hello\r\n").await;

    // Wait for TTR to expire
    tokio::time::sleep(Duration::from_secs(2)).await;

    // Send another command to trigger process_queue (and thus the timeout)
    c.mustsend("put 0 0 60 1\r\n").await;
    c.mustsend("x\r\n").await;
    c.ckresp("INSERTED 2\r\n").await;

    drop(c);
    let wal_dir = srv.shutdown();
    tokio::time::sleep(Duration::from_millis(200)).await;

    let srv2 = TestServer::start_with_wal(&wal_dir).await;
    let mut c2 = srv2.connect().await;

    c2.mustsend("stats-job 1\r\n").await;
    let body = c2.read_ok_body().await;
    assert!(body.contains("state: ready"), "body: {}", body);
    assert!(
        body.contains("pri: 100"),
        "timed-out job should preserve its original priority (100): {}",
        body
    );
}

/// Test: graceful SIGTERM flushes WAL before exit.
///
/// Runs the server as a child process so we can deliver a real SIGTERM
/// (in-process tests can't — tokio's signal handler is shared with the
/// test harness).
#[tokio::test]
async fn test_binlog_sigterm_flushes_wal() {
    let dir = tempfile::tempdir().unwrap();
    let (mut server, port) = spawn_wal_server(dir.path(), &[]).await;
    let mut c = TestConn::to(port).await;
    c.mustsend("put 10 0 60 12\r\n").await;
    c.mustsend("sigterm-test\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;
    drop(c);

    sigterm(&mut server).await;

    let srv2 = TestServer::start_with_wal(dir.path()).await;
    let mut c2 = srv2.connect().await;

    c2.mustsend("peek 1\r\n").await;
    c2.ckresp("FOUND 1 12\r\n").await;
    c2.ckresp("sigterm-test\r\n").await;
}

/// A job's `disconnects`, and its losses in a row, outlast a restart, and the
/// restart itself isn't one: a worker still holding the job when the server
/// stops hasn't lost it.
#[tokio::test]
async fn test_binlog_disconnects_survive_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let hold_job_1 = async |port: u16| {
        let mut c = TestConn::to(port).await;
        c.mustsend("reserve-job 1\r\n").await;
        c.ckresp("RESERVED 1 1\r\n").await;
        c.ckresp("x\r\n").await;
        c
    };

    let (mut server, port) = spawn_wal_server(dir.path(), &[]).await;
    let mut c = TestConn::to(port).await;
    c.mustsend("put 0 0 60 1\r\nx\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;
    for lost in 1..=2 {
        drop(hold_job_1(port).await);
        until_disconnects(&mut c, lost).await;
    }
    let held = hold_job_1(port).await;
    sigterm(&mut server).await;
    drop(held);

    // From its state changes, then from the record compaction rewrote it in.
    for _ in 0..2 {
        let (mut server, port) = spawn_wal_server(dir.path(), &[]).await;
        let mut c = TestConn::to(port).await;
        ck_stats(
            &mut c,
            "stats-job 1",
            &["disconnects: 2", "loss-streak: 2", "reserves: 3"],
        )
        .await;
        assert!(wal_segment_collected(dir.path(), 1).await);
        sigterm(&mut server).await;
    }
}

/// Wait until job 1's `disconnects` is `n`: the server hears of a closed
/// connection a moment after the client is gone.
async fn until_disconnects(c: &mut TestConn, n: u64) {
    for _ in 0..100 {
        c.mustsend("stats-job 1\r\n").await;
        if stat(&c.read_ok_body().await, "disconnects") == n {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("job 1's disconnects never reached {n}");
}

/// The real binary serving `dir`, with `extra` args, once it's listening, and its
/// port. The port is only free until the server binds it, and something else can
/// get there first, so check it's this one that answers.
async fn spawn_wal_server(dir: &Path, extra: &[&str]) -> (tokio::process::Child, u16) {
    for _ in 0..5 {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        drop(listener);
        let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_tuber"))
            .args(["server", "-l", "127.0.0.1", "-p", &port.to_string()])
            .args(["-b", dir.to_str().unwrap(), "--max-storage-bytes", "1g"])
            .args(extra)
            .env_remove("TUBER_WAL_SKIP_CORRUPT")
            .env_remove("TUBER_WAL_FORMAT")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .expect("failed to start tuber subprocess");
        for _ in 0..100 {
            let pid = child.id().expect("no child pid");
            let asked = tokio::time::timeout(Duration::from_secs(1), server_pid(port));
            if matches!(asked.await, Ok(Ok(Some(answered))) if answered == pid) {
                return (child, port);
            }
            if child.try_wait().unwrap().is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    panic!("the server never started");
}

/// The process id of the server on `port`, as its `stats` gives it.
async fn server_pid(port: u16) -> std::io::Result<Option<u32>> {
    let mut conn = TcpStream::connect(("127.0.0.1", port)).await?;
    conn.write_all(b"stats\r\n").await?;
    let mut lines = BufReader::new(conn).lines();
    while let Some(line) = lines.next_line().await? {
        if let Some(pid) = line.strip_prefix("pid: ") {
            return Ok(pid.parse().ok());
        }
    }
    Ok(None)
}

async fn sigterm(server: &mut tokio::process::Child) {
    let pid = server.id().expect("no child pid");
    unsafe {
        libc::kill(pid as i32, libc::SIGTERM);
    }
    // Killed by the signal, so it exits with that status, not 0.
    tokio::time::timeout(Duration::from_secs(5), server.wait())
        .await
        .expect("server did not exit within 5s after SIGTERM")
        .expect("failed to wait on child");
}

/// TOAST: when -b is set, a `toast/` subdirectory exists and bodies land in
/// segment files. Confirms the body-store integration is wired into the
/// startup path, not just the in-memory tests.
#[tokio::test]
async fn test_binlog_toast_directory_created() {
    let dir = tempfile::tempdir().unwrap();

    let srv = TestServer::start_with_wal(dir.path()).await;
    let mut c = srv.connect().await;

    // Body large enough to exceed HEAP_INLINE_MAX (256B) — bodies at or
    // below that threshold ride inside the WAL record and never touch
    // TOAST. 300B forces the external path that creates a TOAST segment.
    let body = vec![b'x'; 300];
    c.mustsend(&format!("put 0 0 60 {}\r\n", body.len())).await;
    c.mustsend(&format!("{}\r\n", std::str::from_utf8(&body).unwrap())).await;
    c.ckresp("INSERTED 1\r\n").await;

    drop(c);
    let _ = srv.shutdown();
    tokio::time::sleep(Duration::from_millis(200)).await;

    let toast_dir = dir.path().join("toast");
    assert!(toast_dir.is_dir(), "toast/ subdirectory must exist");

    // Exactly one segment, named body.000000.
    let entries: Vec<_> = std::fs::read_dir(&toast_dir).unwrap().collect();
    assert_eq!(entries.len(), 1, "expected one segment file");
    let name = entries[0].as_ref().unwrap().file_name();
    assert_eq!(name.to_string_lossy(), "body.000000");

    // 16 (file header) + 20 (body header) + 300 (body) = 336 bytes.
    let len = std::fs::metadata(toast_dir.join("body.000000")).unwrap().len();
    assert_eq!(
        len, 336,
        "segment size should match header(16) + body_hdr(20) + body(300)"
    );
}

/// Inline-small-bodies: a put whose body fits inside `HEAP_INLINE_MAX`
/// must NOT create a TOAST segment. The body rides along inside the
/// WAL FullJob record. This is the whole point of three-tier storage.
#[tokio::test]
async fn test_binlog_small_body_skips_toast() {
    let dir = tempfile::tempdir().unwrap();

    let srv = TestServer::start_with_wal(dir.path()).await;
    let mut c = srv.connect().await;

    c.mustsend("put 0 0 60 5\r\n").await;
    c.mustsend("hello\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;

    drop(c);
    let _ = srv.shutdown();
    tokio::time::sleep(Duration::from_millis(200)).await;

    let toast_dir = dir.path().join("toast");
    // The toast/ directory is opened on startup so it always exists,
    // but it must be empty — no body was ever pushed external.
    assert!(toast_dir.is_dir(), "toast/ subdirectory must exist");
    let entries: Vec<_> = std::fs::read_dir(&toast_dir).unwrap().collect();
    assert!(
        entries.is_empty(),
        "no TOAST segments should be created for ≤256B bodies, found {:?}",
        entries
            .iter()
            .map(|e| e.as_ref().unwrap().file_name())
            .collect::<Vec<_>>(),
    );

    // The body still round-trips after restart from the WAL record.
    let srv = TestServer::start_with_wal(dir.path()).await;
    let mut c = srv.connect().await;
    c.mustsend("peek 1\r\n").await;
    c.ckresp("FOUND 1 5\r\n").await;
    c.ckresp("hello\r\n").await;
}

/// TOAST: many puts span multiple segments and all bodies survive a
/// restart (header-scan recovery rebuilds the BodyId index).
#[tokio::test]
async fn test_binlog_toast_many_bodies_restart() {
    let dir = tempfile::tempdir().unwrap();

    let srv = TestServer::start_with_wal(dir.path()).await;
    let mut c = srv.connect().await;

    // 50 puts of varying-size bodies. With the default 64 MiB segment
    // size we won't trigger rotation, but we exercise the index path
    // for many distinct BodyIds.
    let n = 50;
    for i in 0..n {
        let body = format!("body-{:03}-payload", i);
        let len = body.len();
        c.mustsend(&format!("put 0 0 60 {}\r\n", len)).await;
        c.mustsend(&format!("{}\r\n", body)).await;
        c.ckresp(&format!("INSERTED {}\r\n", i + 1)).await;
    }

    drop(c);
    let wal_dir = srv.shutdown();
    tokio::time::sleep(Duration::from_millis(200)).await;

    // Restart and confirm every body still peekable with original bytes.
    let srv2 = TestServer::start_with_wal(&wal_dir).await;
    let mut c2 = srv2.connect().await;

    for i in 0..n {
        let expected = format!("body-{:03}-payload", i);
        let len = expected.len();
        c2.mustsend(&format!("peek {}\r\n", i + 1)).await;
        c2.ckresp(&format!("FOUND {} {}\r\n", i + 1, len)).await;
        c2.ckresp(&format!("{}\r\n", expected)).await;
    }
}

/// TOAST: an 8 KiB printable body round-trips through put → restart →
/// reserve, exercising the body-store read on a payload bigger than a
/// kernel readahead might serve in a single page.
#[tokio::test]
async fn test_binlog_toast_large_body_restart() {
    let dir = tempfile::tempdir().unwrap();

    let srv = TestServer::start_with_wal(dir.path()).await;
    let mut c = srv.connect().await;

    // Repeating ASCII pattern so the readline-based test helper still works.
    // The pattern itself doesn't repeat at small periods, so a substring
    // mismatch would surface immediately.
    let pattern = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789!@";
    let body: String = pattern.repeat(128); // 64 * 128 = 8192 bytes
    let len = body.len();

    c.mustsend(&format!("put 0 0 60 {}\r\n", len)).await;
    c.mustsend(&format!("{}\r\n", body)).await;
    c.ckresp("INSERTED 1\r\n").await;

    drop(c);
    let wal_dir = srv.shutdown();
    tokio::time::sleep(Duration::from_millis(200)).await;

    let srv2 = TestServer::start_with_wal(&wal_dir).await;
    let mut c2 = srv2.connect().await;

    c2.mustsend("reserve-with-timeout 1\r\n").await;
    c2.ckresp(&format!("RESERVED 1 {}\r\n", len)).await;
    c2.ckresp(&format!("{}\r\n", body)).await;
}

/// Startup integrity check: WAL records pointing at TOAST bodies that
/// no longer exist on disk get reaped before they can poison the queue.
/// Simulates the disk-corruption / operator-`rm` / compaction-CRC-drop
/// scenarios — the TOAST-then-WAL fsync invariant means a clean crash
/// shouldn't produce this, but it does happen in the wild and a
/// missing-body job at the top of a tube would INTERNAL_ERROR every
/// reserve attempt.
#[tokio::test]
async fn test_startup_reaps_jobs_with_missing_toast_bodies() {
    let dir = tempfile::tempdir().unwrap();

    // First run: put two jobs with bodies > HEAP_INLINE_MAX (256B) so
    // they take the external path and land in TOAST. Small bodies stay
    // inline in the WAL record and don't exercise the missing-body
    // reaping path. Wait for a sync, so WAL+TOAST are both on disk.
    let big_a = vec![b'a'; 300];
    let big_b = vec![b'b'; 300];
    {
        let srv = TestServer::start_with_wal(dir.path()).await;
        let mut c = srv.connect().await;
        c.mustsend(&format!("put 0 0 60 {}\r\n", big_a.len())).await;
        c.mustsend(&format!("{}\r\n", std::str::from_utf8(&big_a).unwrap()))
            .await;
        c.ckresp("INSERTED 1\r\n").await;
        c.mustsend(&format!("put 0 0 60 {}\r\n", big_b.len())).await;
        c.mustsend(&format!("{}\r\n", std::str::from_utf8(&big_b).unwrap()))
            .await;
        c.ckresp("INSERTED 2\r\n").await;
        // Past the sync interval (100 ms), so a sync covers them. A crash
        // before one may lose them, and the start cuts them off quietly.
        tokio::time::sleep(Duration::from_millis(300)).await;
        drop(c);
        let _ = srv.shutdown();
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    // Wipe the TOAST segment — both bodies are in body.000000 (default
    // 64 MiB segment, so both fit). The WAL still references them.
    let toast_seg = dir.path().join("toast").join("body.000000");
    assert!(toast_seg.exists(), "TOAST segment must exist before removal");
    std::fs::remove_file(&toast_seg).expect("rm toast segment");

    // Second run: server starts (no refusal), both jobs get reaped, and
    // the count is surfaced in stats.
    {
        let srv = TestServer::start_with_wal(dir.path()).await;
        let mut c = srv.connect().await;
        c.mustsend("peek 1\r\n").await;
        c.ckresp("NOT_FOUND\r\n").await;
        c.mustsend("peek 2\r\n").await;
        c.ckresp("NOT_FOUND\r\n").await;
        c.mustsend("stats\r\n").await;
        let body = c.read_ok_body().await;
        assert!(
            body.contains("recovered-missing-bodies: 2"),
            "stats must report 2 reaped jobs: {body}",
        );
        drop(c);
        let _ = srv.shutdown();
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    // Third run: the reaping was journalled, so this restart sees no
    // missing-body warnings and the count is back to 0.
    {
        let srv = TestServer::start_with_wal(dir.path()).await;
        let mut c = srv.connect().await;
        c.mustsend("stats\r\n").await;
        let body = c.read_ok_body().await;
        assert!(
            body.contains("recovered-missing-bodies: 0"),
            "second restart should see no new reaping: {body}",
        );
    }
}

/// Symmetric counterpart of the missing-body reaping test: TOAST
/// contains a body that no WAL record references at all (the
/// `cmd_put → write_body OK → wal_write_put FAIL` case). Simulate it
/// by writing a body directly via BodyStore before the server starts —
/// no WAL records exist for it. Startup should detect the stranded
/// body and reclaim it.
#[tokio::test]
async fn test_startup_reclaims_stranded_toast_bodies() {
    let dir = tempfile::tempdir().unwrap();

    // Write a body straight into TOAST without going through the
    // server. BodyStore::open creates the toast/ subdirectory, so
    // mirror the layout the server expects (`<wal-dir>/toast/`).
    {
        let toast_dir = dir.path().join("toast");
        let bs = tuber::body_store::BodyStore::open(
            &toast_dir,
            tuber::body_store::DEFAULT_SEGMENT_SIZE,
        )
        .expect("open body store");
        bs.write_body(b"stranded-payload").expect("write stranded body");
        bs.fsync().expect("fsync");
    }

    // Start the server. It opens the (empty) WAL, opens the BodyStore
    // (which scans and indexes the stranded body), then the stranded
    // reclamation walks the index and drops it because no live job
    // points at it.
    let srv = TestServer::start_with_wal(dir.path()).await;
    let mut c = srv.connect().await;
    c.mustsend("stats\r\n").await;
    let body = c.read_ok_body().await;
    assert!(
        body.contains("reclaimed-stranded-bodies: 1"),
        "stats must report 1 stranded body reclaimed: {body}",
    );
    // After reclamation the byte count drops to just the file header
    // of the new (empty) current segment that the force-rotation
    // created. The original body is gone from disk.
    assert!(
        body.contains("toast-live-bytes: 0"),
        "no live bytes should remain: {body}",
    );

    // Restart — no new stranded bodies on the second pass; the
    // reclamation is idempotent.
    drop(c);
    let _ = srv.shutdown();
    tokio::time::sleep(Duration::from_millis(150)).await;
    let srv2 = TestServer::start_with_wal(dir.path()).await;
    let mut c2 = srv2.connect().await;
    c2.mustsend("stats\r\n").await;
    let body = c2.read_ok_body().await;
    assert!(
        body.contains("reclaimed-stranded-bodies: 0"),
        "second restart should see no stranded bodies: {body}",
    );
}

/// The startup orphan pass counts the bodies it drops, not the deleted
/// jobs the WAL names: a body TOAST compaction has already removed isn't
/// there to drop. A WAL segment outlives the TOAST segments its jobs'
/// bodies were in, so on a busy queue most of the deletes it names are
/// long gone; booko's first 0.17 start reported 29,333 bodies dropped
/// against 13,156 indexed. Removing the TOAST segment after run 1 stands
/// in for compaction having taken job 1's body.
#[tokio::test]
async fn test_startup_counts_only_orphan_bodies_still_in_toast() {
    let dir = tempfile::tempdir().unwrap();
    // Past HEAP_INLINE_MAX (256 B), so the body goes to TOAST.
    let big = "a".repeat(300);

    // Run 1: job 1, put and deleted.
    {
        let srv = TestServer::start_with_wal(dir.path()).await;
        let mut c = srv.connect().await;
        c.mustsend(&format!("put 0 0 60 {}\r\n{big}\r\n", big.len()))
            .await;
        c.ckresp("INSERTED 1\r\n").await;
        c.mustsend("delete 1\r\n").await;
        c.ckresp("DELETED\r\n").await;
        drop(c);
        let _ = srv.shutdown();
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    std::fs::remove_file(dir.path().join("toast").join("body.000000")).expect("rm toast segment");

    // Run 2: the WAL names job 1's delete, but its body is gone, so
    // nothing is dropped. Job 2 is put and deleted; a delete is
    // index-only, so its bytes stay in TOAST.
    {
        let srv = TestServer::start_with_wal(dir.path()).await;
        let mut c = srv.connect().await;
        c.mustsend("stats\r\n").await;
        let body = c.read_ok_body().await;
        assert!(
            body.contains("reclaimed-orphan-bodies: 0\n"),
            "job 1's body was already gone: {body}",
        );
        c.mustsend(&format!("put 0 0 60 {}\r\n{big}\r\n", big.len()))
            .await;
        c.ckresp("INSERTED 2\r\n").await;
        c.mustsend("delete 2\r\n").await;
        c.ckresp("DELETED\r\n").await;
        drop(c);
        let _ = srv.shutdown();
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    // Run 3: job 2's body is still in TOAST and is dropped; job 1's,
    // if the WAL still names it, isn't there.
    let srv = TestServer::start_with_wal(dir.path()).await;
    let mut c = srv.connect().await;
    c.mustsend("stats\r\n").await;
    let body = c.read_ok_body().await;
    assert!(
        body.contains("reclaimed-orphan-bodies: 1\n"),
        "only job 2's body was there to drop: {body}",
    );
}

/// `--max-storage-bytes`: once the combined WAL+TOAST footprint plus a
/// one-segment WAL reserve (≈10 MB) would exceed the budget, new puts
/// are refused with `OUT_OF_STORAGE`. State changes (delete) always
/// succeed regardless of the budget — they're how the operator unsticks
/// a wedged queue.
#[tokio::test]
async fn test_max_storage_bytes_returns_out_of_storage() {
    let dir = tempfile::tempdir().unwrap();

    // 13 MB budget: ~10 MB reserved for the WAL, ~3 MB headroom for
    // bodies and WAL data. ~50 puts of 60 KiB should trip the cap.
    let srv = TestServer::start_with_wal_and_storage_budget(dir.path(), 13 * 1024 * 1024).await;
    let mut c = srv.connect().await;

    // 60 KiB — fits within the 65535 this harness passes for max_job_size.
    let body = "x".repeat(60 * 1024);
    let len = body.len();
    let mut accepted = 0u32;
    let mut hit = false;
    for _ in 0..200 {
        c.mustsend(&format!("put 0 0 60 {}\r\n", len)).await;
        c.mustsend(&format!("{}\r\n", body)).await;
        let resp = c.readline().await;
        if resp == "OUT_OF_STORAGE\r\n" {
            hit = true;
            break;
        }
        assert!(
            resp.starts_with("INSERTED "),
            "unexpected response: {:?}",
            resp
        );
        accepted += 1;
    }
    assert!(
        hit,
        "expected OUT_OF_STORAGE within 200 puts, got {} accepted",
        accepted
    );
    assert!(accepted >= 1, "at least one put should land before the cap");

    // State changes never refused: delete an inserted job and confirm
    // the response is DELETED, not OUT_OF_STORAGE.
    c.mustsend("delete 1\r\n").await;
    c.ckresp("DELETED\r\n").await;
}

/// `--max-storage-bytes` is mandatory whenever `-b` is set. Trying to
/// start a server with a WAL directory but no storage budget must fail
/// with a clear error pointing at the missing flag.
#[tokio::test]
async fn test_storage_budget_required_with_binlog() {
    use std::path::Path;
    let dir = tempfile::tempdir().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let result = tuber::server::run_with_listener_limited(
        listener,
        65535,
        None,
        None, // no storage budget
        Some(Path::new(dir.path())),
        true,
        None,
    )
    .await;
    let err = result.expect_err("must reject -b without --max-storage-bytes");
    let msg = format!("{err}");
    assert!(
        msg.contains("--max-storage-bytes"),
        "error message must name the missing flag, got: {msg}"
    );
}

/// The encoder the v7 and v8 segments these tests build are written with:
/// v10 lays out their records as they did.
const V10: u32 = 10;

/// Hand-craft a v4 WAL file containing one inline-body FullJob record. We
/// can't go through `serialize_full_job` because that path now requires
/// External; this mirrors the v4 layout byte-for-byte so the migration
/// path has something realistic to chew on.
fn write_legacy_v4_wal(dir: &Path, job_id: u64, body: &[u8]) {
    let mut payload: Vec<u8> = Vec::new();
    payload.extend_from_slice(&0u32.to_le_bytes()); // priority
    payload.extend_from_slice(&0u64.to_le_bytes()); // delay_nanos
    payload.extend_from_slice(&60_000_000_000u64.to_le_bytes()); // ttr 60s
    payload.extend_from_slice(&0u64.to_le_bytes()); // created_at_epoch
    payload.push(0); // state = Ready
    for _ in 0..5 {
        payload.extend_from_slice(&0u32.to_le_bytes()); // counters
    }
    let tube = b"default";
    payload.extend_from_slice(&(tube.len() as u16).to_le_bytes());
    payload.extend_from_slice(tube);
    payload.extend_from_slice(&0u16.to_le_bytes()); // idp_key None
    payload.extend_from_slice(&0u32.to_le_bytes()); // idp_ttl
    payload.extend_from_slice(&0u16.to_le_bytes()); // group None
    payload.extend_from_slice(&0u16.to_le_bytes()); // after_group None
    payload.extend_from_slice(&0u16.to_le_bytes()); // concurrency_key None
    payload.extend_from_slice(&0u32.to_le_bytes()); // concurrency_limit
    payload.extend_from_slice(&(body.len() as u32).to_le_bytes()); // body_len
    payload.extend_from_slice(body); // body bytes (v4 inline)

    let mut record: Vec<u8> = Vec::new();
    record.push(0x01); // FULL_JOB
    record.extend_from_slice(&job_id.to_le_bytes());
    record.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    record.extend_from_slice(&payload);
    let crc = crc32fast::hash(&record);
    record.extend_from_slice(&crc.to_le_bytes());

    let mut file: Vec<u8> = Vec::new();
    file.extend_from_slice(b"TWAL");
    file.extend_from_slice(&4u32.to_le_bytes()); // legacy version
    file.extend_from_slice(&0u32.to_le_bytes()); // flags
    file.extend_from_slice(&record);

    std::fs::create_dir_all(dir).unwrap();
    std::fs::write(dir.join("binlog.000001"), file).unwrap();
}

/// Without `--migrate-wal`, a server pointed at a directory containing a
/// pre-v5 WAL must refuse to start. The error message mentions the legacy
/// version and the flag the operator should pass.
#[tokio::test]
async fn test_legacy_wal_refuses_start_without_migrate_flag() {
    let dir = tempfile::tempdir().unwrap();
    write_legacy_v4_wal(dir.path(), 42, b"legacy-body");

    let result = TestServer::try_start_with_migrate_wal(dir.path(), false).await;
    let err = match result {
        Ok(_) => panic!("server must refuse a v4 WAL without --migrate-wal"),
        Err(e) => e,
    };
    let msg = format!("{err}");
    assert!(
        msg.contains("v4") && msg.contains("--migrate-wal"),
        "error must explain the legacy version and the required flag, got: {msg}"
    );

    // Side-effect-free: the toast/ subdirectory should not have been created.
    assert!(
        !dir.path().join("toast").exists(),
        "refusing should not create the body store"
    );
}

/// With `--migrate-wal`, the same v4 WAL replays cleanly — its inline
/// body lifts into the body store and the job is reservable.
#[tokio::test]
async fn test_legacy_wal_migrates_when_flag_set() {
    let dir = tempfile::tempdir().unwrap();
    // Use a body > HEAP_INLINE_MAX (256B) so the migration push-to-TOAST
    // path is exercised. Smaller bodies stay inline on rewrite as v6
    // and are covered by the inline-stays-inline test below.
    let big = vec![b'L'; 300];
    write_legacy_v4_wal(dir.path(), 42, &big);

    let srv = TestServer::try_start_with_migrate_wal(dir.path(), true)
        .await
        .expect("migration must succeed");

    let mut c = srv.connect().await;

    // The replayed job is reservable; its body is what we wrote to the
    // legacy WAL, now served from the body store.
    c.mustsend("reserve-with-timeout 1\r\n").await;
    c.ckresp(&format!("RESERVED 42 {}\r\n", big.len())).await;
    c.ckresp(&format!("{}\r\n", std::str::from_utf8(&big).unwrap()))
        .await;

    // The body store now has the migrated body on disk.
    let toast_dir = dir.path().join("toast");
    assert!(toast_dir.is_dir(), "migration must populate toast/");
    let entries: Vec<_> = std::fs::read_dir(&toast_dir).unwrap().collect();
    assert!(!entries.is_empty(), "toast/ must contain at least one segment");
}

/// Legacy migration with a body that fits inline: the v4 inline body is
/// rewritten as v6 inline (Tiny/Heap), never touches TOAST.
#[tokio::test]
async fn test_legacy_wal_small_body_stays_inline() {
    let dir = tempfile::tempdir().unwrap();
    write_legacy_v4_wal(dir.path(), 42, b"legacy-body");

    let srv = TestServer::try_start_with_migrate_wal(dir.path(), true)
        .await
        .expect("migration must succeed");

    let mut c = srv.connect().await;

    c.mustsend("reserve-with-timeout 1\r\n").await;
    c.ckresp("RESERVED 42 11\r\n").await;
    c.ckresp("legacy-body\r\n").await;

    // Small body stayed inline through the migration — TOAST is empty.
    let toast_dir = dir.path().join("toast");
    let entries: Vec<_> = std::fs::read_dir(&toast_dir).unwrap().collect();
    assert!(
        entries.is_empty(),
        "small legacy body must stay inline, found {:?}",
        entries
            .iter()
            .map(|e| e.as_ref().unwrap().file_name())
            .collect::<Vec<_>>(),
    );
}

/// `--migrate-wal` against an already-migrated (v5) WAL is a no-op: the
/// server starts cleanly without complaint.
#[tokio::test]
async fn test_migrate_flag_is_noop_on_current_format_wal() {
    let dir = tempfile::tempdir().unwrap();
    {
        let srv = TestServer::start_with_wal(dir.path()).await;
        let mut c = srv.connect().await;
        c.mustsend("put 0 0 60 5\r\n").await;
        c.mustsend("hello\r\n").await;
        c.ckresp("INSERTED 1\r\n").await;
        drop(c);
        let _ = srv.shutdown();
        tokio::time::sleep(Duration::from_millis(150)).await;
    }

    // Restart with --migrate-wal; nothing to migrate, but no error either.
    let srv = TestServer::try_start_with_migrate_wal(dir.path(), true)
        .await
        .expect("migrate-wal must be a no-op on a v5 WAL");
    let mut c = srv.connect().await;
    c.mustsend("peek 1\r\n").await;
    c.ckresp("FOUND 1 5\r\n").await;
    c.ckresp("hello\r\n").await;
}

/// Group commit: at `--sync-interval 0`, 8 concurrent producers each
/// issuing 50 puts must complete well above the per-put-fsync floor.
///
/// Pre-change baseline (per-put fsync): ~75 puts/sec ceiling regardless
/// of producer count, since the engine task serialises and each put pays
/// its own fsync. Post-change one fsync per drained batch covers all 8
/// producers' in-flight puts → hundreds of puts/sec on isolated runs.
///
/// Threshold of 90 ops/sec is set with `cargo test`'s parallelism in mind
/// — the full suite shares SSD fsync bandwidth across ~30 tests, so the
/// observed rate drops well below the standalone number. 90 still sits
/// meaningfully above the per-put-fsync ceiling and would catch a
/// regression that broke batching (which would then run *below* baseline
/// because it's competing with the rest of the suite for fsync slots).
#[tokio::test]
async fn test_group_commit_throughput_at_sync_zero() {
    let dir = tempfile::tempdir().unwrap();
    let srv = TestServer::start_with_wal_sync_zero(dir.path()).await;

    const PRODUCERS: usize = 8;
    const PUTS_EACH: usize = 50;
    const TOTAL: usize = PRODUCERS * PUTS_EACH;

    let port = srv.port;
    let started = std::time::Instant::now();

    let mut handles = Vec::with_capacity(PRODUCERS);
    for _ in 0..PRODUCERS {
        handles.push(tokio::spawn(async move {
            let stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
            stream.set_nodelay(true).unwrap();
            let (reader, writer) = stream.into_split();
            let mut c = TestConn {
                reader: BufReader::new(reader),
                writer,
            };
            for _ in 0..PUTS_EACH {
                c.mustsend("put 0 0 60 5\r\nhello\r\n").await;
                let line = c.readline().await;
                assert!(
                    line.starts_with("INSERTED "),
                    "unexpected response: {:?}",
                    line
                );
            }
        }));
    }
    for h in handles {
        h.await.unwrap();
    }

    let elapsed = started.elapsed();
    let ops_per_sec = TOTAL as f64 / elapsed.as_secs_f64();
    eprintln!(
        "group-commit throughput: {} puts in {:?} ({:.1} ops/sec)",
        TOTAL, elapsed, ops_per_sec
    );
    assert!(
        ops_per_sec >= 90.0,
        "throughput regressed below the group-commit floor: \
         {:.1} ops/sec (≥ 90 expected); per-put-fsync baseline is ~75 \
         on a single producer and falls further under suite parallelism",
        ops_per_sec
    );

    // The whole batch must round-trip: after the producers finish, the
    // queue holds exactly TOTAL ready jobs, and they're all reservable.
    let mut c = srv.connect().await;
    c.mustsend("stats-tube default\r\n").await;
    let header = c.readline().await;
    assert!(header.starts_with("OK "));
    // Drain the OK body — we don't parse it, the assertion below covers it.
    let body_len: usize = header
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap();
    let mut body = vec![0u8; body_len];
    use tokio::io::AsyncReadExt;
    c.reader.read_exact(&mut body).await.unwrap();
    let mut crlf = [0u8; 2];
    c.reader.read_exact(&mut crlf).await.unwrap();
    let yaml = String::from_utf8(body).unwrap();
    let ready_line = yaml
        .lines()
        .find(|l| l.starts_with("current-jobs-ready:"))
        .expect("ready count present");
    let ready: usize = ready_line
        .split(':')
        .nth(1)
        .and_then(|s| s.trim().parse().ok())
        .unwrap();
    assert_eq!(ready, TOTAL, "every put must be persisted and ready");
}

/// Group commit must preserve durability through restart: every job that
/// got an `INSERTED` ack at sync_interval=0 survives a clean shutdown.
/// Crash-recovery under `kill -9` is covered at the integration level by
/// `tuber-pressure-testing/ruby/bin/crash_recover.rb`; this test locks in
/// the in-process clean-shutdown invariant.
#[tokio::test]
async fn test_group_commit_durability_clean_shutdown() {
    let dir = tempfile::tempdir().unwrap();

    let acked: Vec<u64> = {
        let srv = TestServer::start_with_wal_sync_zero(dir.path()).await;
        let mut c = srv.connect().await;
        let mut ids = Vec::with_capacity(40);
        for _ in 0..40 {
            c.mustsend("put 0 0 60 7\r\npayload\r\n").await;
            let line = c.readline().await;
            // Parse "INSERTED <id>\r\n"
            let id: u64 = line
                .strip_prefix("INSERTED ")
                .and_then(|s| s.trim().parse().ok())
                .unwrap_or_else(|| panic!("unexpected: {:?}", line));
            ids.push(id);
        }
        drop(c);
        let _ = srv.shutdown();
        // Allow the engine to flush+sync on shutdown.
        tokio::time::sleep(Duration::from_millis(200)).await;
        ids
    };

    // Restart against the same dir; every acked id must replay.
    let srv = TestServer::start_with_wal(dir.path()).await;
    let mut c = srv.connect().await;
    for id in &acked {
        c.mustsend(&format!("peek {}\r\n", id)).await;
        c.ckresp(&format!("FOUND {} 7\r\n", id)).await;
        c.ckresp("payload\r\n").await;
    }
}

/// A TOAST read failure during a normal reserve must surface INTERNAL_ERROR and
/// auto-bury the job, so a bit-rotted body can't sit at the head of the ready
/// heap and wedge every subsequent reserve. The job is preserved (buried) for
/// operator inspection rather than stranded invisibly or silently deleted.
#[tokio::test]
async fn test_reserve_toast_read_failure_auto_buries_job() {
    let dir = tempfile::tempdir().unwrap();
    let srv = TestServer::start_with_wal(dir.path()).await;
    let mut c = srv.connect().await;

    // > 256 bytes ⇒ body is stored externally in TOAST
    let body = "x".repeat(300);
    c.mustsend(&format!("put 0 0 60 {}\r\n", body.len())).await;
    c.mustsend(&format!("{}\r\n", body)).await;
    c.ckresp("INSERTED 1\r\n").await;

    // Truncate the TOAST segment in place (same inode the server holds
    // open) down to its file header, so the body read fails.
    let toast_dir = dir.path().join("toast");
    for entry in std::fs::read_dir(&toast_dir).unwrap() {
        let path = entry.unwrap().path();
        let f = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
        f.set_len(16).unwrap();
    }

    // The reserve fails and the unreadable job is moved out of the ready heap.
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("INTERNAL_ERROR\r\n").await;

    c.mustsend("stats-tube default\r\n").await;
    let stats = c.read_ok_body().await;
    assert!(
        stats.contains("current-jobs-ready: 0"),
        "unreadable job must leave the ready queue (auto-buried), got: {}",
        stats
    );
    assert!(
        stats.contains("current-jobs-buried: 1"),
        "unreadable job must be buried, got: {}",
        stats
    );

    // The tube is no longer wedged: a second reserve sees an empty ready heap
    // and times out instead of hitting the same error forever.
    c.mustsend("reserve-with-timeout 0\r\n").await;
    c.ckresp("TIMED_OUT\r\n").await;

    // reserve-job by id still targets the (now buried) job and surfaces the
    // read fault, since its body is still unreadable.
    c.mustsend("reserve-job 1\r\n").await;
    c.ckresp("INTERNAL_ERROR\r\n").await;

    // The buried job is still deletable — it never left the job table.
    c.mustsend("delete 1\r\n").await;
    c.ckresp("DELETED\r\n").await;
}

/// A WAL that runs out of disk must not leave the server acking puts it can
/// no longer persist. It used to drop the WAL and carry on in memory: strict
/// mode quietly became immediate acks, every later put got INSERTED, and a
/// restart lost all of them. Then it refused puts until restarted by hand.
/// Now it exits, as PostgreSQL does, and its restart recovers from the disk.
///
/// Runs the server as a child process with every file capped at 64 KiB
/// (RLIMIT_FSIZE), so the WAL segment hits EFBIG a few hundred puts in.
#[tokio::test]
async fn test_wal_disk_full_exits_and_loses_no_acked_job() {
    let dir = tempfile::tempdir().unwrap();
    let wal_path = dir.path().to_path_buf();

    let tmp_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = tmp_listener.local_addr().unwrap().port();
    drop(tmp_listener);

    let mut cmd = tokio::process::Command::new(env!("CARGO_BIN_EXE_tuber"));
    cmd.args([
        "server",
        "-l",
        "127.0.0.1",
        "-p",
        &port.to_string(),
        "-b",
        wal_path.to_str().unwrap(),
        "-i",
        "0",
        "--max-storage-bytes",
        "1g",
    ])
    .stdout(Stdio::null())
    .stderr(Stdio::null());
    // SIGXFSZ is ignored so an oversize write fails with EFBIG instead of
    // killing the process. Both calls are async-signal-safe.
    unsafe {
        cmd.pre_exec(|| {
            libc::signal(libc::SIGXFSZ, libc::SIG_IGN);
            let cap = libc::rlimit {
                rlim_cur: 64 * 1024,
                rlim_max: 64 * 1024,
            };
            if libc::setrlimit(libc::RLIMIT_FSIZE, &cap) != 0 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
    let mut child = cmd.spawn().expect("failed to start tuber subprocess");

    let mut stream = None;
    for _ in 0..40 {
        if let Ok(s) = TcpStream::connect(("127.0.0.1", port)).await {
            stream = Some(s);
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let (read_half, write_half) = stream
        .expect("server did not start accepting connections")
        .into_split();
    let mut c = TestConn {
        reader: BufReader::new(read_half),
        writer: write_half,
    };

    // Put until the disk fills: the put whose write fails gets no reply.
    let mut acked = Vec::new();
    let mut closed_at = None;
    for i in 0..20_000 {
        c.mustsend("put 0 0 60 1\r\nx\r\n").await;
        let mut line = String::new();
        match c.reader.read_line(&mut line).await {
            Ok(0) | Err(_) => {
                closed_at = Some(i);
                break;
            }
            Ok(_) => {}
        }
        let id = line
            .strip_prefix("INSERTED ")
            .unwrap_or_else(|| panic!("put #{i}: {line:?}"));
        acked.push(id.trim().parse::<u64>().unwrap());
    }
    let closed_at = closed_at.expect("the 64 KiB cap never failed a WAL write");
    let status = child.wait().await.unwrap();
    assert_eq!(
        status.code(),
        Some(tuber::server::EXIT_WAL_FAILED),
        "the disk filled at put #{closed_at}"
    );

    // Every job the server acked must survive.
    let srv = TestServer::start_with_wal(&wal_path).await;
    let mut c2 = srv.connect().await;
    let mut lost = Vec::new();
    for id in &acked {
        c2.mustsend(&format!("peek {id}\r\n")).await;
        if c2.readline().await.starts_with("FOUND") {
            c2.ckresp("x\r\n").await;
        } else {
            lost.push(*id);
        }
    }
    assert!(
        lost.is_empty(),
        "{} of {} acked jobs were lost (the disk filled at put #{closed_at}); first lost ids: {:?}",
        lost.len(),
        acked.len(),
        &lost[..lost.len().min(5)],
    );
}

/// Four WAL segments of one record each: put 1, put 2, delete 1, put 3.
/// Bodies are small enough to stay inline, so no TOAST is involved.
fn write_wal_one_record_per_segment(dir: &Path) {
    use tuber::job::Job;
    use tuber::wal::{StateChangeReason, Wal, WalConfig};
    let mut wal = Wal::open(dir, WalConfig::with_max_file_size(1)).unwrap();
    let mut jobs: Vec<Job> = (1..=3)
        .map(|id| {
            Job::new(
                id,
                0,
                Duration::ZERO,
                Duration::from_secs(60),
                b"x".to_vec(),
                "default",
            )
        })
        .collect();
    wal.write_put(&mut jobs[0]).unwrap();
    wal.write_put(&mut jobs[1]).unwrap();
    wal.write_state_change(
        &mut jobs[0],
        None,
        0,
        Duration::ZERO,
        0,
        StateChangeReason::None,
    )
    .unwrap();
    wal.write_put(&mut jobs[2]).unwrap();
    wal.sync().unwrap();
}

/// Flip the last byte of segment `seq`, inside its only record.
fn corrupt_wal_segment(dir: &Path, seq: u64) -> PathBuf {
    let seg = dir.join(format!("binlog.{seq:06}"));
    let mut data = std::fs::read(&seg).unwrap();
    let last = data.len() - 1;
    data[last] ^= 0xFF;
    std::fs::write(&seg, &data).unwrap();
    seg
}

/// Start `tuber server -b <dir>` with `extra` args; its exit status and log
/// if it exits within 10 s, or None if it is still running (and is killed).
async fn server_exit(dir: &Path, extra: &[&str]) -> Option<(std::process::ExitStatus, String)> {
    let mut cmd = tokio::process::Command::new(env!("CARGO_BIN_EXE_tuber"));
    cmd.args([
        "server",
        "-l",
        "127.0.0.1",
        "-p",
        "0",
        "-b",
        dir.to_str().unwrap(),
    ])
    .args(["--max-storage-bytes", "1g"])
    .args(extra)
    .env_remove("TUBER_WAL_SKIP_CORRUPT")
    .env_remove("TUBER_WAL_FORMAT")
    .stdout(Stdio::piped())
    .stderr(Stdio::null())
    .kill_on_drop(true);
    let child = cmd.spawn().expect("failed to start tuber subprocess");
    let out = tokio::time::timeout(Duration::from_secs(10), child.wait_with_output())
        .await
        .ok()?
        .unwrap();
    Some((
        out.status,
        String::from_utf8_lossy(&out.stdout).into_owned(),
    ))
}

#[tokio::test]
async fn test_server_refuses_to_start_on_a_damaged_older_wal_segment() {
    // Segment 3 of 4 holds job 1's delete. Replaying past it would bring
    // job 1 back, so the server must refuse to start and touch nothing.
    let dir = tempfile::tempdir().unwrap();
    write_wal_one_record_per_segment(dir.path());
    let seg = corrupt_wal_segment(dir.path(), 3);
    let damaged = std::fs::read(&seg).unwrap();

    let (status, log) = server_exit(dir.path(), &[])
        .await
        .expect("the server started on a damaged WAL instead of refusing");
    assert!(!status.success(), "{status:?}\n{log}");
    assert!(log.contains("binlog.000003"), "{log}");
    assert!(log.contains("--wal-skip-corrupt"), "{log}");
    assert_eq!(
        std::fs::read(&seg).unwrap(),
        damaged,
        "segment left as found"
    );
}

#[tokio::test]
async fn test_wal_skip_corrupt_starts_on_a_damaged_older_segment() {
    // The override replays what remains and keeps the damaged segment. Its
    // cost shows: job 1's delete was in the damaged record, so job 1 is back.
    // The damage is cut away, so a later start doesn't need the flag.
    let dir = tempfile::tempdir().unwrap();
    write_wal_one_record_per_segment(dir.path());
    let seg = corrupt_wal_segment(dir.path(), 3);

    let found = peek_ten(dir.path(), &["--wal-skip-corrupt"]).await;
    let ids: Vec<u64> = found.iter().map(|(id, _)| *id).collect();
    assert_eq!(ids, vec![1, 2, 3]);
    let mut sidecar = seg.into_os_string();
    sidecar.push(".corrupt");
    assert!(Path::new(&sidecar).exists(), "the damaged segment is kept");

    let found = peek_ten(dir.path(), &[]).await;
    let ids: Vec<u64> = found.iter().map(|(id, _)| *id).collect();
    assert_eq!(ids, vec![1, 2, 3]);
}

/// Put ten jobs with 300-byte bodies (so they go to TOAST) and shut down
/// once they are synced. Returns the path of the one TOAST segment, which is
/// also the newest.
async fn ten_toast_jobs(dir: &Path) -> PathBuf {
    let body = "b".repeat(300);
    {
        let srv = TestServer::start_with_wal(dir).await;
        let mut c = srv.connect().await;
        for id in 1..=10 {
            c.mustsend(&format!("put 0 0 60 {}\r\n{body}\r\n", body.len()))
                .await;
            c.ckresp(&format!("INSERTED {id}\r\n")).await;
        }
        // Let the 100 ms backstop sync run. `shutdown` aborts the server, a
        // crash, and bodies not yet synced may rightly be lost to one.
        tokio::time::sleep(Duration::from_millis(300)).await;
        drop(c);
        let _ = srv.shutdown();
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    dir.join("toast").join("body.000000")
}

/// [`ten_toast_jobs`], then make TOAST segment 0 an older segment by adding
/// an empty newer one in format `version`. Returns the path of segment 0.
async fn ten_toast_jobs_then_an_empty_segment(dir: &Path, version: u32) -> PathBuf {
    let seg = ten_toast_jobs(dir).await;
    let mut header = Vec::from(*b"TBOD");
    header.extend_from_slice(&version.to_le_bytes());
    header.extend_from_slice(&0u64.to_le_bytes());
    std::fs::write(dir.join("toast").join("body.000001"), header).unwrap();
    seg
}

/// [`ten_toast_jobs_then_an_empty_segment`] in the current format, so new
/// bodies go to the newer segment and it stays.
async fn ten_toast_jobs_in_an_older_segment(dir: &Path) -> PathBuf {
    ten_toast_jobs_then_an_empty_segment(dir, 2).await
}

/// Offset of body `n`'s (0-based) record header in a segment of 300-byte
/// bodies: the 16-byte file header, then 20-byte headers each followed by
/// its body.
fn toast_record(n: usize) -> usize {
    16 + n * (20 + 300)
}

/// Start `tuber server -b <dir>` with `extra` args, peek jobs 1 to 10, and
/// kill it. Returns the ids found, each with its body.
async fn peek_ten(dir: &Path, extra: &[&str]) -> Vec<(u64, String)> {
    let (mut child, port) = spawn_wal_server(dir, extra).await;
    let mut c = BufReader::new(TcpStream::connect(("127.0.0.1", port)).await.unwrap());
    let mut found = Vec::new();
    for id in 1..=10 {
        c.get_mut()
            .write_all(format!("peek {id}\r\n").as_bytes())
            .await
            .unwrap();
        let mut line = String::new();
        c.read_line(&mut line).await.unwrap();
        if line.starts_with("FOUND") {
            let mut body = String::new();
            c.read_line(&mut body).await.unwrap();
            found.push((id, body.trim_end().to_string()));
        }
    }
    child.kill().await.unwrap();
    child.wait().await.unwrap();
    found
}

#[tokio::test]
async fn test_server_refuses_to_start_on_a_damaged_newest_toast_segment() {
    // The review's repro exactly: one segment, so it is also the newest, and
    // a corrupt length in body 3 of 10. The scan took any damage in the
    // newest segment for a torn tail and truncated it there, and startup
    // dropped the eight jobs whose bodies went with it. But all ten bodies
    // were synced, so the WAL's recovery point says a crash can't have torn
    // them.
    let dir = tempfile::tempdir().unwrap();
    let seg = ten_toast_jobs(dir.path()).await;
    let len_field = toast_record(2) + 8;
    let mut data = std::fs::read(&seg).unwrap();
    data[len_field..len_field + 4].copy_from_slice(&u32::MAX.to_le_bytes());
    std::fs::write(&seg, &data).unwrap();

    let (status, log) = server_exit(dir.path(), &[])
        .await
        .expect("the server started on a damaged TOAST segment instead of refusing");
    assert!(!status.success(), "{status:?}\n{log}");
    assert!(log.contains("body.000000"), "{log}");
    assert!(log.contains("--wal-skip-corrupt"), "{log}");
    assert_eq!(std::fs::read(&seg).unwrap(), data, "segment left as found");
}

#[tokio::test]
async fn test_wal_skip_corrupt_keeps_a_copy_of_a_damaged_newest_toast_segment() {
    // The override starts with the bodies before the damage. The newest
    // segment is truncated so appends can continue, but a copy is kept,
    // and the next start needs no override.
    let dir = tempfile::tempdir().unwrap();
    let seg = ten_toast_jobs(dir.path()).await;
    let len_field = toast_record(2) + 8;
    let mut data = std::fs::read(&seg).unwrap();
    data[len_field..len_field + 4].copy_from_slice(&u32::MAX.to_le_bytes());
    std::fs::write(&seg, &data).unwrap();

    let found = peek_ten(dir.path(), &["--wal-skip-corrupt"]).await;
    let ids: Vec<u64> = found.iter().map(|(id, _)| *id).collect();
    assert_eq!(ids, vec![1, 2]);
    let mut copy = seg.clone().into_os_string();
    copy.push(".corrupt");
    assert_eq!(
        std::fs::read(&copy).expect("no .corrupt copy of the newest segment"),
        data
    );

    let ids: Vec<u64> = peek_ten(dir.path(), &[])
        .await
        .iter()
        .map(|(id, _)| *id)
        .collect();
    assert_eq!(
        ids,
        vec![1, 2],
        "a restart after the override needs no override"
    );
}

#[tokio::test]
async fn test_torn_tail_past_the_recovery_point_is_still_truncated() {
    // What a crash leaves: a partial record after the last synced body. That
    // is past the recovery point, so it is cut off quietly as before.
    let dir = tempfile::tempdir().unwrap();
    let seg = ten_toast_jobs(dir.path()).await;
    let mut data = std::fs::read(&seg).unwrap();
    let synced_len = data.len();
    data.extend_from_slice(&[0xAB; 30]);
    std::fs::write(&seg, &data).unwrap();

    let found = peek_ten(dir.path(), &[]).await;
    assert_eq!(found.len(), 10, "{found:?}");
    assert_eq!(std::fs::metadata(&seg).unwrap().len(), synced_len as u64);
}

#[tokio::test]
async fn test_a_v8_wal_without_body_crcs_upgrades_and_its_bodies_are_still_served() {
    // A v8 FullJob names its TOAST body by id alone. After the upgrade the
    // job takes the CRC TOAST holds, and is served as before, across
    // restarts.
    use tuber::job::{BodyRef, Job};
    use tuber::wal::serialize_full_job;
    let dir = tempfile::tempdir().unwrap();
    let body = vec![b'v'; 300];
    let body_id = {
        let bs = tuber::body_store::BodyStore::open(
            &dir.path().join("toast"),
            tuber::body_store::DEFAULT_SEGMENT_SIZE,
        )
        .unwrap();
        let id = bs.write_body(&body).unwrap();
        bs.fsync().unwrap();
        id
    };
    let mut job = Job::new(
        1,
        0,
        Duration::ZERO,
        Duration::from_secs(60),
        Vec::new(),
        "default",
    );
    job.body = BodyRef::External(body_id, None);
    let mut wal = Vec::from(*b"TWAL");
    wal.extend_from_slice(&8u32.to_le_bytes());
    wal.extend_from_slice(&0u32.to_le_bytes());
    wal.extend_from_slice(&serialize_full_job(&job, V10));
    std::fs::write(dir.path().join("binlog.000001"), wal).unwrap();

    for _ in 0..2 {
        let srv = TestServer::try_start_with_migrate_wal(dir.path(), true)
            .await
            .expect("starts with --migrate-wal");
        let mut c = srv.connect().await;
        c.mustsend("peek 1\r\n").await;
        c.ckresp("FOUND 1 300\r\n").await;
        c.ckresp(&format!("{}\r\n", String::from_utf8(body.clone()).unwrap()))
            .await;
        drop(c);
        let _ = srv.shutdown();
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

#[tokio::test]
async fn test_a_toast_body_that_is_not_the_one_the_wal_wrote_is_not_served() {
    // An intact record with the wrong bytes: its header and body CRCs agree
    // with each other, so TOAST alone can't tell. The WAL record carries the
    // CRC of the body it wrote, and the job is dropped rather than served
    // someone else's bytes.
    let dir = tempfile::tempdir().unwrap();
    let seg = ten_toast_jobs(dir.path()).await;
    let rec = toast_record(2);
    let mut data = std::fs::read(&seg).unwrap();
    let other = vec![b'c'; 300];
    data[rec + 20..rec + 20 + 300].copy_from_slice(&other);
    data[rec + 12..rec + 16].copy_from_slice(&crc32fast::hash(&other).to_le_bytes());
    let header_crc = crc32fast::hash(&data[rec..rec + 16]);
    data[rec + 16..rec + 20].copy_from_slice(&header_crc.to_le_bytes());
    std::fs::write(&seg, &data).unwrap();

    let found = peek_ten(dir.path(), &[]).await;
    let ids: Vec<u64> = found.iter().map(|(id, _)| *id).collect();
    assert_eq!(ids, vec![1, 2, 4, 5, 6, 7, 8, 9, 10], "{found:?}");
    assert!(found.iter().all(|(_, body)| body == &"b".repeat(300)));
}

#[tokio::test]
async fn test_server_refuses_to_start_on_a_damaged_older_toast_segment() {
    // The review's repro: a corrupt length in body 3 of 10. The scan took it
    // for a torn tail and truncated the segment there, and startup then
    // dropped the eight jobs whose bodies were gone.
    let dir = tempfile::tempdir().unwrap();
    let seg = ten_toast_jobs_in_an_older_segment(dir.path()).await;
    let len_field = 16 + 2 * (20 + 300) + 8;
    let mut data = std::fs::read(&seg).unwrap();
    data[len_field..len_field + 4].copy_from_slice(&u32::MAX.to_le_bytes());
    std::fs::write(&seg, &data).unwrap();

    let (status, log) = server_exit(dir.path(), &[])
        .await
        .expect("the server started on a damaged TOAST segment instead of refusing");
    assert!(!status.success(), "{status:?}\n{log}");
    assert!(log.contains("body.000000"), "{log}");
    assert!(log.contains("--wal-skip-corrupt"), "{log}");
    assert_eq!(std::fs::read(&seg).unwrap(), data, "segment left as found");
}

#[tokio::test]
async fn test_wal_skip_corrupt_starts_on_a_damaged_older_toast_segment() {
    // The override starts without the bodies from the damage on, keeping a
    // copy of the segment. Its cost shows: the jobs whose bodies are gone
    // are dropped at startup.
    let dir = tempfile::tempdir().unwrap();
    let seg = ten_toast_jobs_in_an_older_segment(dir.path()).await;
    let len_field = 16 + 2 * (20 + 300) + 8;
    let mut data = std::fs::read(&seg).unwrap();
    data[len_field..len_field + 4].copy_from_slice(&u32::MAX.to_le_bytes());
    std::fs::write(&seg, &data).unwrap();

    let found = peek_ten(dir.path(), &["--wal-skip-corrupt"]).await;
    let ids: Vec<u64> = found.iter().map(|(id, _)| *id).collect();
    assert_eq!(ids, vec![1, 2]);

    // The segment is cut at the damage, so a later start doesn't need the
    // flag.
    let found = peek_ten(dir.path(), &[]).await;
    let ids: Vec<u64> = found.iter().map(|(id, _)| *id).collect();
    assert_eq!(ids, vec![1, 2]);
    assert!(
        std::fs::read(&seg).unwrap() == data[..len_field - 8],
        "cut at the damage"
    );
    let mut copy = seg.into_os_string();
    copy.push(".corrupt");
    assert!(std::fs::read(copy).unwrap() == data, "the copy is whole");
}

#[tokio::test]
async fn test_server_refuses_damage_in_a_newest_toast_segment_sealed_before_the_recovery_point() {
    // An old-format newest segment never takes new bodies, so once its own
    // are dead the compactor deletes it, and the WAL's recovery point names a
    // segment that's gone. The one left newest was sealed before it: none of
    // it can be a write cut short by a crash, and damage there must stop
    // startup, not be truncated as a torn tail.
    let dir = tempfile::tempdir().unwrap();
    let seg = ten_toast_jobs_then_an_empty_segment(dir.path(), 1).await;
    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_tuber"))
        .args(["server", "-l", "127.0.0.1", "-p", "0"])
        .args([
            "-b",
            dir.path().to_str().unwrap(),
            "--max-storage-bytes",
            "1g",
        ])
        .env_remove("TUBER_WAL_SKIP_CORRUPT")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .expect("failed to start tuber subprocess");
    let newer = dir.path().join("toast").join("body.000001");
    for _ in 0..200 {
        if !newer.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        !newer.exists(),
        "the compactor never deleted the empty segment"
    );
    // Past a WAL sync, so the recovery point it opened with is on disk.
    tokio::time::sleep(Duration::from_millis(300)).await;
    child.kill().await.unwrap();
    child.wait().await.unwrap();

    let len_field = 16 + 2 * (20 + 300) + 8;
    let mut data = std::fs::read(&seg).unwrap();
    data[len_field..len_field + 4].copy_from_slice(&u32::MAX.to_le_bytes());
    std::fs::write(&seg, &data).unwrap();

    let (status, log) = server_exit(dir.path(), &[])
        .await
        .expect("the server started on a damaged TOAST segment instead of refusing");
    assert!(!status.success(), "{status:?}\n{log}");
    assert!(log.contains("recovery point"), "{log}");
    assert!(
        std::fs::read(&seg).unwrap() == data,
        "segment left as found"
    );
}

/// Every file and folder under `dir`, files with their bytes, so a test can
/// check that a refused start left the directory exactly as it found it.
fn dir_snapshot(dir: &Path) -> std::collections::BTreeMap<PathBuf, Option<Vec<u8>>> {
    let mut found = std::collections::BTreeMap::new();
    let mut todo = vec![dir.to_path_buf()];
    while let Some(d) = todo.pop() {
        for entry in std::fs::read_dir(&d).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                found.insert(path.clone(), None);
                todo.push(path);
            } else {
                found.insert(path.clone(), Some(std::fs::read(&path).unwrap()));
            }
        }
    }
    found
}

/// Give WAL segment `seq` the header a tuber writing format `version` would.
fn set_wal_segment_version(dir: &Path, seq: u64, version: u32) {
    let seg = dir.join(format!("binlog.{seq:06}"));
    let mut data = std::fs::read(&seg).unwrap();
    data[4..8].copy_from_slice(&version.to_le_bytes());
    std::fs::write(&seg, &data).unwrap();
}

/// Start a server on `dir` with `extra` args, expecting it to refuse
/// because a newer tuber wrote `segment`, in `format`. Checks the message
/// and that nothing under `dir` changed.
async fn assert_refused_as_newer(dir: &Path, extra: &[&str], segment: &str, format: &str) {
    let before = dir_snapshot(dir);
    let (status, log) = server_exit(dir, extra)
        .await
        .expect("the server started on a directory a newer tuber wrote");
    assert!(!status.success(), "{status:?}\n{log}");
    assert!(
        log.contains(&format!(
            "{segment} was written by a newer tuber ({format})"
        )),
        "{log}"
    );
    assert!(
        log.contains("Start the newer version, or restore the backup taken before upgrading."),
        "{log}"
    );
    assert!(
        log.contains("If no newer tuber has run on this directory, the header is damaged"),
        "{log}"
    );
    // Not the damage message, whose way out would start without the segment.
    assert!(!log.contains("--wal-skip-corrupt"), "{log}");
    assert!(dir_snapshot(dir) == before, "the directory was changed");
}

/// The format a WAL one version ahead of this binary's would be in.
fn next_wal_format() -> String {
    let v = tuber::wal::WAL_VERSION_MAX;
    format!("WAL v{}; this binary reads v3-v{v}", v + 1)
}

#[tokio::test]
async fn test_server_refuses_a_newest_wal_segment_a_newer_tuber_wrote() {
    // A rollback: the newer tuber's first segment is the newest. Taken for
    // damage, it was quarantined and the server came up without its records.
    let dir = tempfile::tempdir().unwrap();
    write_wal_one_record_per_segment(dir.path());
    set_wal_segment_version(dir.path(), 4, tuber::wal::WAL_VERSION_MAX + 1);

    assert_refused_as_newer(dir.path(), &[], "binlog.000004", &next_wal_format()).await;
}

#[tokio::test]
async fn test_server_refuses_an_older_wal_segment_a_newer_tuber_wrote() {
    // Taken for damage, an older one stopped startup, but the message
    // suggested --wal-skip-corrupt, which would start without it.
    let dir = tempfile::tempdir().unwrap();
    write_wal_one_record_per_segment(dir.path());
    set_wal_segment_version(dir.path(), 3, tuber::wal::WAL_VERSION_MAX + 1);

    assert_refused_as_newer(dir.path(), &[], "binlog.000003", &next_wal_format()).await;
}

#[tokio::test]
async fn test_wal_skip_corrupt_still_refuses_a_wal_segment_a_newer_tuber_wrote() {
    // The switch is for damage, and this isn't damage.
    let dir = tempfile::tempdir().unwrap();
    write_wal_one_record_per_segment(dir.path());
    set_wal_segment_version(dir.path(), 4, tuber::wal::WAL_VERSION_MAX + 1);

    assert_refused_as_newer(
        dir.path(),
        &["--wal-skip-corrupt"],
        "binlog.000004",
        &next_wal_format(),
    )
    .await;
}

#[tokio::test]
async fn test_refusing_a_newer_wal_segment_leaves_toast_untouched() {
    // The newer tuber's segment holds only its header, so the recovery point
    // the WAL names is an older segment's. Past it, plant a torn tail, which
    // opening TOAST would cut away.
    let dir = tempfile::tempdir().unwrap();
    let toast_seg = ten_toast_jobs(dir.path()).await;
    let mut data = std::fs::read(&toast_seg).unwrap();
    data.extend_from_slice(&[0xAB; 7]);
    std::fs::write(&toast_seg, &data).unwrap();
    let newest = std::fs::read_dir(dir.path())
        .unwrap()
        .filter_map(|e| {
            let name = e.unwrap().file_name().into_string().unwrap();
            name.strip_prefix("binlog.")?.parse::<u64>().ok()
        })
        .max()
        .unwrap();
    let segment = format!("binlog.{:06}", newest + 1);
    let mut header = Vec::from(*b"TWAL");
    header.extend_from_slice(&(tuber::wal::WAL_VERSION_MAX + 1).to_le_bytes());
    header.extend_from_slice(&0u32.to_le_bytes());
    std::fs::write(dir.path().join(&segment), header).unwrap();

    assert_refused_as_newer(dir.path(), &[], &segment, &next_wal_format()).await;
}

#[tokio::test]
async fn test_a_newest_wal_segment_shorter_than_its_header_is_still_removed() {
    // What a crash leaves between creating a segment and writing its header,
    // even one that got as far as a newer version: it holds no records.
    let dir = tempfile::tempdir().unwrap();
    write_wal_one_record_per_segment(dir.path());
    let mut partial = Vec::from(*b"TWAL");
    partial.extend_from_slice(&(tuber::wal::WAL_VERSION_MAX + 1).to_le_bytes());
    let seg = dir.path().join("binlog.000005");
    std::fs::write(&seg, partial).unwrap();

    let found = peek_ten(dir.path(), &[]).await;
    let ids: Vec<u64> = found.iter().map(|(id, _)| *id).collect();
    assert_eq!(ids, vec![2, 3]);
    assert!(!seg.exists(), "the empty segment is removed");
    let corrupt: Vec<_> = dir_snapshot(dir.path())
        .into_keys()
        .filter(|p| p.to_string_lossy().contains(".corrupt"))
        .collect();
    assert!(corrupt.is_empty(), "quarantined: {corrupt:?}");
}

#[tokio::test]
async fn test_a_wal_version_no_tuber_could_have_written_is_damage() {
    // Bytes 4..8 garbled, the magic intact: no newer tuber, so the
    // damage path, which --wal-skip-corrupt can get past.
    let dir = tempfile::tempdir().unwrap();
    write_wal_one_record_per_segment(dir.path());
    let version = tuber::wal::WAL_VERSION_MAX + tuber::wal::NEWER_FORMAT_SPAN + 1;
    set_wal_segment_version(dir.path(), 3, version);

    let (status, log) = server_exit(dir.path(), &[])
        .await
        .expect("the server started on a damaged WAL instead of refusing");
    assert!(!status.success(), "{status:?}\n{log}");
    assert!(log.contains("binlog.000003 has a bad header"), "{log}");
    assert!(log.contains("--wal-skip-corrupt"), "{log}");
    assert!(!log.contains("newer tuber"), "{log}");

    // Job 1's delete was in segment 3, so job 1 is back.
    let found = peek_ten(dir.path(), &["--wal-skip-corrupt"]).await;
    let ids: Vec<u64> = found.iter().map(|(id, _)| *id).collect();
    assert_eq!(ids, vec![1, 2, 3]);
}

#[tokio::test]
async fn test_a_toast_version_no_tuber_could_have_written_is_damage() {
    // It stopped startup with or without --wal-skip-corrupt, as "TOAST bad
    // version". Now it's damage like a bad magic, which the switch moves aside.
    let dir = tempfile::tempdir().unwrap();
    ten_toast_jobs_then_an_empty_segment(dir.path(), 0x0900_0000).await;
    let seg = dir.path().join("toast").join("body.000001");

    let (status, log) = server_exit(dir.path(), &[])
        .await
        .expect("the server started on a damaged TOAST segment instead of refusing");
    assert!(!status.success(), "{status:?}\n{log}");
    assert!(log.contains("body.000001 has a bad file header"), "{log}");
    assert!(log.contains("--wal-skip-corrupt"), "{log}");
    assert!(seg.exists(), "segment left as found");

    let found = peek_ten(dir.path(), &["--wal-skip-corrupt"]).await;
    assert_eq!(found.len(), 10, "{found:?}");
    assert!(!seg.exists(), "the damaged segment is moved aside");
    let mut aside = seg.into_os_string();
    aside.push(".corrupt");
    assert!(Path::new(&aside).exists(), "the damaged segment is kept");
}

#[tokio::test]
async fn test_server_refuses_a_toast_segment_a_newer_tuber_wrote() {
    // TOAST refused it already, as "TOAST bad version: 3".
    let dir = tempfile::tempdir().unwrap();
    ten_toast_jobs_then_an_empty_segment(dir.path(), 3).await;
    let format = "TOAST v3; this binary reads v1-v2";

    assert_refused_as_newer(dir.path(), &[], "body.000001", format).await;
    assert_refused_as_newer(dir.path(), &["--wal-skip-corrupt"], "body.000001", format).await;
}

/// Wait up to 5 s for WAL segment `seq` to be garbage-collected.
async fn wal_segment_collected(dir: &Path, seq: u64) -> bool {
    let seg = dir.join(format!("binlog.{seq:06}"));
    for _ in 0..100 {
        if !seg.exists() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    false
}

/// Start a server on `dir`, run `f` against one connection, and shut down.
async fn with_wal_server<F, Fut>(dir: &Path, f: F)
where
    F: FnOnce(TestConn) -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    let srv = TestServer::start_with_wal(dir).await;
    f(srv.connect().await).await;
    let _ = srv.shutdown();
    tokio::time::sleep(Duration::from_millis(200)).await;
}

#[tokio::test]
async fn test_idp_cooldown_survives_restarts_after_its_segment_is_collected() {
    // The cooldown was rebuilt from the delete record plus the job's own put
    // record. Once the segment holding them was collected, a restart lost
    // the cooldown, and the key was free again before its TTL.
    let dir = tempfile::tempdir().unwrap();
    with_wal_server(dir.path(), |mut c| async move {
        c.mustsend("put 0 0 60 1 idp:KEY:3600\r\na\r\n").await;
        c.ckresp("INSERTED 1\r\n").await;
        c.mustsend("delete 1\r\n").await;
        c.ckresp("DELETED\r\n").await;
    })
    .await;

    let d = dir.path().to_path_buf();
    with_wal_server(dir.path(), |mut c| async move {
        c.mustsend("put 0 0 60 1 idp:KEY:3600\r\na\r\n").await;
        c.ckresp("INSERTED 1 DELETED\r\n").await;
        assert!(
            wal_segment_collected(&d, 1).await,
            "the first segment was never collected"
        );
    })
    .await;

    with_wal_server(dir.path(), |mut c| async move {
        c.mustsend("put 0 0 60 1 idp:KEY:3600\r\na\r\n").await;
        c.ckresp("INSERTED 1 DELETED\r\n").await;
    })
    .await;
}

#[tokio::test]
async fn test_job_ids_never_go_backwards_after_wal_gc() {
    // The next id was one past the highest id in the records left on disk.
    // Compaction moved job 1 forward and collected the segment holding jobs
    // 2-5, so the next put got id 2 again.
    let dir = tempfile::tempdir().unwrap();
    with_wal_server(dir.path(), |mut c| async move {
        for id in 1..=5 {
            c.mustsend("put 0 0 60 1\r\na\r\n").await;
            c.ckresp(&format!("INSERTED {id}\r\n")).await;
        }
        for id in 2..=5 {
            c.mustsend(&format!("delete {id}\r\n")).await;
            c.ckresp("DELETED\r\n").await;
        }
    })
    .await;

    let d = dir.path().to_path_buf();
    with_wal_server(dir.path(), |_c| async move {
        assert!(
            wal_segment_collected(&d, 1).await,
            "the first segment was never collected"
        );
    })
    .await;

    with_wal_server(dir.path(), |mut c| async move {
        c.mustsend("put 0 0 60 1\r\na\r\n").await;
        c.ckresp("INSERTED 6\r\n").await;
    })
    .await;
}

#[tokio::test]
async fn test_flush_tube_cooldowns_stay_cleared_after_a_restart() {
    // flush-tube cleared cooldowns in memory only. The delete record that
    // made the cooldown was still in the WAL, so a restart brought it back.
    let dir = tempfile::tempdir().unwrap();
    with_wal_server(dir.path(), |mut c| async move {
        c.mustsend("put 0 0 60 1 idp:KEY:3600\r\na\r\n").await;
        c.ckresp("INSERTED 1\r\n").await;
        c.mustsend("delete 1\r\n").await;
        c.ckresp("DELETED\r\n").await;
        c.mustsend("flush-tube default\r\n").await;
        c.ckresp("FLUSHED 0\r\n").await;
    })
    .await;

    with_wal_server(dir.path(), |mut c| async move {
        c.mustsend("put 0 0 60 1 idp:KEY:3600\r\na\r\n").await;
        c.ckresp("INSERTED 2\r\n").await;
    })
    .await;
}

/// A v7 WAL, as tuber 0.15 wrote it: job `id` put with `idp:KEY:3600` and
/// deleted, its delete record carrying the cooldown's expiry.
fn write_v7_wal_with_cooldown(dir: &Path, id: u64) {
    use tuber::job::{HeldUntil, Job, JobExt};
    use tuber::wal::{StateChange, serialize_full_job, serialize_state_change};
    let mut job = Job::new(
        id,
        0,
        Duration::ZERO,
        Duration::from_secs(60),
        b"a".to_vec(),
        "default",
    );
    job.set_ext(JobExt {
        idempotency_key: Some(("KEY".to_string(), HeldUntil::Deleted(3600))),
        ..Default::default()
    });
    let expiry = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
        + 3600;
    let mut file = Vec::from(*b"TWAL");
    file.extend_from_slice(&7u32.to_le_bytes());
    file.extend_from_slice(&0u32.to_le_bytes());
    file.extend_from_slice(&serialize_full_job(&job, V10));
    file.extend_from_slice(&serialize_state_change(
        &StateChange {
            job_id: id,
            expiry_epoch_secs: expiry,
            ..StateChange::default()
        },
        V10,
    ));
    std::fs::create_dir_all(dir).unwrap();
    std::fs::write(dir.join("binlog.000001"), file).unwrap();
}

#[tokio::test]
async fn test_v7_cooldown_survives_the_upgrade_and_its_segment_being_collected() {
    let dir = tempfile::tempdir().unwrap();
    write_v7_wal_with_cooldown(dir.path(), 1);

    let d = dir.path().to_path_buf();
    with_wal_server(dir.path(), |mut c| async move {
        c.mustsend("put 0 0 60 1 idp:KEY:3600\r\na\r\n").await;
        c.ckresp("INSERTED 1 DELETED\r\n").await;
        assert!(
            wal_segment_collected(&d, 1).await,
            "the v7 segment was never collected"
        );
    })
    .await;

    with_wal_server(dir.path(), |mut c| async move {
        c.mustsend("put 0 0 60 1 idp:KEY:3600\r\na\r\n").await;
        c.ckresp("INSERTED 1 DELETED\r\n").await;
    })
    .await;
}

#[tokio::test]
async fn test_v7_wal_needs_migrate_wal_and_says_nothing_is_rewritten() {
    let dir = tempfile::tempdir().unwrap();
    write_v7_wal_with_cooldown(dir.path(), 1);
    let msg = match TestServer::try_start_with_migrate_wal(dir.path(), false).await {
        Ok(_) => panic!("server must refuse a v7 WAL without --migrate-wal"),
        Err(e) => e.to_string(),
    };
    assert!(msg.contains("v7") && msg.contains("--migrate-wal"), "{msg}");
    assert!(msg.contains("No records are rewritten"), "{msg}");
    assert!(
        !msg.contains("TOAST"),
        "the inline-body note is for pre-v5 WALs only: {msg}"
    );
}

#[tokio::test]
async fn test_restart_after_migrate_wal_needs_no_flag_while_a_v7_segment_remains() {
    // What a --migrate-wal start leaves when compaction hasn't emptied the
    // old segment: the v7 segment, still holding a live job, and the v8
    // segment that start opened (header + IdMark, as create_next_file writes
    // it). Compaction only runs once the WAL is two-thirds waste, so a busy
    // queue keeps the v7 segment for as long as its jobs live. The gate
    // looked at every segment and refused each restart until then.
    let dir = tempfile::tempdir().unwrap();
    let mut v7 = Vec::from(*b"TWAL");
    v7.extend_from_slice(&7u32.to_le_bytes());
    v7.extend_from_slice(&0u32.to_le_bytes());
    v7.extend_from_slice(&tuber::wal::serialize_full_job(
        &tuber::job::Job::new(
            1,
            0,
            Duration::ZERO,
            Duration::from_secs(60),
            b"a".to_vec(),
            "default",
        ),
        V10,
    ));
    std::fs::write(dir.path().join("binlog.000001"), v7).unwrap();
    let mut v8 = Vec::from(*b"TWAL");
    v8.extend_from_slice(&tuber::wal::WAL_VERSION.to_le_bytes());
    v8.extend_from_slice(&0u32.to_le_bytes());
    v8.extend_from_slice(&tuber::wal::serialize_id_mark(1, tuber::wal::WAL_VERSION));
    std::fs::write(dir.path().join("binlog.000002"), v8).unwrap();

    let srv = match TestServer::try_start_with_migrate_wal(dir.path(), false).await {
        Ok(srv) => srv,
        Err(e) => panic!("a WAL already upgraded to v8 must start without --migrate-wal: {e}"),
    };
    let mut c = srv.connect().await;
    c.mustsend("peek 1\r\n").await;
    c.ckresp("FOUND 1 1\r\n").await;
    c.ckresp("a\r\n").await;
}

#[tokio::test]
async fn test_restored_con_limit_does_not_outlive_its_job() {
    // Restore registered every job's con: limit up front. A limit is only
    // dropped when the key's last reservation ends, so a con:k:5 job deleted
    // without ever being reserved left k at 5, and two con:k jobs ran at once.
    let dir = tempfile::tempdir().unwrap();
    with_wal_server(dir.path(), |mut c| async move {
        c.mustsend("put 0 0 60 1 con:k:5\r\na\r\n").await;
        c.ckresp("INSERTED 1\r\n").await;
    })
    .await;

    with_wal_server(dir.path(), |mut c| async move {
        c.mustsend("delete 1\r\n").await;
        c.ckresp("DELETED\r\n").await;
        for id in 2..=3 {
            c.mustsend("put 0 0 60 1 con:k\r\nb\r\n").await;
            c.ckresp(&format!("INSERTED {id}\r\n")).await;
        }
        c.mustsend("reserve-with-timeout 0\r\n").await;
        c.ckresp("RESERVED 2 1\r\n").await;
        c.ckresp("b\r\n").await;
        c.mustsend("reserve-with-timeout 0\r\n").await;
        c.ckresp("TIMED_OUT\r\n").await;
    })
    .await;
}

#[tokio::test]
async fn test_restored_con_key_takes_the_strictest_limit() {
    let dir = tempfile::tempdir().unwrap();
    with_wal_server(dir.path(), |mut c| async move {
        c.mustsend("put 0 0 60 1 con:k:3\r\na\r\n").await;
        c.ckresp("INSERTED 1\r\n").await;
        c.mustsend("put 10 0 60 1 con:k\r\nb\r\n").await;
        c.ckresp("INSERTED 2\r\n").await;
        c.mustsend("put 0 0 60 1 con:k:3\r\nc\r\n").await;
        c.ckresp("INSERTED 3\r\n").await;
    })
    .await;

    // Job 2 still holds k to one at a time after the restart.
    with_wal_server(dir.path(), |mut c| async move {
        c.mustsend("reserve-with-timeout 0\r\n").await;
        c.ckresp("RESERVED 1 1\r\n").await;
        c.ckresp("a\r\n").await;
        c.mustsend("reserve-with-timeout 0\r\n").await;
        c.ckresp("TIMED_OUT\r\n").await;
    })
    .await;
}

#[tokio::test]
async fn test_restart_does_not_hold_a_released_after_job_again() {
    // Three aft:g jobs, each released: job 1 at put, as g had no job yet;
    // job 3 when g's job 2 was deleted; job 4 when its delay ran out. Then
    // job 5 joins g. A restart doesn't hold any of them again, not even
    // job 1, which was running.
    let dir = tempfile::tempdir().unwrap();
    with_wal_server(dir.path(), |mut c| async move {
        c.mustsend("put 0 0 60 1 aft:g\r\na\r\n").await;
        c.ckresp("INSERTED 1\r\n").await;
        c.mustsend("put 10 0 60 1 grp:g\r\ng\r\n").await;
        c.ckresp("INSERTED 2\r\n").await;
        c.mustsend("put 0 0 60 1 aft:g\r\na\r\n").await;
        c.ckresp("INSERTED 3\r\n").await;
        c.mustsend("delete 2\r\n").await;
        c.ckresp("DELETED\r\n").await;
        c.mustsend("put 0 1 60 1 aft:g\r\na\r\n").await;
        c.ckresp("INSERTED 4\r\n").await;
        tokio::time::sleep(Duration::from_millis(1500)).await;
        for id in [3, 4] {
            c.mustsend(&format!("stats-job {id}\r\n")).await;
            let body = c.read_ok_body().await;
            assert!(body.contains("state: ready"), "job {id}: {body}");
        }
        c.mustsend("put 10 0 60 1 grp:g\r\ng\r\n").await;
        c.ckresp("INSERTED 5\r\n").await;
        c.mustsend("reserve-with-timeout 0\r\n").await;
        c.ckresp("RESERVED 1 1\r\n").await;
        c.ckresp("a\r\n").await;
    })
    .await;

    with_wal_server(dir.path(), |mut c| async move {
        for id in [1, 3, 4, 5] {
            c.mustsend(&format!("stats-job {id}\r\n")).await;
            let body = c.read_ok_body().await;
            assert!(body.contains("state: ready"), "job {id}: {body}");
        }
    })
    .await;
}

#[tokio::test]
async fn test_restart_keeps_the_group_waits_a_cycle_is_checked_against() {
    // Job 1 waits on y, and job 2 on z. A restart must still know both, or
    // it accepts the puts that would close a cycle through them.
    let dir = tempfile::tempdir().unwrap();
    with_wal_server(dir.path(), |mut c| async move {
        c.mustsend("put 0 3600 60 1 grp:x aft:y\r\na\r\n").await;
        c.ckresp("INSERTED 1\r\n").await;
        c.mustsend("put 0 0 60 1 grp:z\r\ns\r\n").await;
        c.ckresp("INSERTED 2\r\n").await;
        c.mustsend("put 0 0 60 1 grp:y aft:z\r\nb\r\n").await;
        c.ckresp("INSERTED 3\r\n").await;
    })
    .await;

    with_wal_server(dir.path(), |mut c| async move {
        c.mustsend("put 0 0 60 1 grp:y aft:x\r\nb\r\n").await;
        c.ckresp("BAD_FORMAT CYCLE\r\n").await;
        c.mustsend("put 0 0 60 1 grp:z aft:x\r\nb\r\n").await;
        c.ckresp("BAD_FORMAT CYCLE\r\n").await;
    })
    .await;
}

#[tokio::test]
async fn test_restored_delayed_and_held_jobs_do_not_hold_their_con_key() {
    // Jobs 2 and 3 ask for one at a time, but job 2 isn't due for an hour
    // and job 3 waits on group g. After a restart, neither holds jobs 4 and
    // 5 to one at a time.
    let dir = tempfile::tempdir().unwrap();
    with_wal_server(dir.path(), |mut c| async move {
        c.mustsend("put 10 0 60 1 grp:g\r\ng\r\n").await;
        c.ckresp("INSERTED 1\r\n").await;
        c.mustsend("put 0 3600 60 1 con:k\r\nd\r\n").await;
        c.ckresp("INSERTED 2\r\n").await;
        c.mustsend("put 0 0 60 1 aft:g con:k\r\nh\r\n").await;
        c.ckresp("INSERTED 3\r\n").await;
        for id in 4..=5 {
            c.mustsend("put 0 0 60 1 con:k:2\r\nr\r\n").await;
            c.ckresp(&format!("INSERTED {id}\r\n")).await;
        }
    })
    .await;

    with_wal_server(dir.path(), |mut c| async move {
        for id in 4..=5 {
            c.mustsend("reserve-with-timeout 0\r\n").await;
            c.ckresp(&format!("RESERVED {id} 1\r\n")).await;
            c.ckresp("r\r\n").await;
        }
    })
    .await;
}

/// Strict mode: a put-batch is acked once its jobs are on disk, small bodies
/// and TOAST ones alike, and a restart brings them all back in their tube.
#[tokio::test]
async fn test_put_batch_survives_restart_at_sync_zero() {
    let dir = tempfile::tempdir().unwrap();
    let srv = TestServer::start_with_wal_sync_zero(dir.path()).await;
    let mut c = srv.connect().await;
    c.mustsend("use batch\r\n").await;
    c.ckresp("USING batch\r\n").await;

    let big = "x".repeat(1000);
    let bodies = ["one", big.as_str(), "three"];
    let mut frame = String::new();
    for (i, body) in bodies.iter().enumerate() {
        frame.push_str(&format!("{i} 0 60 {} idp:k{i}\r\n{body}\r\n", body.len()));
    }
    c.mustsend(&format!("put-batch 3 {}\r\n{frame}", frame.len()))
        .await;
    c.ckresp("INSERTED_BATCH 3\r\n").await;
    for id in 1..=3 {
        c.ckresp(&format!("INSERTED {id}\r\n")).await;
    }
    drop(c);
    let dir_path = srv.shutdown();
    tokio::time::sleep(Duration::from_millis(200)).await;

    let srv = TestServer::start_with_wal(&dir_path).await;
    let mut c = srv.connect().await;
    for (i, body) in bodies.iter().enumerate() {
        let id = i + 1;
        c.mustsend(&format!("peek {id}\r\n")).await;
        c.ckresp(&format!("FOUND {id} {}\r\n", body.len())).await;
        c.ckresp(&format!("{body}\r\n")).await;
        c.mustsend(&format!("stats-job {id}\r\n")).await;
        let stats = c.read_ok_body().await;
        assert!(
            stats.contains("tube: \"batch\"") || stats.contains("tube: batch"),
            "{stats}"
        );
        assert!(stats.contains(&format!("pri: {i}\n")), "{stats}");
    }
    // The idp: keys came back too: a resend dedups.
    c.mustsend("use batch\r\n").await;
    c.ckresp("USING batch\r\n").await;
    c.mustsend(&format!("put-batch 3 {}\r\n{frame}", frame.len()))
        .await;
    c.ckresp("INSERTED_BATCH 3\r\n").await;
    for id in 1..=3 {
        c.ckresp(&format!("INSERTED {id} READY\r\n")).await;
    }
}

// --- tuber check ---

/// Run `tuber check -b <dir>` with `extra` args, its copy in a scratch
/// folder of its own, and check it removed the copy. Returns the exit code
/// and what it printed, stdout then stderr.
async fn run_check(dir: &Path, extra: &[&str]) -> (i32, String) {
    let scratch = tempfile::tempdir().unwrap();
    let out = tokio::process::Command::new(env!("CARGO_BIN_EXE_tuber"))
        .args(["check", "-b", dir.to_str().unwrap()])
        .args(["--scratch", scratch.path().to_str().unwrap()])
        .args(extra)
        .env_remove("TUBER_BINLOG_DIR")
        .env_remove("TUBER_WAL_SKIP_CORRUPT")
        .env_remove("TUBER_MIGRATE_WAL")
        .env_remove("TUBER_WAL_FORMAT")
        .output()
        .await
        .unwrap();
    let left: Vec<_> = std::fs::read_dir(scratch.path()).unwrap().collect();
    assert!(left.is_empty(), "the copy was left behind: {left:?}");
    let mut report = String::from_utf8_lossy(&out.stdout).into_owned();
    report.push_str(&String::from_utf8_lossy(&out.stderr));
    (out.status.code().expect("exited"), report)
}

/// The rest of the report's line for `field`, e.g. "Jobs".
fn report_line<'a>(report: &'a str, field: &str) -> &'a str {
    report
        .lines()
        .find_map(|l| l.strip_prefix(field).filter(|rest| rest.starts_with(' ')))
        .unwrap_or_else(|| panic!("no {field} line in:\n{report}"))
        .trim()
}

/// `key: value` from a `stats` reply.
fn stat(stats: &str, key: &str) -> u64 {
    stats
        .lines()
        .find_map(|l| l.strip_prefix(&format!("{key}: ")))
        .unwrap_or_else(|| panic!("no {key} in:\n{stats}"))
        .parse()
        .unwrap()
}

/// A start over --max-jobs-size serves, so the check says it opens, and that
/// it refuses puts.
#[tokio::test]
async fn test_check_reports_a_start_over_the_memory_budget() {
    let dir = tempfile::tempdir().unwrap();
    let srv = TestServer::start_with_wal(dir.path()).await;
    let mut c = srv.connect().await;
    for id in 1..=5 {
        c.mustsend("put 0 0 60 1\r\nx\r\n").await;
        c.ckresp(&format!("INSERTED {id}\r\n")).await;
    }
    drop(c);
    let wal_dir = srv.shutdown();
    tokio::time::sleep(Duration::from_millis(200)).await;

    let size = 5 * job_cost(1);
    let (code, report) = run_check(&wal_dir, &["--max-jobs-size", &(size - 1).to_string()]).await;
    assert_eq!(code, 0, "{report}");
    assert!(
        report_line(&report, "Startup").contains("refuses puts until it's under --max-jobs-size"),
        "{report}"
    );

    let (code, report) = run_check(&wal_dir, &["--max-jobs-size", &size.to_string()]).await;
    assert_eq!(code, 0, "{report}");
    assert_eq!(report_line(&report, "Startup"), "opens cleanly", "{report}");
}

/// Make everything under `dir` read-only, or writable again, as a
/// read-only mount would.
fn set_read_only(dir: &Path, read_only: bool) {
    use std::os::unix::fs::PermissionsExt;
    let mut paths: Vec<PathBuf> = dir_snapshot(dir).into_keys().collect();
    paths.push(dir.to_path_buf());
    // Folders last when locking, first when unlocking, so each is reachable.
    if !read_only {
        paths.reverse();
    }
    for path in paths {
        let mode = match (path.is_dir(), read_only) {
            (true, true) => 0o555,
            (true, false) => 0o755,
            (false, true) => 0o444,
            (false, false) => 0o644,
        };
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).unwrap();
    }
}

/// A read-only disk image of `dir`, mounted until dropped.
#[cfg(target_os = "macos")]
struct ReadOnlyImage(tempfile::TempDir);

#[cfg(target_os = "macos")]
impl ReadOnlyImage {
    fn of(dir: &Path) -> ReadOnlyImage {
        let at = tempfile::tempdir().unwrap();
        let (image, mount) = (at.path().join("image.dmg"), at.path().join("mnt"));
        std::fs::create_dir(&mount).unwrap();
        hdiutil(&["makehybrid", "-quiet", "-hfs", "-o"], &[&image, dir]);
        hdiutil(
            &["attach", "-quiet", "-readonly", "-nobrowse", "-mountpoint"],
            &[&mount, &image],
        );
        ReadOnlyImage(at)
    }

    fn path(&self) -> PathBuf {
        self.0.path().join("mnt")
    }
}

#[cfg(target_os = "macos")]
impl Drop for ReadOnlyImage {
    fn drop(&mut self) {
        hdiutil(&["detach", "-quiet", "-force"], &[&self.path()]);
    }
}

#[cfg(target_os = "macos")]
fn hdiutil(args: &[&str], paths: &[&Path]) {
    let status = std::process::Command::new("hdiutil")
        .args(args)
        .args(paths)
        .status()
        .unwrap();
    assert!(status.success(), "hdiutil {args:?} {paths:?}: {status}");
}

/// macOS refuses an fsync on a read-only volume, where Linux has nothing to
/// do and says so. The check fsyncs what it's about to copy.
#[cfg(target_os = "macos")]
#[tokio::test]
async fn test_check_reads_a_read_only_volume() {
    let dir = tempfile::tempdir().unwrap();
    {
        let srv = TestServer::start_with_wal(dir.path()).await;
        let mut c = srv.connect().await;
        // Too big to keep inline, so there's a TOAST segment to read too.
        let body = "a".repeat(300);
        c.mustsend(&format!("put 0 0 60 {}\r\n{body}\r\n", body.len()))
            .await;
        c.ckresp("INSERTED 1\r\n").await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        drop(c);
        let _ = srv.shutdown();
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    let image = ReadOnlyImage::of(dir.path());
    let (code, report) = run_check(&image.path(), &[]).await;
    assert_eq!(code, 0, "{report}");
    assert_eq!(report_line(&report, "Startup"), "opens cleanly");
}

#[tokio::test]
async fn test_check_reports_a_clean_directory_as_its_server_counted_it() {
    let dir = tempfile::tempdir().unwrap();
    let stats = {
        let srv = TestServer::start_with_wal(dir.path()).await;
        let mut c = srv.connect().await;
        // Too big to keep inline, so the start opens TOAST's segment, which
        // a read-only source's mode mustn't stop on the copy.
        let body = "a".repeat(300);
        for tube in ["fetch", "fetch", "mail"] {
            c.mustsend(&format!("use {tube}\r\n")).await;
            c.readline().await;
            c.mustsend(&format!("put 0 0 60 {}\r\n{body}\r\n", body.len()))
                .await;
            c.readline().await;
        }
        c.mustsend("put 0 3600 60 1\r\nb\r\n").await;
        c.readline().await;
        c.mustsend("put 0 0 60 1 idp:KEY:3600\r\nc\r\n").await;
        c.ckresp("INSERTED 5\r\n").await;
        c.mustsend("reserve-job 5\r\n").await;
        c.readline().await;
        c.readline().await;
        c.mustsend("bury 5 0\r\n").await;
        c.ckresp("BURIED\r\n").await;
        c.mustsend("put 0 0 60 1 idp:GONE:3600\r\nd\r\n").await;
        c.ckresp("INSERTED 6\r\n").await;
        c.mustsend("delete 6\r\n").await;
        c.ckresp("DELETED\r\n").await;
        c.mustsend("stats\r\n").await;
        let stats = c.read_ok_body().await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        drop(c);
        let _ = srv.shutdown();
        tokio::time::sleep(Duration::from_millis(200)).await;
        stats
    };

    let before = dir_snapshot(dir.path());
    assert!(
        before.keys().any(|p| p.ends_with("toast/body.000000")),
        "{before:?}"
    );
    set_read_only(dir.path(), true);
    let (code, report) = run_check(dir.path(), &[]).await;
    set_read_only(dir.path(), false);
    assert!(
        dir_snapshot(dir.path()) == before,
        "the directory was changed"
    );

    assert_eq!(code, 0, "{report}");
    assert_eq!(report_line(&report, "Startup"), "opens cleanly");
    assert_eq!(report_line(&report, "Changes"), "none");
    assert_eq!(
        report_line(&report, "Jobs"),
        format!(
            "{} (ready {}, reserved {}, delayed {}, held {}, buried {})",
            stat(&stats, "current-jobs-ready")
                + stat(&stats, "current-jobs-reserved")
                + stat(&stats, "current-jobs-delayed")
                + stat(&stats, "current-jobs-held")
                + stat(&stats, "current-jobs-buried"),
            stat(&stats, "current-jobs-ready"),
            stat(&stats, "current-jobs-reserved"),
            stat(&stats, "current-jobs-delayed"),
            stat(&stats, "current-jobs-held"),
            stat(&stats, "current-jobs-buried"),
        )
    );
    assert_eq!(
        report_line(&report, "Jobs"),
        "5 (ready 3, reserved 0, delayed 1, held 0, buried 1)"
    );
    assert_eq!(report_line(&report, "Cooldowns"), "1");
    assert_eq!(
        report_line(&report, "Tubes"),
        stat(&stats, "current-tubes").to_string()
    );
}

#[tokio::test]
async fn test_check_reports_a_crash_s_torn_tail_but_opens_cleanly() {
    let dir = tempfile::tempdir().unwrap();
    let seg = ten_toast_jobs(dir.path()).await;
    let mut data = std::fs::read(&seg).unwrap();
    data.extend_from_slice(&[0xAB; 7]);
    std::fs::write(&seg, &data).unwrap();

    let (code, report) = run_check(dir.path(), &[]).await;
    assert_eq!(code, 0, "{report}");
    assert_eq!(report_line(&report, "Startup"), "opens cleanly");
    let changes = report_line(&report, "Changes");
    assert!(changes.contains("body.000000"), "{report}");
    assert!(changes.contains("7 bytes"), "{report}");
    assert!(changes.contains("what a crash leaves"), "{report}");
    assert_eq!(
        report_line(&report, "Jobs"),
        "10 (ready 10, reserved 0, delayed 0, held 0, buried 0)"
    );
}

#[tokio::test]
async fn test_check_says_a_newer_tuber_s_directory_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    write_wal_one_record_per_segment(dir.path());
    set_wal_segment_version(dir.path(), 4, tuber::wal::WAL_VERSION_MAX + 1);

    let (code, report) = run_check(dir.path(), &[]).await;
    assert_eq!(code, 1, "{report}");
    let startup = report_line(&report, "Startup");
    assert!(startup.starts_with("refuses:"), "{report}");
    assert!(
        startup.contains("binlog.000004 was written by a newer tuber"),
        "{report}"
    );
}

#[tokio::test]
async fn test_check_calls_a_version_no_tuber_wrote_damage() {
    // Past NEWER_FORMAT_SPAN: damage, which loses data either way.
    let dir = tempfile::tempdir().unwrap();
    write_wal_one_record_per_segment(dir.path());
    let version = tuber::wal::WAL_VERSION_MAX + tuber::wal::NEWER_FORMAT_SPAN + 1;
    set_wal_segment_version(dir.path(), 3, version);

    let (code, report) = run_check(dir.path(), &[]).await;
    assert_eq!(code, 2, "{report}");
    let startup = report_line(&report, "Startup");
    assert!(startup.starts_with("would lose data:"), "{report}");
    assert!(
        startup.contains("binlog.000003 has a bad header"),
        "{report}"
    );

    // Job 1's delete was in segment 3.
    let (code, report) = run_check(dir.path(), &["--wal-skip-corrupt"]).await;
    assert_eq!(code, 2, "{report}");
    assert!(
        report_line(&report, "Startup").starts_with("would lose data"),
        "{report}"
    );
    let changes = report_line(&report, "Changes");
    assert!(changes.contains("binlog.000003"), "{report}");
    assert!(changes.contains("set aside"), "{report}");
    assert_eq!(
        report_line(&report, "Jobs"),
        "3 (ready 3, reserved 0, delayed 0, held 0, buried 0)"
    );
}

#[tokio::test]
async fn test_check_names_a_damaged_older_segment_and_what_skipping_it_drops() {
    let dir = tempfile::tempdir().unwrap();
    write_wal_one_record_per_segment(dir.path());
    let seg = corrupt_wal_segment(dir.path(), 3);
    let len = std::fs::metadata(&seg).unwrap().len();

    let (code, report) = run_check(dir.path(), &[]).await;
    assert_eq!(code, 2, "{report}");
    let startup = report_line(&report, "Startup");
    assert!(startup.starts_with("would lose data:"), "{report}");
    assert!(
        startup.contains("binlog.000003 has a corrupt record"),
        "{report}"
    );

    let (code, report) = run_check(dir.path(), &["--wal-skip-corrupt"]).await;
    assert_eq!(code, 2, "{report}");
    let changes = report_line(&report, "Changes");
    assert!(
        changes.contains("binlog.000003 has a corrupt record"),
        "{report}"
    );
    // Cut at the damaged record, whatever came before it.
    let at: u64 = changes
        .split("cut at byte ")
        .nth(1)
        .and_then(|rest| rest.split(',').next())
        .and_then(|n| n.parse().ok())
        .unwrap_or_else(|| panic!("no cut in {report}"));
    assert!(
        changes.contains(&format!("dropping the {} bytes past it", len - at)),
        "{report}"
    );
    assert_eq!(
        report_line(&report, "Jobs"),
        "3 (ready 3, reserved 0, delayed 0, held 0, buried 0)"
    );
}

#[tokio::test]
async fn test_check_names_a_damaged_toast_segment_and_what_skipping_it_drops() {
    // Body 3 of 10's length is damaged, in a segment sealed before the
    // newest: a start stops there, and past it loses the bodies from 3 on.
    let dir = tempfile::tempdir().unwrap();
    let seg = ten_toast_jobs_in_an_older_segment(dir.path()).await;
    let len_field = toast_record(2) + 8;
    let mut data = std::fs::read(&seg).unwrap();
    data[len_field..len_field + 4].copy_from_slice(&u32::MAX.to_le_bytes());
    std::fs::write(&seg, &data).unwrap();

    let (code, report) = run_check(dir.path(), &[]).await;
    assert_eq!(code, 2, "{report}");
    let startup = report_line(&report, "Startup");
    assert!(startup.starts_with("would lose data"), "{report}");
    assert!(startup.contains(seg.to_str().unwrap()), "{report}");
    assert!(startup.contains("--wal-skip-corrupt"), "{report}");

    let (code, report) = run_check(dir.path(), &["--wal-skip-corrupt"]).await;
    assert_eq!(code, 2, "{report}");
    let changes = report_line(&report, "Changes");
    assert!(changes.contains(seg.to_str().unwrap()), "{report}");
    assert!(
        changes.contains(&format!("cut at byte {}", toast_record(2))),
        "{report}"
    );
    assert!(
        report_line(&report, "Bodies").starts_with("8 missing"),
        "{report}"
    );
    assert_eq!(
        report_line(&report, "Jobs"),
        "2 (ready 2, reserved 0, delayed 0, held 0, buried 0)"
    );
    assert!(std::fs::read(&seg).unwrap() == data, "checked on a copy");
}

#[tokio::test]
async fn test_check_cannot_check_a_start_that_fails_on_the_copy() {
    // A start fails, not on damage or a refusal: the check can't say what
    // a start would do. A file where TOAST's folder goes stands in for a
    // scratch filesystem filling up.
    let dir = tempfile::tempdir().unwrap();
    ten_toast_jobs(dir.path()).await;
    let toast = dir.path().join("toast");
    std::fs::remove_dir_all(&toast).unwrap();
    std::fs::write(&toast, b"").unwrap();

    let (code, report) = run_check(dir.path(), &[]).await;
    assert_eq!(code, 3, "{report}");
    assert!(report.contains("the start on the copy failed"), "{report}");
}

#[tokio::test]
async fn test_check_counts_jobs_whose_bodies_are_gone() {
    let dir = tempfile::tempdir().unwrap();
    let seg = ten_toast_jobs(dir.path()).await;
    std::fs::remove_file(&seg).unwrap();

    let (code, report) = run_check(dir.path(), &[]).await;
    assert_eq!(code, 2, "{report}");
    assert!(
        report_line(&report, "Startup").starts_with("would lose data"),
        "{report}"
    );
    assert!(
        report_line(&report, "Bodies").starts_with("10 missing"),
        "{report}"
    );
    assert_eq!(
        report_line(&report, "Jobs"),
        "0 (ready 0, reserved 0, delayed 0, held 0, buried 0)"
    );
}

#[tokio::test]
async fn test_check_says_an_older_wal_needs_migrate_wal_and_shows_the_result() {
    let dir = tempfile::tempdir().unwrap();
    write_v7_wal_with_cooldown(dir.path(), 1);

    let (code, report) = run_check(dir.path(), &[]).await;
    assert_eq!(code, 1, "{report}");
    let startup = report_line(&report, "Startup");
    assert!(
        startup.starts_with("refuses: needs --migrate-wal"),
        "{report}"
    );
    assert!(startup.contains("v7"), "{report}");
    assert_eq!(
        report_line(&report, "Cooldowns"),
        "1",
        "migrated on the copy"
    );

    let (code, report) = run_check(dir.path(), &["--migrate-wal"]).await;
    assert_eq!(code, 0, "{report}");
    assert!(
        report_line(&report, "Startup").starts_with("opens cleanly"),
        "{report}"
    );
    assert_eq!(report_line(&report, "Cooldowns"), "1");
}

#[tokio::test]
async fn test_check_refuses_a_directory_a_running_server_holds() {
    let dir = tempfile::tempdir().unwrap();
    let srv = TestServer::start_with_wal(dir.path()).await;

    let (code, report) = run_check(dir.path(), &[]).await;
    assert_eq!(code, 3, "{report}");
    assert!(report.contains("running"), "{report}");
    assert!(report.contains("snapshot"), "{report}");
    drop(srv);
}

// ---------------------------------------------------------------------------
// WAL directories released tubers wrote (tests/fixtures)
// ---------------------------------------------------------------------------

/// A copy of the WAL directory `tests/fixtures/<name>` to start a server on.
fn wal_fixture(name: &str) -> tempfile::TempDir {
    let from = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures")
        .join(name);
    let to = tempfile::tempdir().unwrap();
    std::fs::create_dir(to.path().join("toast")).unwrap();
    for dir in ["", "toast"] {
        for entry in std::fs::read_dir(from.join(dir)).unwrap() {
            let path = entry.unwrap().path();
            if path.is_file() {
                let name = path.file_name().unwrap();
                std::fs::copy(&path, to.path().join(dir).join(name)).unwrap();
            }
        }
    }
    to
}

/// The WAL format version in segment `seq`'s header.
fn wal_segment_version(dir: &Path, seq: u64) -> u32 {
    let data = std::fs::read(dir.join(format!("binlog.{seq:06}"))).unwrap();
    u32::from_le_bytes(data[4..8].try_into().unwrap())
}

/// Check that `cmd`'s `OK` reply holds each of `lines`.
async fn ck_stats(c: &mut TestConn, cmd: &str, lines: &[&str]) {
    c.mustsend(&format!("{cmd}\r\n")).await;
    let stats = c.read_ok_body().await;
    for line in lines {
        assert!(
            stats.lines().any(|l| l == *line),
            "{cmd}: no {line:?} in\n{stats}"
        );
    }
}

async fn ck_peek(c: &mut TestConn, id: u64, body: &str) {
    c.mustsend(&format!("peek {id}\r\n")).await;
    c.ckresp(&format!("FOUND {id} {}\r\n", body.len())).await;
    c.ckresp(&format!("{body}\r\n")).await;
}

/// Check everything `tests/fixtures/wal-v9` holds (see the README beside it).
async fn ck_wal_v9_fixture(c: &mut TestConn) {
    let big = "B".repeat(1000);
    let buried = ["state: buried", "pri: 61", "reserves: 1", "buries: 1"];
    let jobs: [(u64, &str, &[&str]); 11] = [
        (
            1,
            "plain",
            &["tube: \"plain\"", "state: ready", "pri: 10", "ttr: 60"],
        ),
        (
            2,
            "tagged",
            &[
                "state: ready",
                "idempotency-key: \"order-1\"",
                "idempotency-ttl: 600",
                "group: \"batch\"",
                "concurrency-key: \"shopify\"",
                "concurrency-limit: 3",
            ],
        ),
        (3, "waiting", &["state: delayed", "after-group: \"batch\""]),
        (4, &big, &["tube: \"big\"", "state: ready", "ttr: 120"]),
        (5, "later", &["state: delayed", "pri: 50", "releases: 0"]),
        (6, "buried-2nd", &buried),
        (7, "buried-1st", &buried),
        (
            8,
            "busy",
            &[
                "state: ready",
                "pri: 72",
                "reserves: 3",
                "timeouts: 1",
                "releases: 1",
                "buries: 1",
                "kicks: 1",
            ],
        ),
        (12, "parked", &["state: delayed", "pri: 81", "releases: 1"]),
        (
            13,
            "fired",
            &[
                "tube: \"cron\"",
                "state: ready",
                "concurrency-key: \"cron\"",
            ],
        ),
        (14, "second", &["state: ready", "pri: 100"]),
    ];
    for (id, body, stats) in jobs {
        ck_peek(c, id, body).await;
        ck_stats(c, &format!("stats-job {id}"), stats).await;
    }
    for id in [9, 10, 11] {
        c.mustsend(&format!("peek {id}\r\n")).await;
        c.ckresp("NOT_FOUND\r\n").await;
    }
    // Delayed by 126 years, so still delayed whenever this runs.
    for id in [5, 12] {
        c.mustsend(&format!("stats-job {id}\r\n")).await;
        let stats = c.read_ok_body().await;
        assert!(stat(&stats, "time-left") > 1_000_000_000, "{stats}");
    }
    // The cooldown.
    c.mustsend("use gone\r\n").await;
    c.ckresp("USING gone\r\n").await;
    c.mustsend("put 0 0 60 4 idp:paid-9:4000000000\r\npaid\r\n")
        .await;
    c.ckresp("INSERTED 9 DELETED\r\n").await;
    ck_stats(
        c,
        "stats-schedule app fired",
        &[
            "spec: \"39 8 10 12 * UTC\"",
            "tags: \"con:cron\"",
            "last-fire: \"2026-12-10T08:39:00+00:00\"",
        ],
    )
    .await;
    ck_stats(
        c,
        "stats-schedule app unfired",
        &["spec: \"0 0 29 2 * UTC\"", "last-fire: \"\""],
    )
    .await;
}

#[tokio::test]
async fn test_a_v9_wal_survives_the_upgrade() {
    let dir = wal_fixture("wal-v9");
    let refusal = match TestServer::try_start_with_migrate_wal(dir.path(), false).await {
        Ok(_) => panic!("server must refuse a v9 WAL without --migrate-wal"),
        Err(e) => e.to_string(),
    };
    assert!(refusal.contains("v9"), "{refusal}");
    assert!(refusal.contains("No records are rewritten"), "{refusal}");

    let srv = TestServer::try_start_with_migrate_wal(dir.path(), true)
        .await
        .unwrap();
    let mut c = srv.connect().await;
    ck_wal_v9_fixture(&mut c).await;
    // The order they were buried in.
    c.mustsend("use buried\r\n").await;
    c.ckresp("USING buried\r\n").await;
    c.mustsend("peek-buried\r\n").await;
    c.ckresp("FOUND 7 10\r\n").await;
    c.ckresp("buried-1st\r\n").await;
    // Compaction rewrites it all into a segment of this version.
    assert!(
        wal_segment_collected(dir.path(), 1).await,
        "the v9 segment was never collected"
    );
    ck_wal_v9_fixture(&mut c).await;
    drop(c);
    srv.shutdown();
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(wal_segment_version(dir.path(), 2), tuber::wal::WAL_VERSION);

    let srv = TestServer::try_start_with_migrate_wal(dir.path(), false)
        .await
        .unwrap();
    let mut c = srv.connect().await;
    ck_wal_v9_fixture(&mut c).await;
    c.mustsend("use buried\r\n").await;
    c.ckresp("USING buried\r\n").await;
    c.mustsend("peek-buried\r\n").await;
    c.ckresp("FOUND 7 10\r\n").await;
    c.ckresp("buried-1st\r\n").await;

    // The group still holds job 3 back, and ids carry on from the last.
    c.mustsend("delete 2\r\n").await;
    c.ckresp("DELETED\r\n").await;
    ck_stats(&mut c, "stats-job 3", &["state: ready"]).await;
    c.mustsend("put 0 0 60 1\r\na\r\n").await;
    c.ckresp("INSERTED 15\r\n").await;
}

/// Check everything `tests/fixtures/wal-v10` holds (see the README beside it).
async fn ck_wal_v10_fixture(c: &mut TestConn) {
    let big = "B".repeat(1000);
    let jobs: [(u64, &str, &[&str]); 15] = [
        (
            1,
            "plain",
            &["tube: \"plain\"", "state: ready", "pri: 10", "ttr: 60"],
        ),
        (
            2,
            "tagged",
            &[
                "state: ready",
                "idempotency-key: \"order-1\"",
                "idempotency-ttl: 600",
                "group: \"batch\"",
                "concurrency-key: \"shopify\"",
                "concurrency-limit: 4",
                "rate-key: \"api\"",
                "rate-interval: 1000",
            ],
        ),
        (3, "waiting", &["state: delayed", "after-group: \"batch\""]),
        (4, &big, &["tube: \"big\"", "state: ready", "ttr: 120"]),
        (5, "later", &["state: delayed", "pri: 50", "releases: 0"]),
        (
            6,
            "buried",
            &[
                "state: buried",
                "pri: 61",
                "reserves: 1",
                "buries: 1",
                "buried-at: \"2026-12-21T09:18:40.44079Z\"",
                "bury-reason: \"Net::ReadTimeout\"",
            ],
        ),
        (
            7,
            "held",
            &[
                "state: ready",
                "idempotency-key: \"held-7\"",
                "idempotency-until: \"reserved\"",
            ],
        ),
        (
            8,
            "lost",
            &[
                "state: ready",
                "reserves: 1",
                "disconnects: 1",
                "loss-streak: 1",
            ],
        ),
        (
            9,
            "kicked",
            &[
                "state: ready",
                "pri: 91",
                "reserves: 2",
                "releases: 1",
                "buries: 1",
                "kicks: 1",
                "releases-since-kick: 1",
            ],
        ),
        (
            10,
            "joined",
            &[
                "state: ready",
                "idempotency-key: \"joined-10\"",
                "groups: \"first,second,third\"",
            ],
        ),
        (
            11,
            "session",
            &[
                "state: reserved",
                "pri: 110",
                "reserves: 1",
                "ttr: 4000000000",
            ],
        ),
        (14, "paused", &["tube: \"paused\"", "state: ready"]),
        (
            43515,
            "buried-later",
            &[
                "state: buried",
                "pri: 151",
                "buried-at: \"2026-12-21T09:18:41.309498Z\"",
                "bury-reason: \"later\"",
            ],
        ),
        (43516, "session-2", &["state: reserved", "pri: 160"]),
        (
            43517,
            "parked",
            &["state: delayed", "pri: 171", "releases: 1"],
        ),
    ];
    for (id, body, stats) in jobs {
        ck_peek(c, id, body).await;
        ck_stats(c, &format!("stats-job {id}"), stats).await;
    }
    for id in [12, 13] {
        c.mustsend(&format!("peek {id}\r\n")).await;
        c.ckresp("NOT_FOUND\r\n").await;
    }
    // Delayed by 126 years, so still delayed whenever this runs.
    for id in [5, 43517] {
        c.mustsend(&format!("stats-job {id}\r\n")).await;
        let stats = c.read_ok_body().await;
        assert!(stat(&stats, "time-left") > 1_000_000_000, "{stats}");
    }
    // A session's job has its TTR again from the start, for its worker to
    // come back.
    for id in [11, 43516] {
        c.mustsend(&format!("stats-job {id}\r\n")).await;
        let stats = c.read_ok_body().await;
        assert!(stat(&stats, "time-left") > 3_999_999_000, "{stats}");
    }
    // The cooldown.
    c.mustsend("use gone\r\n").await;
    c.ckresp("USING gone\r\n").await;
    c.mustsend("put 0 0 60 4 idp:paid-12:4000000000\r\npaid\r\n")
        .await;
    c.ckresp("INSERTED 12 DELETED\r\n").await;
    // The settings.
    ck_stats(c, "stats-con shopify", &["limit: 4", "limit-set: true"]).await;
    ck_stats(c, "stats-rate api", &["interval: 1000"]).await;
    c.mustsend("stats-tube paused\r\n").await;
    let stats = c.read_ok_body().await;
    assert_eq!(stat(&stats, "pause"), 4_000_000_000, "{stats}");
    assert!(stat(&stats, "pause-time-left") > 1_000_000_000, "{stats}");
    // The order they were buried in.
    c.mustsend("use buried\r\n").await;
    c.ckresp("USING buried\r\n").await;
    c.mustsend("peek-buried\r\n").await;
    c.ckresp("FOUND 6 6\r\n").await;
    c.ckresp("buried\r\n").await;
}

/// A session's worker gets its job back from a start on `wal-v10`.
async fn ck_wal_v10_sessions(port: u16) {
    for (session, id) in [("worker-1", 11), ("worker-2", 43516)] {
        let mut w = TestConn::to(port).await;
        w.mustsend(&format!("session {session}\r\n")).await;
        w.ckresp("SESSION resumed\r\n").await;
        w.mustsend("list-reserved\r\n").await;
        let list = w.read_ok_body().await;
        assert!(list.starts_with(&format!("---\n- {id} ")), "{list}");
        assert_eq!(list.lines().count(), 2, "{list}");
    }
}

#[tokio::test]
async fn test_a_v10_wal_survives_the_upgrade() {
    let dir = wal_fixture("wal-v10");
    let srv = TestServer::try_start_with_migrate_wal(dir.path(), false)
        .await
        .unwrap();
    let mut c = srv.connect().await;
    ck_wal_v10_fixture(&mut c).await;
    ck_wal_v10_sessions(srv.port).await;
    // Compaction rewrites it all into a segment of this version.
    assert!(
        wal_segment_collected(dir.path(), 2).await,
        "the v10 segment was never collected"
    );
    ck_wal_v10_fixture(&mut c).await;
    drop(c);
    srv.shutdown();
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(wal_segment_version(dir.path(), 3), tuber::wal::WAL_VERSION);

    let srv = TestServer::try_start_with_migrate_wal(dir.path(), false)
        .await
        .unwrap();
    let mut c = srv.connect().await;
    ck_wal_v10_fixture(&mut c).await;
    ck_wal_v10_sessions(srv.port).await;

    // The group still holds job 3 back, and ids carry on from the last.
    c.mustsend("delete 2\r\n").await;
    c.ckresp("DELETED\r\n").await;
    ck_stats(&mut c, "stats-job 3", &["state: ready"]).await;
    c.mustsend("put 0 0 60 1\r\na\r\n").await;
    c.ckresp("INSERTED 43518\r\n").await;
}

// --- --wal-format ---

/// What a refused start must leave of `dir`: all of it, but the lock file it
/// creates if it's missing.
fn wal_dir_files(dir: &Path) -> std::collections::BTreeMap<PathBuf, Option<Vec<u8>>> {
    let mut files = dir_snapshot(dir);
    files.remove(&dir.join("lock"));
    files
}

/// The newest WAL segment's sequence number.
fn newest_wal_segment(dir: &Path) -> u64 {
    std::fs::read_dir(dir)
        .unwrap()
        .filter_map(|e| {
            let name = e.unwrap().file_name().into_string().unwrap();
            name.strip_prefix("binlog.")?.parse().ok()
        })
        .max()
        .expect("no WAL segment")
}

/// 0.35.0's v10 WAL, started with `--wal-format 11`: refused without
/// `--migrate-wal`, as 0.35.0 can't read v11, and with it an upgrade like
/// any other. Started without the flag after that, it goes back to v10 and
/// keeps everything; and turning it on again is an upgrade again.
#[tokio::test]
async fn test_a_v10_wal_upgrades_to_v11_with_migrate_wal_and_goes_back_without_the_flag() {
    let dir = wal_fixture("wal-v10");
    let v11 = ["--wal-format", "11"];
    let before = wal_dir_files(dir.path());
    let (status, log) = server_exit(dir.path(), &v11)
        .await
        .expect("the server started on a v10 WAL in v11 without --migrate-wal");
    assert!(!status.success(), "{status:?}\n{log}");
    assert!(
        log.contains("WAL contains v10 records, but this binary writes v11"),
        "{log}"
    );
    assert!(log.contains("Re-run with --migrate-wal"), "{log}");
    assert!(
        wal_dir_files(dir.path()) == before,
        "the directory was changed"
    );

    let (mut server, port) =
        spawn_wal_server(dir.path(), &[&v11[..], &["--migrate-wal"]].concat()).await;
    let mut c = TestConn::to(port).await;
    ck_wal_v10_fixture(&mut c).await;
    ck_wal_v10_sessions(port).await;
    // Compaction rewrites it all into a v11 segment.
    assert!(
        wal_segment_collected(dir.path(), 2).await,
        "the v10 segment was never collected"
    );
    ck_wal_v10_fixture(&mut c).await;
    drop(c);
    sigterm(&mut server).await;
    assert_eq!(wal_segment_version(dir.path(), 3), 11);

    // In v11 again, which takes nothing more.
    let (mut server, port) = spawn_wal_server(dir.path(), &v11).await;
    let mut c = TestConn::to(port).await;
    ck_wal_v10_fixture(&mut c).await;
    ck_wal_v10_sessions(port).await;
    c.mustsend("put 0 0 60 1\r\na\r\n").await;
    c.ckresp("INSERTED 43518\r\n").await;
    drop(c);
    sigterm(&mut server).await;

    // Without the flag: v10 after the v11 segments, and nothing lost.
    let (mut server, port) = spawn_wal_server(dir.path(), &[]).await;
    let mut c = TestConn::to(port).await;
    ck_wal_v10_fixture(&mut c).await;
    ck_wal_v10_sessions(port).await;
    ck_peek(&mut c, 43518, "a").await;
    c.mustsend("put 0 0 60 1\r\nb\r\n").await;
    c.ckresp("INSERTED 43519\r\n").await;
    drop(c);
    sigterm(&mut server).await;
    assert_eq!(
        wal_segment_version(dir.path(), newest_wal_segment(dir.path())),
        10
    );

    // On again: the newest segment is v10, as for any upgrade.
    let (status, log) = server_exit(dir.path(), &v11)
        .await
        .expect("turning v11 on again didn't ask for --migrate-wal");
    assert!(!status.success(), "{status:?}\n{log}");
    assert!(log.contains("Re-run with --migrate-wal"), "{log}");
}

/// A fresh directory needs no `--migrate-wal`: every segment is v11.
#[tokio::test]
async fn test_wal_format_11_on_a_new_directory_writes_v11() {
    let dir = tempfile::tempdir().unwrap();
    let (mut server, port) = spawn_wal_server(dir.path(), &["--wal-format", "11"]).await;
    let mut c = TestConn::to(port).await;
    c.mustsend("put 5 0 60 3 idp:k grp:g\r\nabc\r\n").await;
    c.ckresp("INSERTED 1\r\n").await;
    drop(c);
    sigterm(&mut server).await;
    assert_eq!(wal_segment_version(dir.path(), 1), 11);

    let (mut server, port) = spawn_wal_server(dir.path(), &["--wal-format", "11"]).await;
    let mut c = TestConn::to(port).await;
    ck_peek(&mut c, 1, "abc").await;
    ck_stats(
        &mut c,
        "stats-job 1",
        &["pri: 5", "idempotency-key: \"k\"", "group: \"g\""],
    )
    .await;
    drop(c);
    sigterm(&mut server).await;
}

#[tokio::test]
async fn test_wal_format_refuses_a_version_this_binary_cannot_write() {
    for format in ["9", "12", "eleven"] {
        let out = tokio::process::Command::new(env!("CARGO_BIN_EXE_tuber"))
            .args(["server", "--wal-format", format])
            .output()
            .await
            .unwrap();
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(!out.status.success(), "{format}: {err}");
        assert!(
            err.contains("this binary writes WAL v10 to v11"),
            "{format}: {err}"
        );
    }
    // Hidden until v11 is the default.
    let out = tokio::process::Command::new(env!("CARGO_BIN_EXE_tuber"))
        .args(["server", "--help"])
        .output()
        .await
        .unwrap();
    assert!(!String::from_utf8_lossy(&out.stdout).contains("wal-format"));
}

/// `tuber check --wal-format 11` reports what the start would need.
#[tokio::test]
async fn test_check_says_a_v10_wal_needs_migrate_wal_for_v11() {
    let dir = wal_fixture("wal-v10");
    let (code, report) = run_check(dir.path(), &["--wal-format", "11"]).await;
    assert_eq!(code, 1, "{report}");
    assert!(
        report_line(&report, "Binary").contains("writes WAL v11"),
        "{report}"
    );
    let startup = report_line(&report, "Startup");
    assert!(
        startup.starts_with("refuses: needs --migrate-wal (the WAL holds v10 segments)"),
        "{report}"
    );

    let (code, report) = run_check(dir.path(), &["--wal-format", "11", "--migrate-wal"]).await;
    assert_eq!(code, 0, "{report}");
    // Without the flag, it opens as it is.
    let (code, report) = run_check(dir.path(), &[]).await;
    assert_eq!(code, 0, "{report}");
}

/// Turning v11 on and off again leaves v11 segments between v10 ones. A tuber
/// that can't read v11 refuses the directory while one is left, so `tuber
/// check` counts them, though the newest and the oldest segment are both v10.
#[tokio::test]
async fn test_check_counts_the_segments_in_each_wal_version() {
    use tuber::wal::{Wal, WalConfig};
    let dir = tempfile::tempdir().unwrap();
    for (id, format) in [(1, 10), (2, 11), (3, 10)] {
        let config = WalConfig {
            format,
            ..WalConfig::with_max_file_size(1)
        };
        let mut wal = Wal::open(dir.path(), config).unwrap();
        let mut job = tuber::job::Job::new(
            id,
            0,
            Duration::ZERO,
            Duration::from_secs(60),
            b"x".to_vec(),
            "default",
        );
        wal.write_put(&mut job).unwrap();
        wal.sync().unwrap();
    }
    let versions = [1, 2, 3].map(|seq| wal_segment_version(dir.path(), seq));
    assert_eq!(versions, [10, 11, 10]);

    let (code, report) = run_check(dir.path(), &[]).await;
    assert_eq!(code, 0, "{report}");
    let wal = report_line(&report, "WAL");
    assert!(wal.starts_with("3 segments, "), "{report}");
    assert!(wal.ends_with(", v10 (2), v11 (1)"), "{report}");
    assert!(report_line(&report, "Jobs").starts_with("3 "), "{report}");

    // All in one version, there's nothing to count.
    let (_, report) = run_check(wal_fixture("wal-v10").path(), &[]).await;
    assert!(report_line(&report, "WAL").ends_with("B, v10"), "{report}");
}

/// A buried job's time is the one it had before a restart, so a page asked for
/// after it starts where it would have. So is the reason it was buried for.
#[tokio::test]
async fn test_list_jobs_is_the_same_after_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let before = std::cell::RefCell::new(Vec::new());
    with_wal_server(dir.path(), |mut c| {
        let before = &before;
        async move {
            for id in 1..=4 {
                c.mustsend("put 0 0 60 1\r\na\r\n").await;
                c.ckresp(&format!("INSERTED {id}\r\n")).await;
            }
            for id in [3, 1, 4, 2] {
                c.mustsend(&format!("reserve-job {id}\r\n")).await;
                c.ckresp(&format!("RESERVED {id} 1\r\n")).await;
                c.ckresp("a\r\n").await;
                let reason = if id == 4 {
                    " reason=Net::ReadTimeout"
                } else {
                    ""
                };
                c.mustsend(&format!("bury {id} 0{reason}\r\n")).await;
                c.ckresp("BURIED\r\n").await;
            }
            before.replace(buried_times(&mut c, "").await);
        }
    })
    .await;
    let before = before.into_inner();
    assert_eq!(
        before.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
        [3, 1, 4, 2]
    );

    with_wal_server(dir.path(), |mut c| {
        let before = &before;
        async move {
            assert_eq!(buried_times(&mut c, "").await, *before);
            let after = format!(" after={}", before[1].1);
            assert_eq!(buried_times(&mut c, &after).await, before[2..]);
            // And why each was buried, if its worker said.
            let timeouts = buried_times(&mut c, " reason=Net::ReadTimeout").await;
            assert_eq!(timeouts, before[2..3]);
            ck_stats(
                &mut c,
                "stats-job 4",
                &["bury-reason: \"Net::ReadTimeout\""],
            )
            .await;
            ck_stats(&mut c, "stats-job 3", &["bury-reason: \"\""]).await;
        }
    })
    .await;
}

/// The default tube's buried jobs, each with its `buried-at`.
async fn buried_times(c: &mut TestConn, options: &str) -> Vec<(u64, String)> {
    c.mustsend(&format!("list-jobs default buried{options}\r\n"))
        .await;
    let body = c.read_ok_body().await;
    body.lines()
        .filter_map(|l| l.strip_prefix("- "))
        .map(|l| {
            let (id, fields) = l.split_once(' ').unwrap();
            let at = fields
                .split(' ')
                .find_map(|f| f.strip_prefix("buried-at="))
                .unwrap();
            (id.parse().unwrap(), at.to_string())
        })
        .collect()
}

// ---------------------------------------------------------------------------
// Settings in the WAL (v10): con: limits, rate: intervals and tube pauses
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_a_con_limit_survives_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    with_wal_server(dir.path(), |mut c| async move {
        c.mustsend("con-set k limit=0\r\n").await;
        c.ckresp("CON_SET limit=0 interval=0\r\n").await;
        c.mustsend("con-set cleared limit=0\r\n").await;
        c.ckresp("CON_SET limit=0 interval=0\r\n").await;
        c.mustsend("con-set cleared limit=-\r\n").await;
        c.ckresp("CON_SET limit=1 interval=0\r\n").await;
        c.mustsend("put 0 0 60 1 con:k\r\na\r\n").await;
        c.ckresp("INSERTED 1\r\n").await;
    })
    .await;

    with_wal_server(dir.path(), |mut c| async move {
        c.mustsend("list-cons\r\n").await;
        assert_eq!(c.read_ok_body().await, "---\n- k\n");
        ck_stats(&mut c, "stats-con k", &["limit: 0", "limit-set: true"]).await;
        c.mustsend("reserve-with-timeout 0\r\n").await;
        c.ckresp("TIMED_OUT\r\n").await;

        c.mustsend("con-set k limit=-\r\n").await;
        c.ckresp("CON_SET limit=1 interval=0\r\n").await;
    })
    .await;

    with_wal_server(dir.path(), |mut c| async move {
        c.mustsend("list-cons\r\n").await;
        assert_eq!(c.read_ok_body().await, "---\n");
        c.mustsend("reserve-with-timeout 0\r\n").await;
        c.ckresp("RESERVED 1 1\r\n").await;
        c.ckresp("a\r\n").await;
    })
    .await;
}

/// And so does the key on its jobs, as they were put and once compacted.
#[tokio::test]
async fn test_a_rate_key_and_its_interval_survive_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    with_wal_server(dir.path(), |mut c| async move {
        c.mustsend("rate-set k interval=86400000\r\n").await;
        c.ckresp("RATE_SET interval=86400000\r\n").await;
        c.mustsend("rate-set cleared interval=500\r\n").await;
        c.ckresp("RATE_SET interval=500\r\n").await;
        c.mustsend("rate-set cleared interval=-\r\n").await;
        c.ckresp("RATE_SET interval=0\r\n").await;
        for id in 1..=2 {
            c.mustsend("put 0 0 60 1 con:lock:2 rate:k\r\na\r\n").await;
            c.ckresp(&format!("INSERTED {id}\r\n")).await;
        }
    })
    .await;

    let d = dir.path().to_path_buf();
    with_wal_server(dir.path(), |mut c| async move {
        c.mustsend("list-rates\r\n").await;
        assert_eq!(c.read_ok_body().await, "---\n- k\n");
        ck_stats(&mut c, "stats-rate k", &["interval: 86400000", "ready: 2"]).await;
        assert!(
            wal_segment_collected(&d, 1).await,
            "the first segment was never collected"
        );
    })
    .await;

    with_wal_server(dir.path(), |mut c| async move {
        ck_stats(&mut c, "stats-rate k", &["interval: 86400000", "ready: 2"]).await;
        let tags = [
            "concurrency-key: \"lock\"",
            "rate-key: \"k\"",
            "rate-interval: 86400000",
        ];
        ck_stats(&mut c, "stats-job 1", &tags).await;
        // The interval isn't counted from a start before the restart.
        c.mustsend("reserve-with-timeout 0\r\n").await;
        c.ckresp("RESERVED 1 1\r\n").await;
        c.ckresp("a\r\n").await;
        c.mustsend("reserve-with-timeout 0\r\n").await;
        c.ckresp("TIMED_OUT\r\n").await;
    })
    .await;
}

#[tokio::test]
async fn test_a_pause_survives_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    with_wal_server(dir.path(), |mut c| async move {
        // The tube has no jobs: only the pause keeps it.
        c.mustsend("use p\r\n").await;
        c.ckresp("USING p\r\n").await;
        c.mustsend("pause-tube p 3600\r\n").await;
        c.ckresp("PAUSED\r\n").await;
    })
    .await;

    with_wal_server(dir.path(), |mut c| async move {
        ck_stats(&mut c, "stats-tube p", &["pause: 3600"]).await;
        c.mustsend("stats-tube p\r\n").await;
        let stats = c.read_ok_body().await;
        let left = stat(&stats, "pause-time-left");
        assert!((3500..=3600).contains(&left), "{stats}");

        c.mustsend("use p\r\n").await;
        c.ckresp("USING p\r\n").await;
        c.mustsend("put 0 0 60 1\r\na\r\n").await;
        c.ckresp("INSERTED 1\r\n").await;
        c.mustsend("watch p\r\n").await;
        c.ckresp("WATCHING 2\r\n").await;
        c.mustsend("reserve-with-timeout 0\r\n").await;
        c.ckresp("TIMED_OUT\r\n").await;

        c.mustsend("pause-tube p 0\r\n").await;
        c.ckresp("PAUSED\r\n").await;
    })
    .await;

    with_wal_server(dir.path(), |mut c| async move {
        c.mustsend("watch p\r\n").await;
        c.ckresp("WATCHING 2\r\n").await;
        c.mustsend("reserve-with-timeout 0\r\n").await;
        c.ckresp("RESERVED 1 1\r\n").await;
        c.ckresp("a\r\n").await;
    })
    .await;
}

#[tokio::test]
async fn test_a_pause_that_ends_while_the_server_is_down_stays_ended() {
    let dir = tempfile::tempdir().unwrap();
    with_wal_server(dir.path(), |mut c| async move {
        c.mustsend("put 0 0 60 1\r\na\r\n").await;
        c.ckresp("INSERTED 1\r\n").await;
        c.mustsend("pause-tube default 1\r\n").await;
        c.ckresp("PAUSED\r\n").await;
    })
    .await;
    tokio::time::sleep(Duration::from_millis(1000)).await;

    with_wal_server(dir.path(), |mut c| async move {
        c.mustsend("reserve-with-timeout 0\r\n").await;
        c.ckresp("RESERVED 1 1\r\n").await;
        c.ckresp("a\r\n").await;
    })
    .await;
}

#[tokio::test]
async fn test_settings_outlive_the_segment_they_were_written_to() {
    let dir = tempfile::tempdir().unwrap();
    with_wal_server(dir.path(), |mut c| async move {
        c.mustsend("con-set k limit=3\r\n").await;
        c.ckresp("CON_SET limit=3 interval=0\r\n").await;
        c.mustsend("use p\r\n").await;
        c.ckresp("USING p\r\n").await;
        c.mustsend("pause-tube p 3600\r\n").await;
        c.ckresp("PAUSED\r\n").await;
    })
    .await;

    let d = dir.path().to_path_buf();
    with_wal_server(dir.path(), |mut c| async move {
        ck_stats(&mut c, "stats-con k", &["limit: 3"]).await;
        assert!(
            wal_segment_collected(&d, 1).await,
            "the first segment was never collected"
        );
    })
    .await;

    with_wal_server(dir.path(), |mut c| async move {
        ck_stats(&mut c, "stats-con k", &["limit: 3", "limit-set: true"]).await;
        ck_stats(&mut c, "stats-tube p", &["pause: 3600"]).await;
    })
    .await;
}
