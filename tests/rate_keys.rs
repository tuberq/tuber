//! `rate:` keys (#13): how often a key's jobs start, set with `rate-set`.

use std::time::{Duration, Instant};

use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::task::JoinHandle;

struct TestServer {
    port: u16,
    handle: JoinHandle<()>,
}

impl TestServer {
    async fn start() -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let handle = tokio::spawn(async move {
            tuber::server::run_with_listener(listener, 65535, None, None)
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
    async fn send(&mut self, s: &str) {
        self.writer.write_all(s.as_bytes()).await.unwrap();
    }

    async fn readline(&mut self) -> String {
        let mut buf = String::new();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                self.reader.read_line(&mut buf).await.unwrap();
                if buf.ends_with("\r\n") || buf.is_empty() {
                    break;
                }
            }
        })
        .await
        .expect("readline timed out after 5s");
        buf.trim_end().to_string()
    }

    /// Send `line` and assert the reply.
    async fn ck(&mut self, line: &str, expected: &str) {
        self.send(&format!("{line}\r\n")).await;
        let got = self.readline().await;
        assert_eq!(got, expected, "reply to {line:?}");
    }

    /// Put a one-byte job with `tags` into the used tube; its id.
    async fn put(&mut self, pri: u32, tags: &str) -> u64 {
        let line = if tags.is_empty() {
            format!("put {pri} 0 60 1\r\nx\r\n")
        } else {
            format!("put {pri} 0 60 1 {tags}\r\nx\r\n")
        };
        self.send(&line).await;
        let reply = self.readline().await;
        reply
            .strip_prefix("INSERTED ")
            .unwrap_or_else(|| panic!("expected INSERTED, got {reply:?}"))
            .parse()
            .unwrap()
    }

    /// Read a `RESERVED <id> <bytes> [meta]` reply and its body; the id and
    /// the whole line.
    async fn read_reserved(&mut self) -> (u64, String) {
        let line = self.readline().await;
        let id = line
            .strip_prefix("RESERVED ")
            .unwrap_or_else(|| panic!("expected RESERVED, got {line:?}"))
            .split(' ')
            .next()
            .unwrap()
            .parse()
            .unwrap();
        self.readline().await;
        (id, line)
    }

    /// `reserve-with-timeout 0`: the job reserved, or None on TIMED_OUT.
    async fn reserve_now(&mut self) -> Option<u64> {
        self.send("reserve-with-timeout 0\r\n").await;
        let line = self.readline().await;
        if line == "TIMED_OUT" {
            return None;
        }
        let id = line
            .strip_prefix("RESERVED ")
            .unwrap_or_else(|| panic!("expected RESERVED or TIMED_OUT, got {line:?}"))
            .split(' ')
            .next()
            .unwrap()
            .parse()
            .unwrap();
        self.readline().await;
        Some(id)
    }

    /// Read an `OK <len>` reply's body.
    async fn read_ok_body(&mut self) -> String {
        let header = self.readline().await;
        let len: usize = header
            .strip_prefix("OK ")
            .unwrap_or_else(|| panic!("expected OK, got {header:?}"))
            .parse()
            .unwrap();
        let mut body = vec![0u8; len + 2];
        tokio::time::timeout(Duration::from_secs(5), self.reader.read_exact(&mut body))
            .await
            .expect("read_ok_body timed out")
            .unwrap();
        String::from_utf8(body[..len].to_vec()).unwrap()
    }

    /// Send `cmd` and read its `OK` reply's body.
    async fn stats(&mut self, cmd: &str) -> String {
        self.send(&format!("{cmd}\r\n")).await;
        self.read_ok_body().await
    }
}

#[tokio::test]
async fn rate_set_replies_with_the_interval_in_force() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.ck("rate-set api interval=500", "RATE_SET interval=500")
        .await;
    c.ck(
        "rate-set api interval=86400000",
        "RATE_SET interval=86400000",
    )
    .await;
    c.ck("rate-set api interval=-", "RATE_SET interval=0").await;
    c.ck("rate-set never-set interval=-", "RATE_SET interval=0")
        .await;
}

#[tokio::test]
async fn bad_input_is_refused_and_changes_nothing() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.ck("rate-set api interval=500", "RATE_SET interval=500")
        .await;
    for line in [
        "rate-set",
        "rate-set api",
        "rate-set api if-interval=500",
        // As a rate it would be a pause, and as a gap it's none.
        "rate-set api interval=0",
        "rate-set api interval=86400001",
        "rate-set api interval=x",
        "rate-set api interval=1 interval=2",
        "rate-set api interval=1 limit=2",
        "rate-set a:b interval=1",
        "stats-rate a b",
    ] {
        c.ck(line, "BAD_FORMAT").await;
    }
    // A job says which rate limit it's under, never what that is.
    for tags in ["rate:api:500", "rate:", "rate:a rate:b"] {
        c.send(&format!("put 0 0 60 1 {tags}\r\nx\r\n")).await;
        assert_eq!(c.readline().await, "BAD_FORMAT", "{tags}");
    }
    c.ck(
        "rate-set api interval=- if-interval=400",
        "RATE_CHANGED interval=500",
    )
    .await;
}

#[tokio::test]
async fn compare_and_set() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    // Not set: `-`, or the 0 that replies report.
    c.ck(
        "rate-set api interval=500 if-interval=-",
        "RATE_SET interval=500",
    )
    .await;
    c.ck(
        "rate-set api interval=900 if-interval=-",
        "RATE_CHANGED interval=500",
    )
    .await;
    c.ck(
        "rate-set api interval=900 if-interval=0",
        "RATE_CHANGED interval=500",
    )
    .await;
    c.ck(
        "rate-set api interval=1000 if-interval=500",
        "RATE_SET interval=1000",
    )
    .await;
    c.ck(
        "rate-set api interval=2000 if-interval=500",
        "RATE_CHANGED interval=1000",
    )
    .await;
    c.ck(
        "rate-set api interval=- if-interval=1000",
        "RATE_SET interval=0",
    )
    .await;
    c.ck(
        "rate-set api interval=500 if-interval=0",
        "RATE_SET interval=500",
    )
    .await;
}

/// Unlike a `con:` key, which runs one job at a time until it's told
/// otherwise.
#[tokio::test]
async fn a_key_with_no_interval_holds_nothing_back() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    for _ in 0..3 {
        c.put(0, "rate:api").await;
    }
    for _ in 0..3 {
        assert!(c.reserve_now().await.is_some());
    }
}

#[tokio::test]
async fn the_interval_spaces_starts_across_tubes_and_holds_up_nothing_else() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    // Queued before the key has an interval.
    let a1 = c.put(0, "rate:api").await;
    c.ck("use other", "USING other").await;
    let a2 = c.put(0, "rate:api").await;
    let other = c.put(10, "rate:else").await;
    let free = c.put(11, "").await;
    c.ck("watch other", "WATCHING 2").await;
    c.ck("rate-set api interval=500", "RATE_SET interval=500")
        .await;

    let first = Instant::now();
    let started = c.reserve_now().await.unwrap();
    let waiting = a1 + a2 - started;
    assert!([a1, a2].contains(&started));
    assert_eq!(c.reserve_now().await, Some(other));
    assert_eq!(c.reserve_now().await, Some(free));
    assert_eq!(c.reserve_now().await, None, "api is in its interval");
    c.ck(&format!("reserve-job {waiting}"), "NOT_FOUND").await;
    // Deleting the first job doesn't bring the next one on.
    c.ck(&format!("delete {started}"), "DELETED").await;
    assert_eq!(c.reserve_now().await, None);
    assert!(first.elapsed() < Duration::from_millis(400));

    c.send("reserve-with-timeout 5\r\n").await;
    let (id, _) = c.read_reserved().await;
    assert_eq!(id, waiting);
    let gap = first.elapsed();
    assert!(
        gap >= Duration::from_millis(490),
        "second start after {gap:?}"
    );
}

/// A parked reserve is woken when the interval ends, not on the next tick.
/// With only the 100 ms tick, a start comes up to 100 ms late; five starts in
/// a row each within 40 ms of their time would happen about 1% of the time.
#[tokio::test]
async fn an_interval_wakes_a_parked_reserve_on_time() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.ck("rate-set api interval=230", "RATE_SET interval=230")
        .await;
    for _ in 0..6 {
        c.put(0, "rate:api").await;
    }
    c.send("reserve\r\n").await;
    c.read_reserved().await;
    let mut last = Instant::now();
    let mut late = Vec::new();
    for _ in 0..5 {
        c.send("reserve\r\n").await;
        c.read_reserved().await;
        late.push(last.elapsed().saturating_sub(Duration::from_millis(230)));
        last = Instant::now();
    }
    let max = late.iter().max().unwrap();
    assert!(*max < Duration::from_millis(40), "late by {late:?}");
}

#[tokio::test]
async fn shortening_or_clearing_an_interval_wakes_a_parked_reserve() {
    let srv = TestServer::start().await;
    let mut admin = srv.connect().await;
    admin
        .ck(
            "rate-set api interval=86400000",
            "RATE_SET interval=86400000",
        )
        .await;
    let mut want = Vec::new();
    for _ in 0..3 {
        want.push(admin.put(0, "rate:api").await);
    }
    let mut worker = srv.connect().await;
    assert_eq!(worker.reserve_now().await, Some(want[0]));
    worker.send("reserve-with-timeout 5\r\n").await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    admin
        .ck("rate-set api interval=1", "RATE_SET interval=1")
        .await;
    assert_eq!(worker.read_reserved().await.0, want[1]);

    admin
        .ck(
            "rate-set api interval=86400000",
            "RATE_SET interval=86400000",
        )
        .await;
    worker.send("reserve-with-timeout 5\r\n").await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    admin
        .ck("rate-set api interval=-", "RATE_SET interval=0")
        .await;
    assert_eq!(worker.read_reserved().await.0, want[2]);
}

#[tokio::test]
async fn reserve_batch_takes_one_job_per_interval() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.ck(
        "rate-set api interval=86400000",
        "RATE_SET interval=86400000",
    )
    .await;
    for _ in 0..3 {
        c.put(0, "rate:api").await;
    }
    c.put(0, "").await;
    c.ck("reserve-batch 10", "RESERVED_BATCH 2").await;
}

/// What `rate:` is for: a lock of its own for each job, and one pace for all
/// of them.
#[tokio::test]
async fn a_job_can_have_a_con_key_and_a_rate_key() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    let a1 = c.put(0, "con:order-1 rate:shopify").await;
    let a2 = c.put(1, "con:order-1 rate:shopify").await;
    let b = c.put(2, "con:order-2 rate:shopify").await;
    let lone = c.put(3, "con:order-1").await;

    // No interval: only the con: keys hold jobs back.
    assert_eq!(c.reserve_now().await, Some(a1));
    assert_eq!(c.reserve_now().await, Some(b));
    assert_eq!(c.reserve_now().await, None, "order-1 is busy");

    c.ck(
        "rate-set shopify interval=86400000",
        "RATE_SET interval=86400000",
    )
    .await;
    c.ck(&format!("delete {a1}"), "DELETED").await;
    // The interval counts from the first start after it's set.
    assert_eq!(c.reserve_now().await, Some(a2));
    c.ck(&format!("release {a2} 1 0"), "RELEASED").await;
    // Its con: key is free again but its rate: key isn't, so it's passed
    // over, and the order-1 job with no rate: key isn't.
    assert_eq!(c.reserve_now().await, Some(lone));
    c.ck(&format!("delete {lone}"), "DELETED").await;
    assert_eq!(c.reserve_now().await, None);
    c.ck("rate-set shopify interval=-", "RATE_SET interval=0")
        .await;
    assert_eq!(c.reserve_now().await, Some(a2));
}

/// The two kinds of key have nothing to do with each other.
#[tokio::test]
async fn con_and_rate_keys_of_one_name_are_separate() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.ck("con-set x limit=0", "CON_SET limit=0 interval=0")
        .await;
    let id = c.put(0, "rate:x").await;
    assert_eq!(c.reserve_now().await, Some(id));
    c.ck("rate-set x interval=500", "RATE_SET interval=500")
        .await;
    let stats = c.stats("stats-con x").await;
    assert!(stats.contains("\ninterval: 0\n"), "{stats}");
    c.ck("con-set x limit=-", "CON_SET limit=1 interval=0")
        .await;
    let stats = c.stats("stats-rate x").await;
    assert!(stats.contains("\ninterval: 500\n"), "{stats}");
}

#[tokio::test]
async fn stats_rate_and_list_rates() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    assert_eq!(c.stats("list-rates").await, "---\n");
    c.ck("stats-rate api", "NOT_FOUND").await;

    // A key with jobs but no interval has stats, and isn't listed.
    c.put(0, "rate:api").await;
    c.put(0, "rate:api").await;
    let stats = c.stats("stats-rate api").await;
    assert_eq!(
        stats,
        "---\nkey: \"api\"\ninterval: 0\ninterval-left: 0\nready: 2\n"
    );
    assert_eq!(c.stats("list-rates").await, "---\n");

    // A key is set before any job uses it.
    c.ck("rate-set early interval=1000", "RATE_SET interval=1000")
        .await;
    c.ck("rate-set api interval=60000", "RATE_SET interval=60000")
        .await;
    let list = c.stats("list-rates").await;
    let mut keys: Vec<&str> = list.lines().skip(1).collect();
    keys.sort();
    assert_eq!(keys, ["- api", "- early"]);

    c.reserve_now().await.unwrap();
    let stats = c.stats("stats-rate api").await;
    assert!(stats.contains("\ninterval: 60000\n"), "{stats}");
    assert!(stats.contains("\nready: 1\n"), "{stats}");
    let left = stats
        .lines()
        .find_map(|l| l.strip_prefix("interval-left: "));
    let left: u64 = left.unwrap().parse().unwrap();
    assert!((50_000..=60_000).contains(&left), "{stats}");
}

#[tokio::test]
async fn stats_job_and_reserve_meta_report_the_key() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.ck("rate-set api interval=1500", "RATE_SET interval=1500")
        .await;
    c.ck("reserve-meta on", "RESERVE_META on").await;
    let id = c.put(0, "rate:api").await;
    let stats = c.stats(&format!("stats-job {id}")).await;
    assert!(
        stats.contains("\nrate-key: \"api\"\nrate-interval: 1500\n"),
        "{stats}"
    );
    c.send("reserve\r\n").await;
    let (_, line) = c.read_reserved().await;
    assert!(line.ends_with(" rate-key=api rate-interval=1500"), "{line}");

    let plain = c.put(0, "").await;
    let stats = c.stats(&format!("stats-job {plain}")).await;
    assert!(
        stats.contains("\nrate-key: \"\"\nrate-interval: 0\n"),
        "{stats}"
    );
    c.send("reserve\r\n").await;
    let (_, line) = c.read_reserved().await;
    assert!(!line.contains("rate-"), "{line}");
}

#[tokio::test]
async fn put_batch_and_schedules_take_the_tag() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    let frame = "0 0 60 1 rate:api\r\na\r\n";
    c.send(&format!("put-batch 1 {}\r\n{frame}", frame.len()))
        .await;
    assert_eq!(c.readline().await, "INSERTED_BATCH 1");
    assert_eq!(c.readline().await, "INSERTED 1");
    let stats = c.stats("stats-job 1").await;
    assert!(stats.contains("\nrate-key: \"api\"\n"), "{stats}");

    c.ck("schedule-begin app", "SYNCING app").await;
    c.send("schedule-put s jobs 0 0 60 1 con:x rate:api every 1s\r\na\r\n")
        .await;
    assert_eq!(c.readline().await, "STAGED");
    c.ck("schedule-commit", "SYNCED 1 0 0 0").await;
    let stats = c.stats("stats-schedule app s").await;
    assert!(stats.contains("\ntags: \"con:x rate:api\"\n"), "{stats}");
    c.ck("watch jobs", "WATCHING 2").await;
    c.ck("ignore default", "WATCHING 1").await;
    c.send("reserve-with-timeout 5\r\n").await;
    let (id, _) = c.read_reserved().await;
    let stats = c.stats(&format!("stats-job {id}")).await;
    assert!(stats.contains("\nrate-key: \"api\"\n"), "{stats}");
}

async fn scrape(port: u16) -> String {
    let ml = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mport = ml.local_addr().unwrap().port();
    tokio::spawn(tuber::metrics::serve_with_listener(
        ml,
        format!("127.0.0.1:{port}"),
    ));
    let mut s = TcpStream::connect(("127.0.0.1", mport)).await.unwrap();
    s.write_all(b"GET /metrics HTTP/1.1\r\nHost: t\r\n\r\n")
        .await
        .unwrap();
    let mut resp = Vec::new();
    s.read_to_end(&mut resp).await.unwrap();
    let resp = String::from_utf8(resp).unwrap();
    resp.split_once("\r\n\r\n").unwrap().1.to_string()
}

/// Metrics for the keys with an interval, and only those.
#[tokio::test]
async fn metrics_show_keys_with_an_interval() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.ck("rate-set api interval=1500", "RATE_SET interval=1500")
        .await;
    for _ in 0..3 {
        c.put(0, "rate:api").await;
    }
    c.put(0, "rate:user-42").await;
    c.reserve_now().await.unwrap();

    let body = scrape(srv.port).await;
    for line in [
        "# TYPE tuber_rate_interval_seconds gauge",
        "tuber_rate_interval_seconds{key=\"api\"} 1.5",
        "tuber_rate_ready_jobs{key=\"api\"} 2",
    ] {
        assert!(body.lines().any(|l| l == line), "no {line:?} in\n{body}");
    }
    assert!(!body.contains("user-42"), "a key with no interval:\n{body}");
}
