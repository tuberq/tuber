//! `con:` key settings (#12): `con-set`, `stats-con` and `list-cons`, and
//! how a key's limit and interval decide when its jobs start.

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

    async fn stats_con(&mut self, key: &str) -> String {
        self.send(&format!("stats-con {key}\r\n")).await;
        self.read_ok_body().await
    }
}

/// The value of `field` in a flat YAML stats body.
fn field<'a>(body: &'a str, field: &str) -> &'a str {
    let prefix = format!("{field}: ");
    body.lines()
        .find_map(|l| l.strip_prefix(prefix.as_str()))
        .unwrap_or_else(|| panic!("no {field} in {body}"))
}

#[tokio::test]
async fn con_set_replies_with_the_values_in_force() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.ck("con-set api limit=4 interval=500", "CON_SET limit=4 interval=500").await;
    // A setting not named is left as it is.
    c.ck("con-set api interval=250", "CON_SET limit=4 interval=250").await;
    c.ck("con-set api interval=-", "CON_SET limit=4 interval=0").await;
    // With no limit set and no jobs, the limit in force is the default, 1.
    c.ck("con-set api limit=-", "CON_SET limit=1 interval=0").await;
    // 0 is the same as unset.
    c.ck("con-set api interval=0", "CON_SET limit=1 interval=0").await;
    c.ck("con-set api interval=86400000", "CON_SET limit=1 interval=86400000").await;
    c.ck("con-set api interval=1", "CON_SET limit=1 interval=1").await;
}

#[tokio::test]
async fn con_set_refuses_bad_input_and_changes_nothing() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.ck("con-set api limit=2 interval=100", "CON_SET limit=2 interval=100").await;
    for bad in [
        "con-set",
        "con-set api",
        "con-set api limit=",
        "con-set api limit=x",
        "con-set api limit=-1",
        "con-set api limit=4294967296",
        "con-set api interval=86400001",
        "con-set api interval=-5",
        "con-set api interval=1.5",
        "con-set api interval=99999999999999999999999",
        "con-set api nope=1",
        "con-set api limit",
        "con-set api limit=3 limit=4",
        "con-set api limit=3 if-limit=2 if-limit=2",
        // A compare with nothing to set.
        "con-set api if-limit=2",
        "con-set -api limit=3",
        "con-set api limit=3 interval=100 extra",
    ] {
        c.ck(bad, "BAD_FORMAT").await;
    }
    let body = c.stats_con("api").await;
    assert_eq!(field(&body, "limit"), "2", "{body}");
    assert_eq!(field(&body, "interval"), "100", "{body}");
}

/// A limit setting overrides the jobs' `:N`, up as well as down, at once.
#[tokio::test]
async fn limit_setting_overrides_the_jobs_limits_both_ways() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    for _ in 0..3 {
        c.put(0, "con:api:1").await;
    }
    c.ck("con-set api limit=2", "CON_SET limit=2 interval=0").await;
    let first = c.reserve_now().await.expect("first of two");
    c.reserve_now().await.expect("second of two: the setting raised :1");
    assert_eq!(c.reserve_now().await, None, "a third would pass the setting");

    // Down: with two running, a limit of 1 lets nothing start until both end.
    c.ck("con-set api limit=1", "CON_SET limit=1 interval=0").await;
    c.ck(&format!("delete {first}"), "DELETED").await;
    assert_eq!(c.reserve_now().await, None, "one still runs, at a limit of 1");

    // Cleared, the jobs' :1 applies again at once.
    c.ck("con-set api limit=3", "CON_SET limit=3 interval=0").await;
    c.ck("con-set api limit=-", "CON_SET limit=1 interval=0").await;
    assert_eq!(c.reserve_now().await, None, "back to the jobs' :1");

    // Jobs declaring 5 are held to a setting of 1 as well.
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    for _ in 0..2 {
        c.put(0, "con:big:5").await;
    }
    c.ck("con-set big limit=1", "CON_SET limit=1 interval=0").await;
    c.reserve_now().await.expect("one");
    assert_eq!(c.reserve_now().await, None, "the setting lowered :5 to 1");
}

/// A raised limit wakes a parked reserve at once, without waiting for the
/// jobs that declared the old limit.
#[tokio::test]
async fn raising_the_limit_wakes_a_parked_reserve() {
    let srv = TestServer::start().await;
    let mut producer = srv.connect().await;
    producer.put(0, "con:api").await;
    producer.put(0, "con:api").await;
    let mut first = srv.connect().await;
    first.reserve_now().await.expect("the key's one slot");

    let mut parked = srv.connect().await;
    parked.send("reserve-with-timeout 10\r\n").await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    producer.ck("con-set api limit=2", "CON_SET limit=2 interval=0").await;
    let started = Instant::now();
    parked.read_reserved().await;
    assert!(
        started.elapsed() < Duration::from_millis(50),
        "woke after {:?}",
        started.elapsed()
    );
}

/// `limit=0` pauses the key: nothing new starts, and what runs carries on.
#[tokio::test]
async fn limit_zero_pauses_the_key() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.ck("con-set api limit=2", "CON_SET limit=2 interval=0").await;
    c.put(0, "con:api").await;
    c.put(0, "con:api").await;
    let running = c.reserve_now().await.unwrap();
    c.ck("con-set api limit=0", "CON_SET limit=0 interval=0").await;
    assert_eq!(c.reserve_now().await, None, "paused");
    let free = c.put(0, "").await;
    assert_eq!(c.reserve_now().await, Some(free), "other jobs go on");
    c.ck(&format!("touch {running}"), "TOUCHED").await;
    c.ck(&format!("delete {running}"), "DELETED").await;
    assert_eq!(c.reserve_now().await, None, "still paused");
    c.ck("con-set api limit=-", "CON_SET limit=1 interval=0").await;
    assert!(c.reserve_now().await.is_some(), "resumed");
}

/// With `interval=500`, a key's second start comes at least 500 ms after its
/// first, while jobs with another key or none are reserved at once.
#[tokio::test]
async fn interval_spaces_a_keys_starts_and_holds_up_nothing_else() {
    let srv = TestServer::start().await;
    let mut producer = srv.connect().await;
    producer.ck("con-set api limit=2 interval=500", "CON_SET limit=2 interval=500").await;
    // The api jobs come first by priority, so anything else reserved while
    // they wait was stepped past, not merely ahead of them.
    let a1 = producer.put(0, "con:api").await;
    let a2 = producer.put(0, "con:api").await;
    let other = producer.put(10, "con:other").await;
    let free = producer.put(10, "").await;

    let mut w1 = srv.connect().await;
    assert_eq!(w1.reserve_now().await, Some(a1));
    let first = Instant::now();

    let mut w2 = srv.connect().await;
    let mut got = vec![w2.reserve_now().await.unwrap(), w2.reserve_now().await.unwrap()];
    got.sort();
    assert_eq!(got, [other, free], "other jobs aren't held up by the interval");
    assert!(first.elapsed() < Duration::from_millis(400));
    assert_eq!(w2.reserve_now().await, None, "api is in its interval");

    w2.send("reserve-with-timeout 5\r\n").await;
    let (id, _) = w2.read_reserved().await;
    assert_eq!(id, a2);
    let gap = first.elapsed();
    assert!(gap >= Duration::from_millis(490), "second start after {gap:?}");
}

/// A parked reserve is woken when the interval ends, not on the next tick.
/// With only the 100 ms tick, a start comes up to 100 ms late; five starts in
/// a row each within 40 ms of their time would happen about 1% of the time.
#[tokio::test]
async fn interval_wakes_a_parked_reserve_on_time() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.ck("con-set api limit=10 interval=200", "CON_SET limit=10 interval=200").await;
    for _ in 0..6 {
        c.put(0, "con:api").await;
    }
    c.reserve_now().await.expect("the first starts at once");
    let mut last = Instant::now();
    for i in 1..=5 {
        c.send("reserve-with-timeout 5\r\n").await;
        c.read_reserved().await;
        let gap = last.elapsed();
        last = Instant::now();
        assert!(
            gap >= Duration::from_millis(190) && gap <= Duration::from_millis(240),
            "start {i} came {gap:?} after the one before"
        );
    }
}

/// The interval is the key's, whichever tube its jobs are in.
#[tokio::test]
async fn interval_holds_across_tubes() {
    let srv = TestServer::start().await;
    let mut a = srv.connect().await;
    a.ck("con-set api limit=2 interval=500", "CON_SET limit=2 interval=500").await;
    a.ck("use a", "USING a").await;
    a.ck("watch a", "WATCHING 2").await;
    a.put(0, "con:api").await;
    let mut b = srv.connect().await;
    b.ck("use b", "USING b").await;
    b.ck("watch b", "WATCHING 2").await;
    b.ck("ignore default", "WATCHING 1").await;
    let in_b = b.put(0, "con:api").await;

    a.ck("ignore default", "WATCHING 1").await;
    a.reserve_now().await.expect("a's job");
    let first = Instant::now();
    assert_eq!(b.reserve_now().await, None, "b's job waits out the key's interval");
    b.send("reserve-with-timeout 5\r\n").await;
    assert_eq!(b.read_reserved().await.0, in_b);
    assert!(first.elapsed() >= Duration::from_millis(490));
}

/// `reserve-batch` takes at most one of a key's jobs per interval.
#[tokio::test]
async fn reserve_batch_takes_one_job_per_interval() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.ck("con-set api limit=5 interval=300", "CON_SET limit=5 interval=300").await;
    for _ in 0..3 {
        c.put(0, "con:api").await;
    }
    let free = c.put(5, "").await;
    c.send("reserve-batch 5\r\n").await;
    assert_eq!(c.readline().await, "RESERVED_BATCH 2");
    c.read_reserved().await;
    assert_eq!(c.read_reserved().await.0, free);
    let first = Instant::now();

    c.send("reserve-batch 5 5\r\n").await;
    assert_eq!(c.readline().await, "RESERVED_BATCH 1");
    c.read_reserved().await;
    assert!(first.elapsed() >= Duration::from_millis(290));
}

/// `reserve-job` answers NOT_FOUND while the key waits out its interval, as
/// it does for a key at its limit.
#[tokio::test]
async fn reserve_job_is_not_found_during_the_interval() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.ck("con-set api limit=2 interval=60000", "CON_SET limit=2 interval=60000").await;
    let first = c.put(0, "con:api").await;
    let second = c.put(0, "con:api").await;
    let other = c.put(0, "con:other").await;
    c.send(&format!("reserve-job {first}\r\n")).await;
    c.read_reserved().await;
    c.ck(&format!("reserve-job {second}"), "NOT_FOUND").await;
    c.send(&format!("reserve-job {other}\r\n")).await;
    assert_eq!(c.read_reserved().await.0, other);
}

#[tokio::test]
async fn compare_and_set() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    // `-` matches a setting that isn't there.
    c.ck("con-set api interval=500 if-interval=-", "CON_SET limit=1 interval=500").await;
    c.ck("con-set api interval=900 if-interval=-", "CON_CHANGED limit=1 interval=500").await;
    // A stale value is refused, and the reply carries the current one.
    c.ck("con-set api interval=900 if-interval=400", "CON_CHANGED limit=1 interval=500").await;
    c.ck("con-set api interval=1000 if-interval=500", "CON_SET limit=1 interval=1000").await;
    // All or nothing: one stale check stops both changes.
    c.ck(
        "con-set api limit=3 interval=2000 if-limit=1 if-interval=999",
        "CON_CHANGED limit=1 interval=1000",
    )
    .await;
    let body = c.stats_con("api").await;
    assert_eq!(field(&body, "limit"), "1", "{body}");
    assert_eq!(field(&body, "interval"), "1000", "{body}");

    // With no limit set, the limit in force is the jobs'; `-` still means
    // no setting.
    c.put(0, "con:api:2").await;
    c.ck("con-set api limit=4 if-limit=2", "CON_SET limit=4 interval=1000").await;
    c.ck("con-set api limit=5 if-limit=-", "CON_CHANGED limit=4 interval=1000").await;
    c.ck("con-set api limit=- if-limit=4", "CON_SET limit=2 interval=1000").await;
    c.ck("con-set api limit=6 if-limit=-", "CON_SET limit=6 interval=1000").await;
}

/// `reserve-meta` and `stats-job` report the key's limit and interval in
/// force, not the job's own `:N`.
#[tokio::test]
async fn reserve_meta_and_stats_job_report_the_values_in_force() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.ck("reserve-meta on", "RESERVE_META on").await;
    let id = c.put(0, "con:api:3").await;
    c.send("reserve\r\n").await;
    let (_, line) = c.read_reserved().await;
    assert!(
        line.ends_with(" concurrency-key=api concurrency-limit=3 concurrency-interval=0"),
        "{line}"
    );
    c.ck(&format!("release {id} 0 0"), "RELEASED").await;

    c.ck("con-set api limit=2 interval=250", "CON_SET limit=2 interval=250").await;
    c.send("reserve\r\n").await;
    let (_, line) = c.read_reserved().await;
    assert!(
        line.ends_with(" concurrency-key=api concurrency-limit=2 concurrency-interval=250"),
        "{line}"
    );
    c.send(&format!("stats-job {id}\r\n")).await;
    let body = c.read_ok_body().await;
    assert_eq!(field(&body, "concurrency-limit"), "2", "{body}");
    assert_eq!(field(&body, "concurrency-interval"), "250", "{body}");

    // A job with no key has neither.
    let free = c.put(0, "").await;
    c.send(&format!("stats-job {free}\r\n")).await;
    let body = c.read_ok_body().await;
    assert_eq!(field(&body, "concurrency-limit"), "0", "{body}");
    assert_eq!(field(&body, "concurrency-interval"), "0", "{body}");
}

#[tokio::test]
async fn stats_con_and_list_cons() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.ck("stats-con api", "NOT_FOUND").await;
    c.ck("con-set api limit=4 interval=60000", "CON_SET limit=4 interval=60000").await;
    for _ in 0..3 {
        c.put(0, "con:api").await;
    }
    c.put(0, "con:other:2").await;
    c.reserve_now().await.unwrap();

    let body = c.stats_con("api").await;
    assert!(body.starts_with("---\n"), "{body}");
    assert_eq!(field(&body, "key"), "\"api\"");
    assert_eq!(field(&body, "limit"), "4");
    assert_eq!(field(&body, "limit-set"), "true");
    assert_eq!(field(&body, "interval"), "60000");
    assert_eq!(field(&body, "running"), "1");
    assert_eq!(field(&body, "ready"), "2");
    let left: u64 = field(&body, "interval-left").parse().unwrap();
    assert!(left > 50_000 && left <= 60_000, "{body}");

    // A key with jobs but no settings has stats too.
    let body = c.stats_con("other").await;
    assert_eq!(field(&body, "limit"), "2");
    assert_eq!(field(&body, "limit-set"), "false");
    assert_eq!(field(&body, "interval"), "0");
    assert_eq!(field(&body, "interval-left"), "0");
    assert_eq!(field(&body, "running"), "0");
    assert_eq!(field(&body, "ready"), "1");

    // Only keys with settings are listed.
    c.ck("con-set zed interval=5", "CON_SET limit=1 interval=5").await;
    c.send("list-cons\r\n").await;
    let body = c.read_ok_body().await;
    let mut keys: Vec<&str> = body.lines().filter_map(|l| l.strip_prefix("- ")).collect();
    keys.sort();
    assert_eq!(keys, ["api", "zed"], "{body}");

    // Cleared, a key with nothing left has no stats.
    c.ck("con-set zed interval=-", "CON_SET limit=1 interval=0").await;
    c.ck("stats-con zed", "NOT_FOUND").await;
    c.ck("stats-con -bad", "BAD_FORMAT").await;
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

/// Metrics for the keys with settings, and only those.
#[tokio::test]
async fn metrics_show_keys_with_settings() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.ck("con-set api limit=3 interval=1500", "CON_SET limit=3 interval=1500").await;
    for _ in 0..3 {
        c.put(0, "con:api").await;
    }
    c.put(0, "con:user-42").await;
    c.reserve_now().await.unwrap();

    let body = scrape(srv.port).await;
    for line in [
        "# TYPE tuber_con_limit gauge",
        "tuber_con_limit{key=\"api\"} 3",
        "tuber_con_interval_seconds{key=\"api\"} 1.5",
        "tuber_con_running_jobs{key=\"api\"} 1",
        "tuber_con_ready_jobs{key=\"api\"} 2",
    ] {
        assert!(body.lines().any(|l| l == line), "no {line:?} in\n{body}");
    }
    assert!(!body.contains("user-42"), "a key with no settings:\n{body}");
}
