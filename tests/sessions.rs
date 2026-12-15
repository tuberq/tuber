//! Sessions (#53), over real connections: a worker's reservations outlast its
//! connection. What a restart does to them is in `src/server/tests.rs`,
//! `src/server/crash_tests.rs` and `tests/sigkill.rs`.

mod common;

use std::time::{Duration, Instant};

use common::{TestConn, TestServer, field, scrape};

const ID: &str = "0192d3a4-5b6c-7d8e-9f00-112233445566";

async fn in_session(srv: &TestServer, id: &str, known: &str) -> TestConn {
    let mut c = srv.connect().await;
    c.ck(&format!("session {id}"), &format!("SESSION {known}"))
        .await;
    c
}

/// Wait until `key` in `stats` is `want`.
async fn wait_for(c: &mut TestConn, key: &str, want: &str) {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let stats = c.stats("stats").await;
        if field(&stats, key) == want {
            return;
        }
        assert!(Instant::now() < deadline, "{key} isn't {want}:\n{stats}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test]
async fn a_worker_whose_connection_drops_comes_back_to_its_job() {
    let srv = TestServer::start().await;
    let mut other = srv.connect().await;
    let job = other.put(0, "con:k").await;
    let next = other.put(0, "con:k").await;

    let mut worker = in_session(&srv, ID, "new").await;
    assert_eq!(worker.reserve_now().await, Some(job));
    drop(worker);
    wait_for(&mut other, "current-jobs-detached", "1").await;
    let stats = other.stats("stats").await;
    assert_eq!(field(&stats, "current-sessions"), "1");
    assert_eq!(field(&stats, "current-jobs-reserved"), "1");
    assert_eq!(field(&stats, "current-connections"), "1");
    assert_eq!(field(&stats, "current-workers"), "0");
    assert_eq!(other.reserve_now().await, None);

    let mut worker = in_session(&srv, ID, "resumed").await;
    worker.ck("touch-all", "TOUCHED_ALL 1").await;
    worker.ck(&format!("delete {job}"), "DELETED").await;
    assert_eq!(other.reserve_now().await, Some(next));
    let stats = other.stats("stats").await;
    assert_eq!(field(&stats, "current-jobs-detached"), "0");
    assert_eq!(field(&stats, "job-disconnects"), "0");
    assert_eq!(field(&stats, "cmd-session"), "2");
}

#[tokio::test]
async fn quit_gives_a_sessions_jobs_back_at_once() {
    let srv = TestServer::start().await;
    let mut other = srv.connect().await;
    let job = other.put(0, "").await;
    let mut worker = in_session(&srv, ID, "new").await;
    assert_eq!(worker.reserve_now().await, Some(job));
    worker.send("quit\r\n").await;
    assert_eq!(worker.readline().await, "");
    wait_for(&mut other, "job-disconnects", "1").await;
    assert_eq!(other.reserve_now().await, Some(job));
    in_session(&srv, ID, "new").await;
}

/// Without a session, a worker that goes loses its job at once, as ever.
#[tokio::test]
async fn a_worker_in_no_session_loses_its_job_with_its_connection() {
    let srv = TestServer::start().await;
    let mut other = srv.connect().await;
    let job = other.put(0, "").await;
    let mut worker = srv.connect().await;
    assert_eq!(worker.reserve_now().await, Some(job));
    drop(worker);
    wait_for(&mut other, "job-disconnects", "1").await;
    assert_eq!(other.reserve_now().await, Some(job));
}

/// The old connection is told, and closed: at once if it's waiting for a job,
/// and when it next sends something if it's busy with one.
#[tokio::test]
async fn a_second_connection_takes_over_and_the_first_is_closed() {
    let srv = TestServer::start().await;
    let mut other = srv.connect().await;
    let job = other.put(0, "").await;

    let mut busy = in_session(&srv, ID, "new").await;
    assert_eq!(busy.reserve_now().await, Some(job));
    let mut waiting = in_session(&srv, ID, "resumed").await;
    busy.send("put 0 0 60 1\r\ny\r\n").await;
    assert_eq!(busy.readline().await, "SESSION_TAKEN");
    assert_eq!(busy.readline().await, "");

    for reserve in ["reserve", "reserve-batch 5 60"] {
        waiting.send(&format!("{reserve}\r\n")).await;
        wait_for(&mut other, "current-waiting", "1").await;
        let next = in_session(&srv, ID, "resumed").await;
        assert_eq!(waiting.readline().await, "SESSION_TAKEN", "{reserve}");
        assert_eq!(waiting.readline().await, "");
        waiting = next;
    }

    waiting.ck(&format!("delete {job}"), "DELETED").await;
    let stats = other.stats("stats").await;
    assert_eq!(field(&stats, "total-jobs"), "1");
    assert_eq!(field(&stats, "job-disconnects"), "0");
}

/// A connection can drop as tuber hands it a job. The worker that resumes the
/// session never saw that one, and can find it and put it back.
#[tokio::test]
async fn a_job_the_worker_never_saw_is_listed() {
    let srv = TestServer::start().await;
    let mut other = srv.connect().await;
    let seen = other.put(0, "").await;
    let mut worker = in_session(&srv, ID, "new").await;
    assert_eq!(worker.reserve_now().await, Some(seen));
    worker.send("reserve\r\n").await;
    wait_for(&mut other, "current-waiting", "1").await;
    let unseen = other.put(0, "").await;
    drop(worker);
    wait_for(&mut other, "current-jobs-detached", "2").await;

    let mut worker = in_session(&srv, ID, "resumed").await;
    let list = worker.stats("list-reserved").await;
    let ids: Vec<&str> = list
        .lines()
        .filter_map(|l| l.strip_prefix("- ")?.split(' ').next())
        .collect();
    assert_eq!(ids, [seen.to_string(), unseen.to_string()]);
    worker
        .ck(&format!("release {unseen} 0 0"), "RELEASED")
        .await;
    assert_eq!(other.reserve_now().await, Some(unseen));
    worker.ck("touch-all", "TOUCHED_ALL 1").await;
}

#[tokio::test]
async fn bad_input_is_refused_and_starts_nothing() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    for id in ["", " a", "a b", "a:b", "a=b", &"x".repeat(37)] {
        c.ck(&format!("session {id}"), "BAD_FORMAT").await;
    }
    c.ck("session", "UNKNOWN_COMMAND").await;
    c.ck(&format!("session {ID}"), "SESSION new").await;
    c.ck(&format!("session {ID}"), "BAD_FORMAT").await;
    let mut c = srv.connect().await;
    assert_eq!(c.reserve_now().await, None);
    c.ck(&format!("session {ID}"), "BAD_FORMAT").await;
    let stats = c.stats("stats").await;
    assert_eq!(field(&stats, "current-sessions"), "1");
}

/// Whoever has the ID can take the worker's jobs, so nothing gives it out.
#[tokio::test]
async fn nothing_says_a_sessions_id() {
    let srv = TestServer::start().await;
    let mut c = in_session(&srv, "sesame", "new").await;
    let job = c.put(0, "").await;
    c.ck("reserve-meta on", "RESERVE_META on").await;
    c.send("reserve\r\n").await;
    let (_, line) = c.read_reserved().await;
    let metrics = scrape(srv.port).await;
    let mut said = vec![line, metrics];
    let job = format!("stats-job {job}");
    for cmd in ["stats", "stats-tube default", &job, "list-reserved"] {
        said.push(c.stats(cmd).await);
    }
    for text in &said {
        assert!(!text.contains("sesame"), "{text}");
    }
    for metric in ["tuber_sessions_current 1", "tuber_jobs_detached 0"] {
        assert!(said[1].contains(metric), "no {metric}");
    }
}
