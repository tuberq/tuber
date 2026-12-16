//! `list-jobs` and `list-reserved`: a tube's buried jobs, a page at a time,
//! and the jobs a connection has reserved. And why a job was buried, which
//! `bury` can say, and `list-jobs` and `kick-buried` pick by.

mod common;

use std::time::Duration;

use common::{TestConn, TestServer, field, scrape};

/// Put a job with `tags` into `tube`, reserve it and bury it at `pri`.
async fn bury(c: &mut TestConn, tube: &str, pri: u32, tags: &str) -> u64 {
    c.ck(&format!("use {tube}"), &format!("USING {tube}")).await;
    let id = c.put(0, tags).await;
    bury_again(c, id, pri).await;
    id
}

async fn bury_again(c: &mut TestConn, id: u64, pri: u32) {
    c.send(&format!("reserve-job {id}\r\n")).await;
    assert_eq!(c.read_reserved().await.0, id);
    c.ck(&format!("bury {id} {pri}"), "BURIED").await;
}

/// Put a job into the used tube and bury it for `reason`.
async fn bury_for(c: &mut TestConn, reason: &str) -> u64 {
    let id = c.put(0, "").await;
    c.send(&format!("reserve-job {id}\r\n")).await;
    assert_eq!(c.read_reserved().await.0, id);
    c.ck(&format!("bury {id} 0 reason={reason}"), "BURIED")
        .await;
    id
}

/// A list's lines, without the `- ` each starts with.
async fn list(c: &mut TestConn, cmd: &str) -> Vec<String> {
    let body = c.stats(cmd).await;
    let lines = body
        .strip_prefix("---\n")
        .unwrap_or_else(|| panic!("{cmd}: {body:?}"));
    lines
        .lines()
        .map(|l| {
            l.strip_prefix("- ")
                .unwrap_or_else(|| panic!("{cmd}: {body:?}"))
                .to_string()
        })
        .collect()
}

fn id_of(line: &str) -> u64 {
    line.split(' ').next().unwrap().parse().unwrap()
}

/// A line's value for `key`, read as the docs say to: split on spaces, then
/// at the first `=`.
fn value<'a>(line: &'a str, key: &str) -> Option<&'a str> {
    line.split(' ')
        .skip(1)
        .find_map(|f| match f.split_once('=') {
            Some((k, v)) if k == key => Some(v),
            _ => None,
        })
}

async fn ids(c: &mut TestConn, cmd: &str) -> Vec<u64> {
    list(c, cmd).await.iter().map(|l| id_of(l)).collect()
}

#[tokio::test]
async fn a_buried_job_is_listed_with_its_stats() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    let id = bury(&mut c, "emails", 7, "idp:k grp:g con:api:3 rate:r").await;

    let lines = list(&mut c, "list-jobs emails buried").await;
    assert_eq!(lines.len(), 1, "{lines:?}");
    let at = value(&lines[0], "buried-at").expect("buried-at");
    assert!(
        at.ends_with('Z') && at.contains('T'),
        "RFC 3339, in UTC: {at}"
    );
    assert_eq!(
        lines[0],
        format!(
            "{id} tube=emails pri=7 delay=0 ttr=60 age=0 buried-at={at} reserves=1 timeouts=0 disconnects=0 \
             loss-streak=0 releases=0 buries=1 kicks=0 releases-since-kick=0 idempotency-key=k idempotency-ttl=0 \
             idempotency-until=deleted group=g concurrency-key=api concurrency-limit=3 concurrency-interval=0 rate-key=r rate-interval=0"
        )
    );

    // stats-job gives the same time, until the job is no longer buried.
    let body = c.stats(&format!("stats-job {id}")).await;
    // Quoted: bare, a YAML reader makes a time of it, which Ruby's `YAML.load`
    // refuses, and others round.
    assert_eq!(field(&body, "buried-at"), format!("\"{at}\""));
    c.ck(&format!("kick-job {id}"), "KICKED").await;
    let body = c.stats(&format!("stats-job {id}")).await;
    assert_eq!(field(&body, "buried-at"), "\"\"");
    assert!(list(&mut c, "list-jobs emails buried").await.is_empty());
}

/// In the order they were buried, which needn't be that of their ids.
#[tokio::test]
async fn buried_jobs_are_listed_oldest_bury_first() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    let (a, b, d) = (c.put(0, "").await, c.put(0, "").await, c.put(0, "").await);
    for id in [d, a, b] {
        bury_again(&mut c, id, 0).await;
    }
    assert_eq!(ids(&mut c, "list-jobs default buried").await, [d, a, b]);

    // Kicked and buried again, a job goes to the end.
    c.ck(&format!("kick-job {d}"), "KICKED").await;
    bury_again(&mut c, d, 0).await;
    let lines = list(&mut c, "list-jobs default buried").await;
    assert_eq!(
        lines.iter().map(|l| id_of(l)).collect::<Vec<_>>(),
        [a, b, d]
    );
    let times: Vec<_> = lines
        .iter()
        .map(|l| value(l, "buried-at").unwrap())
        .collect();
    let mut sorted: Vec<jiff::Timestamp> = times.iter().map(|t| t.parse().unwrap()).collect();
    sorted.dedup();
    assert_eq!(sorted.len(), 3, "no two share a time: {times:?}");
    assert!(sorted.is_sorted(), "{times:?}");
}

/// The last line's `buried-at` is where the next page starts, whether or not
/// that job is still buried: kicking and deleting what a page listed, before
/// asking for the next, neither skips a job nor repeats one.
#[tokio::test]
async fn pages_hold_their_place_while_jobs_leave() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    let mut want = Vec::new();
    for _ in 0..7 {
        want.push(bury(&mut c, "q", 0, "").await);
    }

    let mut got = Vec::new();
    let mut cmd = "list-jobs q buried limit=3".to_string();
    loop {
        let page = list(&mut c, &cmd).await;
        assert!(page.len() <= 3, "{page:?}");
        let Some(last) = page.last() else { break };
        cmd = format!(
            "list-jobs q buried after={} limit=3",
            value(last, "buried-at").unwrap()
        );
        for (i, line) in page.iter().enumerate() {
            let id = id_of(line);
            got.push(id);
            if i % 2 == 0 {
                c.ck(&format!("kick-job {id}"), "KICKED").await;
            } else {
                c.ck(&format!("delete {id}"), "DELETED").await;
            }
        }
    }
    assert_eq!(got, want);
}

/// `after` takes any time, in any zone: what was buried since a deploy, say.
#[tokio::test]
async fn after_takes_any_time() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    let old = bury(&mut c, "q", 0, "").await;
    tokio::time::sleep(Duration::from_millis(20)).await;
    let deploy = jiff::Timestamp::now();
    tokio::time::sleep(Duration::from_millis(20)).await;
    let new = bury(&mut c, "q", 0, "").await;

    let melbourne = deploy.to_zoned(jiff::tz::TimeZone::fixed(jiff::tz::offset(11)));
    let melbourne = melbourne.strftime("%Y-%m-%dT%H:%M:%S%.f%:z");
    assert!(melbourne.to_string().ends_with("+11:00"), "{melbourne}");
    for after in [deploy.to_string(), melbourne.to_string()] {
        assert_eq!(
            ids(&mut c, &format!("list-jobs q buried after={after}")).await,
            [new],
            "{after}"
        );
    }
    for long_ago in ["1970-01-01T00:00:00Z", "1066-10-14T09:00:00Z"] {
        assert_eq!(
            ids(&mut c, &format!("list-jobs q buried after={long_ago}")).await,
            [old, new]
        );
    }
    assert!(
        ids(&mut c, "list-jobs q buried after=9999-01-01T00:00:00Z")
            .await
            .is_empty()
    );
}

#[tokio::test]
async fn only_the_tube_s_buried_jobs_are_listed() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    let a = bury(&mut c, "a", 0, "").await;
    bury(&mut c, "b", 0, "").await;
    c.ck("use a", "USING a").await;
    c.put(0, "").await; // ready
    c.send("put 0 100 60 1\r\nx\r\n").await; // delayed
    assert!(c.readline().await.starts_with("INSERTED "));

    // From a connection that uses another tube.
    let mut other = srv.connect().await;
    assert_eq!(ids(&mut other, "list-jobs a buried").await, [a]);
    // A tube that has gone, as one with no jobs does, has none.
    assert!(list(&mut other, "list-jobs nope buried").await.is_empty());
    assert!(
        list(&mut other, "list-jobs default buried")
            .await
            .is_empty()
    );
}

/// A job tuber buried itself, for being lost too often, is there too.
#[tokio::test]
async fn jobs_tuber_buried_are_listed() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.ck("use q", "USING q").await;
    let id = c.put(0, "").await;
    // Each connection that closes loses the job. From the second on it waits,
    // but reserve-job takes a delayed job too.
    for _ in 0..5 {
        let mut worker = srv.connect().await;
        worker.send(&format!("reserve-job {id}\r\n")).await;
        assert_eq!(worker.read_reserved().await.0, id);
        drop(worker);
        let left = async {
            while field(&c.stats(&format!("stats-job {id}")).await, "state") == "reserved" {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(5), left)
            .await
            .expect("the job was never lost");
    }
    let lines = list(&mut c, "list-jobs q buried").await;
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert_eq!(value(&lines[0], "disconnects"), Some("5"));
    assert_eq!(value(&lines[0], "loss-streak"), Some("5"));
    assert_eq!(value(&lines[0], "bury-reason"), Some("disconnect"));
}

/// `bury`'s reason is on the job while it's buried, and goes with the bury.
#[tokio::test]
async fn bury_takes_a_reason() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    let id = c.put(0, "").await;
    let reason = |body: String| field(&body, "bury-reason").to_string();
    assert_eq!(reason(c.stats(&format!("stats-job {id}")).await), "\"\"");

    c.send(&format!("reserve-job {id}\r\n")).await;
    c.read_reserved().await;
    c.ck(&format!("bury {id} 0 reason=Net::ReadTimeout"), "BURIED")
        .await;
    assert_eq!(
        reason(c.stats(&format!("stats-job {id}")).await),
        "\"Net::ReadTimeout\""
    );
    let lines = list(&mut c, "list-jobs default buried").await;
    let at = value(&lines[0], "buried-at").unwrap();
    assert!(
        lines[0].contains(&format!(
            " buried-at={at} bury-reason=Net::ReadTimeout reserves=1 "
        )),
        "{lines:?}"
    );

    c.ck(&format!("kick-job {id}"), "KICKED").await;
    assert_eq!(reason(c.stats(&format!("stats-job {id}")).await), "\"\"");
    // Buried again without one, it hasn't kept the last.
    bury_again(&mut c, id, 0).await;
    assert_eq!(reason(c.stats(&format!("stats-job {id}")).await), "\"\"");
    let lines = list(&mut c, "list-jobs default buried").await;
    assert_eq!(
        value(&lines[0], "bury-reason"),
        None,
        "left out when there's none: {lines:?}"
    );
}

/// A refused reason leaves the job reserved, so a client can send a plain
/// `bury`, as it has to for a server that takes none.
#[tokio::test]
async fn bury_refuses_a_bad_reason_and_keeps_the_job_reserved() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    let id = c.put(0, "").await;
    c.send(&format!("reserve-job {id}\r\n")).await;
    c.read_reserved().await;
    let long = "x".repeat(201);
    for bad in [
        "reason",
        "reason=",
        "reason=-Foo",
        // A line ending in a colon is a map to a YAML reader.
        "reason=Foo:",
        "reason=a=b",
        "reason=\"Foo\"",
        "reason=#<Class>",
        "reason=caf\u{e9}",
        "reason=read timeout",
        "reason=a reason=b",
        "Foo",
        "why=Foo",
        &format!("reason={long}"),
    ] {
        c.ck(&format!("bury {id} 0 {bad}"), "BAD_FORMAT").await;
    }
    assert_eq!(ids(&mut c, "list-reserved").await, [id]);
    c.ck(&format!("bury {id} 0 reason={}", &long[1..]), "BURIED")
        .await;
}

/// `reason=` lists only the jobs buried for exactly that, and a page of them
/// is as long as the limit, whatever lies between them.
#[tokio::test]
async fn list_jobs_picks_by_reason() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    let mut timeouts = Vec::new();
    for i in 0..9 {
        let id = c.put(0, "").await;
        c.send(&format!("reserve-job {id}\r\n")).await;
        c.read_reserved().await;
        let reason = match i % 3 {
            0 => " reason=Net::ReadTimeout",
            1 => " reason=Net::ReadTimeoutish",
            _ => "",
        };
        c.ck(&format!("bury {id} 0{reason}"), "BURIED").await;
        if i % 3 == 0 {
            timeouts.push(id);
        }
    }
    let cmd = "list-jobs default buried reason=Net::ReadTimeout";
    assert_eq!(ids(&mut c, cmd).await, timeouts);
    let page = list(&mut c, &format!("{cmd} limit=2")).await;
    assert_eq!(
        page.iter().map(|l| id_of(l)).collect::<Vec<_>>(),
        timeouts[..2]
    );
    let after = value(&page[1], "buried-at").unwrap();
    assert_eq!(
        ids(&mut c, &format!("{cmd} limit=2 after={after}")).await,
        timeouts[2..]
    );
    assert!(
        ids(&mut c, "list-jobs default buried reason=KeyError")
            .await
            .is_empty()
    );
}

/// And one whose worker let the TTR run out every time.
#[tokio::test]
async fn a_job_buried_for_timing_out_says_so() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.send("put 0 0 1 1\r\nx\r\n").await;
    assert_eq!(c.readline().await, "INSERTED 1");
    for n in 1..=5 {
        c.send("reserve-job 1\r\n").await;
        c.read_reserved().await;
        let lost = async {
            while field(&c.stats("stats-job 1").await, "timeouts") != n.to_string() {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(5), lost)
            .await
            .expect("the TTR never ran out");
    }
    assert_eq!(
        field(&c.stats("stats-job 1").await, "bury-reason"),
        "\"timeout\""
    );
    assert_eq!(
        ids(&mut c, "list-jobs default buried reason=timeout").await,
        [1]
    );
}

#[tokio::test]
async fn list_jobs_refuses_bad_input() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    for bad in [
        "list-jobs",
        "list-jobs ",
        "list-jobs q",
        "list-jobs -q buried",
        "list-jobs q BURIED",
        "list-jobs q nope",
        // Only buried jobs, so far.
        "list-jobs q ready",
        "list-jobs q buried limit",
        "list-jobs q buried limit=",
        "list-jobs q buried limit=0",
        "list-jobs q buried limit=-1",
        "list-jobs q buried limit=1001",
        "list-jobs q buried limit=2 limit=3",
        "list-jobs q buried after=",
        "list-jobs q buried after=42",
        "list-jobs q buried after=2026-12-15",
        "list-jobs q buried after=2026-12-15T14:00:00",
        "list-jobs q buried after=2026-12-15T14:00:00Z after=2026-12-15T14:00:00Z",
        "list-jobs q buried reason=",
        "list-jobs q buried reason=-",
        "list-jobs q buried reason=a reason=b",
        "list-jobs q buried why=x",
        "list-jobs q buried 10",
    ] {
        c.ck(bad, "BAD_FORMAT").await;
    }
    c.ck("list-jobsq buried", "UNKNOWN_COMMAND").await;
    assert!(
        list(&mut c, "list-jobs q buried limit=1000")
            .await
            .is_empty()
    );
}

/// Without a limit a page holds as many as one can, and `stats` says how many.
#[tokio::test]
async fn a_page_holds_at_most_a_thousand_jobs() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    for _ in 0..1003 {
        bury(&mut c, "q", 0, "").await;
    }
    assert_eq!(field(&c.stats("stats").await, "max-list-jobs"), "1000");
    let page = list(&mut c, "list-jobs q buried").await;
    assert_eq!(page.len(), 1000);
    let after = value(page.last().unwrap(), "buried-at").unwrap();
    assert_eq!(
        list(&mut c, &format!("list-jobs q buried after={after}"))
            .await
            .len(),
        3
    );
}

/// The jobs this connection has reserved, whatever their tubes, and no one
/// else's.
#[tokio::test]
async fn list_reserved_lists_this_connection_s_jobs() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    assert!(list(&mut c, "list-reserved").await.is_empty());

    c.ck("use a", "USING a").await;
    let a = c.put(5, "grp:g").await;
    c.ck("use b", "USING b").await;
    let b = c.put(0, "").await;
    let theirs = c.put(0, "").await;
    let mut other = srv.connect().await;
    other.send(&format!("reserve-job {theirs}\r\n")).await;
    other.read_reserved().await;
    for id in [b, a] {
        c.send(&format!("reserve-job {id}\r\n")).await;
        c.read_reserved().await;
    }

    let lines = list(&mut c, "list-reserved").await;
    assert_eq!(
        lines.iter().map(|l| id_of(l)).collect::<Vec<_>>(),
        [a, b],
        "by id"
    );
    let left = value(&lines[0], "time-left").expect("time-left");
    assert!(["59", "60"].contains(&left), "{left}");
    assert_eq!(
        lines[0],
        format!(
            "{a} tube=a pri=5 delay=0 ttr=60 age=0 time-reserved=0 time-left={left} reserves=1 timeouts=0 \
             disconnects=0 loss-streak=0 releases=0 buries=0 kicks=0 releases-since-kick=0 group=g"
        )
    );
    assert_eq!(ids(&mut other, "list-reserved").await, [theirs]);

    // One the connection lets go of is no longer on the list.
    c.ck(&format!("release {a} 0 0"), "RELEASED").await;
    assert_eq!(ids(&mut c, "list-reserved").await, [b]);
    c.ck(&format!("delete {b}"), "DELETED").await;
    assert!(list(&mut c, "list-reserved").await.is_empty());
}

/// `touch-all` says how many jobs are left; this says which.
#[tokio::test]
async fn list_reserved_leaves_out_a_job_whose_ttr_ran_out() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.send("put 0 0 1 1\r\nx\r\n").await;
    c.readline().await;
    let long = c.put(0, "").await;
    c.send("reserve-batch 2\r\n").await;
    assert_eq!(c.readline().await, "RESERVED_BATCH 2");
    c.read_reserved().await;
    c.read_reserved().await;
    tokio::time::sleep(Duration::from_millis(1300)).await;
    c.ck("touch-all", "TOUCHED_ALL 1").await;
    assert_eq!(ids(&mut c, "list-reserved").await, [long]);
}

/// It's never cut short: a client takes a job that isn't listed as gone.
#[tokio::test]
async fn list_reserved_has_no_limit() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    let mut want = Vec::new();
    for _ in 0..1500 {
        want.push(c.put(0, "").await);
    }
    for count in [1000, 500] {
        c.send(&format!("reserve-batch {count}\r\n")).await;
        assert_eq!(c.readline().await, format!("RESERVED_BATCH {count}"));
        for _ in 0..count {
            c.read_reserved().await;
        }
    }
    assert_eq!(ids(&mut c, "list-reserved").await, want);
}

/// `kick-buried` kicks the oldest first, as `kick` does, and the jobs it
/// passes over keep their places.
#[tokio::test]
async fn kick_buried_kicks_the_jobs_buried_for_a_reason() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    let mut all = Vec::new();
    for why in ["KeyError", "E2", "KeyError", "E2", "KeyError"] {
        all.push(bury_for(&mut c, why).await);
    }
    // It names its tube, so the used one doesn't matter.
    c.ck("use other", "USING other").await;
    c.ck("kick-buried default 2 reason=KeyError", "KICKED 2")
        .await;
    let left = ids(&mut c, "list-jobs default buried").await;
    assert_eq!(left, [all[1], all[3], all[4]]);
    for id in [all[0], all[2]] {
        let body = c.stats(&format!("stats-job {id}")).await;
        assert_eq!(field(&body, "state"), "ready");
        assert_eq!(field(&body, "kicks"), "1");
        assert_eq!(field(&body, "bury-reason"), "\"\"");
    }
    c.ck("kick-buried default 100 reason=KeyError", "KICKED 1")
        .await;
    c.ck("kick-buried default 100 reason=KeyError", "KICKED 0")
        .await;
    // Without a reason, any of them.
    c.ck("kick-buried default 1", "KICKED 1").await;
    assert_eq!(ids(&mut c, "list-jobs default buried").await, [all[3]]);
    let body = c.stats("stats-tube default").await;
    assert_eq!(field(&body, "current-jobs-buried"), "1");
    assert_eq!(field(&body, "current-jobs-ready"), "4");
}

/// `kick` turns to the delayed jobs when there are none buried to kick.
/// `kick-buried` never does, so a mistyped reason kicks nothing.
#[tokio::test]
async fn kick_buried_never_kicks_a_delayed_job() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.send("put 0 600 60 1\r\nx\r\n").await;
    assert_eq!(c.readline().await, "INSERTED 1");
    c.ck("kick-buried default 10", "KICKED 0").await;
    let id = bury_for(&mut c, "KeyError").await;
    c.ck("kick-buried default 10 reason=KeyEror", "KICKED 0")
        .await;
    assert_eq!(field(&c.stats("stats-job 1").await, "state"), "delayed");
    assert_eq!(ids(&mut c, "list-jobs default buried").await, [id]);
    c.ck("kick-buried default 10", "KICKED 1").await;
    assert_eq!(field(&c.stats("stats-job 1").await, "state"), "delayed");
}

#[tokio::test]
async fn kick_buried_wakes_a_waiting_worker() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    let id = bury_for(&mut c, "KeyError").await;
    let mut worker = srv.connect().await;
    worker.send("reserve-with-timeout 10\r\n").await;
    c.ck("kick-buried default 1 reason=KeyError", "KICKED 1")
        .await;
    let woken = tokio::time::timeout(Duration::from_secs(5), worker.read_reserved()).await;
    assert_eq!(woken.expect("not woken").0, id);
}

/// Jobs that fail again are buried again behind the rest, so kicking a few at
/// a time would never run out of them. `before` holds it to the jobs that were
/// there at the start.
#[tokio::test]
async fn kick_buried_before_a_time_leaves_the_jobs_buried_since() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    let mut all = Vec::new();
    for why in ["KeyError", "E2", "KeyError", "KeyError"] {
        all.push(bury_for(&mut c, why).await);
    }
    let lines = list(&mut c, "list-jobs default buried").await;
    let last = value(&lines[3], "buried-at")
        .expect("buried-at")
        .to_string();

    // Not the job buried at that very time.
    let kick = format!("kick-buried default 1 before={last}");
    for id in &all[..3] {
        c.ck(&kick, "KICKED 1").await;
        // It fails again.
        c.send("reserve-with-timeout 0\r\n").await;
        assert_eq!(c.read_reserved().await.0, *id);
        c.ck(&format!("bury {id} 0 reason=KeyError"), "BURIED")
            .await;
    }
    c.ck(&kick, "KICKED 0").await;
    let left = ids(&mut c, "list-jobs default buried").await;
    assert_eq!(left, [all[3], all[0], all[1], all[2]]);
}

/// The two go together in either order, and the jobs either passes over keep
/// their places.
#[tokio::test]
async fn kick_buried_takes_a_reason_and_a_time() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    let mut all = Vec::new();
    for why in ["E2", "KeyError", "E2", "KeyError", "KeyError"] {
        all.push(bury_for(&mut c, why).await);
    }
    let lines = list(&mut c, "list-jobs default buried").await;
    let at = |i: usize| {
        value(&lines[i], "buried-at")
            .expect("buried-at")
            .to_string()
    };
    c.ck(
        &format!("kick-buried default 100 reason=KeyError before={}", at(4)),
        "KICKED 2",
    )
    .await;
    let left = ids(&mut c, "list-jobs default buried").await;
    assert_eq!(left, [all[0], all[2], all[4]]);
    c.ck(
        &format!("kick-buried default 100 before={} reason=E2", at(2)),
        "KICKED 1",
    )
    .await;
    assert_eq!(
        ids(&mut c, "list-jobs default buried").await,
        [all[2], all[4]]
    );
    // Any zone, and a time before them all.
    c.ck(
        "kick-buried default 100 before=2020-01-01T10:00:00+10:00",
        "KICKED 0",
    )
    .await;
    c.ck(
        "kick-buried default 100 before=2100-01-01T00:00:00Z",
        "KICKED 2",
    )
    .await;
}

#[tokio::test]
async fn kick_buried_refuses_bad_input() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    let id = bury_for(&mut c, "KeyError").await;
    for bad in [
        "kick-buried",
        "kick-buried default",
        "kick-buried default x",
        "kick-buried default -1",
        "kick-buried default 1 KeyError",
        "kick-buried default 1 reason=",
        "kick-buried default 1 reason=KeyError:",
        "kick-buried default 1 reason=a reason=b",
        "kick-buried default 1 why=KeyError",
        "kick-buried default 1 before=",
        "kick-buried default 1 before=yesterday",
        // No zone.
        "kick-buried default 1 before=2026-12-15T14:00:00",
        "kick-buried default 1 before=2100-01-01T00:00:00Z before=2100-01-01T00:00:00Z",
        "kick-buried default 1 reason=KeyError before=",
        "kick-buried -q 1",
        // `kick`'s arguments, with a reason.
        "kick-buried 1 reason=KeyError",
    ] {
        c.ck(bad, "BAD_FORMAT").await;
    }
    assert_eq!(ids(&mut c, "list-jobs default buried").await, [id]);
    // An absent tube has none, and isn't made.
    c.ck("kick-buried nope 1", "KICKED 0").await;
    c.ck("stats-tube nope", "NOT_FOUND").await;
}

#[tokio::test]
async fn the_new_commands_are_counted() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.stats("list-jobs q buried").await;
    c.stats("list-jobs q buried limit=1").await;
    c.stats("list-reserved").await;
    c.ck("kick-buried q 1", "KICKED 0").await;
    let body = c.stats("stats").await;
    assert_eq!(field(&body, "cmd-kick-buried"), "1");
    assert_eq!(field(&body, "cmd-kick"), "0");
    assert_eq!(field(&body, "cmd-list-jobs"), "2");
    assert_eq!(field(&body, "cmd-list-reserved"), "1");
    let metrics = scrape(srv.port).await;
    assert!(
        metrics.contains("tuber_cmd_total{cmd=\"list-jobs\"} 2\n"),
        "{metrics}"
    );
    assert!(
        metrics.contains("tuber_cmd_total{cmd=\"list-reserved\"} 1\n"),
        "{metrics}"
    );
    assert!(
        metrics.contains("tuber_cmd_total{cmd=\"kick-buried\"} 1\n"),
        "{metrics}"
    );
}
