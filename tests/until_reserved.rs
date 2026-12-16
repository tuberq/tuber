//! `idp:<key>:until-reserved`: the key is held only while its job waits for a
//! worker, so a put while the job runs queues another (#63).

mod common;

use common::{TestConn, TestServer, field};

/// Put `body` with `tags`; the reply.
async fn put(c: &mut TestConn, body: &str, tags: &str) -> String {
    let len = body.len();
    c.send(&format!("put 0 0 60 {len} {tags}\r\n{body}\r\n"))
        .await;
    c.readline().await
}

const TAG: &str = "idp:k:until-reserved";

#[tokio::test]
async fn a_put_while_the_job_runs_queues_one_more() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    assert_eq!(put(&mut c, "a", TAG).await, "INSERTED 1");
    assert_eq!(put(&mut c, "b", TAG).await, "INSERTED 1 READY");
    assert_eq!(c.reserve_now().await, Some(1));

    // What changed may be too late for job 1, so it needs another, but one
    // is enough however many changes there are.
    assert_eq!(put(&mut c, "c", TAG).await, "INSERTED 2");
    assert_eq!(put(&mut c, "d", TAG).await, "INSERTED 2 READY");
    assert_eq!(put(&mut c, "e", TAG).await, "INSERTED 2 READY");

    // Job 1 finishing doesn't end job 2's hold on the key.
    c.ck("delete 1", "DELETED").await;
    assert_eq!(put(&mut c, "f", TAG).await, "INSERTED 2 READY");
    assert_eq!(c.reserve_now().await, Some(2));
    c.ck("delete 2", "DELETED").await;
    assert_eq!(put(&mut c, "g", TAG).await, "INSERTED 3");
}

#[tokio::test]
async fn every_reserve_ends_the_hold() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    assert_eq!(put(&mut c, "a", TAG).await, "INSERTED 1");
    c.ck("reserve-batch 5", "RESERVED_BATCH 1").await;
    assert_eq!(c.read_reserved().await.0, 1);
    assert_eq!(put(&mut c, "a", TAG).await, "INSERTED 2");
    // One that isn't ready, by its id.
    c.ck("reserve-job 2", "RESERVED 2 1").await;
    assert_eq!(c.readline().await, "a");
    c.ck("release 2 0 600", "RELEASED").await;
    assert_eq!(put(&mut c, "a", TAG).await, "INSERTED 2 DELAYED");
    c.ck("reserve-job 2", "RESERVED 2 1").await;
    assert_eq!(c.readline().await, "a");
    assert_eq!(put(&mut c, "a", TAG).await, "INSERTED 3");

    // And one a worker was already waiting for.
    let mut w = srv.connect().await;
    w.ck("watch other", "WATCHING 2").await;
    w.ck("ignore default", "WATCHING 1").await;
    w.send("reserve-with-timeout 5\r\n").await;
    while field(&c.stats("stats").await, "current-waiting") != "1" {}
    let tags = format!("tube:other {TAG}");
    assert_eq!(put(&mut c, "a", &tags).await, "INSERTED 4");
    assert_eq!(w.read_reserved().await.0, 4);
    assert_eq!(put(&mut c, "a", &tags).await, "INSERTED 5");
}

#[tokio::test]
async fn a_job_that_comes_back_takes_its_key_back() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    assert_eq!(put(&mut c, "a", TAG).await, "INSERTED 1");
    assert_eq!(c.reserve_now().await, Some(1));
    c.ck("release 1 0 0", "RELEASED").await;
    assert_eq!(put(&mut c, "a", TAG).await, "INSERTED 1 READY");
    assert_eq!(c.reserve_now().await, Some(1));
    c.ck("bury 1 0", "BURIED").await;
    assert_eq!(put(&mut c, "a", TAG).await, "INSERTED 1 KICKED");

    // A worker that went away.
    let mut w = srv.connect().await;
    assert_eq!(w.reserve_now().await, Some(1));
    drop(w);
    while field(&c.stats("stats-job 1").await, "state") != "ready" {}
    assert_eq!(put(&mut c, "a", TAG).await, "INSERTED 1 READY");
}

#[tokio::test]
async fn a_job_that_comes_back_to_a_newer_one_waits_behind_it() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    assert_eq!(put(&mut c, "a", TAG).await, "INSERTED 1");
    assert_eq!(c.reserve_now().await, Some(1));
    assert_eq!(put(&mut c, "b", TAG).await, "INSERTED 2");
    c.ck("release 1 0 0", "RELEASED").await;

    // Both run, and the newer has the key.
    assert_eq!(put(&mut c, "c", TAG).await, "INSERTED 2 READY");
    assert_eq!(field(&c.stats("stats").await, "current-jobs-ready"), "2");

    // With job 2 reserved, job 1 is still to come, so a put needs no third.
    // Otherwise jobs that keep being released would add up, one for each put.
    c.ck("reserve-job 2", "RESERVED 2 1").await;
    assert_eq!(c.readline().await, "b");
    assert_eq!(put(&mut c, "d", TAG).await, "INSERTED 1 READY");
    assert_eq!(c.reserve_now().await, Some(1));
    assert_eq!(put(&mut c, "e", TAG).await, "INSERTED 3");

    // Deleting the one with the key passes it on too.
    c.ck("release 1 0 0", "RELEASED").await;
    c.ck("delete 3", "DELETED").await;
    assert_eq!(put(&mut c, "f", TAG).await, "INSERTED 1 READY");
}

#[tokio::test]
async fn a_put_kicks_a_buried_job_only_if_none_is_waiting() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    for id in [1, 2] {
        assert_eq!(put(&mut c, "a", TAG).await, format!("INSERTED {id}"));
        assert_eq!(c.reserve_now().await, Some(id));
    }
    c.ck("bury 2 0", "BURIED").await;
    c.ck("release 1 0 600", "RELEASED").await;

    // Job 1 is still to run, so the put needs nothing more of job 2.
    assert_eq!(put(&mut c, "a", TAG).await, "INSERTED 1 DELAYED");
    let named = c.stats("stats-idp default k").await;
    assert_eq!(field(&named, "id"), "1", "what a put would find");
    c.ck("kick-job 1", "KICKED").await;
    assert_eq!(put(&mut c, "a", TAG).await, "INSERTED 1 READY");
    assert_eq!(field(&c.stats("stats-job 2").await, "state"), "buried");

    // With both buried, one is kicked, and the next put finds that one.
    assert_eq!(c.reserve_now().await, Some(1));
    c.ck("bury 1 0", "BURIED").await;
    assert_eq!(put(&mut c, "a", TAG).await, "INSERTED 2 KICKED");
    assert_eq!(put(&mut c, "a", TAG).await, "INSERTED 2 READY");
    assert_eq!(field(&c.stats("stats-job 1").await, "state"), "buried");
}

/// A duplicate's `grp:` goes to the job that will do its work, so an `aft:`
/// job on the group waits for that one.
#[tokio::test]
async fn a_puts_group_gets_the_job_still_to_run() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    assert_eq!(put(&mut c, "a", TAG).await, "INSERTED 1");
    assert_eq!(c.reserve_now().await, Some(1));

    // Job 1 may be too late for this one, so job 2 is the group's.
    let in_group = |g: &str| format!("{TAG} grp:{g}");
    assert_eq!(put(&mut c, "a", &in_group("one")).await, "INSERTED 2");
    assert_eq!(put(&mut c, "a", "aft:one").await, "INSERTED 3");
    c.ck("release 1 0 600", "RELEASED").await;
    assert_eq!(c.reserve_now().await, Some(2));
    c.ck("bury 2 0", "BURIED").await;

    // With job 2 buried, job 1 is to run, so it joins, and job 2 doesn't.
    let reply = put(&mut c, "a", &in_group("two")).await;
    assert_eq!(reply, "INSERTED 1 DELAYED");
    let two = c.stats("stats-group two").await;
    assert_eq!((field(&two, "delayed"), field(&two, "buried")), ("1", "0"));

    // Job 3 is after job 2 alone.
    c.ck("delete 1", "DELETED").await;
    assert_eq!(c.reserve_now().await, None);
    c.ck("delete 2", "DELETED").await;
    assert_eq!(c.reserve_now().await, Some(3));
}

#[tokio::test]
async fn the_other_holds_are_as_they_were() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    for (id, tag, after) in [
        (1, "idp:plain", "INSERTED 2"),
        (3, "idp:cool:300", "INSERTED 3 DELETED"),
    ] {
        assert_eq!(put(&mut c, "a", tag).await, format!("INSERTED {id}"));
        assert_eq!(c.reserve_now().await, Some(id));
        let running = format!("INSERTED {id} RESERVED");
        assert_eq!(put(&mut c, "a", tag).await, running);
        // The job's own tag says how long it holds the key, not the put's.
        let key = tag.trim_end_matches(":300");
        let until_reserved = format!("{key}:until-reserved");
        assert_eq!(put(&mut c, "a", &until_reserved).await, running);
        c.ck(&format!("delete {id}"), "DELETED").await;
        assert_eq!(put(&mut c, "a", tag).await, after);
        if id == 1 {
            c.ck("delete 2", "DELETED").await;
        }
    }
}

#[tokio::test]
async fn the_word_is_refused_if_it_is_not_quite_right() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    for tag in [
        "idp:k:reserved",
        "idp:k:until-deleted",
        "idp:k:UNTIL-RESERVED",
        "idp:k:until-reserved:",
        "idp:k:300:until-reserved",
        "idp:k:until-reserved:300",
        "idp::until-reserved",
        "con:k:until-reserved",
    ] {
        assert_eq!(put(&mut c, "a", tag).await, "BAD_FORMAT", "{tag}");
    }
    // A key may be called that.
    assert_eq!(put(&mut c, "a", "idp:until-reserved").await, "INSERTED 1");
    assert_eq!(c.reserve_now().await, Some(1));
    assert_eq!(
        put(&mut c, "a", "idp:until-reserved").await,
        "INSERTED 1 RESERVED"
    );
}

#[tokio::test]
async fn stats_and_reserve_meta_say_until_when() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.ck("reserve-meta on", "RESERVE_META on").await;
    for (id, tag, until) in [
        (1, TAG, "\"reserved\""),
        (2, "idp:p:300", "\"deleted\""),
        (3, "con:c", "\"\""),
    ] {
        assert_eq!(put(&mut c, "a", tag).await, format!("INSERTED {id}"));
        let stats = c.stats(&format!("stats-job {id}")).await;
        assert_eq!(field(&stats, "idempotency-until"), until, "{tag}");
    }
    let stats = c.stats("stats-job 1").await;
    assert_eq!(field(&stats, "idempotency-ttl"), "0");
    for (key, until) in [("k", "\"reserved\""), ("p", "\"deleted\"")] {
        let stats = c.stats(&format!("stats-idp default {key}")).await;
        assert_eq!(field(&stats, "idempotency-until"), until);
    }

    for (id, until) in [
        (1, Some(" idempotency-until=reserved")),
        (2, Some(" idempotency-until=deleted")),
        (3, None),
    ] {
        c.send("reserve-with-timeout 0\r\n").await;
        let line = c.readline().await;
        assert!(line.starts_with(&format!("RESERVED {id} 1 ")), "{line}");
        match until {
            Some(until) => assert!(line.contains(until), "{line}"),
            None => assert!(!line.contains("idempotency"), "{line}"),
        }
        c.readline().await;
    }
    // Reserved, it has let go of the key, so a put would queue another.
    c.ck("stats-idp default k", "NOT_FOUND").await;
}

#[tokio::test]
async fn a_schedule_can_hold_its_key_until_reserved() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.ck("schedule-begin app", "SYNCING app").await;
    c.send(&format!(
        "schedule-put poll mail 0 0 60 1 {TAG} every 60s\r\nx\r\n"
    ))
    .await;
    assert_eq!(c.readline().await, "STAGED");
    c.ck("schedule-commit", "SYNCED 1 0 0 0").await;
    let stats = c.stats("stats-schedule app poll").await;
    assert_eq!(field(&stats, "tags"), format!("\"{TAG}\""));
}
