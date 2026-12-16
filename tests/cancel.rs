//! `cancel <id>` (#64): delete a job in any state, whoever has it reserved.
//! That one stays cancelled over a restart is in `src/server/tests.rs`.

mod common;

use common::{TestServer, field};

#[tokio::test]
async fn a_reserved_job_is_cancelled_from_another_connection() {
    let srv = TestServer::start().await;
    let mut worker = srv.connect().await;
    let mut other = srv.connect().await;
    let job = worker.put(0, "").await;
    let kept = worker.put(0, "").await;
    assert_eq!(worker.reserve_now().await, Some(job));
    assert_eq!(worker.reserve_now().await, Some(kept));

    other.ck(&format!("delete {job}"), "NOT_FOUND").await;
    other.ck(&format!("cancel {job}"), "CANCELLED").await;
    other.ck(&format!("cancel {job}"), "NOT_FOUND").await;

    // The worker finds out when it next asks.
    worker.ck("touch-all", "TOUCHED_ALL 1").await;
    for cmd in ["touch", "delete"] {
        worker.ck(&format!("{cmd} {job}"), "NOT_FOUND").await;
    }
    for cmd in ["release", "bury"] {
        let args = if cmd == "release" { "0 0" } else { "0" };
        worker.ck(&format!("{cmd} {job} {args}"), "NOT_FOUND").await;
    }
    worker.ck(&format!("delete {kept}"), "DELETED").await;
}

/// It counts as a delete, but not as a job done: `weighted-fair` goes by how
/// long jobs take.
#[tokio::test]
async fn a_cancelled_job_is_counted_but_not_timed() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    let job = c.put(0, "").await;
    assert_eq!(c.reserve_now().await, Some(job));
    c.ck(&format!("cancel {job}"), "CANCELLED").await;

    let stats = c.stats("stats").await;
    assert_eq!(field(&stats, "cmd-cancel"), "1");
    assert_eq!(field(&stats, "cmd-delete"), "0");
    assert_eq!(field(&stats, "current-jobs-reserved"), "0");
    let tube = c.stats("stats-tube default").await;
    assert_eq!(field(&tube, "cmd-delete"), "1");
    assert_eq!(field(&tube, "current-jobs-reserved"), "0");
    assert_eq!(field(&tube, "processing-time-samples"), "0");
}

#[tokio::test]
async fn a_worker_waiting_on_its_con_key_gets_the_next_job_at_once() {
    let srv = TestServer::start().await;
    let mut a = srv.connect().await;
    let mut b = srv.connect().await;
    let held = a.put(0, "con:k").await;
    let next = a.put(0, "con:k").await;
    assert_eq!(a.reserve_now().await, Some(held));
    b.send("reserve\r\n").await;

    let mut admin = srv.connect().await;
    while field(&admin.stats("stats").await, "current-waiting") != "1" {
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    admin.ck(&format!("cancel {held}"), "CANCELLED").await;
    assert_eq!(b.read_reserved().await.0, next);
}

/// The work wasn't done, so a put asking for it again queues it, whatever
/// cooldown the key has.
#[tokio::test]
async fn its_idp_key_is_free_at_once() {
    let srv = TestServer::start().await;
    let mut worker = srv.connect().await;
    let mut other = srv.connect().await;
    for tag in ["idp:a", "idp:b:300", "idp:c:until-reserved"] {
        let job = other.put(0, tag).await;
        assert_eq!(worker.reserve_now().await, Some(job));
        other.ck(&format!("cancel {job}"), "CANCELLED").await;
        let again = other.put(0, tag).await;
        assert_ne!(again, job, "{tag}");
        assert_eq!(worker.reserve_now().await, Some(again), "{tag}");
    }
}

#[tokio::test]
async fn a_job_of_a_session_whose_worker_is_gone_is_cancelled() {
    let srv = TestServer::start().await;
    let mut other = srv.connect().await;
    let job = other.put(0, "").await;
    let kept = other.put(0, "").await;
    let mut worker = srv.connect().await;
    worker.ck("session w", "SESSION new").await;
    assert_eq!(worker.reserve_now().await, Some(job));
    assert_eq!(worker.reserve_now().await, Some(kept));
    drop(worker);
    while field(&other.stats("stats").await, "current-jobs-detached") != "2" {
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }

    other.ck(&format!("cancel {job}"), "CANCELLED").await;
    let mut worker = srv.connect().await;
    worker.ck("session w", "SESSION resumed").await;
    let held = worker.stats("list-reserved").await;
    let held: Vec<&str> = held.lines().filter(|l| l.starts_with("- ")).collect();
    assert_eq!(held.len(), 1, "{held:?}");
    assert!(held[0].starts_with(&format!("- {kept} ")), "{held:?}");
}

#[tokio::test]
async fn a_job_in_any_other_state_is_cancelled_too() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;

    let buried = c.put(0, "").await;
    assert_eq!(c.reserve_now().await, Some(buried));
    c.ck(&format!("bury {buried} 0"), "BURIED").await;
    let ready = c.put(0, "").await;
    c.send("put 0 100 60 1\r\nx\r\n").await;
    let delayed = ready + 1;
    assert_eq!(c.readline().await, format!("INSERTED {delayed}"));
    // Held for its group, which `ready2` keeps open.
    let ready2 = c.put(0, "grp:g").await;
    let held = c.put(0, "aft:g").await;

    for job in [buried, ready, delayed, held] {
        c.ck(&format!("cancel {job}"), "CANCELLED").await;
        c.ck(&format!("stats-job {job}"), "NOT_FOUND").await;
    }
    let stats = c.stats("stats").await;
    for (key, want) in [("ready", "1"), ("delayed", "0"), ("buried", "0"), ("reserved", "0")] {
        assert_eq!(field(&stats, &format!("current-jobs-{key}")), want, "{key}");
    }
    let group = c.stats("stats-group g").await;
    assert_eq!(field(&group, "waiting-jobs"), "0");
    assert_eq!(c.reserve_now().await, Some(ready2));
    c.ck("cancel 999", "NOT_FOUND").await;
}

/// As with a delete, or a flush: the group has one job fewer to wait for.
#[tokio::test]
async fn the_last_job_of_a_group_lets_its_aft_job_go() {
    let srv = TestServer::start().await;
    let mut worker = srv.connect().await;
    let mut other = srv.connect().await;
    let job = other.put(0, "grp:g").await;
    let after = other.put(0, "aft:g").await;
    assert_eq!(worker.reserve_now().await, Some(job));
    assert_eq!(other.reserve_now().await, None);
    other.ck(&format!("cancel {job}"), "CANCELLED").await;
    assert_eq!(other.reserve_now().await, Some(after));
}

#[tokio::test]
async fn it_takes_one_id() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    for args in ["", " ", " x", " -1", " 1 2"] {
        c.ck(&format!("cancel{args}"), "BAD_FORMAT").await;
    }
}
