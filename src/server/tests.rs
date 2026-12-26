use super::*;
use crate::con::{ConSet, Setting};
use crate::rate::RateSet;
use std::collections::BTreeMap;

fn make_state() -> ServerState {
    ServerState::new(65535, None, None, None, Arc::new(FdBudget::new(Some(0))))
}

fn register(state: &mut ServerState) -> u64 {
    static NEXT_CONN_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    let id = NEXT_CONN_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    state.conns.insert(id, ConnState::new(id));
    state.stats.total_connections += 1;
    state.ensure_tube("default");
    if let Some(t) = state.tubes.get_mut("default") {
        t.watching_ct += 1;
        t.using_ct += 1;
    }
    id
}

fn put_cmd(pri: u32, delay: u32, ttr: u32, bytes: u32) -> Command {
    Command::Put {
        pri,
        delay,
        ttr,
        bytes,
        tube: None,
        ext: JobExt::default(),
    }
}

fn put_con_cmd(pri: u32, ttr: u32, bytes: u32, key: &str, limit: u32) -> Command {
    Command::Put {
        pri,
        delay: 0,
        ttr,
        bytes,
        tube: None,
        ext: JobExt {
            concurrency_key: Some((key.to_string(), limit)),
            ..Default::default()
        },
    }
}

#[test]
fn test_put_and_reserve() {
    let mut s = make_state();
    let c = register(&mut s);

    let resp = s.handle_command(c, put_cmd(0, 0, 10, 5), Some(b"hello".to_vec()));
    assert_eq!(resp, Response::Inserted(1));

    let resp = s.handle_command(c, Command::Reserve, None);
    match resp {
        Response::Reserved { id, body, meta } => {
            assert_eq!(id, 1);
            assert_eq!(meta, None);
            assert_eq!(body, b"hello");
        }
        _ => panic!("expected Reserved, got {:?}", resp),
    }
}

#[test]
fn test_priority_ordering() {
    let mut s = make_state();
    let c = register(&mut s);

    s.handle_command(c, put_cmd(5, 0, 10, 1), Some(b"a".to_vec()));
    s.handle_command(c, put_cmd(1, 0, 10, 1), Some(b"b".to_vec()));
    s.handle_command(c, put_cmd(3, 0, 10, 1), Some(b"c".to_vec()));

    // Should get priority 1 first
    let resp = s.handle_command(c, Command::Reserve, None);
    match resp {
        Response::Reserved { body, .. } => assert_eq!(body, b"b"),
        _ => panic!("expected Reserved"),
    }
}

#[test]
fn test_fifo_same_priority() {
    let mut s = make_state();
    let c = register(&mut s);

    s.handle_command(c, put_cmd(1, 0, 10, 1), Some(b"a".to_vec()));
    s.handle_command(c, put_cmd(1, 0, 10, 1), Some(b"b".to_vec()));
    s.handle_command(c, put_cmd(1, 0, 10, 1), Some(b"c".to_vec()));

    let resp = s.handle_command(c, Command::Reserve, None);
    match resp {
        Response::Reserved { body, .. } => assert_eq!(body, b"a"),
        _ => panic!("expected Reserved"),
    }
    let resp = s.handle_command(c, Command::Reserve, None);
    match resp {
        Response::Reserved { body, .. } => assert_eq!(body, b"b"),
        _ => panic!("expected Reserved"),
    }
}

#[test]
fn test_delete_ready() {
    let mut s = make_state();
    let c = register(&mut s);

    s.handle_command(c, put_cmd(0, 0, 10, 1), Some(b"x".to_vec()));
    let resp = s.handle_command(c, Command::Delete { id: 1 }, None);
    assert!(matches!(resp, Response::Deleted));

    let resp = s.handle_command(c, Command::Peek { id: 1 }, None);
    assert!(matches!(resp, Response::NotFound));
}

#[test]
fn test_bury_and_kick() {
    let mut s = make_state();
    let c = register(&mut s);

    s.handle_command(c, put_cmd(0, 0, 10, 1), Some(b"x".to_vec()));
    let resp = s.handle_command(c, Command::Reserve, None);
    let id = match resp {
        Response::Reserved { id, .. } => id,
        _ => panic!("expected Reserved"),
    };

    let resp = s.handle_command(c, Command::Bury { id, pri: 0, reason: None }, None);
    assert!(matches!(resp, Response::Buried));

    let resp = s.handle_command(c, Command::Kick { bound: 1 }, None);
    assert!(matches!(resp, Response::Kicked(1)));

    // Job should be ready again
    let resp = s.handle_command(c, Command::PeekReady, None);
    assert!(matches!(resp, Response::Found { .. }));
}

#[test]
fn test_multi_tube() {
    let mut s = make_state();
    let producer = register(&mut s);
    let consumer = register(&mut s);

    // Producer uses "emails"
    s.handle_command(
        producer,
        Command::Use {
            tube: "emails".into(),
        },
        None,
    );
    s.handle_command(producer, put_cmd(0, 0, 10, 5), Some(b"hello".to_vec()));

    // Consumer watches "emails", reserve should find it
    s.handle_command(
        consumer,
        Command::Watch {
            tube: "emails".into(),
            weight: 1,
        },
        None,
    );
    let resp = s.handle_command(consumer, Command::Reserve, None);
    match resp {
        Response::Reserved { body, .. } => assert_eq!(body, b"hello"),
        _ => panic!("expected Reserved, got {:?}", resp),
    }
}

#[test]
fn test_release_to_ready() {
    let mut s = make_state();
    let c = register(&mut s);

    s.handle_command(c, put_cmd(5, 0, 10, 1), Some(b"x".to_vec()));
    let resp = s.handle_command(c, Command::Reserve, None);
    let id = match resp {
        Response::Reserved { id, .. } => id,
        _ => panic!(),
    };

    let resp = s.handle_command(
        c,
        Command::Release {
            id,
            pri: 0,
            delay: 0,
        },
        None,
    );
    assert!(matches!(resp, Response::Released));

    // Should be back in ready with new priority
    let resp = s.handle_command(c, Command::PeekReady, None);
    assert!(matches!(resp, Response::Found { .. }));
}

#[test]
fn test_touch() {
    let mut s = make_state();
    let c = register(&mut s);

    s.handle_command(c, put_cmd(0, 0, 10, 1), Some(b"x".to_vec()));
    let resp = s.handle_command(c, Command::Reserve, None);
    let id = match resp {
        Response::Reserved { id, .. } => id,
        _ => panic!(),
    };

    let resp = s.handle_command(c, Command::Touch { id }, None);
    assert!(matches!(resp, Response::Touched));
}

#[test]
fn test_drain_mode() {
    let mut s = make_state();
    let c = register(&mut s);
    s.drain_mode = true;

    let resp = s.handle_command(c, put_cmd(0, 0, 10, 1), Some(b"x".to_vec()));
    assert!(matches!(resp, Response::Draining));
}

#[test]
fn test_undrain_mode() {
    let mut s = make_state();
    let c = register(&mut s);

    // Enter drain mode
    let resp = s.handle_command(c, Command::Drain, None);
    assert!(matches!(resp, Response::Draining));

    // Put should fail
    let resp = s.handle_command(c, put_cmd(0, 0, 10, 1), Some(b"x".to_vec()));
    assert!(matches!(resp, Response::Draining));

    // Undrain
    let resp = s.handle_command(c, Command::Undrain, None);
    assert!(matches!(resp, Response::NotDraining));

    // Put should work again
    let resp = s.handle_command(c, put_cmd(0, 0, 10, 1), Some(b"x".to_vec()));
    assert!(matches!(resp, Response::Inserted(_)));
}

#[test]
fn test_close_releases_jobs() {
    let mut s = make_state();
    let c = register(&mut s);

    s.handle_command(c, put_cmd(0, 0, 10, 1), Some(b"x".to_vec()));
    s.handle_command(c, Command::Reserve, None);

    // Disconnect
    s.unregister_conn(c);

    // Job should be back in ready (for another consumer)
    assert_eq!(s.ready_ct, 1);
}

#[test]
fn test_reserve_mode_weighted() {
    let mut s = make_state();
    let c = register(&mut s);

    let resp = s.handle_command(
        c,
        Command::ReserveMode {
            mode: "weighted".into(),
        },
        None,
    );
    assert!(matches!(resp, Response::ReserveMode(m) if m == "weighted"));

    let resp = s.handle_command(
        c,
        Command::ReserveMode {
            mode: "fifo".into(),
        },
        None,
    );
    assert!(matches!(resp, Response::ReserveMode(m) if m == "fifo"));

    let resp = s.handle_command(
        c,
        Command::ReserveMode {
            mode: "invalid".into(),
        },
        None,
    );
    assert!(matches!(resp, Response::BadFormat));
}

#[test]
fn test_reserve_mode_weighted_fair() {
    let mut s = make_state();
    let c = register(&mut s);

    let resp = s.handle_command(
        c,
        Command::ReserveMode {
            mode: "weighted-fair".into(),
        },
        None,
    );
    assert!(matches!(resp, Response::ReserveMode(m) if m == "weighted-fair"));

    // Switch back to fifo
    let resp = s.handle_command(
        c,
        Command::ReserveMode {
            mode: "fifo".into(),
        },
        None,
    );
    assert!(matches!(resp, Response::ReserveMode(m) if m == "fifo"));
}

/// Workers hold `n` of `tube`'s jobs for `secs` each.
fn hold(s: &mut ServerState, tube: &str, secs: f64, n: usize) {
    let stat = &mut s.tubes.get_mut(tube).unwrap().stat;
    for _ in 0..n {
        stat.record_held(Duration::from_secs_f64(secs), Instant::now());
    }
}

#[test]
fn test_weighted_fair_favors_fast_tubes() {
    let mut s = make_state();
    let c = register(&mut s);

    // Set up weighted-fair mode
    s.handle_command(
        c,
        Command::ReserveMode {
            mode: "weighted-fair".into(),
        },
        None,
    );

    // Watch "fast" tube (weight 1) and "slow" tube (weight 1)
    s.handle_command(
        c,
        Command::Watch {
            tube: "fast".into(),
            weight: 1,
        },
        None,
    );
    s.handle_command(
        c,
        Command::Watch {
            tube: "slow".into(),
            weight: 1,
        },
        None,
    );
    s.handle_command(
        c,
        Command::Ignore {
            tube: "default".into(),
        },
        None,
    );

    // Put jobs into both tubes
    s.handle_command(
        c,
        Command::Use {
            tube: "fast".into(),
        },
        None,
    );
    for _ in 0..100 {
        s.handle_command(c, put_cmd(0, 0, 60, 1), Some(b"f".to_vec()));
    }

    s.handle_command(
        c,
        Command::Use {
            tube: "slow".into(),
        },
        None,
    );
    for _ in 0..100 {
        s.handle_command(c, put_cmd(0, 0, 60, 1), Some(b"s".to_vec()));
    }

    // fast's jobs take 0.1 s, slow's 10 s (100x slower)
    for (tube, secs) in [("fast", 0.1), ("slow", 10.0)] {
        hold(&mut s, tube, secs, 100);
    }

    // Reserve many jobs and count which tube they came from
    let mut fast_count = 0u32;
    let mut slow_count = 0u32;
    for _ in 0..50 {
        let resp = s.handle_command(c, Command::Reserve, None);
        if let Response::Reserved { id, .. } = resp {
            let job = s.jobs.get(&id).unwrap();
            if job.tube_name.as_ref() == "fast" {
                fast_count += 1;
            } else {
                slow_count += 1;
            }
            // Delete so the job doesn't stay reserved
            s.handle_command(c, Command::Delete { id }, None);
        }
    }

    // With equal weights and 100x processing time difference,
    // fast tube should get ~99% of reserves.
    // Be generous: fast should get at least 80% (40 out of 50).
    assert!(
        fast_count > 40,
        "weighted-fair should heavily favor fast tube: fast={fast_count}, slow={slow_count}"
    );
}

#[test]
fn test_weighted_fair_fallback_no_ewma() {
    let mut s = make_state();
    let c = register(&mut s);

    s.handle_command(
        c,
        Command::ReserveMode {
            mode: "weighted-fair".into(),
        },
        None,
    );

    // Watch two tubes, neither has processing time data
    s.handle_command(
        c,
        Command::Watch {
            tube: "a".into(),
            weight: 3,
        },
        None,
    );
    s.handle_command(
        c,
        Command::Watch {
            tube: "b".into(),
            weight: 1,
        },
        None,
    );
    s.handle_command(
        c,
        Command::Ignore {
            tube: "default".into(),
        },
        None,
    );

    // Put one job in each
    s.handle_command(c, Command::Use { tube: "a".into() }, None);
    s.handle_command(c, put_cmd(0, 0, 60, 1), Some(b"a".to_vec()));
    s.handle_command(c, Command::Use { tube: "b".into() }, None);
    s.handle_command(c, put_cmd(0, 0, 60, 1), Some(b"b".to_vec()));

    // Both tubes have ewma=0 so effective weights should fall back to raw weights.
    // Just verify we can reserve both without panicking.
    let resp = s.handle_command(c, Command::Reserve, None);
    assert!(matches!(resp, Response::Reserved { .. }));
}

#[test]
fn test_watch_and_ignore() {
    let mut s = make_state();
    let c = register(&mut s);

    let resp = s.handle_command(
        c,
        Command::Watch {
            tube: "foo".into(),
            weight: 1,
        },
        None,
    );
    assert!(matches!(resp, Response::Watching(2)));

    let resp = s.handle_command(
        c,
        Command::Ignore {
            tube: "default".into(),
        },
        None,
    );
    assert!(matches!(resp, Response::Watching(1)));

    // Can't ignore last tube
    let resp = s.handle_command(c, Command::Ignore { tube: "foo".into() }, None);
    assert!(matches!(resp, Response::NotIgnored));
}

#[test]
fn test_kick_job_buried() {
    let mut s = make_state();
    let c = register(&mut s);

    s.handle_command(c, put_cmd(0, 0, 10, 1), Some(b"x".to_vec()));
    s.handle_command(c, Command::Reserve, None);
    s.handle_command(c, Command::Bury { id: 1, pri: 0, reason: None }, None);

    let resp = s.handle_command(c, Command::KickJob { id: 1 }, None);
    assert!(matches!(resp, Response::KickedOne));
}

#[test]
fn test_pause_tube() {
    let mut s = make_state();
    let c = register(&mut s);

    let resp = s.handle_command(
        c,
        Command::PauseTube {
            tube: "default".into(),
            delay: 60,
        },
        None,
    );
    assert!(matches!(resp, Response::Paused));

    assert!(s.tubes.get("default").unwrap().is_paused());
}

#[test]
fn test_pause_tube_zero_unpauses_immediately() {
    let mut s = make_state();
    let c = register(&mut s);

    s.handle_command(c, put_cmd(0, 0, 120, 1), Some(b"a".to_vec()));

    s.handle_command(
        c,
        Command::PauseTube {
            tube: "default".into(),
            delay: 60,
        },
        None,
    );
    assert!(s.tubes.get("default").unwrap().is_paused());

    // `pause-tube <t> 0` means resume now, not "pause for one second".
    let resp = s.handle_command(
        c,
        Command::PauseTube {
            tube: "default".into(),
            delay: 0,
        },
        None,
    );
    assert!(matches!(resp, Response::Paused));

    let tube = s.tubes.get("default").unwrap();
    assert!(!tube.is_paused());
    assert_eq!(tube.pause, Duration::ZERO, "stats-tube pause must read 0");
    assert!(tube.unpause_at.is_none());

    // And the job is reservable straight away, with no wait for the deadline.
    let resp = s.handle_command(c, Command::Reserve, None);
    assert!(
        matches!(resp, Response::Reserved { .. }),
        "expected immediate RESERVED, got {resp:?}"
    );
}

#[test]
fn test_stats_job() {
    let mut s = make_state();
    let c = register(&mut s);

    s.handle_command(c, put_cmd(100, 0, 60, 5), Some(b"hello".to_vec()));

    let resp = s.handle_command(c, Command::StatsJob { id: 1 }, None);
    match resp {
        Response::Ok(data) => {
            let yaml = String::from_utf8(data).unwrap();
            assert!(yaml.contains("id: 1"));
            assert!(yaml.contains("state: ready"));
            assert!(yaml.contains("pri: 100"));
        }
        _ => panic!("expected Ok"),
    }
}

#[test]
fn test_stats_job_with_extensions() {
    let mut s = make_state();
    let c = register(&mut s);

    // Bare, a YAML reader takes these for an integer, a boolean, a date and
    // an integer without its leading zero.
    let cmd = Command::Put {
        pri: 0,
        delay: 0,
        ttr: 10,
        bytes: 5,
        tube: None,
        ext: JobExt {
            idempotency_key: Some(("12345".into(), HeldUntil::Deleted(0))),
            group: Some("yes".into()),
            after_group: Some("2026-12-09".into()),
            concurrency_key: Some(("0123".into(), 1)),
            ..Default::default()
        },
    };
    s.handle_command(c, cmd, Some(b"hello".to_vec()));

    let Response::Ok(data) = s.handle_command(c, Command::StatsJob { id: 1 }, None) else {
        panic!("expected Ok")
    };
    let yaml = String::from_utf8(data).unwrap();
    for line in [
        "idempotency-key: \"12345\"\n",
        "\ngroup: \"yes\"\n",
        "after-group: \"2026-12-09\"\n",
        "concurrency-key: \"0123\"\n",
        // Numbers stay bare.
        "\nid: 1\n",
        "concurrency-limit: 1\n",
    ] {
        assert!(yaml.contains(line), "{line:?} in:\n{yaml}");
    }
}

#[test]
fn test_quoted_sends_what_would_need_an_escape_as_a_question_mark() {
    assert_eq!(Quoted("book-4").to_string(), "\"book-4\"");
    assert_eq!(Quoted("").to_string(), "\"\"");
    assert_eq!(Quoted("café ☕").to_string(), "\"café ☕\"");
    // Nothing to escape, so a reader that strips the quotes reads the value.
    assert_eq!(Quoted("a\"b\\c").to_string(), "\"a?b?c\"");
    assert_eq!(Quoted("x\ny\tz\u{7f}\u{85}").to_string(), "\"x?y?z??\"");
    assert_eq!(
        Quoted("\u{2028}\u{2029}\u{feff}\u{fffe}\u{ffff}").to_string(),
        "\"?????\""
    );
}

#[test]
fn test_stats_quotes_the_name() {
    // `--name` refuses `"` and `\`, but a name set in code can hold them:
    // they go out as `?`.
    let mut s = ServerState::new(
        65535,
        None,
        None,
        Some("eu \"1\" \\ 2".into()),
        Arc::new(FdBudget::new(Some(0))),
    );
    let c = register(&mut s);
    let Response::Ok(data) = s.handle_command(c, Command::Stats, None) else {
        panic!("expected Ok")
    };
    let yaml = String::from_utf8(data).unwrap();
    assert!(yaml.contains("\nname: \"eu ?1? ? 2\"\n"), "yaml:\n{yaml}");
}

#[test]
fn test_list_tubes() {
    let mut s = make_state();
    let c = register(&mut s);

    s.handle_command(
        c,
        Command::Use {
            tube: "emails".into(),
        },
        None,
    );

    let resp = s.handle_command(c, Command::ListTubes, None);
    match resp {
        Response::Ok(data) => {
            let yaml = String::from_utf8(data).unwrap();
            assert!(yaml.contains("- default"));
            assert!(yaml.contains("- emails"));
        }
        _ => panic!("expected Ok"),
    }
}

#[test]
fn test_concurrency_key_limit_n() {
    // Put 3 jobs with con:api:2, reserve 2 (succeed), 3rd blocked, delete 1, 3rd succeeds
    let mut s = make_state();
    let c1 = register(&mut s);
    let c2 = register(&mut s);

    let con_put = |s: &mut ServerState, conn: u64, body: &[u8]| {
        s.handle_command(
            conn,
            put_con_cmd(0, 120, body.len() as u32, "api", 2),
            Some(body.to_vec()),
        )
    };

    // Insert 3 jobs
    assert!(matches!(con_put(&mut s, c1, b"j1"), Response::Inserted(1)));
    assert!(matches!(con_put(&mut s, c1, b"j2"), Response::Inserted(2)));
    assert!(matches!(con_put(&mut s, c1, b"j3"), Response::Inserted(3)));

    // Reserve first two — should succeed
    let r1 = s.handle_command(c1, Command::Reserve, None);
    assert!(matches!(r1, Response::Reserved { id: 1, .. }));

    let r2 = s.handle_command(c2, Command::Reserve, None);
    assert!(matches!(r2, Response::Reserved { id: 2, .. }));

    // Third reserve should be blocked (2 already reserved, limit is 2)
    let r3 = s.handle_command(c1, Command::ReserveWithTimeout { timeout: 0 }, None);
    assert!(matches!(r3, Response::TimedOut));

    // Delete one reserved job — frees a slot
    let resp = s.handle_command(c1, Command::Delete { id: 1 }, None);
    assert!(matches!(resp, Response::Deleted));

    // Now reserve should succeed
    let r4 = s.handle_command(c1, Command::Reserve, None);
    assert!(matches!(r4, Response::Reserved { id: 3, .. }));
}

#[test]
fn test_concurrency_key_default_limit_one() {
    // con:key (no :N) defaults to limit 1
    let mut s = make_state();
    let c1 = register(&mut s);
    let c2 = register(&mut s);

    let con_put = |s: &mut ServerState, conn: u64, body: &[u8]| {
        s.handle_command(
            conn,
            put_con_cmd(0, 120, body.len() as u32, "single", 1),
            Some(body.to_vec()),
        )
    };

    con_put(&mut s, c1, b"j1");
    con_put(&mut s, c1, b"j2");

    // Reserve first — succeeds
    let r1 = s.handle_command(c1, Command::Reserve, None);
    assert!(matches!(r1, Response::Reserved { id: 1, .. }));

    // Second reserve should be blocked
    let r2 = s.handle_command(c2, Command::ReserveWithTimeout { timeout: 0 }, None);
    assert!(matches!(r2, Response::TimedOut));
}

#[test]
fn a_con_key_takes_the_strictest_limit_of_its_jobs() {
    let mut s = make_state();
    let (c1, c2) = (register(&mut s), register(&mut s));
    let put = |s: &mut ServerState, pri: u32, limit: u32| {
        s.handle_command(
            c1,
            put_con_cmd(pri, 120, 1, "k", limit),
            Some(b"x".to_vec()),
        )
    };
    assert_eq!(put(&mut s, 0, 3), Response::Inserted(1));
    assert_eq!(put(&mut s, 10, 1), Response::Inserted(2));
    assert_eq!(put(&mut s, 0, 3), Response::Inserted(3));

    // Job 2 asked for one at a time, so nothing runs beside job 1, however
    // job 1 was declared or which was reserved first.
    assert!(matches!(
        s.handle_command(c1, Command::Reserve, None),
        Response::Reserved { id: 1, .. }
    ));
    assert_eq!(
        s.handle_command(c2, Command::ReserveWithTimeout { timeout: 0 }, None),
        Response::TimedOut
    );

    // Once job 2 is gone, the key's limit is 3.
    assert_eq!(
        s.handle_command(c1, Command::Delete { id: 2 }, None),
        Response::Deleted
    );
    assert!(matches!(
        s.handle_command(c2, Command::Reserve, None),
        Response::Reserved { id: 3, .. }
    ));
}

#[test]
fn a_buried_job_does_not_hold_its_con_key_to_its_limit() {
    let mut s = make_state();
    let (c1, c2) = (register(&mut s), register(&mut s));
    let put = |s: &mut ServerState, limit: u32| {
        s.handle_command(c1, put_con_cmd(0, 120, 1, "k", limit), Some(b"x".to_vec()))
    };
    put(&mut s, 1);
    put(&mut s, 3);
    put(&mut s, 3);
    assert!(matches!(
        s.handle_command(c1, Command::Reserve, None),
        Response::Reserved { id: 1, .. }
    ));
    assert_eq!(
        s.handle_command(c1, Command::Bury { id: 1, pri: 0, reason: None }, None),
        Response::Buried
    );

    // Buried, job 1 doesn't count: an old job left buried after a deploy
    // raised the limit would otherwise hold it down indefinitely.
    for (conn, id) in [(c1, 2), (c2, 3)] {
        assert!(matches!(
            s.handle_command(conn, Command::Reserve, None),
            Response::Reserved { id: got, .. } if got == id
        ));
    }
    // Kicked, it counts again: with two running it has to wait.
    assert_eq!(
        s.handle_command(c1, Command::Kick { bound: 1 }, None),
        Response::Kicked(1)
    );
    let c3 = register(&mut s);
    assert_eq!(
        s.handle_command(c3, Command::ReserveWithTimeout { timeout: 0 }, None),
        Response::TimedOut
    );
}

/// Bring delayed job `id`'s deadline forward to now, so the next tick
/// promotes it.
fn make_due(s: &mut ServerState, id: u64) {
    let now = Instant::now();
    let job = s.jobs.get_mut(&id).unwrap();
    job.deadline_at = Some(now);
    let delay = &mut s.tubes.get_mut(&*job.tube_name).unwrap().delay;
    delay.remove_by_id(id);
    delay.insert((now, id), id);
}

#[test]
fn a_delayed_job_does_not_hold_its_con_key_to_its_limit() {
    let mut s = make_state();
    let (c1, c2, c3) = (register(&mut s), register(&mut s), register(&mut s));
    let delayed = Command::Put {
        pri: 10,
        delay: 3600,
        ttr: 120,
        bytes: 1,
        tube: None,
        ext: JobExt {
            concurrency_key: Some(("k".to_string(), 1)),
            ..Default::default()
        },
    };
    assert_eq!(
        s.handle_command(c1, delayed, Some(b"x".to_vec())),
        Response::Inserted(1)
    );
    for id in [2, 3, 4] {
        assert_eq!(
            s.handle_command(c1, put_con_cmd(0, 120, 1, "k", 3), Some(b"x".to_vec())),
            Response::Inserted(id)
        );
    }

    // Job 1 asks for one at a time, but isn't due for an hour. Until then it
    // doesn't hold the others to its limit.
    for (conn, id) in [(c1, 2), (c2, 3)] {
        assert!(matches!(
            s.handle_command(conn, Command::Reserve, None),
            Response::Reserved { id: got, .. } if got == id
        ));
    }
    // Due, it counts: with two running, neither it nor job 4 can start.
    make_due(&mut s, 1);
    s.tick();
    assert_eq!(s.jobs[&1].state, JobState::Ready);
    assert_eq!(
        s.handle_command(c3, Command::ReserveWithTimeout { timeout: 0 }, None),
        Response::TimedOut
    );
}

#[test]
fn test_cmd_delete_wakes_concurrency_waiter() {
    // A reserver parked while a con: slot is held must be fulfilled
    // synchronously when the holder deletes the job. Without process_queue
    // in cmd_delete, the waiter would only wake on the next tick.
    let mut s = make_state();
    let c1 = register(&mut s);
    let c2 = register(&mut s);

    let con_put = |s: &mut ServerState, conn: u64, body: &[u8]| {
        s.handle_command(
            conn,
            put_con_cmd(0, 120, body.len() as u32, "k", 1),
            Some(body.to_vec()),
        )
    };

    con_put(&mut s, c1, b"j1");
    con_put(&mut s, c1, b"j2");

    // c1 reserves j1, taking the only con-key slot.
    let r1 = s.handle_command(c1, Command::Reserve, None);
    assert!(matches!(r1, Response::Reserved { id: 1, .. }));

    // c2 parks as a waiter (j2 is con-blocked by j1's slot).
    let (tx, mut rx) = oneshot::channel();
    s.add_waiter(c2, tx, None, None);
    assert_eq!(s.stats.waiting_ct, 1);

    // c1 deletes j1 — slot freed, waiter must be fulfilled with j2.
    let resp = s.handle_command(c1, Command::Delete { id: 1 }, None);
    assert!(matches!(resp, Response::Deleted));

    assert_eq!(
        s.stats.waiting_ct, 0,
        "delete must wake parked waiter when concurrency slot is freed"
    );
    let received = rx
        .try_recv()
        .expect("waiter should have received a response");
    assert!(
        matches!(received, Response::Reserved { id: 2, .. }),
        "expected Reserved(2), got {:?}",
        received
    );
}

#[test]
fn flush_tube_wakes_a_worker_waiting_on_the_con_keys_it_frees() {
    // Like delete: a flushed reserved job frees its slot, and a flushed
    // ready one can loosen the key's strictest limit. Either can unblock a
    // waiter in another tube, which shouldn't have to wait for the tick.
    let mut s = make_state();
    let c1 = register(&mut s);
    let c2 = register(&mut s);
    let c3 = register(&mut s);

    let other = || Command::Use {
        tube: "other".into(),
    };
    s.handle_command(c1, other(), None);
    s.handle_command(
        c1,
        Command::Watch {
            tube: "other".into(),
            weight: 1,
        },
        None,
    );
    s.handle_command(
        c1,
        Command::Ignore {
            tube: "default".into(),
        },
        None,
    );
    s.handle_command(c1, put_con_cmd(0, 120, 1, "k", 2), Some(b"a".to_vec()));
    s.handle_command(c1, put_con_cmd(0, 120, 1, "k", 1), Some(b"b".to_vec()));
    s.handle_command(c2, put_con_cmd(0, 120, 1, "k", 2), Some(b"c".to_vec()));
    // Job 1 takes a slot, and job 2 holds the key to one.
    let r = s.handle_command(c1, Command::Reserve, None);
    assert!(matches!(r, Response::Reserved { id: 1, .. }), "got {r:?}");

    let (tx, mut rx) = oneshot::channel();
    s.add_waiter(c2, tx, None, None);
    assert_eq!(s.stats.waiting_ct, 1, "job 3 is blocked by the key");

    let resp = s.handle_command(
        c3,
        Command::FlushTube {
            tube: "other".into(),
        },
        None,
    );
    assert_eq!(resp, Response::Flushed(2));
    let received = rx.try_recv().expect("the flush should wake the waiter");
    assert!(
        matches!(received, Response::Reserved { id: 3, .. }),
        "got {received:?}"
    );
}

#[test]
fn test_find_unblocked_returns_smallest_unblocked() {
    // Correctness probe for find_best_unblocked_ready: with the heap top
    // blocked by a con: key, the function must still return the
    // lowest-priority unblocked job, not just any unblocked one.
    let mut s = make_state();
    let c1 = register(&mut s);
    let _c2 = register(&mut s);

    // j1: pri 1 con:k (blocks); j2: pri 2 unblocked (target);
    // j3: pri 0 con:k (smallest overall but blocked).
    let send = |s: &mut ServerState, cmd: Command, body: &[u8]| {
        s.handle_command(c1, cmd, Some(body.to_vec()))
    };
    assert!(matches!(send(&mut s, put_con_cmd(1, 120, 1, "k", 1), b"a"), Response::Inserted(1)));
    assert!(matches!(send(&mut s, put_cmd(2, 0, 120, 1),          b"b"), Response::Inserted(2)));
    assert!(matches!(send(&mut s, put_con_cmd(0, 120, 1, "k", 1), b"c"), Response::Inserted(3)));

    // Reserve j3 (pri 0) — takes the con:k slot.
    let r = s.handle_command(c1, Command::Reserve, None);
    assert!(matches!(r, Response::Reserved { id: 3, .. }));

    // Now j1 (pri 1, con:k) is at heap top but blocked.
    // The next unblocked is j2 (pri 2, no con). We must NOT return
    // anything else, even if a future change adds out-of-order traversal.
    let r = s.handle_command(c1, Command::Reserve, None);
    assert!(
        matches!(r, Response::Reserved { id: 2, .. }),
        "expected smallest-unblocked j2, got {:?}",
        r
    );
}

/// `reserve-with-timeout 0`: the reserved id, or None on TIMED_OUT.
fn reserve_now(s: &mut ServerState, conn: u64) -> Option<u64> {
    match s.handle_command(conn, Command::ReserveWithTimeout { timeout: 0 }, None) {
        Response::Reserved { id, .. } => Some(id),
        Response::TimedOut => None,
        other => panic!("unexpected reserve response {other:?}"),
    }
}

#[test]
fn test_deep_con_backlog_does_not_hide_untagged_jobs() {
    // 300 con:A jobs ahead of 5 untagged ones at the same priority. Once A is
    // held, the untagged jobs are next; a search that gives up partway down
    // the blocked backlog reported the tube empty instead.
    let mut s = make_state();
    let c = register(&mut s);
    for _ in 0..300 {
        s.handle_command(c, put_con_cmd(0, 120, 1, "A", 1), Some(b"a".to_vec()));
    }
    for _ in 0..5 {
        s.handle_command(c, put_cmd(0, 0, 120, 1), Some(b"b".to_vec()));
    }

    assert_eq!(reserve_now(&mut s, c), Some(1));
    for want in 301..=305 {
        assert_eq!(reserve_now(&mut s, c), Some(want));
    }
    assert_eq!(
        reserve_now(&mut s, c),
        None,
        "only blocked con:A jobs are left"
    );
}

#[test]
fn test_many_blocked_con_keys_do_not_hide_ready_jobs() {
    // 300 keys with two jobs each, then one untagged job. Each reserve takes
    // a key's first job and leaves its second blocked, so by the end 300
    // blocked jobs sort ahead of every job still reservable.
    let mut s = make_state();
    let c = register(&mut s);
    for k in 0..300 {
        for _ in 0..2 {
            let key = format!("k{k}");
            s.handle_command(c, put_con_cmd(0, 120, 1, &key, 1), Some(b"a".to_vec()));
        }
    }
    s.handle_command(c, put_cmd(0, 0, 120, 1), Some(b"b".to_vec()));

    for k in 0..300 {
        assert_eq!(reserve_now(&mut s, c), Some(2 * k + 1), "first job of k{k}");
    }
    assert_eq!(reserve_now(&mut s, c), Some(601), "the untagged job");
    assert_eq!(reserve_now(&mut s, c), None);
}

#[test]
fn test_parked_worker_gets_job_put_behind_deep_con_backlog() {
    // The waiter path: a put behind a blocked backlog must wake a parked
    // worker straight away, not leave it parked with a job ready.
    let mut s = make_state();
    let c1 = register(&mut s);
    let c2 = register(&mut s);
    for _ in 0..300 {
        s.handle_command(c1, put_con_cmd(0, 120, 1, "A", 1), Some(b"a".to_vec()));
    }
    assert_eq!(reserve_now(&mut s, c1), Some(1));

    let (tx, mut rx) = oneshot::channel();
    s.add_waiter(c2, tx, None, None);
    assert!(matches!(
        s.handle_command(c1, put_cmd(0, 0, 120, 1), Some(b"b".to_vec())),
        Response::Inserted(301)
    ));

    let received = rx
        .try_recv()
        .expect("the parked worker should have been woken");
    assert!(
        matches!(received, Response::Reserved { id: 301, .. }),
        "expected Reserved(301), got {received:?}"
    );
}

/// The best reservable job in `tube` by exhaustive search: the smallest
/// (pri, id) among its ready jobs that neither key blocks.
fn brute_force_best_unblocked(s: &ServerState, tube: &str) -> Option<u64> {
    let now = Instant::now();
    s.jobs
        .values()
        .filter(|j| j.state == JobState::Ready && &*j.tube_name == tube)
        .filter(|j| !s.is_key_blocked(j.id, now))
        .map(|j| j.ready_key())
        .min()
        .map(|(_, id)| id)
}

#[test]
fn test_find_best_unblocked_matches_brute_force_under_random_ops() {
    // Random puts, reserves, deletes, releases, buries, kicks, delays coming
    // due, idp: priority upgrades, aft: promotions, disconnects, flushes,
    // con-sets and rate-sets across two tubes sharing con: and rate: keys.
    // After every step, each
    // tube's pick must equal an exhaustive search, and its ready count must
    // match the jobs in Ready. Intervals are a day, so a key that starts a
    // job stays blocked until its interval is cleared, never flipping between
    // the pick and the search.
    const TUBES: [&str; 2] = ["default", "other"];
    const KEYS: [&str; 4] = ["a", "b", "c", "d"];

    let mut blocked_tops = 0;
    for seed in 1..=8u64 {
        let mut rng = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15);
        let mut next = move |n: u64| {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            rng % n
        };

        let mut s = make_state();
        let mut conns: Vec<u64> = Vec::new();
        let new_conn = |s: &mut ServerState| {
            let c = register(s);
            s.handle_command(
                c,
                Command::Watch {
                    tube: "other".into(),
                    weight: 1,
                },
                None,
            );
            c
        };
        for _ in 0..4 {
            conns.push(new_conn(&mut s));
        }

        for step in 0..2500 {
            let c = conns[next(conns.len() as u64) as usize];
            let max_id = s.next_job_id.max(1);
            let held: Vec<u64> = s
                .conns
                .get(&c)
                .map(|cs| cs.reserved_jobs.clone())
                .unwrap_or_default();
            let any_held = |next: &mut dyn FnMut(u64) -> u64| {
                (!held.is_empty()).then(|| held[next(held.len() as u64) as usize])
            };
            if next(30) == 0 {
                let limit = match next(4) {
                    0 => Setting::Clear,
                    1 => Setting::Keep,
                    _ => Setting::Set(next(4) as u32),
                };
                let interval = match next(6) {
                    0 => Setting::Set(crate::con::MAX_INTERVAL),
                    1 => Setting::Clear,
                    _ => Setting::Keep,
                };
                if limit != Setting::Keep || interval != Setting::Keep {
                    let cs = ConSet {
                        key: KEYS[next(4) as usize].into(),
                        limit,
                        interval,
                        if_limit: None,
                        if_interval: None,
                    };
                    s.handle_command(c, Command::ConSet(cs), None);
                }
            }
            if next(30) == 0 {
                let rs = RateSet {
                    key: KEYS[next(4) as usize].into(),
                    interval: (next(2) == 0).then_some(crate::con::MAX_INTERVAL),
                    if_interval: None,
                };
                s.handle_command(c, Command::RateSet(rs), None);
            }
            match next(100) {
                0..=34 => {
                    let tube = TUBES[next(2) as usize];
                    s.handle_command(c, Command::Use { tube: tube.into() }, None);
                    let concurrency_key = (next(10) < 7)
                        .then(|| (KEYS[next(4) as usize].to_string(), 1 + next(3) as u32));
                    let idempotency_key =
                        (next(10) == 0).then(|| (format!("i{}", next(3)), HeldUntil::Deleted(0)));
                    let (group, after_group) = match next(20) {
                        0 => (Some("g".to_string()), None),
                        1 => (None, Some("g".into())),
                        _ => (None, None),
                    };
                    let cmd = Command::Put {
                        pri: next(4) as u32,
                        delay: if next(10) == 0 { 60 } else { 0 },
                        ttr: 120,
                        bytes: 1,
                        tube: None,
                        ext: JobExt {
                            idempotency_key,
                            group,
                            after_group,
                            concurrency_key,
                            rate_key: (next(10) < 4).then(|| KEYS[next(4) as usize].into()),
                            joined: None,
                        },
                    };
                    s.handle_command(c, cmd, Some(b"x".to_vec()));
                }
                35..=59 => {
                    reserve_now(&mut s, c);
                }
                60..=69 => {
                    if let Some(id) = any_held(&mut next) {
                        s.handle_command(c, Command::Delete { id }, None);
                    } else {
                        s.handle_command(
                            c,
                            Command::Delete {
                                id: 1 + next(max_id),
                            },
                            None,
                        );
                    }
                }
                70..=79 => {
                    if let Some(id) = any_held(&mut next) {
                        let pri = next(4) as u32;
                        let delay = if next(4) == 0 { 60 } else { 0 };
                        s.handle_command(c, Command::Release { id, pri, delay }, None);
                    }
                }
                80..=84 => {
                    if let Some(id) = any_held(&mut next) {
                        s.handle_command(
                            c,
                            Command::Bury {
                                id,
                                pri: next(4) as u32,
                                reason: None,
                            },
                            None,
                        );
                    }
                }
                85..=87 => {
                    let tube = TUBES[next(2) as usize];
                    s.handle_command(c, Command::Use { tube: tube.into() }, None);
                    s.handle_command(
                        c,
                        Command::Kick {
                            bound: 1 + next(3) as u32,
                        },
                        None,
                    );
                }
                88..=89 => {
                    // Let a delayed job come due.
                    let mut delayed: Vec<u64> = s
                        .jobs
                        .values()
                        .filter(|j| j.state == JobState::Delayed && j.deadline_at.is_some())
                        .map(|j| j.id)
                        .collect();
                    delayed.sort_unstable();
                    if !delayed.is_empty() {
                        make_due(&mut s, delayed[next(delayed.len() as u64) as usize]);
                    }
                    s.tick();
                }
                90..=93 => {
                    // A random id is seldom a buried or delayed job; aim for one.
                    let mut parked: Vec<u64> = s
                        .jobs
                        .values()
                        .filter(|j| matches!(j.state, JobState::Buried | JobState::Delayed))
                        .map(|j| j.id)
                        .collect();
                    parked.sort_unstable();
                    let id = match next(2) {
                        0 if !parked.is_empty() => parked[next(parked.len() as u64) as usize],
                        _ => 1 + next(max_id),
                    };
                    let cmd = match next(3) {
                        0 => Command::KickJob { id },
                        1 => Command::ReserveJob { id },
                        _ => Command::Delete { id },
                    };
                    s.handle_command(c, cmd, None);
                }
                94..=97 => {
                    s.unregister_conn(c);
                    conns.retain(|&x| x != c);
                    conns.push(new_conn(&mut s));
                }
                _ => {
                    let tube = TUBES[next(2) as usize];
                    s.handle_command(c, Command::FlushTube { tube: tube.into() }, None);
                }
            }

            for name in TUBES {
                let Some(tube) = s.tubes.get(name) else {
                    continue;
                };
                if tube
                    .ready
                    .peek()
                    .is_some_and(|e| s.is_key_blocked(e.1, Instant::now()))
                {
                    blocked_tops += 1;
                }
                let got = s.find_best_unblocked_ready(tube).map(|(_, id)| id);
                let want = brute_force_best_unblocked(&s, name);
                assert_eq!(got, want, "seed {seed} step {step} tube {name}: pick");
                let ready = s
                    .jobs
                    .values()
                    .filter(|j| j.state == JobState::Ready && &*j.tube_name == name)
                    .count();
                assert_eq!(
                    tube.ready.len(),
                    ready,
                    "seed {seed} step {step} tube {name}: count"
                );
                let held = s
                    .jobs
                    .values()
                    .filter(|j| {
                        j.state == JobState::Delayed
                            && j.deadline_at.is_none()
                            && &*j.tube_name == name
                    })
                    .count();
                assert_eq!(
                    tube.stat.held_ct, held as u64,
                    "seed {seed} step {step} tube {name}: held"
                );
                tube.ready.assert_consistent();
            }
            // A pass over parked workers is skipped while this is 0.
            let ready = s
                .jobs
                .values()
                .filter(|j| j.state == JobState::Ready)
                .count();
            assert_eq!(
                s.ready_ct, ready as u64,
                "seed {seed} step {step}: ready count"
            );
            // Each key's limits are those its ready and reserved jobs declare.
            let mut declared: HashMap<String, BTreeMap<u32, u32>> = HashMap::new();
            for j in s
                .jobs
                .values()
                .filter(|j| matches!(j.state, JobState::Ready | JobState::Reserved))
            {
                if let Some((key, limit)) = j.concurrency_key() {
                    *declared
                        .entry(key.clone())
                        .or_default()
                        .entry(*limit)
                        .or_default() += 1;
                }
            }
            let kept: HashMap<String, BTreeMap<u32, u32>> = s
                .cons
                .iter()
                .filter(|(_, k)| !k.declared.is_empty())
                .map(|(key, k)| (key.clone(), k.declared.clone()))
                .collect();
            assert_eq!(kept, declared, "seed {seed} step {step}: con limits");
            // Each key's running count is its reserved jobs.
            let mut running: HashMap<String, u32> = HashMap::new();
            for j in s.jobs.values().filter(|j| j.state == JobState::Reserved) {
                if let Some((key, _)) = j.concurrency_key() {
                    *running.entry(key.clone()).or_default() += 1;
                }
            }
            let kept: HashMap<String, u32> = s
                .cons
                .iter()
                .filter(|(_, k)| k.running > 0)
                .map(|(key, k)| (key.clone(), k.running))
                .collect();
            assert_eq!(kept, running, "seed {seed} step {step}: con running");
            assert_eq!(s.cons.running_keys(), running.len());
            // Each rate: key's ready count is its ready jobs, likewise.
            let mut ready: HashMap<String, u32> = HashMap::new();
            for j in s.jobs.values().filter(|j| j.state == JobState::Ready) {
                if let Some(key) = j.rate_key() {
                    *ready.entry(key.to_owned()).or_default() += 1;
                }
            }
            let kept: HashMap<String, u32> = s
                .rates
                .iter()
                .filter(|(_, k)| k.ready > 0)
                .map(|(key, k)| (key.clone(), k.ready))
                .collect();
            assert_eq!(kept, ready, "seed {seed} step {step}: rate ready");
            assert_keys_agree(&s, format_args!("seed {seed} step {step}"));
        }
    }
    eprintln!("steps with a blocked top: {blocked_tops}");
    assert!(
        blocked_tops > 1000,
        "only {blocked_tops} steps had a blocked top job to skip"
    );
}

#[test]
fn test_idempotency_ttl_cooldown() {
    let mut s = make_state();
    let c = register(&mut s);

    // Put with idp:key:5
    let cmd = Command::Put {
        pri: 0,
        delay: 0,
        ttr: 10,
        bytes: 5,
        tube: None,
        ext: JobExt {
            idempotency_key: Some(("mykey".into(), HeldUntil::Deleted(5))),
            ..Default::default()
        },
    };
    let resp = s.handle_command(c, cmd, Some(b"hello".to_vec()));
    assert_eq!(resp, Response::Inserted(1));

    // Reserve and delete
    let resp = s.handle_command(c, Command::Reserve, None);
    assert!(matches!(resp, Response::Reserved { id: 1, .. }));
    let resp = s.handle_command(c, Command::Delete { id: 1 }, None);
    assert!(matches!(resp, Response::Deleted));

    // Re-put with same key should return original ID with DELETED state (cooldown active)
    let cmd = Command::Put {
        pri: 0,
        delay: 0,
        ttr: 10,
        bytes: 5,
        tube: None,
        ext: JobExt {
            idempotency_key: Some(("mykey".into(), HeldUntil::Deleted(5))),
            ..Default::default()
        },
    };
    let resp = s.handle_command(c, cmd, Some(b"world".to_vec()));
    assert!(matches!(resp, Response::InsertedDup(1, "DELETED", None)));
}

#[test]
fn test_idempotency_no_ttl_no_cooldown() {
    let mut s = make_state();
    let c = register(&mut s);

    // Put with idp:key (no TTL)
    let cmd = Command::Put {
        pri: 0,
        delay: 0,
        ttr: 10,
        bytes: 5,
        tube: None,
        ext: JobExt {
            idempotency_key: Some(("mykey".into(), HeldUntil::Deleted(0))),
            ..Default::default()
        },
    };
    let resp = s.handle_command(c, cmd, Some(b"hello".to_vec()));
    assert_eq!(resp, Response::Inserted(1));

    // Reserve and delete
    let resp = s.handle_command(c, Command::Reserve, None);
    assert!(matches!(resp, Response::Reserved { id: 1, .. }));
    let resp = s.handle_command(c, Command::Delete { id: 1 }, None);
    assert!(matches!(resp, Response::Deleted));

    // Re-put should get new ID (no cooldown)
    let cmd = Command::Put {
        pri: 0,
        delay: 0,
        ttr: 10,
        bytes: 5,
        tube: None,
        ext: JobExt {
            idempotency_key: Some(("mykey".into(), HeldUntil::Deleted(0))),
            ..Default::default()
        },
    };
    let resp = s.handle_command(c, cmd, Some(b"world".to_vec()));
    assert_eq!(resp, Response::Inserted(2));
}

#[test]
fn test_idempotency_ttl_flush_clears_cooldowns() {
    let mut s = make_state();
    let c = register(&mut s);

    // Put with cooldown
    let cmd = Command::Put {
        pri: 0,
        delay: 0,
        ttr: 10,
        bytes: 5,
        tube: None,
        ext: JobExt {
            idempotency_key: Some(("mykey".into(), HeldUntil::Deleted(60))),
            ..Default::default()
        },
    };
    let resp = s.handle_command(c, cmd, Some(b"hello".to_vec()));
    assert_eq!(resp, Response::Inserted(1));

    // Delete to start cooldown, then flush
    let resp = s.handle_command(c, Command::Reserve, None);
    assert!(matches!(resp, Response::Reserved { id: 1, .. }));
    let resp = s.handle_command(c, Command::Delete { id: 1 }, None);
    assert!(matches!(resp, Response::Deleted));

    // Flush tube clears cooldowns
    let resp = s.handle_command(
        c,
        Command::FlushTube {
            tube: "default".into(),
        },
        None,
    );
    assert!(matches!(resp, Response::Flushed(0)));

    // Re-put should get new ID
    let cmd = Command::Put {
        pri: 0,
        delay: 0,
        ttr: 10,
        bytes: 5,
        tube: None,
        ext: JobExt {
            idempotency_key: Some(("mykey".into(), HeldUntil::Deleted(60))),
            ..Default::default()
        },
    };
    let resp = s.handle_command(c, cmd, Some(b"world".to_vec()));
    assert_eq!(resp, Response::Inserted(2));
}

/// Put a job with `idp:<key>:<ttl>` on `tube`, then reserve and delete it,
/// starting the key's cooldown there.
fn start_cooldown(s: &mut ServerState, c: u64, tube: &str, key: &str, ttl: u32) {
    s.handle_command(c, Command::Use { tube: tube.into() }, None);
    let resp = s.handle_command(
        c,
        Command::Put {
            pri: 0,
            delay: 0,
            ttr: 10,
            bytes: 1,
            tube: None,
            ext: JobExt {
                idempotency_key: Some((key.into(), HeldUntil::Deleted(ttl))),
                ..Default::default()
            },
        },
        Some(b"x".to_vec()),
    );
    let Response::Inserted(id) = resp else {
        panic!("put {key}: {resp:?}")
    };
    s.handle_command(c, Command::ReserveJob { id }, None);
    let resp = s.handle_command(c, Command::Delete { id }, None);
    assert_eq!(resp, Response::Deleted);
}

fn cooldowns_looked_at(f: impl FnOnce()) -> u64 {
    let before = COOLDOWNS_LOOKED_AT.with(|n| n.get());
    f();
    COOLDOWNS_LOOKED_AT.with(|n| n.get()) - before
}

#[test]
fn a_tick_doesnt_look_at_cooldowns_still_running() {
    // Each 100 ms tick checked every idp: cooldown for expiry: with a
    // million, several percent of a core while idle, and commands waited
    // behind it.
    let mut s = make_state();
    let c = register(&mut s);
    for i in 0..10_000 {
        start_cooldown(&mut s, c, "default", &format!("k{i}"), 3600);
    }
    let n = cooldowns_looked_at(|| s.tick());
    assert!(n < 10, "a tick looked at {n} cooldowns");
    assert_eq!(s.tubes["default"].idempotency_cooldowns.len(), 10_000);
}

/// Move `key`'s cooldown in `tube` to have ended a second ago. The copy has
/// no WAL record, since replacing the cooldown releases the original's.
fn expire_cooldown(s: &mut ServerState, tube: &str, key: &str) {
    let cooldown = s.tubes[tube].idempotency_cooldowns[key];
    let expires_at = SystemTime::now() - Duration::from_secs(1);
    let ended = Cooldown {
        expires_at,
        record: None,
        ..cooldown
    };
    s.insert_tombstone(tube, key.into(), ended);
}

fn stats_idp(s: &mut ServerState, c: u64, tube: &str, key: &str) -> Option<String> {
    let cmd = Command::StatsIdp {
        tube: tube.into(),
        key: key.into(),
    };
    match s.handle_command(c, cmd, None) {
        Response::Ok(data) => Some(String::from_utf8(data).unwrap()),
        Response::NotFound => None,
        resp => panic!("{resp:?}"),
    }
}

#[test]
fn stats_idp_finds_a_live_job_in_its_tube() {
    let mut s = make_state();
    let c = register(&mut s);
    assert_eq!(stats_idp(&mut s, c, "default", "k"), None, "no such key");
    assert_eq!(stats_idp(&mut s, c, "nope", "k"), None, "no such tube");
    assert!(!s.tubes.contains_key("nope"), "asking makes no tube");

    let put = Command::Put {
        pri: 0,
        delay: 0,
        ttr: 10,
        bytes: 1,
        tube: None,
        ext: JobExt {
            idempotency_key: Some(("k".into(), HeldUntil::Deleted(60))),
            ..Default::default()
        },
    };
    let resp = s.handle_command(c, put, Some(b"x".to_vec()));
    assert_eq!(resp, Response::Inserted(1));
    let want = |state: &str| {
        Some(format!(
            "---\ntube: \"default\"\nkey: \"k\"\nid: 1\nstate: {state}\n\
             idempotency-until: \"deleted\"\ncooldown-left: 0\n"
        ))
    };
    assert_eq!(stats_idp(&mut s, c, "default", "k"), want("ready"));
    s.handle_command(c, Command::ReserveJob { id: 1 }, None);
    assert_eq!(stats_idp(&mut s, c, "default", "k"), want("reserved"));
    s.handle_command(c, Command::Bury { id: 1, pri: 0, reason: None }, None);
    assert_eq!(stats_idp(&mut s, c, "default", "k"), want("buried"));

    // A key is its tube's alone, and asking isn't a dedup.
    s.handle_command(c, Command::Use { tube: "other".into() }, None);
    assert_eq!(stats_idp(&mut s, c, "other", "k"), None);
    assert_eq!(s.tubes["default"].stat.idp_dedups.buried, 0);
}

#[test]
fn stats_idp_shows_a_cooldown_until_it_ends() {
    let mut s = make_state();
    let c = register(&mut s);
    start_cooldown(&mut s, c, "t", "k", 60);
    let yaml = stats_idp(&mut s, c, "t", "k").expect("in cooldown");
    assert!(yaml.contains("\nid: 1\nstate: deleted\n"), "{yaml}");
    // Rounded up, so a cooldown still running never shows 0.
    assert!(yaml.ends_with("cooldown-left: 60\n"), "{yaml}");

    // Ended, though no tick has swept it yet.
    expire_cooldown(&mut s, "t", "k");
    assert_eq!(stats_idp(&mut s, c, "t", "k"), None);
}

fn cooldown_keys(s: &ServerState, tube: &str) -> Vec<String> {
    let mut keys: Vec<String> = s.tubes[tube]
        .idempotency_cooldowns
        .keys()
        .map(|k| k.to_string())
        .collect();
    keys.sort();
    keys
}

#[test]
fn a_tick_ends_the_cooldowns_that_have_expired_and_no_others() {
    let mut s = make_state();
    let c = register(&mut s);
    for key in ["k0", "k1", "k2", "k3"] {
        start_cooldown(&mut s, c, "default", key, 3600);
    }
    for key in ["j0", "j1"] {
        start_cooldown(&mut s, c, "other", key, 3600);
    }
    expire_cooldown(&mut s, "default", "k1");
    expire_cooldown(&mut s, "default", "k3");
    expire_cooldown(&mut s, "other", "j0");

    s.tick();
    assert_eq!(cooldown_keys(&s, "default"), ["k0", "k2"]);
    assert_eq!(cooldown_keys(&s, "other"), ["j1"]);
    assert_eq!(s.total_job_bytes, recompute_total_job_bytes(&s));
    assert_cooldown_index_matches(&s);
}

/// The tick finds expired cooldowns only through `cooldown_expiry`, so it
/// must hold exactly the tubes' cooldowns.
fn assert_cooldown_index_matches(s: &ServerState) {
    let mut want: Vec<_> = s
        .tubes
        .values()
        .flat_map(|t| {
            t.idempotency_cooldowns
                .iter()
                .map(|(k, c)| (c.expires_at, t.name.clone(), k.clone()))
        })
        .collect();
    want.sort();
    let got: Vec<_> = s.cooldown_expiry.iter().cloned().collect();
    assert_eq!(got, want);
}

#[test]
fn cooldowns_restored_from_the_wal_still_end_on_time() {
    // A restart rebuilds the cooldowns from their WAL records; the tick can
    // only end the ones it finds in the index.
    let dir = tempfile::tempdir().unwrap();
    let mut s = make_wal_state(dir.path(), Duration::ZERO);
    let c = register(&mut s);
    for key in ["k0", "k1"] {
        start_cooldown(&mut s, c, "default", key, 3600);
    }
    s.wal.as_mut().unwrap().sync().unwrap();
    drop(s);

    let mut s = build_state(StateConfig {
        max_job_size: 65535,
        max_job_bytes: None,
        max_storage_bytes: Some(1 << 30),
        wal_dir: Some(dir.path()),
        sync_interval: Duration::ZERO,
        migrate_wal: false,
        wal_skip_corrupt: false,
        promote: false,
        wal_format: crate::wal::WAL_VERSION,
        loss_policy: LossPolicy::default(),
        name: None,
        fd_budget: Arc::new(FdBudget::new(Some(0))),
        status: Arc::default(),
        mirror: None,
        segment_sizes: SegmentSizes::default(),
    })
    .unwrap();
    assert_eq!(cooldown_keys(&s, "default"), ["k0", "k1"]);
    assert_cooldown_index_matches(&s);
    expire_cooldown(&mut s, "default", "k1");
    s.tick();
    assert_eq!(cooldown_keys(&s, "default"), ["k0"]);
    assert_cooldown_index_matches(&s);
}

fn put_idp(s: &mut ServerState, c: u64, key: &str, ttl: u32) -> Response {
    s.handle_command(
        c,
        Command::Put {
            pri: 0,
            delay: 0,
            ttr: 10,
            bytes: 1,
            tube: None,
            ext: JobExt {
                idempotency_key: Some((key.into(), HeldUntil::Deleted(ttl))),
                ..Default::default()
            },
        },
        Some(b"x".to_vec()),
    )
}

/// Put an `idp:<key>:3600` job, then reserve and bury it.
fn bury_idp(s: &mut ServerState, c: u64, key: &str) -> u64 {
    let Response::Inserted(id) = put_idp(s, c, key, 3600) else {
        panic!("put {key}")
    };
    s.handle_command(c, Command::ReserveJob { id }, None);
    let resp = s.handle_command(c, Command::Bury { id, pri: 0, reason: None }, None);
    assert_eq!(resp, Response::Buried);
    id
}

#[test]
fn deleting_a_buried_job_starts_no_cooldown() {
    // A buried job failed, and deleting it gives up on it. A cooldown made
    // a put sending it again a duplicate of a job that never succeeded:
    // answered INSERTED <id> DELETED, with nothing queued.
    let mut s = make_state();
    let c = register(&mut s);
    let id = bury_idp(&mut s, c, "k");
    let resp = s.handle_command(c, Command::Delete { id }, None);
    assert_eq!(resp, Response::Deleted);
    assert!(s.tubes["default"].idempotency_cooldowns.is_empty());
    let again = put_idp(&mut s, c, "k", 3600);
    assert_ne!(again, Response::InsertedDup(id, "DELETED", None));
    assert!(matches!(again, Response::Inserted(_)), "{again:?}");
}

#[test]
fn flush_buried_starts_no_cooldowns() {
    let mut s = make_state();
    let c = register(&mut s);
    bury_idp(&mut s, c, "k0");
    bury_idp(&mut s, c, "k1");
    let tube = "default".to_string();
    assert_eq!(
        s.handle_command(c, Command::FlushBuried { tube }, None),
        Response::Flushed(2)
    );
    assert!(s.tubes["default"].idempotency_cooldowns.is_empty());
    let again = put_idp(&mut s, c, "k0", 3600);
    assert!(matches!(again, Response::Inserted(_)), "{again:?}");
}

/// Put `body` with `idp:<key>:3600`, after `delay` seconds.
fn put_idp_body(s: &mut ServerState, c: u64, key: &str, delay: u32, body: &[u8]) -> Response {
    let cmd = Command::Put {
        pri: 0,
        delay,
        ttr: 10,
        bytes: body.len() as u32,
        tube: None,
        ext: JobExt {
            idempotency_key: Some((key.into(), HeldUntil::Deleted(3600))),
            ..Default::default()
        },
    };
    s.handle_command(c, cmd, Some(body.to_vec()))
}

#[test]
fn a_put_kicks_the_buried_job_its_key_names() {
    // Buried, the job held its key for good: every later put was dropped,
    // answered INSERTED <id> BURIED, until someone kicked it (#62).
    let mut s = make_state();
    let c = register(&mut s);
    let Response::Inserted(id) = put_idp_body(&mut s, c, "k", 0, b"old") else {
        panic!("not inserted")
    };
    s.handle_command(c, Command::ReserveJob { id }, None);
    let bury = Command::Bury { id, pri: 0, reason: Some("Oops".into()) };
    s.handle_command(c, bury, None);

    assert_eq!(
        put_idp_body(&mut s, c, "k", 0, b"new"),
        Response::InsertedDup(id, "KICKED", None)
    );
    assert_eq!(s.jobs.len(), 1, "a kick adds no job");
    let job = &s.jobs[&id];
    assert_eq!((job.state, job.kick_ct), (JobState::Ready, 1));
    assert_eq!(job.bury_reason(), None);
    let tube = &s.tubes["default"];
    assert_eq!((s.stats.buried_ct, tube.stat.buried_ct, tube.buried.len()), (0, 0, 0));
    assert_eq!((s.ready_ct, tube.ready.len()), (1, 1));
    let dedups = tube.stat.idp_dedups;
    assert_eq!((dedups.buried, dedups.total()), (1, 1));

    // It's an ordinary ready job now, so another put finds it so.
    assert_eq!(
        put_idp_body(&mut s, c, "k", 0, b"new"),
        Response::InsertedDup(id, "READY", None)
    );
    // The body that runs is the job's own, as for any duplicate.
    let got = s.handle_command(c, Command::ReserveWithTimeout { timeout: 0 }, None);
    assert!(
        matches!(&got, Response::Reserved { id: got, body, .. } if *got == id && body == b"old"),
        "{got:?}"
    );
    // And finishing it starts its cooldown as usual.
    s.handle_command(c, Command::Delete { id }, None);
    assert_eq!(
        put_idp_body(&mut s, c, "k", 0, b"new"),
        Response::InsertedDup(id, "DELETED", None)
    );
}

#[test]
fn a_put_that_kicks_a_job_wakes_a_parked_worker() {
    let frame = |key: &str| BatchJob {
        pri: 0,
        delay: 0,
        ttr: 10,
        tube: None,
        ext: JobExt {
            idempotency_key: Some((key.into(), HeldUntil::Deleted(3600))),
            ..Default::default()
        },
        body: b"x".to_vec(),
    };
    for batch in [false, true] {
        let mut s = make_state();
        let c = register(&mut s);
        let id = bury_idp(&mut s, c, "k");
        let worker = register(&mut s);
        let (tx, mut parked) = oneshot::channel();
        s.add_waiter(worker, tx, None, None);

        let kicked = Response::InsertedDup(id, "KICKED", None);
        if batch {
            let jobs = vec![frame("k")];
            let cmd = Command::PutBatch { count: 1, bytes: 0, jobs };
            let resp = s.handle_command(c, cmd, None);
            assert_eq!(resp, Response::InsertedBatch(vec![kicked]));
        } else {
            assert_eq!(put_idp(&mut s, c, "k", 3600), kicked);
        }
        let got = parked.try_recv().expect("the parked worker got no job");
        assert!(matches!(got, Response::Reserved { id: got, .. } if got == id), "{got:?}");
    }
}

#[test]
fn a_put_with_a_delay_kicks_a_buried_job_for_when_the_delay_is_up() {
    // Nothing else is asking for the job, so the put says when.
    let mut s = make_state();
    let c = register(&mut s);
    let id = bury_idp(&mut s, c, "k");
    let worker = register(&mut s);
    let (tx, mut parked) = oneshot::channel();
    s.add_waiter(worker, tx, None, None);

    assert_eq!(
        put_idp_body(&mut s, c, "k", 60, b"x"),
        Response::InsertedDup(id, "KICKED", None)
    );
    let job = &s.jobs[&id];
    assert_eq!((job.state, job.kick_ct), (JobState::Delayed, 1));
    let left = job.deadline_at.unwrap() - Instant::now();
    assert!(left > Duration::from_secs(55) && left <= Duration::from_secs(60), "{left:?}");
    assert_eq!((s.stats.buried_ct, s.ready_ct), (0, 0));
    assert!(parked.try_recv().is_err(), "the job isn't due yet");

    // Any other duplicate's delay is still ignored.
    assert_eq!(
        put_idp_body(&mut s, c, "k", 0, b"x"),
        Response::InsertedDup(id, "DELAYED", None)
    );
    make_ready(&mut s, id);
    assert!(parked.try_recv().is_ok());
}

#[test]
fn a_put_kicks_a_job_buried_for_its_losses_and_they_start_again() {
    let mut s = make_state();
    let c = register(&mut s);
    let Response::Inserted(id) = put_idp(&mut s, c, "k", 0) else {
        panic!("not inserted")
    };
    for _ in 0..losses::DEFAULT_MAX_LOSSES {
        make_ready(&mut s, id);
        lose(&mut s, id, StateChangeReason::Disconnect);
    }
    assert_eq!(s.jobs[&id].bury_reason(), Some("disconnect"));

    assert_eq!(put_idp(&mut s, c, "k", 0), Response::InsertedDup(id, "KICKED", None));
    assert_eq!(s.jobs[&id].loss_streak, 0);
    // So it's held back as before, however often it's put: its next losses
    // wait longer each time, and the fifth buries it.
    lose(&mut s, id, StateChangeReason::Disconnect);
    lose(&mut s, id, StateChangeReason::Disconnect);
    assert_eq!(s.jobs[&id].state, JobState::Delayed);
    assert_eq!(put_idp(&mut s, c, "k", 0), Response::InsertedDup(id, "DELAYED", None));
}

/// Kicked as it was, it would only fail a worker's reserve and be buried
/// again. Left buried, as it was up to 0.33.0, it had every put of the key
/// dropped until someone deleted it.
#[test]
fn a_put_gives_its_body_to_a_buried_job_whose_own_is_gone() {
    let mut s = make_state();
    let c = register(&mut s);
    let Response::Inserted(id) = put_idp(&mut s, c, "k", 0) else {
        panic!("not inserted")
    };
    let body = s.jobs[&id].body.clone();
    poison_body(&mut s, id);
    let reserve = Command::ReserveWithTimeout { timeout: 0 };
    assert_eq!(s.handle_command(c, reserve, None), Response::InternalError);
    assert_eq!(s.jobs[&id].bury_reason(), Some("unreadable-body"));

    let kicked = Response::InsertedDup(id, "KICKED", None);
    assert_eq!(put_idp_body(&mut s, c, "k", 0, b"new"), kicked);
    assert_eq!((s.jobs.len(), s.stats.buried_ct, s.ready_ct), (1, 0, 1));
    assert_eq!(s.tubes["default"].stat.idp_dedups.buried, 1);
    assert_groups_agree(&s);
    let reserve = Command::ReserveWithTimeout { timeout: 0 };
    match s.handle_command(c, reserve, None) {
        Response::Reserved { body, .. } => assert_eq!(body, b"new"),
        other => panic!("{other:?}"),
    }

    // It's the body that decides. A worker can give that reason too, and the
    // job keeps a body that can be read.
    set_body(&mut s, id, body.clone());
    say(&mut s, c, &format!("bury {id} 0 reason=unreadable-body"));
    assert_eq!(put_idp_body(&mut s, c, "k", 0, b"newer"), kicked);
    assert_eq!(s.jobs[&id].body.as_inline_bytes(), body.as_inline_bytes());
}

/// Put `body` with `tags` into the default tube.
fn put_with(s: &mut ServerState, c: u64, tags: &str, body: &[u8]) -> Response {
    let line = format!("put 0 0 60 {} {tags}", body.len());
    let cmd = protocol::parse_line(line.as_bytes()).unwrap();
    s.handle_command(c, cmd, Some(body.to_vec()))
}

/// Put a job with `tags` whose body goes to TOAST, damage it there, and have
/// a reserve find out and bury the job. It must be the only one ready.
fn bury_unreadable(s: &mut ServerState, dir: &std::path::Path, c: u64, tags: &str) -> u64 {
    let body = [b'a'; 300];
    let Response::Inserted(id) = put_with(s, c, tags, &body) else {
        panic!("not inserted")
    };
    assert!(s.sync_wal());
    let mut damaged = false;
    for segment in std::fs::read_dir(dir.join("toast")).unwrap() {
        let path = segment.unwrap().path();
        let mut bytes = std::fs::read(&path).unwrap();
        if let Some(at) = bytes.windows(body.len()).position(|w| w == body) {
            bytes[at] = b'!';
            // In place, as the store holds the file open.
            let mut file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
            std::io::Write::write_all(&mut file, &bytes).unwrap();
            damaged = true;
        }
    }
    assert!(damaged, "the body isn't in TOAST");
    let reserve = Command::ReserveWithTimeout { timeout: 0 };
    assert_eq!(s.handle_command(c, reserve, None), Response::InternalError);
    assert_eq!(s.jobs[&id].bury_reason(), Some("unreadable-body"));
    id
}

/// The whole of it on a real store, with bodies small enough to stay with the
/// job and large enough not to: the new one is there after a restart, and the
/// old one's room is given back.
#[test]
fn a_body_a_put_replaced_survives_a_restart() {
    for body in [&b"small"[..], &[b'b'; 400]] {
        let dir = tempfile::tempdir().unwrap();
        let mut s = reopen(dir.path());
        let c = register(&mut s);
        let id = bury_unreadable(&mut s, dir.path(), c, "idp:k grp:one");
        let old = toast_body(&s, id);

        let kicked = Response::InsertedDup(id, "KICKED", None);
        assert_eq!(put_with(&mut s, c, "idp:k grp:two", body), kicked);
        assert_groups_agree(&s);
        let bs = Arc::clone(s.body_store.as_ref().unwrap());
        assert!(bs.contains_body(old), "freed before the new one was synced");
        assert!(s.sync_wal());
        assert!(!bs.contains_body(old));
        drop((s, bs));

        let mut s = reopen(dir.path());
        assert_groups_agree(&s);
        assert_eq!(s.stats.recovered_missing_bodies, 0);
        assert_eq!(groups_of(&s, id), ["one", "two"]);
        let c = register(&mut s);
        match s.handle_command(c, Command::ReserveWithTimeout { timeout: 0 }, None) {
            Response::Reserved {
                id: got,
                body: read,
                ..
            } => assert_eq!((got, &read[..]), (id, body)),
            other => panic!("{other:?}"),
        }
        let running = Response::InsertedDup(id, "RESERVED", None);
        assert_eq!(put_with(&mut s, c, "idp:k", b"x"), running);
    }
}

/// The body and the kick are two records. With only the first, the job is
/// still buried, and the next put finds a body it can kick it with.
#[test]
fn a_crash_between_a_new_body_and_its_kick_loses_neither_job_nor_key() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = reopen(dir.path());
    let c = register(&mut s);
    let id = bury_unreadable(&mut s, dir.path(), c, "idp:k grp:g");
    assert_eq!(s.replace_body(id, Some(vec![b'b'; 400]), None), None);
    drop(s);

    let mut s = reopen(dir.path());
    assert_eq!((s.jobs.len(), s.jobs[&id].state), (1, JobState::Buried));
    assert_eq!(group_counts(&s, "g"), (1, 1));
    let c = register(&mut s);
    let kicked = Response::InsertedDup(id, "KICKED", None);
    assert_eq!(put_with(&mut s, c, "idp:k", b"x"), kicked);
    assert_eq!(s.fetch_body(&s.jobs[&id]).unwrap(), [b'b'; 400]);
}

/// A put whose body can't be taken is refused as a new job's is, and the job
/// stays as it was, in no more groups.
#[test]
fn a_put_that_cant_replace_a_body_changes_nothing() {
    for why in ["storage", "toast", "wal"] {
        let dir = tempfile::tempdir().unwrap();
        let mut s = reopen(dir.path());
        let c = register(&mut s);
        let id = bury_unreadable(&mut s, dir.path(), c, "idp:k grp:one");
        let old = toast_body(&s, id);
        let refusal = match why {
            "storage" => {
                s.max_storage_bytes = Some(1);
                Response::OutOfStorage
            }
            "toast" => {
                let bs = s.body_store.as_ref().unwrap();
                bs.inject_faults(crate::body_store::Faults {
                    writes: true,
                    ..Default::default()
                });
                Response::InternalError
            }
            _ => {
                s.wal_failed = true;
                Response::InternalError
            }
        };
        let resp = put_with(&mut s, c, "idp:k grp:two", &[b'b'; 400]);
        assert_eq!(resp, refusal, "{why}");
        assert_eq!(s.jobs[&id].state, JobState::Buried, "{why}");
        assert_eq!(toast_body(&s, id), old, "{why}");
        assert_eq!(groups_of(&s, id), ["one"], "{why}");
        assert_groups_agree(&s);
    }
}

#[test]
fn a_put_that_kicks_a_job_leaves_its_group_waiting_for_it() {
    let mut s = make_state();
    let c = register(&mut s);
    let put = |pri| Command::Put {
        pri,
        delay: 0,
        ttr: 60,
        bytes: 1,
        tube: None,
        ext: JobExt {
            idempotency_key: Some(("k".into(), HeldUntil::Deleted(0))),
            group: Some("g".into()),
            ..Default::default()
        },
    };
    s.handle_command(c, put(0), Some(b"x".to_vec()));
    let after = put_tagged(&mut s, c, None, Some("g"));
    s.handle_command(c, Command::ReserveJob { id: 1 }, None);
    s.handle_command(c, Command::Bury { id: 1, pri: 0, reason: None }, None);
    assert_eq!((s.groups["g"].pending, s.groups["g"].buried), (1, 1));

    let resp = s.handle_command(c, put(0), Some(b"x".to_vec()));
    assert_eq!(resp, Response::InsertedDup(1, "KICKED", None));
    assert_eq!((s.groups["g"].pending, s.groups["g"].buried), (1, 0));
    assert_eq!(s.jobs[&after].state, JobState::Delayed);

    s.handle_command(c, Command::ReserveJob { id: 1 }, None);
    s.handle_command(c, Command::Delete { id: 1 }, None);
    assert_eq!(s.jobs[&after].state, JobState::Ready);
}

// --- A duplicate put joins its group (#68) ---

/// Send a command as a client would write it, a put with the body `x`.
fn say(s: &mut ServerState, c: u64, line: &str) -> Response {
    let body = line.starts_with("put ").then(|| b"x".to_vec());
    let cmd = protocol::parse_line(line.as_bytes()).unwrap_or_else(|r| panic!("{line}: {r:?}"));
    s.handle_command(c, cmd, body)
}

/// [`say`], for a reply with a body.
fn ask(s: &mut ServerState, c: u64, line: &str) -> String {
    match say(s, c, line) {
        Response::Ok(data) => String::from_utf8(data).unwrap(),
        other => panic!("{line}: {other:?}"),
    }
}

fn put_new(s: &mut ServerState, c: u64, line: &str) -> u64 {
    match say(s, c, line) {
        Response::Inserted(id) => id,
        other => panic!("{line}: {other:?}"),
    }
}

/// A group's (pending, buried) jobs, (0, 0) if it has no record.
fn group_counts(s: &ServerState, group: &str) -> (u64, u64) {
    s.groups
        .get(group)
        .map_or((0, 0), |g| (g.pending, g.buried))
}

fn groups_of(s: &ServerState, id: u64) -> Vec<&str> {
    s.jobs[&id].groups().collect()
}

/// Every group's counts are what its jobs say, and the memory in use what
/// the jobs, cooldowns, keys and groups cost.
pub(super) fn assert_groups_agree(s: &ServerState) {
    let mut want: BTreeMap<&str, (u64, u64)> = BTreeMap::new();
    for job in s.jobs.values() {
        for group in job.groups() {
            let counts = want.entry(group).or_default();
            counts.0 += 1;
            counts.1 += (job.state == JobState::Buried) as u64;
        }
    }
    let got: BTreeMap<&str, (u64, u64)> = (s.groups.iter())
        .filter(|(_, g)| !g.is_complete())
        .map(|(name, g)| (name.as_str(), (g.pending, g.buried)))
        .collect();
    assert_eq!(got, want);

    let jobs: u64 = s
        .jobs
        .values()
        .map(|j| ServerState::job_memory_cost(j))
        .sum();
    let cooldowns: u64 = (s.tubes.values())
        .flat_map(|t| t.idempotency_cooldowns.keys())
        .map(|key| memory::cooldown(key))
        .sum();
    assert_eq!(s.total_job_bytes, jobs + cooldowns);
    let links: usize = s.group_waiters.values().map(HashSet::len).sum();
    assert_eq!(s.group_links, links);
    let cons: u64 = s.cons.iter().map(|(k, _)| crate::con::key_memory(k)).sum();
    assert_eq!(s.cons.memory(), cons);
    let rates: u64 = s.rates.iter().map(|(k, _)| crate::rate::key_memory(k)).sum();
    assert_eq!(s.rates.memory(), rates);
    assert_keys_agree(s, "");
}

/// Each `con:` and `rate:` key counts its jobs, whatever their state, and has
/// an entry, and so is charged for, only while it has one or a setting.
fn assert_keys_agree(s: &ServerState, when: impl std::fmt::Display) {
    let mut cons: BTreeMap<&str, u32> = BTreeMap::new();
    let mut rates: BTreeMap<&str, u32> = BTreeMap::new();
    for job in s.jobs.values() {
        if let Some((key, _)) = job.concurrency_key() {
            *cons.entry(key).or_default() += 1;
        }
        if let Some(key) = job.rate_key() {
            *rates.entry(key).or_default() += 1;
        }
    }
    let kept: BTreeMap<&str, u32> = (s.cons.iter())
        .filter(|(_, k)| k.jobs > 0 || !k.has_settings())
        .map(|(key, k)| (key.as_str(), k.jobs))
        .collect();
    assert_eq!(kept, cons, "{when}: con jobs");
    let kept: BTreeMap<&str, u32> = (s.rates.iter())
        .filter(|(_, k)| k.jobs > 0 || k.interval.is_none())
        .map(|(key, k)| (key.as_str(), k.jobs))
        .collect();
    assert_eq!(kept, rates, "{when}: rate jobs");
}

/// A delayed or buried job's keys are charged for from the put, as they take
/// room once it's ready, and nothing can be refused then.
#[test]
fn jobs_becoming_ready_dont_take_a_full_server_over_its_limit() {
    for bury in [false, true] {
        let mut s = make_state();
        let limit = 100_000;
        s.max_job_bytes = Some(limit);
        let c = register(&mut s);
        let delay = if bury { 0 } else { 3600 };
        let mut ids = Vec::new();
        loop {
            let line = format!("put 0 {delay} 60 1 con:own-{0} rate:own-{0}", ids.len());
            match say(&mut s, c, &line) {
                Response::Inserted(id) => ids.push(id),
                Response::OutOfMemory => break,
                other => panic!("{other:?}"),
            }
            if bury {
                let id = *ids.last().unwrap();
                say(&mut s, c, &format!("reserve-job {id}"));
                assert_eq!(say(&mut s, c, &format!("bury {id} 0")), Response::Buried);
            }
        }
        let full = s.memory_in_use();
        assert!(ids.len() > 20 && full <= limit, "{} jobs, {full}", ids.len());
        // There's nothing to say of a key whose jobs can't run yet, as before.
        let known = |s: &mut ServerState| {
            ["stats-con own-0", "stats-rate own-0"]
                .map(|line| say(s, c, line) != Response::NotFound)
        };
        assert_eq!(known(&mut s), [false, false]);

        say(&mut s, c, "kick 1000");
        assert_eq!(s.ready_ct as usize, ids.len());
        assert_eq!(s.memory_in_use(), full);
        assert_eq!(known(&mut s), [true, true]);
        assert_groups_agree(&s);
        for id in ids {
            say(&mut s, c, &format!("delete {id}"));
        }
        assert_eq!(s.memory_in_use(), 0);
        assert!(s.cons.is_empty());
    }
}

#[test]
fn a_duplicate_put_adds_its_group_to_the_job() {
    // Batch 2 asked for the cover batch 1 had queued, and was told it was
    // there. Its group was dropped, so its aft: job ran before the cover
    // was done.
    let mut s = make_state();
    let c = register(&mut s);
    let cover = put_new(&mut s, c, "put 5 0 60 1 idp:cover-9 grp:batch-1");
    let one = put_new(&mut s, c, "put 9 0 60 1 aft:batch-1");
    assert_eq!(
        say(&mut s, c, "put 5 0 60 1 idp:cover-9 grp:batch-2"),
        Response::InsertedDup(cover, "READY", None)
    );
    let two = put_new(&mut s, c, "put 9 0 60 1 aft:batch-2");
    assert_eq!(groups_of(&s, cover), ["batch-1", "batch-2"]);
    assert_eq!(s.jobs[&one].state, JobState::Delayed);
    assert_eq!(s.jobs[&two].state, JobState::Delayed);
    assert_groups_agree(&s);

    assert_eq!(reserve_now(&mut s, c), Some(cover));
    assert_eq!(reserve_now(&mut s, c), None, "both wait for the cover");
    say(&mut s, c, &format!("delete {cover}"));
    assert_eq!(s.jobs[&one].state, JobState::Ready);
    assert_eq!(s.jobs[&two].state, JobState::Ready);
    assert!(s.groups.is_empty(), "{:?}", s.groups);
    assert_groups_agree(&s);
}

#[test]
fn a_job_put_with_no_group_joins_its_first() {
    let mut s = make_state();
    let c = register(&mut s);
    let id = put_new(&mut s, c, "put 5 0 60 1 idp:k");
    say(&mut s, c, "put 5 0 60 1 idp:k grp:g");
    assert_eq!(groups_of(&s, id), ["g"]);
    assert_eq!(s.jobs[&id].group().map(String::as_str), Some("g"));
    let after = put_new(&mut s, c, "put 9 0 60 1 aft:g");
    assert_eq!(s.jobs[&after].state, JobState::Delayed);
    assert_groups_agree(&s);
}

#[test]
fn a_job_is_joined_whatever_its_state() {
    let mut s = make_state();
    let c = register(&mut s);
    let dup = |id, state| Response::InsertedDup(id, state, None);

    let delayed = put_new(&mut s, c, "put 5 60 60 1 idp:d grp:g1");
    assert_eq!(
        say(&mut s, c, "put 5 0 60 1 idp:d grp:g2"),
        dup(delayed, "DELAYED")
    );

    let reserved = put_new(&mut s, c, "put 5 0 60 1 idp:r grp:g1");
    say(&mut s, c, &format!("reserve-job {reserved}"));
    assert_eq!(
        say(&mut s, c, "put 5 0 60 1 idp:r grp:g2"),
        dup(reserved, "RESERVED")
    );

    // A buried one is kicked too.
    let buried = put_new(&mut s, c, "put 5 0 60 1 idp:b grp:g1");
    say(&mut s, c, &format!("reserve-job {buried}"));
    say(&mut s, c, &format!("bury {buried} 5"));
    assert_eq!(
        say(&mut s, c, "put 5 0 60 1 idp:b grp:g2"),
        dup(buried, "KICKED")
    );
    assert_groups_agree(&s);

    // And one still running has its group waited for.
    let after = put_new(&mut s, c, "put 9 0 60 1 aft:g2");
    for id in [delayed, buried, reserved] {
        assert_eq!(groups_of(&s, id), ["g1", "g2"]);
        assert_eq!(s.jobs[&after].state, JobState::Delayed);
        say(&mut s, c, &format!("delete {id}"));
        assert_groups_agree(&s);
    }
    assert_eq!(s.jobs[&after].state, JobState::Ready);
}

#[test]
fn a_job_given_a_puts_body_is_waited_for_by_both_groups() {
    // Its own can't be read (#66). Had the put added a job of its own and
    // deleted this one, g1 would have been done without its work.
    let mut s = make_state();
    let c = register(&mut s);
    let id = put_new(&mut s, c, "put 5 0 60 1 idp:k grp:g1");
    say(&mut s, c, &format!("reserve-job {id}"));
    say(&mut s, c, &format!("bury {id} 5 reason=unreadable-body"));
    let mut job = s.take_job(id).unwrap();
    job.body = BodyRef::External(crate::job::BodyId(7), None);
    s.insert_job(id, job);
    assert_eq!(
        say(&mut s, c, "put 5 0 60 1 idp:k grp:g2"),
        Response::InsertedDup(id, "KICKED", None)
    );
    assert_groups_agree(&s);
    let after = ["g1", "g2"].map(|g| put_new(&mut s, c, &format!("put 9 0 60 1 aft:{g}")));
    for id in after {
        assert_eq!(s.jobs[&id].state, JobState::Delayed);
    }
    assert_eq!(reserve_now(&mut s, c), Some(id));
    say(&mut s, c, &format!("delete {id}"));
    for id in after {
        assert_eq!(s.jobs[&id].state, JobState::Ready);
    }
    assert_groups_agree(&s);
}

#[test]
fn a_retry_in_the_same_group_changes_nothing() {
    let mut s = make_state();
    let c = register(&mut s);
    let id = put_new(&mut s, c, "put 5 0 60 1 idp:k grp:g1");
    for _ in 0..3 {
        say(&mut s, c, "put 5 0 60 1 idp:k grp:g1");
        say(&mut s, c, "put 5 0 60 1 idp:k grp:g2");
        say(&mut s, c, "put 5 0 60 1 idp:k");
    }
    assert_eq!(groups_of(&s, id), ["g1", "g2"]);
    assert_eq!(group_counts(&s, "g1"), (1, 0));
    assert_eq!(group_counts(&s, "g2"), (1, 0));
    assert_groups_agree(&s);
}

#[test]
fn a_duplicate_of_a_finished_job_leaves_no_group() {
    // In its cooldown the work is done, so there's nothing to wait for.
    let mut s = make_state();
    let c = register(&mut s);
    let id = put_new(&mut s, c, "put 5 0 60 1 idp:k:60 grp:g1");
    say(&mut s, c, &format!("delete {id}"));
    assert_eq!(
        say(&mut s, c, "put 5 0 60 1 idp:k:60 grp:g2"),
        Response::InsertedDup(id, "DELETED", None)
    );
    assert!(s.groups.is_empty());
    let after = put_new(&mut s, c, "put 9 0 60 1 aft:g2");
    assert_eq!(s.jobs[&after].state, JobState::Ready);
}

/// What a refused put mustn't change.
fn job_and_groups(s: &ServerState, id: u64) -> String {
    let j = &s.jobs[&id];
    let groups: BTreeMap<_, _> = (s.groups.iter())
        .map(|(name, g)| (name, (g.pending, g.buried, &g.waiting_jobs)))
        .collect();
    format!(
        "{:?} {} {:?} {:?} {groups:?}",
        j.state, j.priority, j.deadline_at, j.ext
    )
}

#[test]
fn a_join_that_would_close_a_cycle_is_refused_and_changes_nothing() {
    let mut s = make_state();
    let c = register(&mut s);
    // y's job waits on x, so x's can't wait on y.
    put_new(&mut s, c, "put 5 0 60 1 grp:x");
    let held = put_new(&mut s, c, "put 5 0 60 1 idp:h grp:y aft:x");
    let before = job_and_groups(&s, held);
    for line in ["put 1 0 60 1 idp:h grp:x", "put 1 60 60 1 idp:h grp:x"] {
        assert_eq!(say(&mut s, c, line), Response::Cycle, "{line}");
        assert_eq!(job_and_groups(&s, held), before, "{line}");
    }
    // Through another group too.
    put_new(&mut s, c, "put 5 60 60 1 grp:x aft:w");
    assert_eq!(say(&mut s, c, "put 1 0 60 1 idp:h grp:w"), Response::Cycle);

    // A group joined later is part of the search: z's job waits on x now.
    say(&mut s, c, "put 5 0 60 1 idp:h grp:z");
    assert_eq!(say(&mut s, c, "put 5 60 60 1 grp:x aft:z"), Response::Cycle);
    assert_groups_agree(&s);
}

/// A job its group has let go can't be held by it again, so it can join a
/// group that one waits on. Here it was buried without being reserved, as its
/// body couldn't be read, and the put that kicks it has a delay.
#[test]
fn a_released_aft_job_that_is_kicked_with_a_delay_can_join_what_its_group_waits_on() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = reopen(dir.path());
    let c = register(&mut s);
    // Group a has no jobs yet, so this one is ready at once.
    let id = put_new(&mut s, c, "put 5 0 60 1 idp:k grp:b aft:a");
    let body = s.jobs[&id].body.clone();
    poison_body(&mut s, id);
    assert_eq!(
        say(&mut s, c, "reserve-with-timeout 0"),
        Response::InternalError
    );
    assert_eq!(
        (s.jobs[&id].state, s.jobs[&id].reserve_ct),
        (JobState::Buried, 0)
    );
    set_body(&mut s, id, body);

    let in_w = put_new(&mut s, c, "put 5 0 60 1 grp:w");
    let in_a = put_new(&mut s, c, "put 5 0 60 1 grp:a aft:w");
    assert_eq!(
        say(&mut s, c, "put 5 60 60 1 idp:k grp:w"),
        Response::InsertedDup(id, "KICKED", None)
    );
    assert_groups_agree(&s);

    drop(s);
    let mut s = reopen(dir.path());
    assert_groups_agree(&s);
    let c = register(&mut s);
    make_ready(&mut s, id);
    for id in [in_w, id, in_a] {
        assert_eq!(s.jobs[&id].state, JobState::Ready, "job {id} is held");
        say(&mut s, c, &format!("delete {id}"));
    }
}

#[test]
fn a_job_its_group_has_let_go_can_join_that_group() {
    // It was held by x, and no longer is, so nothing can wait for ever.
    let mut s = make_state();
    let c = register(&mut s);
    let first = put_new(&mut s, c, "put 5 0 60 1 grp:x");
    let id = put_new(&mut s, c, "put 5 0 60 1 idp:k grp:y aft:x");
    say(&mut s, c, &format!("delete {first}"));
    assert_eq!(s.jobs[&id].state, JobState::Ready);
    assert_eq!(
        say(&mut s, c, "put 5 0 60 1 idp:k grp:x"),
        Response::InsertedDup(id, "READY", None)
    );
    assert_eq!(groups_of(&s, id), ["y", "x"]);
}

#[test]
fn a_refused_join_leaves_a_buried_job_buried() {
    let mut s = make_state();
    let c = register(&mut s);
    let id = put_new(&mut s, c, "put 5 0 60 1 idp:k grp:g0");
    for i in 1..MAX_JOB_GROUPS {
        say(&mut s, c, &format!("put 5 0 60 1 idp:k grp:g{i}"));
    }
    assert_eq!(groups_of(&s, id).len(), MAX_JOB_GROUPS);
    say(&mut s, c, &format!("reserve-job {id}"));
    say(&mut s, c, &format!("bury {id} 5"));
    assert_groups_agree(&s);

    let before = job_and_groups(&s, id);
    assert_eq!(
        say(&mut s, c, "put 1 0 60 1 idp:k grp:more"),
        Response::OutOfMemory
    );
    assert_eq!(job_and_groups(&s, id), before);
    assert!(!s.groups.contains_key("more"));

    // A retry asks for nothing new, so it isn't refused.
    assert_eq!(
        say(&mut s, c, "put 5 0 60 1 idp:k grp:g7"),
        Response::InsertedDup(id, "KICKED", None)
    );
    assert_groups_agree(&s);
    say(&mut s, c, &format!("delete {id}"));
    assert!(s.groups.is_empty());
    assert_groups_agree(&s);
}

#[test]
fn the_groups_a_job_joins_count_towards_the_memory_limit() {
    let mut s = make_state();
    let c = register(&mut s);
    let id = put_new(&mut s, c, "put 5 0 60 1 idp:k grp:g0");
    // Room for three more, and part of a fourth.
    let name = |i: usize| format!("{i:0>200}");
    let each = memory::joining(&name(0)) + GroupState::MEMORY;
    s.max_job_bytes = Some(s.memory_in_use() + 3 * each + each / 2);
    let replies: Vec<Response> = (0..6)
        .map(|i| say(&mut s, c, &format!("put 5 0 60 1 idp:k grp:{}", name(i))))
        .take_while(|resp| *resp != Response::OutOfMemory)
        .collect();
    let joined = replies.len();
    assert_eq!(joined, 3);
    assert!(s.memory_in_use() <= s.max_job_bytes.unwrap());
    assert_eq!(s.stats.refused_memory_ct, 1);
    assert_groups_agree(&s);
    let dup = Response::InsertedDup(id, "READY", None);
    assert_eq!(
        say(&mut s, c, &format!("put 5 0 60 1 idp:k grp:{}", name(0))),
        dup
    );
    say(&mut s, c, &format!("delete {id}"));
    assert_eq!(s.jobs_memory(), 0);
}

#[test]
fn every_way_a_job_changes_counts_in_each_of_its_groups() {
    let mut s = make_state();
    let c = register(&mut s);
    // Each line finds job {} reserved and leaves it out of its groups, or
    // kicked or reserved again after a bury.
    let ends: [&[&str]; 9] = [
        &["delete {}"],
        &["release {} 5 0", "delete {}"],
        &["release {} 5 60", "kick-job {}", "delete {}"],
        &["bury {} 5", "delete {}"],
        &["bury {} 5", "kick 1", "delete {}"],
        &["bury {} 5", "kick-job {}", "flush-tube default"],
        &["bury {} 5", "kick-buried default 9", "delete {}"],
        &["bury {} 5", "reserve-job {}", "delete {}"],
        &["bury {} 5", "flush-buried default"],
    ];
    for end in ends {
        let id = put_new(&mut s, c, "put 5 0 60 1 idp:k grp:g1");
        say(&mut s, c, "put 5 0 60 1 idp:k grp:g2");
        say(&mut s, c, "put 5 0 60 1 idp:k grp:g3");
        // In a tube of its own, as `flush-tube` clears the other.
        say(&mut s, c, "use after");
        let waiting =
            ["g1", "g2", "g3"].map(|g| put_new(&mut s, c, &format!("put 5 0 60 1 aft:{g}")));
        say(&mut s, c, "use default");
        say(&mut s, c, &format!("reserve-job {id}"));
        for line in end {
            let line = line.replace("{}", &id.to_string());
            for id in waiting {
                assert_eq!(
                    s.jobs[&id].state,
                    JobState::Delayed,
                    "before {line} of {end:?}"
                );
            }
            say(&mut s, c, &line);
            assert_groups_agree(&s);
        }
        assert!(!s.jobs.contains_key(&id), "{end:?}");
        assert!(s.groups.is_empty(), "{end:?} left {:?}", s.groups);
        for id in waiting {
            assert_eq!(s.jobs[&id].state, JobState::Ready, "after {end:?}");
            say(&mut s, c, &format!("delete {id}"));
        }
    }
}

#[test]
fn a_batchs_duplicates_join_its_group() {
    // The whole of a list's update in one batch: its fetches, one of them
    // another list's already, and then itself after them.
    let mut s = make_state();
    let c = register(&mut s);
    let shared = put_new(&mut s, c, "put 5 0 60 1 idp:b1 grp:list-a");
    let jobs = vec![
        batch_job(5, b"x", tagged(Some("b1"), Some("list-b"), None)),
        batch_job(5, b"x", tagged(Some("b2"), Some("list-b"), None)),
        batch_job(9, b"x", tagged(None, None, Some("list-b"))),
    ];
    let resp = s.handle_command(c, put_batch(jobs), None);
    let (fetch, update) = (shared + 1, shared + 2);
    assert_eq!(
        resp,
        Response::InsertedBatch(vec![
            Response::InsertedDup(shared, "READY", None),
            Response::Inserted(fetch),
            Response::Inserted(update),
        ])
    );
    say(&mut s, c, &format!("delete {fetch}"));
    assert_eq!(
        s.jobs[&update].state,
        JobState::Delayed,
        "the shared fetch isn't done"
    );
    say(&mut s, c, &format!("delete {shared}"));
    assert_eq!(s.jobs[&update].state, JobState::Ready);
}

#[test]
fn a_refused_join_stops_the_batch_before_the_job_that_waits_for_it() {
    let mut s = make_state();
    let c = register(&mut s);
    put_new(&mut s, c, "put 5 0 60 1 grp:x");
    put_new(&mut s, c, "put 5 0 60 1 idp:h grp:y aft:x");
    let jobs = vec![
        batch_job(5, b"x", tagged(Some("h"), Some("x"), None)),
        batch_job(5, b"x", tagged(None, None, Some("x"))),
    ];
    assert_eq!(
        s.handle_command(c, put_batch(jobs), None),
        Response::InsertedBatch(vec![Response::Cycle])
    );
}

#[test]
fn the_stats_show_every_group_a_job_is_in() {
    let mut s = make_state();
    let c = register(&mut s);
    say(&mut s, c, "reserve-meta on");
    let id = put_new(&mut s, c, "put 5 0 60 1 idp:k grp:g1");
    let has = |yaml: &str, line: &str| {
        assert!(yaml.lines().any(|l| l == line), "no {line:?} in:\n{yaml}");
    };
    let yaml = ask(&mut s, c, &format!("stats-job {id}"));
    has(&yaml, "group: \"g1\"");
    has(&yaml, "groups: \"g1\"");
    has(&yaml, "group-count: 1");

    say(&mut s, c, "put 5 0 60 1 idp:k grp:g2");
    let yaml = ask(&mut s, c, &format!("stats-job {id}"));
    has(&yaml, "group: \"g1\"");
    has(&yaml, "groups: \"g1,g2\"");
    has(&yaml, "group-count: 2");
    for group in ["g1", "g2"] {
        has(&ask(&mut s, c, &format!("stats-group {group}")), "ready: 1");
    }

    let Response::Reserved {
        meta: Some(meta), ..
    } = say(&mut s, c, "reserve-with-timeout 0")
    else {
        panic!("not reserved")
    };
    let fields: Vec<&str> = meta.split(' ').collect();
    assert!(fields.contains(&"group=g1"), "{meta}");
    assert!(fields.contains(&"group-count=2"), "{meta}");

    // One in a single group says no more than it did.
    put_new(&mut s, c, "put 5 0 60 1 grp:g3");
    let Response::Reserved {
        meta: Some(meta), ..
    } = say(&mut s, c, "reserve-with-timeout 0")
    else {
        panic!("not reserved")
    };
    assert!(
        meta.contains(" group=g3") && !meta.contains("group-count"),
        "{meta}"
    );
    let none = put_new(&mut s, c, "put 5 0 60 1");
    let yaml = ask(&mut s, c, &format!("stats-job {none}"));
    has(&yaml, "groups: \"\"");
    has(&yaml, "group-count: 0");
}

#[test]
fn the_groups_a_job_joined_survive_a_restart_and_a_compaction() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = reopen(dir.path());
    let c = register(&mut s);
    let ready = put_new(&mut s, c, "put 5 0 60 1 idp:a grp:g1");
    let delayed = put_new(&mut s, c, "put 5 600 60 1 idp:b grp:g1");
    let kicked = put_new(&mut s, c, "put 5 0 60 1 idp:c");
    say(&mut s, c, &format!("reserve-job {kicked}"));
    say(&mut s, c, &format!("bury {kicked} 5"));
    for key in ["a", "b", "c"] {
        for group in ["g1", "g2", "g3"] {
            say(&mut s, c, &format!("put 4 0 60 1 idp:{key} grp:{group}"));
        }
    }
    let after = put_new(&mut s, c, "put 9 0 60 1 aft:g3");
    assert!(s.sync_wal());

    let check = |s: &ServerState, when: &str| {
        for (id, state) in [
            (ready, JobState::Ready),
            (delayed, JobState::Delayed),
            (kicked, JobState::Ready),
        ] {
            assert_eq!(groups_of(s, id), ["g1", "g2", "g3"], "{when}");
            assert_eq!(
                (s.jobs[&id].state, s.jobs[&id].priority),
                (state, 4),
                "{when}"
            );
        }
        assert_eq!(s.jobs[&after].state, JobState::Delayed, "{when}");
        assert_groups_agree(s);
    };
    check(&s, "before");
    drop(s);
    let mut s = reopen(dir.path());
    check(&s, "after a restart");

    // Compaction writes each job again, whole.
    for id in [ready, delayed, kicked] {
        s.wal_write_put(id);
    }
    assert!(s.sync_wal());
    drop(s);
    let mut s = reopen(dir.path());
    check(&s, "after a compaction and a restart");

    let c = register(&mut s);
    for id in [ready, delayed, kicked] {
        s.tick();
        assert_eq!(s.jobs[&after].state, JobState::Delayed);
        say(&mut s, c, &format!("delete {id}"));
    }
    s.tick();
    assert_eq!(s.jobs[&after].state, JobState::Ready);
}

#[test]
fn a_restart_doesnt_delay_a_held_job_again_for_its_duplicate() {
    for duplicate in [
        "put 5 0 60 1 idp:k grp:g2",
        // One that only raises the priority.
        "put 4 0 60 1 idp:k grp:g1",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let mut s = reopen(dir.path());
        let c = register(&mut s);
        let first = put_new(&mut s, c, "put 5 0 60 1 grp:x");
        let id = put_new(&mut s, c, "put 5 600 60 1 idp:k grp:g1 aft:x");
        make_ready(&mut s, id);
        assert_eq!(s.jobs[&id].deadline_at, None, "its group holds it");
        say(&mut s, c, duplicate);
        assert!(s.sync_wal());
        drop(s);

        let mut s = reopen(dir.path());
        let c = register(&mut s);
        s.tick();
        assert_eq!(s.jobs[&id].deadline_at, None, "{duplicate}");
        say(&mut s, c, &format!("delete {first}"));
        assert_eq!(s.jobs[&id].state, JobState::Ready, "{duplicate}");
    }
}

#[test]
fn only_a_duplicate_with_a_new_group_is_journalled() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = reopen(dir.path());
    let c = register(&mut s);
    let records = |s: &ServerState| s.wal.as_ref().unwrap().ops_written();
    let id = put_new(&mut s, c, "put 5 0 60 1 idp:k grp:g1");
    let before = records(&s);
    say(&mut s, c, "put 5 0 60 1 idp:k grp:g1");
    assert_eq!(records(&s), before, "a retry");
    say(&mut s, c, "put 5 0 60 1 idp:k grp:g2");
    assert_eq!(records(&s), before + 1, "a join");
    say(&mut s, c, "put 4 0 60 1 idp:k grp:g3");
    assert_eq!(records(&s), before + 2, "a join that raises the priority");
    say(&mut s, c, &format!("reserve-job {id}"));
    say(&mut s, c, &format!("bury {id} 5"));
    let before = records(&s);
    say(&mut s, c, "put 4 0 60 1 idp:k grp:g4");
    assert_eq!(records(&s), before + 1, "a join that kicks, in one record");
}

#[test]
fn a_join_whose_record_cant_be_written_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = reopen(dir.path());
    let c = register(&mut s);
    put_new(&mut s, c, "put 5 0 60 1 idp:k grp:g1");
    s.wal.as_mut().unwrap().inject_io_failure_after(0);
    assert_eq!(
        say(&mut s, c, "put 5 0 60 1 idp:k grp:g2"),
        Response::InternalError
    );
    assert!(s.wal_failed);
    // And so is one after that. A plain retry is answered as it was.
    assert_eq!(
        say(&mut s, c, "put 5 0 60 1 idp:k grp:g3"),
        Response::InternalError
    );
    assert_eq!(
        say(&mut s, c, "put 5 0 60 1 idp:k grp:g1"),
        Response::InsertedDup(1, "READY", None)
    );
}

#[test]
fn a_buried_job_kicked_and_finished_starts_a_cooldown() {
    // Only giving up on a failure skips the cooldown. A job kicked back
    // and run to completion is deleted while reserved, as any other.
    let mut s = make_state();
    let c = register(&mut s);
    let id = bury_idp(&mut s, c, "k");
    s.handle_command(c, Command::KickJob { id }, None);
    s.handle_command(c, Command::ReserveJob { id }, None);
    let resp = s.handle_command(c, Command::Delete { id }, None);
    assert_eq!(resp, Response::Deleted);
    assert_eq!(
        put_idp(&mut s, c, "k", 3600),
        Response::InsertedDup(id, "DELETED", None)
    );
}

/// Each tube's `idp:` keys name the newest of the jobs that hold them, with
/// the others behind it, whatever order they came in.
pub(super) fn assert_idp_keys_name_their_jobs(s: &ServerState) {
    for (name, tube) in &s.tubes {
        let mut holders: HashMap<String, BTreeSet<u64>> = HashMap::new();
        for job in s.jobs.values().filter(|j| *j.tube_name == **name) {
            if let Some(key) = job.held_idp_key() {
                holders.entry(key.into()).or_default().insert(job.id);
            }
        }
        let newest = holders
            .iter_mut()
            .map(|(k, ids)| (k.clone(), ids.pop_last().unwrap()));
        assert_eq!(tube.idempotency_keys, newest.collect(), "{name}");
        holders.retain(|_, ids| !ids.is_empty());
        assert_eq!(tube.idempotency_behind, holders, "{name}");
    }
}

#[test]
fn idp_keys_name_their_jobs_under_random_ops() {
    const HOLDS: [HeldUntil; 3] = [
        HeldUntil::Reserved,
        HeldUntil::Reserved,
        HeldUntil::Deleted(0),
    ];
    let mut s = make_state();
    let mut conns: Vec<u64> = (0..3).map(|_| register(&mut s)).collect();
    let mut seed = 42u64;
    let mut rand = |n: u64| {
        seed = seed
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (seed >> 33) % n
    };
    let (mut queued, mut dropped, mut most_behind) = (0, 0, 0);
    for step in 0..10_000 {
        let which = rand(3) as usize;
        let c = conns[which];
        let live: Vec<u64> = s.jobs.keys().copied().collect();
        let id = live
            .get(rand(live.len().max(1) as u64) as usize)
            .copied()
            .unwrap_or(1);
        let delay = if rand(3) == 0 { 60 } else { 0 };
        let cmd = match rand(17) {
            0..=5 => {
                let key = format!("k{}", rand(4));
                let held = s.tubes["default"].idempotency_keys.contains_key(&key);
                let to_run = s
                    .jobs
                    .values()
                    .any(|j| j.held_idp_key() == Some(&key) && j.state != JobState::Buried);
                let ext = JobExt {
                    idempotency_key: Some((key, HOLDS[rand(3) as usize])),
                    ..Default::default()
                };
                let put = Command::Put {
                    pri: 0,
                    delay,
                    ttr: 60,
                    bytes: 1,
                    tube: None,
                    ext,
                };
                let resp = s.handle_command(c, put, Some(b"x".to_vec()));
                // A put adds a job only when none is waiting with its key.
                assert_eq!(
                    matches!(resp, Response::InsertedDup(..)),
                    held,
                    "step {step}"
                );
                // And it kicks a buried one only when no other is to run.
                let kicked = matches!(resp, Response::InsertedDup(_, KICKED, _));
                assert_eq!(kicked, held && !to_run, "step {step}");
                *if held { &mut dropped } else { &mut queued } += 1;
                assert_idp_keys_name_their_jobs(&s);
                continue;
            }
            6 | 7 => Command::ReserveWithTimeout { timeout: 0 },
            8 | 9 => Command::ReserveJob { id },
            10 => Command::Release { id, pri: 0, delay },
            11 => Command::Bury {
                id,
                pri: 0,
                reason: None,
            },
            12 => Command::KickJob { id },
            13 => Command::Delete { id },
            14 if rand(10) == 0 => {
                s.unregister_conn(c);
                conns[which] = register(&mut s);
                Command::Stats
            }
            15 if rand(20) == 0 => Command::FlushBuried {
                tube: "default".into(),
            },
            15 if rand(100) == 0 => Command::FlushTube {
                tube: "default".into(),
            },
            _ => {
                if s.jobs
                    .get(&id)
                    .is_some_and(|j| j.state != JobState::Reserved)
                {
                    lose(&mut s, id, StateChangeReason::Timeout);
                }
                Command::Stats
            }
        };
        s.handle_command(c, cmd, None);
        assert_idp_keys_name_their_jobs(&s);
        let behind = s.tubes["default"]
            .idempotency_behind
            .values()
            .map(|ids| ids.len());
        most_behind = most_behind.max(behind.max().unwrap_or(0));
    }
    assert!(
        queued > 200 && dropped > 200,
        "{queued} queued, {dropped} dropped"
    );
    assert!(most_behind > 1, "never more than {most_behind} behind");
}

/// A put of `idp:k:until-reserved`.
fn put_until_reserved(s: &mut ServerState, c: u64) -> Response {
    let ext = JobExt {
        idempotency_key: Some(("k".into(), HeldUntil::Reserved)),
        ..Default::default()
    };
    let put = Command::Put {
        pri: 0,
        delay: 0,
        ttr: 60,
        bytes: 1,
        tube: None,
        ext,
    };
    s.handle_command(c, put, Some(b"x".to_vec()))
}

#[test]
fn a_put_kicks_an_older_buried_job_if_the_newest_has_no_body() {
    let mut s = make_state();
    let c = register(&mut s);
    assert_eq!(put_until_reserved(&mut s, c), Response::Inserted(1));
    assert_eq!(reserve_now(&mut s, c), Some(1));
    assert_eq!(put_until_reserved(&mut s, c), Response::Inserted(2));
    poison_body(&mut s, 2);
    let reserve = Command::ReserveWithTimeout { timeout: 0 };
    assert_eq!(s.handle_command(c, reserve, None), Response::InternalError);
    let bury = Command::Bury {
        id: 1,
        pri: 0,
        reason: None,
    };
    assert_eq!(s.handle_command(c, bury, None), Response::Buried);
    // It has a body, so it needn't take the put's, as the newest would.
    let kicked = |id| Response::InsertedDup(id, "KICKED", None);
    assert_eq!(put_until_reserved(&mut s, c), kicked(1));
    assert_eq!(s.jobs[&2].state, JobState::Buried);
    s.handle_command(c, Command::Delete { id: 1 }, None);
    assert_eq!(put_until_reserved(&mut s, c), kicked(2));
}

#[test]
fn a_restart_gives_a_key_to_the_newer_of_two_waiting_jobs() {
    // Job 1's reserve ends with its worker's connection, so both are waiting
    // after a restart, as they would be had it been released.
    let dir = tempfile::tempdir().unwrap();
    let mut s = make_wal_state(dir.path(), Duration::ZERO);
    let c = register(&mut s);
    assert_eq!(put_until_reserved(&mut s, c), Response::Inserted(1));
    assert_eq!(reserve_now(&mut s, c), Some(1));
    assert_eq!(put_until_reserved(&mut s, c), Response::Inserted(2));
    s.wal.as_mut().unwrap().sync().unwrap();
    drop(s);

    let mut s = reopen(dir.path());
    assert_idp_keys_name_their_jobs(&s);
    let c = register(&mut s);
    let dup = |id| Response::InsertedDup(id, "READY", None);
    assert_eq!(put_until_reserved(&mut s, c), dup(2));
    s.handle_command(c, Command::ReserveJob { id: 2 }, None);
    assert_eq!(put_until_reserved(&mut s, c), dup(1));
}

#[test]
fn a_job_kept_reserved_over_a_restart_has_still_let_go_of_its_key() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = make_wal_state(dir.path(), Duration::ZERO);
    let c = register(&mut s);
    let session = crate::protocol::parse_command("session s1").unwrap();
    s.handle_command(c, session, None);
    assert_eq!(put_until_reserved(&mut s, c), Response::Inserted(1));
    assert_eq!(reserve_now(&mut s, c), Some(1));
    s.wal.as_mut().unwrap().sync().unwrap();
    drop(s);

    let mut s = reopen(dir.path());
    assert_eq!(s.jobs[&1].state, JobState::Reserved);
    let c = register(&mut s);
    assert_eq!(put_until_reserved(&mut s, c), Response::Inserted(2));
}

#[test]
fn a_put_taken_back_gives_its_key_back() {
    // As for any other hold: the job is gone, so it can't keep the key.
    let mut s = make_state();
    let c = register(&mut s);
    assert_eq!(put_until_reserved(&mut s, c), Response::Inserted(1));
    s.unput(1);
    assert_idp_keys_name_their_jobs(&s);
    assert_eq!(put_until_reserved(&mut s, c), Response::Inserted(2));
}

#[test]
fn the_cooldown_index_matches_the_cooldowns_under_random_ops() {
    // Puts that start, dedup against or replace cooldowns, flushes, expiry
    // and ticks, across two tubes sharing keys. After every step the index
    // holds exactly the tubes' cooldowns, and the memory count matches.
    const TUBES: [&str; 2] = ["default", "other"];
    for seed in 1..=8u64 {
        let mut rng = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15);
        let mut next = move |n: u64| {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            rng % n
        };
        let mut s = make_state();
        let c = register(&mut s);
        for step in 0..1000 {
            let tube = TUBES[next(2) as usize];
            let key = format!("k{}", next(6));
            match next(10) {
                0..=4 => {
                    // A put with a running cooldown dedups; one whose cooldown
                    // has ended replaces it. Either way the job, if any, is
                    // deleted, starting a cooldown unless the ttl is 0.
                    s.handle_command(c, Command::Use { tube: tube.into() }, None);
                    let ttl = [0, 60, 3600][next(3) as usize];
                    let resp = s.handle_command(
                        c,
                        Command::Put {
                            pri: 0,
                            delay: 0,
                            ttr: 10,
                            bytes: 1,
                            tube: None,
                            ext: JobExt {
                                idempotency_key: Some((key, HeldUntil::Deleted(ttl))),
                                ..Default::default()
                            },
                        },
                        Some(b"x".to_vec()),
                    );
                    if let Response::Inserted(id) = resp {
                        s.handle_command(c, Command::ReserveJob { id }, None);
                        s.handle_command(c, Command::Delete { id }, None);
                    }
                }
                5..=6 => {
                    let cooldowns = s.tubes.get(tube).map(|t| &t.idempotency_cooldowns);
                    if cooldowns.is_some_and(|m| m.contains_key(key.as_str())) {
                        expire_cooldown(&mut s, tube, &key);
                    }
                }
                7..=8 => s.tick(),
                _ => {
                    s.handle_command(c, Command::FlushTube { tube: tube.into() }, None);
                }
            }
            assert_cooldown_index_matches(&s);
            assert_eq!(
                s.total_job_bytes,
                recompute_total_job_bytes(&s),
                "seed {seed} step {step}"
            );
        }
    }
}

#[test]
fn test_idempotency_dedup_returns_ready_state() {
    let mut s = make_state();
    let c = register(&mut s);

    let cmd = Command::Put {
        pri: 0,
        delay: 0,
        ttr: 10,
        bytes: 5,
        tube: None,
        ext: JobExt {
            idempotency_key: Some(("mykey".into(), HeldUntil::Deleted(0))),
            ..Default::default()
        },
    };
    let resp = s.handle_command(c, cmd.clone(), Some(b"hello".to_vec()));
    assert_eq!(resp, Response::Inserted(1));

    // Duplicate put returns InsertedDup with READY state
    let resp = s.handle_command(c, cmd, Some(b"world".to_vec()));
    assert!(matches!(resp, Response::InsertedDup(1, "READY", None)));
}

#[test]
fn test_idempotency_dedup_returns_reserved_state() {
    let mut s = make_state();
    let c = register(&mut s);

    let cmd = Command::Put {
        pri: 0,
        delay: 0,
        ttr: 60,
        bytes: 5,
        tube: None,
        ext: JobExt {
            idempotency_key: Some(("mykey".into(), HeldUntil::Deleted(0))),
            ..Default::default()
        },
    };
    s.handle_command(c, cmd.clone(), Some(b"hello".to_vec()));

    // Reserve the job
    s.handle_command(c, Command::Reserve, None);

    // Duplicate put returns InsertedDup with RESERVED state
    let resp = s.handle_command(c, cmd, Some(b"world".to_vec()));
    assert!(matches!(resp, Response::InsertedDup(1, "RESERVED", None)));
}

#[test]
fn test_idempotency_dedup_kicks_a_buried_job() {
    let mut s = make_state();
    let c = register(&mut s);

    let cmd = Command::Put {
        pri: 0,
        delay: 0,
        ttr: 60,
        bytes: 5,
        tube: None,
        ext: JobExt {
            idempotency_key: Some(("mykey".into(), HeldUntil::Deleted(0))),
            ..Default::default()
        },
    };
    s.handle_command(c, cmd.clone(), Some(b"hello".to_vec()));

    // Reserve and bury
    s.handle_command(c, Command::Reserve, None);
    s.handle_command(c, Command::Bury { id: 1, pri: 0, reason: None }, None);

    // Duplicate put kicks it, and says so
    let resp = s.handle_command(c, cmd, Some(b"world".to_vec()));
    assert_eq!(resp, Response::InsertedDup(1, "KICKED", None));
    assert_eq!(s.jobs[&1].state, JobState::Ready);
}

#[test]
fn test_idempotency_dedup_returns_delayed_state() {
    let mut s = make_state();
    let c = register(&mut s);

    let cmd = Command::Put {
        pri: 0,
        delay: 3600,
        ttr: 60,
        bytes: 5,
        tube: None,
        ext: JobExt {
            idempotency_key: Some(("mykey".into(), HeldUntil::Deleted(0))),
            ..Default::default()
        },
    };
    s.handle_command(c, cmd.clone(), Some(b"hello".to_vec()));

    // Duplicate put returns InsertedDup with DELAYED state
    let resp = s.handle_command(c, cmd, Some(b"world".to_vec()));
    assert!(matches!(resp, Response::InsertedDup(1, "DELAYED", None)));
}

#[test]
fn test_idempotency_cooldown_dedup_returns_deleted_state() {
    let mut s = make_state();
    let c = register(&mut s);

    let cmd = Command::Put {
        pri: 0,
        delay: 0,
        ttr: 10,
        bytes: 5,
        tube: None,
        ext: JobExt {
            idempotency_key: Some(("mykey".into(), HeldUntil::Deleted(60))),
            ..Default::default()
        },
    };
    s.handle_command(c, cmd, Some(b"hello".to_vec()));

    // Reserve and delete (starts cooldown)
    s.handle_command(c, Command::Reserve, None);
    s.handle_command(c, Command::Delete { id: 1 }, None);

    // Re-put during cooldown returns InsertedDup with DELETED state
    let cmd2 = Command::Put {
        pri: 0,
        delay: 0,
        ttr: 10,
        bytes: 5,
        tube: None,
        ext: JobExt {
            idempotency_key: Some(("mykey".into(), HeldUntil::Deleted(60))),
            ..Default::default()
        },
    };
    let resp = s.handle_command(c, cmd2, Some(b"world".to_vec()));
    assert!(matches!(resp, Response::InsertedDup(1, "DELETED", None)));
}

#[test]
fn test_idempotency_priority_upgrade_ready() {
    let mut s = make_state();
    let c = register(&mut s);

    // Put job at pri 100
    let cmd1 = Command::Put {
        pri: 100,
        delay: 0,
        ttr: 10,
        bytes: 5,
        tube: None,
        ext: JobExt {
            idempotency_key: Some(("mykey".into(), HeldUntil::Deleted(0))),
            ..Default::default()
        },
    };
    let resp = s.handle_command(c, cmd1, Some(b"hello".to_vec()));
    assert_eq!(resp, Response::Inserted(1));

    // Put another job at pri 75 (no IDP) to compare ordering
    let cmd2 = Command::Put {
        pri: 75,
        delay: 0,
        ttr: 10,
        bytes: 5,
        tube: None,
        ext: JobExt::default(),
    };
    let resp = s.handle_command(c, cmd2, Some(b"other".to_vec()));
    assert_eq!(resp, Response::Inserted(2));

    // Duplicate put at pri 50 — should upgrade
    let cmd3 = Command::Put {
        pri: 50,
        delay: 0,
        ttr: 10,
        bytes: 5,
        tube: None,
        ext: JobExt {
            idempotency_key: Some(("mykey".into(), HeldUntil::Deleted(0))),
            ..Default::default()
        },
    };
    let resp = s.handle_command(c, cmd3, Some(b"world".to_vec()));
    assert!(matches!(resp, Response::InsertedDup(1, "READY", Some(50))));

    // Verify job 1 (now pri 50) is reserved before job 2 (pri 75)
    let reserve = Command::ReserveWithTimeout { timeout: 0 };
    let resp = s.handle_command(c, reserve, None);
    match resp {
        Response::Reserved { id, .. } => assert_eq!(id, 1),
        other => panic!("expected Reserved, got {:?}", other),
    }
}

#[test]
fn test_idempotency_priority_upgrade_no_downgrade() {
    let mut s = make_state();
    let c = register(&mut s);

    // Put job at pri 50
    let cmd1 = Command::Put {
        pri: 50,
        delay: 0,
        ttr: 10,
        bytes: 5,
        tube: None,
        ext: JobExt {
            idempotency_key: Some(("mykey".into(), HeldUntil::Deleted(0))),
            ..Default::default()
        },
    };
    let resp = s.handle_command(c, cmd1, Some(b"hello".to_vec()));
    assert_eq!(resp, Response::Inserted(1));

    // Duplicate put at pri 100 — should NOT downgrade
    let cmd2 = Command::Put {
        pri: 100,
        delay: 0,
        ttr: 10,
        bytes: 5,
        tube: None,
        ext: JobExt {
            idempotency_key: Some(("mykey".into(), HeldUntil::Deleted(0))),
            ..Default::default()
        },
    };
    let resp = s.handle_command(c, cmd2, Some(b"world".to_vec()));
    assert!(matches!(resp, Response::InsertedDup(1, "READY", None)));

    // Verify job still has pri 50
    assert_eq!(s.jobs.get(&1).unwrap().priority, 50);
}

#[test]
fn test_idempotency_priority_upgrade_reserved() {
    let mut s = make_state();
    let c = register(&mut s);

    // Put and reserve a job at pri 100
    let cmd1 = Command::Put {
        pri: 100,
        delay: 0,
        ttr: 60,
        bytes: 5,
        tube: None,
        ext: JobExt {
            idempotency_key: Some(("mykey".into(), HeldUntil::Deleted(0))),
            ..Default::default()
        },
    };
    s.handle_command(c, cmd1, Some(b"hello".to_vec()));
    let reserve = Command::ReserveWithTimeout { timeout: 0 };
    s.handle_command(c, reserve, None);

    // Duplicate put at pri 30 — should upgrade even though reserved
    let cmd2 = Command::Put {
        pri: 30,
        delay: 0,
        ttr: 60,
        bytes: 5,
        tube: None,
        ext: JobExt {
            idempotency_key: Some(("mykey".into(), HeldUntil::Deleted(0))),
            ..Default::default()
        },
    };
    let resp = s.handle_command(c, cmd2, Some(b"world".to_vec()));
    assert!(matches!(
        resp,
        Response::InsertedDup(1, "RESERVED", Some(30))
    ));

    // Verify the job's priority was updated
    assert_eq!(s.jobs.get(&1).unwrap().priority, 30);
}

#[test]
fn test_idempotency_priority_upgrade_buried() {
    let mut s = make_state();
    let c = register(&mut s);

    // Put, reserve, and bury a job at pri 100
    let cmd1 = Command::Put {
        pri: 100,
        delay: 0,
        ttr: 60,
        bytes: 5,
        tube: None,
        ext: JobExt {
            idempotency_key: Some(("mykey".into(), HeldUntil::Deleted(0))),
            ..Default::default()
        },
    };
    s.handle_command(c, cmd1, Some(b"hello".to_vec()));
    let reserve = Command::ReserveWithTimeout { timeout: 0 };
    s.handle_command(c, reserve, None);
    let bury = Command::Bury { id: 1, pri: 100, reason: None };
    s.handle_command(c, bury, None);

    // Duplicate put at pri 20 — should upgrade buried job
    let cmd2 = Command::Put {
        pri: 20,
        delay: 0,
        ttr: 60,
        bytes: 5,
        tube: None,
        ext: JobExt {
            idempotency_key: Some(("mykey".into(), HeldUntil::Deleted(0))),
            ..Default::default()
        },
    };
    let resp = s.handle_command(c, cmd2, Some(b"world".to_vec()));
    assert_eq!(resp, Response::InsertedDup(1, "KICKED", Some(20)));
    assert_eq!(s.jobs.get(&1).unwrap().priority, 20);
    // It's ready at the new priority, and counted as urgent once.
    assert_eq!((s.stats.urgent_ct, s.tubes["default"].stat.urgent_ct), (1, 1));
}

#[test]
fn test_idempotency_priority_upgrade_delayed() {
    let mut s = make_state();
    let c = register(&mut s);

    // Put a delayed job at pri 100
    let cmd1 = Command::Put {
        pri: 100,
        delay: 3600,
        ttr: 10,
        bytes: 5,
        tube: None,
        ext: JobExt {
            idempotency_key: Some(("mykey".into(), HeldUntil::Deleted(0))),
            ..Default::default()
        },
    };
    let resp = s.handle_command(c, cmd1, Some(b"hello".to_vec()));
    assert_eq!(resp, Response::Inserted(1));

    // Duplicate put at pri 40 — should upgrade delayed job
    let cmd2 = Command::Put {
        pri: 40,
        delay: 0,
        ttr: 10,
        bytes: 5,
        tube: None,
        ext: JobExt {
            idempotency_key: Some(("mykey".into(), HeldUntil::Deleted(0))),
            ..Default::default()
        },
    };
    let resp = s.handle_command(c, cmd2, Some(b"world".to_vec()));
    assert!(matches!(
        resp,
        Response::InsertedDup(1, "DELAYED", Some(40))
    ));
    assert_eq!(s.jobs.get(&1).unwrap().priority, 40);
}

/// A priority upgrade on a delayed job journals its delay with the new
/// priority. It journalled the full delay, stamped at the upgrade, so a
/// restart started the countdown over from there.
#[test]
fn a_priority_upgrade_keeps_a_delayed_jobs_countdown_across_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = make_wal_state(dir.path(), Duration::from_millis(100));
    let c = register(&mut s);
    let put = |pri| Command::Put {
        pri,
        delay: 3600,
        ttr: 10,
        bytes: 1,
        tube: None,
        ext: JobExt {
            idempotency_key: Some(("k".into(), HeldUntil::Deleted(0))),
            ..Default::default()
        },
    };
    assert_eq!(
        s.handle_command(c, put(100), Some(b"a".to_vec())),
        Response::Inserted(1)
    );
    // Most of the hour has gone by.
    s.jobs.get_mut(&1).unwrap().deadline_at = Some(Instant::now() + Duration::from_secs(60));
    assert_eq!(
        s.handle_command(c, put(40), Some(b"a".to_vec())),
        Response::InsertedDup(1, "DELAYED", Some(40))
    );
    s.wal.as_mut().unwrap().sync().unwrap();
    drop(s);

    let mut wal = crate::wal::Wal::open(dir.path(), Default::default()).unwrap();
    let (jobs, ..) = wal.replay().unwrap();
    let job = &jobs[&1];
    assert_eq!(job.priority, 40);
    let left = job
        .deadline_at
        .unwrap()
        .saturating_duration_since(Instant::now());
    assert!(
        left <= Duration::from_secs(60),
        "the countdown started over: {left:?} left"
    );
}

#[test]
fn test_idempotency_priority_upgrade_urgent_stats() {
    let mut s = make_state();
    let c = register(&mut s);

    // Put job at pri 2000 (not urgent)
    let cmd1 = Command::Put {
        pri: 2000,
        delay: 0,
        ttr: 10,
        bytes: 5,
        tube: None,
        ext: JobExt {
            idempotency_key: Some(("mykey".into(), HeldUntil::Deleted(0))),
            ..Default::default()
        },
    };
    s.handle_command(c, cmd1, Some(b"hello".to_vec()));
    assert_eq!(s.stats.urgent_ct, 0);

    // Duplicate put at pri 500 (urgent, < 1024) — should update urgent count
    let cmd2 = Command::Put {
        pri: 500,
        delay: 0,
        ttr: 10,
        bytes: 5,
        tube: None,
        ext: JobExt {
            idempotency_key: Some(("mykey".into(), HeldUntil::Deleted(0))),
            ..Default::default()
        },
    };
    let resp = s.handle_command(c, cmd2, Some(b"world".to_vec()));
    assert!(matches!(resp, Response::InsertedDup(1, "READY", Some(500))));
    assert_eq!(s.stats.urgent_ct, 1);
}

#[test]
fn test_stats_group_not_found() {
    let s = make_state();
    let resp = s.cmd_stats_group("nonexistent");
    assert!(matches!(resp, Response::NotFound));
}

#[test]
fn test_stats_group_pending() {
    let mut s = make_state();
    let c = register(&mut s);

    let cmd = Command::Put {
        pri: 0,
        delay: 0,
        ttr: 10,
        bytes: 5,
        tube: None,
        ext: JobExt {
            group: Some("g1".into()),
            ..Default::default()
        },
    };
    s.handle_command(c, cmd, Some(b"hello".to_vec()));

    let resp = s.cmd_stats_group("g1");
    match resp {
        Response::Ok(data) => {
            let yaml = String::from_utf8(data).unwrap();
            assert!(yaml.contains("name: \"g1\""), "yaml: {}", yaml);
            assert!(yaml.contains("ready: 1"), "yaml: {}", yaml);
            assert!(yaml.contains("reserved: 0"), "yaml: {}", yaml);
            assert!(yaml.contains("delayed: 0"), "yaml: {}", yaml);
            assert!(yaml.contains("buried: 0"), "yaml: {}", yaml);
            assert!(yaml.contains("waiting-jobs: 0"), "yaml: {}", yaml);
        }
        _ => panic!("expected Ok, got {:?}", resp),
    }
}

fn put_tagged(s: &mut ServerState, c: u64, group: Option<&str>, after: Option<&str>) -> u64 {
    let resp = s.handle_command(
        c,
        Command::Put {
            pri: 0,
            delay: 0,
            ttr: 10,
            bytes: 1,
            tube: None,
            ext: JobExt {
                group: group.map(Into::into),
                after_group: after.map(Into::into),
                ..Default::default()
            },
        },
        Some(b"x".to_vec()),
    );
    let Response::Inserted(id) = resp else {
        panic!("{resp:?}")
    };
    id
}

fn list_groups(s: &mut ServerState, c: u64) -> Vec<String> {
    let Response::Ok(data) = s.handle_command(c, Command::ListGroups, None) else {
        panic!("list-groups failed");
    };
    let yaml = String::from_utf8(data).unwrap();
    let mut names: Vec<String> = yaml
        .strip_prefix("---\n")
        .unwrap()
        .lines()
        .map(|l| l.strip_prefix("- ").unwrap().to_string())
        .collect();
    names.sort();
    names
}

#[test]
fn list_groups_lists_the_unfinished_ones() {
    let mut s = make_state();
    let c = register(&mut s);
    assert!(list_groups(&mut s, c).is_empty());

    let a = put_tagged(&mut s, c, Some("a"), None);
    let b = put_tagged(&mut s, c, Some("b"), None);
    put_tagged(&mut s, c, None, None);
    let held = put_tagged(&mut s, c, None, Some("a"));
    assert_eq!(list_groups(&mut s, c), ["a", "b"]);

    // A buried job keeps its group unfinished.
    s.handle_command(c, Command::ReserveJob { id: b }, None);
    let resp = s.handle_command(c, Command::Bury { id: b, pri: 0, reason: None }, None);
    assert_eq!(resp, Response::Buried);
    assert_eq!(list_groups(&mut s, c), ["a", "b"]);

    // Deleting a group's last job finishes it, and releases what waited.
    s.handle_command(c, Command::Delete { id: a }, None);
    assert_eq!(list_groups(&mut s, c), ["b"]);
    assert_eq!(s.jobs[&held].state, JobState::Ready);
    s.handle_command(c, Command::Delete { id: b }, None);
    assert!(list_groups(&mut s, c).is_empty());
}

#[test]
fn test_chained_aft_pipeline() {
    // Verify the ETL pipeline scenario: extract -> transform -> load
    // where each stage is held until the previous stage's group completes.
    let mut s = make_state();
    let c = register(&mut s);

    // Step 1: Put 2 extract jobs tagged with grp:extract
    let resp = s.handle_command(
        c,
        Command::Put {
            pri: 0,
            delay: 0,
            ttr: 10,
            bytes: 5,
            tube: None,
            ext: JobExt {
                group: Some("extract".into()),
                ..Default::default()
            },
        },
        Some(b"ext-1".to_vec()),
    );
    assert_eq!(resp, Response::Inserted(1));

    let resp = s.handle_command(
        c,
        Command::Put {
            pri: 0,
            delay: 0,
            ttr: 10,
            bytes: 5,
            tube: None,
            ext: JobExt {
                group: Some("extract".into()),
                ..Default::default()
            },
        },
        Some(b"ext-2".to_vec()),
    );
    assert_eq!(resp, Response::Inserted(2));

    // Step 2: Put 1 transform job with aft:extract grp:transform
    // It should be held because the extract group is not yet complete.
    let resp = s.handle_command(
        c,
        Command::Put {
            pri: 0,
            delay: 0,
            ttr: 10,
            bytes: 5,
            tube: None,
            ext: JobExt {
                group: Some("transform".into()),
                after_group: Some("extract".into()),
                ..Default::default()
            },
        },
        Some(b"xform".to_vec()),
    );
    assert!(matches!(resp, Response::Inserted(3)));

    // Step 3: Put 1 load job with aft:transform
    // It should be held because the transform group is not yet complete.
    let resp = s.handle_command(
        c,
        Command::Put {
            pri: 0,
            delay: 0,
            ttr: 10,
            bytes: 5,
            tube: None,
            ext: JobExt {
                after_group: Some("transform".into()),
                ..Default::default()
            },
        },
        Some(b"load!".to_vec()),
    );
    assert!(matches!(resp, Response::Inserted(4)));

    // Step 4: Verify the transform job (3) and load job (4) are not reservable
    // while the extract group still has pending jobs.
    // Only extract jobs 1 and 2 should be available.
    let r = s.handle_command(c, Command::ReserveWithTimeout { timeout: 0 }, None);
    assert!(
        matches!(r, Response::Reserved { id: 1, .. }),
        "expected extract job 1, got {:?}",
        r
    );
    let r = s.handle_command(c, Command::ReserveWithTimeout { timeout: 0 }, None);
    assert!(
        matches!(r, Response::Reserved { id: 2, .. }),
        "expected extract job 2, got {:?}",
        r
    );
    // No more ready jobs -- transform is still held
    let r = s.handle_command(c, Command::ReserveWithTimeout { timeout: 0 }, None);
    assert!(
        matches!(r, Response::TimedOut),
        "expected TimedOut (transform held), got {:?}",
        r
    );

    // Step 5: Delete both extract jobs. This completes the extract group,
    // which should promote the transform job to ready.
    s.handle_command(c, Command::Delete { id: 1 }, None);
    s.handle_command(c, Command::Delete { id: 2 }, None);

    // Step 6: Verify the transform job is now reservable.
    let r = s.handle_command(c, Command::ReserveWithTimeout { timeout: 0 }, None);
    assert!(
        matches!(r, Response::Reserved { id: 3, .. }),
        "expected transform job 3 after extract completes, got {:?}",
        r
    );
    // Load job is still held -- transform group not yet complete
    let r = s.handle_command(c, Command::ReserveWithTimeout { timeout: 0 }, None);
    assert!(
        matches!(r, Response::TimedOut),
        "expected TimedOut (load held), got {:?}",
        r
    );

    // Step 7: Delete the transform job. This completes the transform group,
    // which should promote the load job to ready.
    s.handle_command(c, Command::Delete { id: 3 }, None);

    // Step 8: Verify the load job is now reservable.
    let r = s.handle_command(c, Command::ReserveWithTimeout { timeout: 0 }, None);
    assert!(
        matches!(r, Response::Reserved { id: 4, .. }),
        "expected load job 4 after transform completes, got {:?}",
        r
    );
}

#[test]
fn test_stats_group_buried() {
    let mut s = make_state();
    let c = register(&mut s);

    let cmd = Command::Put {
        pri: 0,
        delay: 0,
        ttr: 60,
        bytes: 5,
        tube: None,
        ext: JobExt {
            group: Some("g1".into()),
            ..Default::default()
        },
    };
    s.handle_command(c, cmd, Some(b"hello".to_vec()));

    // Reserve and bury
    s.handle_command(c, Command::Reserve, None);
    s.handle_command(c, Command::Bury { id: 1, pri: 0, reason: None }, None);

    let resp = s.cmd_stats_group("g1");
    match resp {
        Response::Ok(data) => {
            let yaml = String::from_utf8(data).unwrap();
            assert!(yaml.contains("ready: 0"), "yaml: {}", yaml);
            assert!(yaml.contains("reserved: 0"), "yaml: {}", yaml);
            assert!(yaml.contains("delayed: 0"), "yaml: {}", yaml);
            assert!(yaml.contains("buried: 1"), "yaml: {}", yaml);
        }
        _ => panic!("expected Ok, got {:?}", resp),
    }
}

#[test]
fn test_stats_job_idempotency_ttl() {
    let mut s = make_state();
    let c = register(&mut s);

    let cmd = Command::Put {
        pri: 0,
        delay: 0,
        ttr: 10,
        bytes: 5,
        tube: None,
        ext: JobExt {
            idempotency_key: Some(("mykey".into(), HeldUntil::Deleted(30))),
            ..Default::default()
        },
    };
    s.handle_command(c, cmd, Some(b"hello".to_vec()));

    let resp = s.handle_command(c, Command::StatsJob { id: 1 }, None);
    match resp {
        Response::Ok(data) => {
            let yaml = String::from_utf8(data).unwrap();
            assert!(
                yaml.contains("idempotency-key: \"mykey\""),
                "yaml: {}",
                yaml
            );
            assert!(yaml.contains("idempotency-ttl: 30"), "yaml: {}", yaml);
        }
        _ => panic!("expected Ok"),
    }
}

#[test]
fn test_delete_batch_all_reserved() {
    let mut s = make_state();
    let c = register(&mut s);

    // Put and reserve 3 jobs
    s.handle_command(c, put_cmd(0, 0, 10, 1), Some(b"a".to_vec()));
    s.handle_command(c, put_cmd(0, 0, 10, 1), Some(b"b".to_vec()));
    s.handle_command(c, put_cmd(0, 0, 10, 1), Some(b"c".to_vec()));
    s.handle_command(c, Command::Reserve, None);
    s.handle_command(c, Command::Reserve, None);
    s.handle_command(c, Command::Reserve, None);

    let resp = s.handle_command(c, Command::DeleteBatch { ids: vec![1, 2, 3] }, None);
    assert_eq!(
        resp,
        Response::DeletedBatch {
            deleted: 3,
            not_found: 0
        }
    );
}

#[test]
fn test_delete_batch_mixed() {
    let mut s = make_state();
    let c = register(&mut s);

    s.handle_command(c, put_cmd(0, 0, 10, 1), Some(b"a".to_vec()));
    s.handle_command(c, Command::Reserve, None);

    let resp = s.handle_command(
        c,
        Command::DeleteBatch {
            ids: vec![1, 999, 1000],
        },
        None,
    );
    assert_eq!(
        resp,
        Response::DeletedBatch {
            deleted: 1,
            not_found: 2
        }
    );
    // Every id named counts as a delete, found or not, as a `delete` of
    // each would; the command counts once as a batch.
    assert_eq!(s.stats.op_ct[OP_DELETE], 3);
    assert_eq!(s.stats.op_ct[OP_DELETE_BATCH], 1);
}

#[test]
fn test_delete_batch_all_not_found() {
    let mut s = make_state();
    let c = register(&mut s);

    let resp = s.handle_command(c, Command::DeleteBatch { ids: vec![99, 100] }, None);
    assert_eq!(
        resp,
        Response::DeletedBatch {
            deleted: 0,
            not_found: 2
        }
    );
}

#[test]
fn test_delete_batch_other_conn_reserved() {
    let mut s = make_state();
    let c1 = register(&mut s);
    let c2 = register(&mut s);

    // c1 reserves a job
    s.handle_command(c1, put_cmd(0, 0, 10, 1), Some(b"a".to_vec()));
    s.handle_command(c1, Command::Reserve, None);

    // c2 tries to delete-batch it — should be not_found (not reserved by c2)
    let resp = s.handle_command(c2, Command::DeleteBatch { ids: vec![1] }, None);
    assert_eq!(
        resp,
        Response::DeletedBatch {
            deleted: 0,
            not_found: 1
        }
    );
}

// --- Memory accounting (--max-jobs-size) ---

/// Sum the live memory cost of every job and tombstone from scratch.
/// Must match `state.total_job_bytes` at all times.
fn recompute_total_job_bytes(state: &ServerState) -> u64 {
    let jobs: u64 = state.jobs.values().map(|j| ServerState::job_memory_cost(j)).sum();
    let tombs: u64 = state
        .tubes
        .values()
        .flat_map(|t| t.idempotency_cooldowns.keys())
        .map(|k| memory::cooldown(k))
        .sum();
    jobs + tombs
}

fn make_state_with_limit(max_bytes: Option<u64>) -> ServerState {
    ServerState::new(
        65535,
        max_bytes,
        None,
        None,
        Arc::new(FdBudget::new(Some(0))),
    )
}

#[test]
fn test_memory_accounting_put_delete_zero() {
    let mut s = make_state();
    let c = register(&mut s);

    s.handle_command(c, put_cmd(0, 0, 60, 5), Some(b"hello".to_vec()));
    s.handle_command(c, put_cmd(0, 0, 60, 3), Some(b"foo".to_vec()));
    assert_eq!(s.total_job_bytes, recompute_total_job_bytes(&s));
    assert_eq!(s.total_job_bytes, 2 * memory::JOB);

    s.handle_command(c, Command::Delete { id: 1 }, None);
    s.handle_command(c, Command::Delete { id: 2 }, None);
    assert_eq!(s.total_job_bytes, 0);
    assert_eq!(recompute_total_job_bytes(&s), 0);
}

#[test]
fn test_memory_accounting_reserve_release_is_neutral() {
    let mut s = make_state();
    let c = register(&mut s);

    s.handle_command(c, put_cmd(0, 0, 60, 5), Some(b"hello".to_vec()));
    let baseline = s.total_job_bytes;

    let resp = s.handle_command(c, Command::Reserve, None);
    let id = match resp {
        Response::Reserved { id, .. } => id,
        _ => panic!("expected Reserved"),
    };
    // Reserve doesn't add bytes.
    assert_eq!(s.total_job_bytes, baseline);

    s.handle_command(
        c,
        Command::Release {
            id,
            pri: 0,
            delay: 0,
        },
        None,
    );
    assert_eq!(s.total_job_bytes, baseline);
    assert_eq!(s.total_job_bytes, recompute_total_job_bytes(&s));
}

#[test]
fn test_memory_accounting_bury_kick_is_neutral() {
    let mut s = make_state();
    let c = register(&mut s);

    s.handle_command(c, put_cmd(0, 0, 60, 5), Some(b"hello".to_vec()));
    let baseline = s.total_job_bytes;

    let resp = s.handle_command(c, Command::Reserve, None);
    let id = match resp {
        Response::Reserved { id, .. } => id,
        _ => panic!("expected Reserved"),
    };
    s.handle_command(c, Command::Bury { id, pri: 0, reason: None }, None);
    assert_eq!(s.total_job_bytes, baseline);

    s.handle_command(c, Command::Kick { bound: 1 }, None);
    assert_eq!(s.total_job_bytes, baseline);
    assert_eq!(s.total_job_bytes, recompute_total_job_bytes(&s));
}

#[test]
fn test_memory_limit_blocks_put() {
    // Budget for exactly one job, its body small enough to take no more. A
    // second put of the same size must be rejected.
    let mut s = make_state_with_limit(Some(memory::JOB));
    let c = register(&mut s);

    let r1 = s.handle_command(c, put_cmd(0, 0, 60, 10), Some(vec![b'a'; 10]));
    assert!(matches!(r1, Response::Inserted(1)), "first put: {r1:?}");

    let r2 = s.handle_command(c, put_cmd(0, 0, 60, 10), Some(vec![b'b'; 10]));
    assert!(matches!(r2, Response::OutOfMemory), "second put: {r2:?}");

    // Delete frees the budget; next put should succeed again.
    s.handle_command(c, Command::Delete { id: 1 }, None);
    assert_eq!(s.total_job_bytes, 0);

    let r3 = s.handle_command(c, put_cmd(0, 0, 60, 10), Some(vec![b'c'; 10]));
    assert!(
        matches!(r3, Response::Inserted(2)),
        "post-delete put: {r3:?}"
    );
}

#[test]
fn test_memory_limit_allows_reserve_at_capacity() {
    let mut s = make_state_with_limit(Some(memory::JOB));
    let c = register(&mut s);

    s.handle_command(c, put_cmd(0, 0, 60, 10), Some(vec![b'a'; 10]));
    // At the limit. Reserve must still succeed.
    let resp = s.handle_command(c, Command::Reserve, None);
    assert!(matches!(resp, Response::Reserved { .. }));

    // And release, too.
    let resp = s.handle_command(
        c,
        Command::Release {
            id: 1,
            pri: 0,
            delay: 0,
        },
        None,
    );
    assert!(matches!(resp, Response::Released));
}

/// What a put needs room for with `idp:<key>:<secs>` and a small body: the
/// job, and the cooldown that follows it.
fn idp_put_cost(key: &str) -> u64 {
    let ext = JobExt {
        idempotency_key: Some((key.into(), HeldUntil::Deleted(30))),
        ..Default::default()
    };
    memory::job_cost(0, Some(&ext)) + memory::cooldown(key)
}

#[test]
fn test_memory_limit_put_with_idp_accounts_for_tombstone() {
    // Room for exactly one such put and its cooldown: the second must fail.
    let mut s = make_state_with_limit(Some(idp_put_cost("k1")));
    let c = register(&mut s);

    let cmd_idp1 = Command::Put {
        pri: 0,
        delay: 0,
        ttr: 60,
        bytes: 5,
        tube: None,
        ext: JobExt {
            idempotency_key: Some(("k1".to_string(), HeldUntil::Deleted(30))), // TTL > 0 → tombstone cost
            ..Default::default()
        },
    };
    let r1 = s.handle_command(c, cmd_idp1, Some(b"hello".to_vec()));
    assert!(matches!(r1, Response::Inserted(1)), "got {r1:?}");

    let cmd_idp2 = Command::Put {
        pri: 0,
        delay: 0,
        ttr: 60,
        bytes: 5,
        tube: None,
        ext: JobExt {
            idempotency_key: Some(("k2".to_string(), HeldUntil::Deleted(30))),
            ..Default::default()
        },
    };
    let r2 = s.handle_command(c, cmd_idp2, Some(b"world".to_vec()));
    assert!(matches!(r2, Response::OutOfMemory), "got {r2:?}");
}

// A retried put whose idp: key names a job is answered with that job,
// whatever would refuse a new one: the retry adds no job, and a refusal
// tells the client it wasn't queued when it was.

#[test]
fn an_idp_retry_is_answered_at_the_memory_budget() {
    // Full after one.
    let mut s = make_state_with_limit(Some(idp_put_cost("k")));
    let c = register(&mut s);
    assert_eq!(put_idp(&mut s, c, "k", 3600), Response::Inserted(1));
    assert_eq!(put_idp(&mut s, c, "other", 3600), Response::OutOfMemory);
    assert_eq!(
        put_idp(&mut s, c, "k", 3600),
        Response::InsertedDup(1, "READY", None)
    );
}

#[test]
fn puts_refused_for_memory_are_counted() {
    let mut s = make_state_with_limit(Some(2 * memory::JOB));
    let c = register(&mut s);
    let put = |s: &mut ServerState| {
        s.handle_command(c, put_cmd(0, 0, 60, 10), Some(vec![b'a'; 10]));
    };
    put(&mut s);
    assert_eq!(s.health().memory_percent, Some(50.0));
    put(&mut s);
    assert_eq!(s.health().refused, 0);
    put(&mut s);
    put(&mut s);
    // A put-batch stops at the first job refused.
    let job = || BatchJob {
        pri: 0,
        delay: 0,
        ttr: 60,
        body: vec![b'a'; 10],
        tube: None,
        ext: JobExt::default(),
    };
    s.cmd_put_batch(c, vec![job(), job()]);

    assert_eq!(s.health().memory_percent, Some(100.0));
    assert_eq!(s.health().storage_percent, None);
    assert_eq!(s.health().refused, 3);
    let stats = stats_text(&mut s, c);
    assert!(stats.contains("\nputs-refused-memory: 3\nputs-refused-storage: 0\n"));
}

#[test]
fn puts_refused_for_storage_are_counted() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = reopen(dir.path());
    let c = register(&mut s);
    s.max_storage_bytes = Some(1);
    s.handle_command(c, put_cmd(0, 0, 60, 10), Some(vec![b'a'; 10]));

    assert_eq!(s.health().storage_percent, Some(100.0));
    assert_eq!(s.health().refused, 1);
    let stats = stats_text(&mut s, c);
    assert!(stats.contains("\nputs-refused-memory: 0\nputs-refused-storage: 1\n"));
}

/// Refusals that a full server had no part in.
#[test]
fn only_being_full_counts_as_a_refusal() {
    let mut s = make_state_with_limit(None);
    let c = register(&mut s);
    let put = |s: &mut ServerState, bytes: u32| {
        s.handle_command(c, put_cmd(0, 0, 60, bytes), Some(vec![b'a'; bytes as usize]))
    };
    s.drain_mode = true;
    assert_eq!(put(&mut s, 10), Response::Draining);
    s.drain_mode = false;
    s.wal_failed = true;
    assert_eq!(put(&mut s, 10), Response::InternalError);
    assert_eq!(s.health().refused, 0);
    assert_eq!(s.health().memory_percent, None);
}

#[test]
fn an_idp_retry_in_cooldown_is_answered_at_the_memory_budget() {
    // The tombstone holds 257 bytes; a new job would need 770 more.
    let mut s = make_state_with_limit(Some(1000));
    let c = register(&mut s);
    start_cooldown(&mut s, c, "default", "k", 3600);
    assert_eq!(
        put_idp(&mut s, c, "k", 3600),
        Response::InsertedDup(1, "DELETED", None)
    );
}

#[test]
fn an_idp_retry_is_answered_at_the_storage_budget() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = reopen(dir.path());
    let c = register(&mut s);
    assert_eq!(put_idp(&mut s, c, "k", 3600), Response::Inserted(1));
    s.max_storage_bytes = Some(1);
    assert_eq!(put_idp(&mut s, c, "other", 3600), Response::OutOfStorage);
    assert_eq!(
        put_idp(&mut s, c, "k", 3600),
        Response::InsertedDup(1, "READY", None)
    );
}

#[test]
fn an_idp_retry_is_answered_while_draining() {
    let mut s = make_state();
    let c = register(&mut s);
    assert_eq!(put_idp(&mut s, c, "k", 3600), Response::Inserted(1));
    s.drain_mode = true;
    assert_eq!(put_idp(&mut s, c, "other", 3600), Response::Draining);
    assert_eq!(
        put_idp(&mut s, c, "k", 3600),
        Response::InsertedDup(1, "READY", None)
    );
}

/// The TOAST id of job `id`'s body.
fn toast_body(s: &ServerState, id: u64) -> crate::job::BodyId {
    match s.jobs[&id].body {
        BodyRef::External(body_id, _) => body_id,
        _ => panic!("job {id}'s body isn't in TOAST"),
    }
}

#[test]
fn a_deleted_jobs_body_stays_in_toast_until_the_delete_is_synced() {
    // TOAST compaction runs beside the engine and drops what's freed. Were
    // the body freed at once, a crash before the delete reached the disk
    // would bring the job back without it.
    let dir = tempfile::tempdir().unwrap();
    let mut s = reopen(dir.path());
    let c = register(&mut s);
    s.handle_command(c, put_cmd(0, 0, 60, 300), Some(vec![b'a'; 300]));
    s.handle_command(c, put_cmd(0, 0, 60, 300), Some(vec![b'b'; 300]));
    let (one, two) = (toast_body(&s, 1), toast_body(&s, 2));
    assert!(s.sync_wal());
    let bs = Arc::clone(s.body_store.as_ref().unwrap());

    assert_eq!(s.handle_command(c, Command::Delete { id: 1 }, None), Response::Deleted);
    assert!(bs.contains_body(one), "freed before its delete was synced");
    assert!(s.sync_wal());
    assert!(!bs.contains_body(one));

    // flush-tube's too.
    s.handle_command(c, Command::FlushTube { tube: "default".into() }, None);
    assert!(bs.contains_body(two));
    assert!(s.sync_wal());
    assert!(!bs.contains_body(two));
}

#[test]
fn a_deleted_jobs_body_stays_in_toast_once_the_wal_has_failed() {
    // The job's record may be on disk, its delete not: a restart can bring
    // it back.
    let dir = tempfile::tempdir().unwrap();
    let mut s = reopen(dir.path());
    let c = register(&mut s);
    s.handle_command(c, put_cmd(0, 0, 60, 300), Some(vec![b'a'; 300]));
    let body = toast_body(&s, 1);
    assert!(s.sync_wal());
    s.wal.as_mut().unwrap().inject_io_failure();
    s.handle_command(c, Command::Delete { id: 1 }, None);
    assert!(!s.sync_wal());
    assert!(s.body_store.as_ref().unwrap().contains_body(body));
}

#[test]
fn a_crash_that_kept_a_job_without_its_body_cuts_it_off_with_what_came_after() {
    // The tick flushes the WAL's buffer to the file between syncs, and a
    // full buffer writes through: a crash can keep those records and lose
    // the bodies TOAST hadn't fsynced. They were never synced, so the start
    // cuts them off, as a torn tail, rather than reap the jobs as lost data
    // and keep what came after them.
    for torn in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut s = reopen(dir.path());
        let c = register(&mut s);
        s.handle_command(c, put_cmd(0, 0, 60, 300), Some(vec![b'a'; 300]));
        assert!(s.sync_wal());
        let synced = s.body_store.as_ref().unwrap().synced_point().unwrap();
        s.handle_command(c, put_cmd(0, 0, 60, 300), Some(vec![b'b'; 300]));
        s.handle_command(c, put_cmd(0, 0, 60, 300), Some(vec![b'c'; 300]));
        s.handle_command(c, Command::Delete { id: 1 }, None);
        s.wal.as_mut().unwrap().maintain();
        drop(s);
        let toast = dir.path().join("toast").join(format!("body.{:06}", synced.seq));
        std::fs::OpenOptions::new().write(true).open(toast).unwrap().set_len(synced.offset).unwrap();
        let newest = (std::fs::read_dir(dir.path()).unwrap())
            .map(|e| e.unwrap().path())
            .filter(|p| p.file_name().unwrap().to_string_lossy().starts_with("binlog."))
            .max()
            .unwrap();
        if torn {
            let mut f = std::fs::OpenOptions::new().append(true).open(&newest).unwrap();
            std::io::Write::write_all(&mut f, &[0xff; 7]).unwrap();
        }

        let s = reopen(dir.path());
        let ids: Vec<u64> = s.jobs.keys().copied().collect();
        assert_eq!(ids, [1], "the delete came after job 2, so it goes too (torn: {torn})");
        assert_eq!(s.stats.recovered_missing_bodies, 0);
        let changes = s.wal.as_ref().unwrap().startup_changes();
        assert!(
            changes.iter().any(|c| matches!(c.action, crate::wal::ChangeAction::Cut { .. })),
            "{changes:?}"
        );
        assert!(changes.iter().all(|c| !c.lost), "{changes:?}");
        let mut copy = newest.clone().into_os_string();
        copy.push(".corrupt");
        assert_eq!(std::path::Path::new(&copy).exists(), torn, "a copy only of damage");
        drop(s);

        let mut s = reopen(dir.path());
        assert_eq!(s.jobs.keys().copied().collect::<Vec<_>>(), [1]);
        assert!(s.wal.as_ref().unwrap().startup_changes().is_empty());
        // Jobs 2 and 3 were answered `INSERTED`: their ids aren't handed out
        // again.
        let c = register(&mut s);
        let put = s.handle_command(c, put_cmd(0, 0, 60, 300), Some(vec![b'd'; 300]));
        assert_eq!(put, Response::Inserted(4));
    }
}

/// Jobs 1 to 5 in the newest WAL segment of `dir`, each with a 300-byte
/// TOAST body of its own digit, and job 5's delete. Their bodies' ids.
fn five_jobs_in_toast(dir: &std::path::Path) -> Vec<crate::job::BodyId> {
    let mut s = reopen(dir);
    let c = register(&mut s);
    let mut bodies = Vec::new();
    for id in 1..=5u8 {
        s.handle_command(c, put_cmd(0, 0, 60, 300), Some(vec![b'0' + id; 300]));
        bodies.push(toast_body(&s, id.into()));
    }
    s.handle_command(c, Command::Delete { id: 5 }, None);
    assert!(s.sync_wal());
    bodies
}

fn newest_segment(dir: &std::path::Path) -> std::path::PathBuf {
    let seqs = crate::wal::list_segment_seqs(dir).unwrap();
    crate::wal::segment_path(dir, *seqs.last().unwrap())
}

/// Damage job `id`'s record in the WAL segment `path`.
fn damage_record(path: &std::path::Path, id: u64) {
    use crate::wal::scan::{Header, Scan, Scanned};
    let mut data = std::fs::read(path).unwrap();
    let Header::Good { version, .. } = crate::wal::scan::header(&data) else {
        panic!("{path:?}'s header");
    };
    let at = Scan::new(&data, version)
        .find_map(|found| match found {
            Scanned::Record {
                at,
                record: crate::wal::WalRecord::FullJob(job),
                ..
            } if job.id == id => Some(at),
            _ => None,
        })
        .unwrap();
    data[at + 20] ^= 0xFF;
    std::fs::write(path, data).unwrap();
}

/// The bodies kept in `path` of jobs 3 and 4 of [`five_jobs_in_toast`].
fn assert_kept_three_and_four(path: &std::path::Path, bodies: &[crate::job::BodyId]) {
    let file = crate::body_store::KeptFile::open(path).unwrap();
    assert_eq!(file.len(), 2);
    assert_eq!(file.read(bodies[2], None).unwrap(), Some(vec![b'3'; 300]));
    assert_eq!(file.read(bodies[3], None).unwrap(), Some(vec![b'4'; 300]));
}

#[test]
fn a_start_that_cuts_a_segment_keeps_the_toast_bodies_of_the_jobs_it_drops() {
    // Job 2's record is damaged, so the start cuts the segment there, and
    // jobs 3 and 4 go with it. Nothing names their bodies then, and TOAST
    // drops them, but a copy is kept beside the segment's (#100). Job 2's
    // body can't be known, and job 5 was deleted.
    let dir = tempfile::tempdir().unwrap();
    let bodies = five_jobs_in_toast(dir.path());
    let seg = newest_segment(dir.path());
    damage_record(&seg, 2);

    let s = reopen(dir.path());
    assert_eq!(s.jobs.keys().copied().collect::<Vec<_>>(), [1]);
    let kept = (s.wal.as_ref().unwrap().startup_changes().iter())
        .find_map(|c| c.kept.clone())
        .expect("bodies kept");
    let path = crate::wal::kept_bodies_path(&crate::wal::corrupt_sidecar_path(&seg));
    assert_eq!(
        kept,
        crate::wal::KeptBodies {
            path: path.clone(),
            bodies: 2,
            gone: 0
        }
    );
    let bs = s.body_store.as_ref().unwrap();
    assert!(!bs.contains_body(bodies[2]) && !bs.contains_body(bodies[3]));
    assert_kept_three_and_four(&path, &bodies);
    drop(s);

    let s = reopen(dir.path());
    assert!(s.wal.as_ref().unwrap().startup_changes().is_empty());
    assert_kept_three_and_four(&path, &bodies);
}

#[test]
fn an_older_segment_is_cut_only_once_its_dropped_jobs_bodies_are_kept() {
    // As with its `.corrupt` copy: once cut, its records past the damage are
    // the only thing that names those bodies.
    let dir = tempfile::tempdir().unwrap();
    let bodies = five_jobs_in_toast(dir.path());
    let seg = newest_segment(dir.path());
    drop(reopen(dir.path()));
    assert_ne!(newest_segment(dir.path()), seg);
    damage_record(&seg, 2);
    let damaged = std::fs::read(&seg).unwrap();
    // Where they'd go is taken.
    let path = crate::wal::kept_bodies_path(&crate::wal::corrupt_sidecar_path(&seg));
    std::fs::create_dir(&path).unwrap();

    let err = start_on(dir.path(), true).err().unwrap();
    assert!(
        err.get_ref().is_some_and(|e| e.is::<crate::wal::Damaged>()),
        "{err}"
    );
    assert!(
        err.to_string()
            .contains("couldn't first keep the TOAST bodies"),
        "{err}"
    );
    assert_eq!(std::fs::read(&seg).unwrap(), damaged, "left whole");
    // A supervisor starts it over and over, and that doesn't fill the disk.
    start_on(dir.path(), true).err().unwrap();
    let copies = (std::fs::read_dir(dir.path()).unwrap())
        .map(|e| e.unwrap().path())
        .filter(|p| p.is_file() && p.to_string_lossy().contains(".corrupt"));
    assert_eq!(
        copies.collect::<Vec<_>>(),
        [crate::wal::corrupt_sidecar_path(&seg)]
    );

    std::fs::remove_dir(&path).unwrap();
    let s = start_on(dir.path(), true).unwrap();
    assert_eq!(s.jobs.keys().copied().collect::<Vec<_>>(), [1]);
    assert_kept_three_and_four(&path, &bodies);
}

#[test]
fn the_newest_segment_is_cut_even_if_its_dropped_jobs_bodies_cant_be_kept() {
    // Appends go on past a torn tail, as when its copy can't be kept.
    let dir = tempfile::tempdir().unwrap();
    five_jobs_in_toast(dir.path());
    let seg = newest_segment(dir.path());
    damage_record(&seg, 2);
    std::fs::create_dir(crate::wal::kept_bodies_path(&crate::wal::corrupt_sidecar_path(&seg))).unwrap();

    let s = reopen(dir.path());
    assert_eq!(s.jobs.keys().copied().collect::<Vec<_>>(), [1]);
    let changes = s.wal.as_ref().unwrap().startup_changes();
    assert!(
        changes
            .iter()
            .any(|c| matches!(c.action, crate::wal::ChangeAction::Cut { .. })),
        "{changes:?}"
    );
    assert!(changes.iter().all(|c| c.kept.is_none()), "{changes:?}");
}

#[test]
fn a_segment_set_aside_for_a_bad_header_keeps_its_jobs_bodies() {
    // Read in the version its first record reads in, as `tuber wal dump`
    // reads it.
    let dir = tempfile::tempdir().unwrap();
    let bodies = five_jobs_in_toast(dir.path());
    let seg = newest_segment(dir.path());
    let mut data = std::fs::read(&seg).unwrap();
    data[0] ^= 0xFF;
    std::fs::write(&seg, data).unwrap();

    let s = reopen(dir.path());
    assert!(s.jobs.is_empty());
    let changes = s.wal.as_ref().unwrap().startup_changes();
    let set_aside = (changes.iter())
        .find(|c| c.action == crate::wal::ChangeAction::SetAside)
        .unwrap();
    let kept = set_aside.kept.as_ref().unwrap();
    assert_eq!((kept.bodies, kept.gone), (4, 0));
    let file = crate::body_store::KeptFile::open(&kept.path).unwrap();
    for (i, digit) in (b'1'..=b'4').enumerate() {
        assert_eq!(file.read(bodies[i], None).unwrap(), Some(vec![digit; 300]));
    }
}

#[test]
fn a_segment_set_aside_keeps_its_jobs_bodies_if_its_first_record_is_damaged_too() {
    // As when a bad sector takes the start of the file.
    let dir = tempfile::tempdir().unwrap();
    let bodies = five_jobs_in_toast(dir.path());
    let seg = newest_segment(dir.path());
    let mut data = std::fs::read(&seg).unwrap();
    data[..20].fill(0xEE);
    std::fs::write(&seg, data).unwrap();

    let mut s = reopen(dir.path());
    let changes = s.wal.as_ref().unwrap().startup_changes();
    let kept = changes.iter().find_map(|c| c.kept.clone()).unwrap();
    assert_eq!((kept.bodies, kept.gone), (4, 0));
    let file = crate::body_store::KeptFile::open(&kept.path).unwrap();
    for (i, digit) in (b'1'..=b'4').enumerate() {
        assert_eq!(file.read(bodies[i], None).unwrap(), Some(vec![digit; 300]));
    }
    // Nor are its ids given out again.
    let c = register(&mut s);
    let put = s.handle_command(c, put_cmd(0, 0, 60, 1), Some(vec![b'x']));
    assert_eq!(put, Response::Inserted(6));
}

/// Job ids are what a client and `tuber wal dump` know jobs by, so one whose
/// record a start cut isn't given to another (`cancel` would take that one).
#[test]
fn the_ids_of_jobs_a_start_cuts_are_not_given_out_again() {
    // Where the damage is, and what the next put may be given.
    for (damaged, next) in [(20, 101..=101), (100, 101..=110)] {
        let dir = tempfile::tempdir().unwrap();
        let mut s = reopen(dir.path());
        let c = register(&mut s);
        for _ in 1..=100 {
            s.handle_command(c, put_cmd(0, 0, 60, 1), Some(vec![b'x']));
        }
        assert!(s.sync_wal());
        drop(s);
        damage_record(&newest_segment(dir.path()), damaged);

        // Nor by the start after, when the damage is gone.
        drop(reopen(dir.path()));
        let mut s = reopen(dir.path());
        assert_eq!(s.jobs.len() as u64, damaged - 1);
        assert!(s.wal.as_ref().unwrap().startup_changes().is_empty());
        let c = register(&mut s);
        match s.handle_command(c, put_cmd(0, 0, 60, 1), Some(vec![b'x'])) {
            Response::Inserted(id) => assert!(next.contains(&id), "{damaged}: {id}"),
            other => panic!("{other:?}"),
        }
    }
}

#[test]
fn a_second_repair_of_a_segment_leaves_what_the_first_one_kept() {
    // Job 4's record is damaged, and cut, and then job 2's, in what's left.
    // The first copy is the only place job 4's delete, say, still is.
    let dir = tempfile::tempdir().unwrap();
    let bodies = five_jobs_in_toast(dir.path());
    let seg = newest_segment(dir.path());
    let kept_in = |copy: &std::path::Path| {
        let file = crate::body_store::KeptFile::open(&crate::wal::kept_bodies_path(copy)).unwrap();
        let has = |i: &usize| file.read(bodies[*i], None).unwrap().is_some();
        (0..bodies.len()).filter(has).map(|i| i + 1).collect::<Vec<_>>()
    };
    damage_record(&seg, 3);
    let first = std::fs::read(&seg).unwrap();
    drop(reopen(dir.path()));
    let copy = crate::wal::corrupt_sidecar_path(&seg);
    assert!(std::fs::read(&copy).unwrap() == first);
    assert_eq!(kept_in(&copy), [4]);

    damage_record(&seg, 1);
    let second = std::fs::read(&seg).unwrap();
    let err = start_on(dir.path(), false).err().unwrap().to_string();
    assert!(err.contains(".corrupt.1."), "says where it would go: {err}");
    let s = start_on(dir.path(), true).unwrap();
    assert!(s.jobs.is_empty());
    assert!(std::fs::read(&copy).unwrap() == first, "overwritten");
    assert_eq!(kept_in(&copy), [4]);
    let mut again = copy.into_os_string();
    again.push(".1");
    let again = std::path::PathBuf::from(again);
    assert!(std::fs::read(&again).unwrap() == second);
    assert_eq!(kept_in(&again), [2]);
}

#[test]
fn a_crash_while_a_start_cuts_a_segment_never_loses_the_bodies_it_keeps() {
    // They're kept before the cut, so a crash anywhere in the start leaves
    // the damage, for the next start to keep them from, or them kept.
    let _fast = crate::crash_sim::skip_fsyncs();
    let dir = tempfile::tempdir().unwrap();
    let bodies = five_jobs_in_toast(dir.path());
    let seg = newest_segment(dir.path());
    damage_record(&seg, 2);
    let rec = crate::crash_sim::Recorder::start(dir.path());
    drop(reopen(dir.path()));
    rec.point("the end of the start");

    let mut rng = crate::crash_sim::Rng::new(100);
    let mut tried = 0;
    for point in rec.finish() {
        for image in point.images(4, &mut rng) {
            let again = tempfile::tempdir().unwrap();
            image.write_to(again.path());
            let s = reopen(again.path());
            assert_eq!(
                s.jobs.keys().copied().collect::<Vec<_>>(),
                [1],
                "{}",
                point.what
            );
            let copy = crate::wal::corrupt_sidecar_path(&again.path().join(seg.file_name().unwrap()));
            let path = crate::wal::kept_bodies_path(&copy);
            assert!(path.exists(), "after a crash at {}", point.what);
            assert_kept_three_and_four(&path, &bodies);
            tried += 1;
        }
    }
    assert!(tried > 10, "{tried} images");
}

#[test]
fn an_idp_retry_is_answered_after_the_wal_fails() {
    // A put answered INTERNAL_ERROR was taken back, and this one's job is
    // still queued.
    let dir = tempfile::tempdir().unwrap();
    let mut s = reopen(dir.path());
    let c = register(&mut s);
    assert_eq!(put_idp(&mut s, c, "k", 3600), Response::Inserted(1));
    s.wal.as_mut().unwrap().inject_io_failure();
    assert!(!s.sync_wal());
    assert_eq!(put_idp(&mut s, c, "other", 3600), Response::InternalError);
    assert_eq!(
        put_idp(&mut s, c, "k", 3600),
        Response::InsertedDup(1, "READY", None)
    );
}

#[test]
fn test_memory_accounting_flush_tube_drains_tombstones() {
    let mut s = make_state();
    let c = register(&mut s);

    // Put with idp+TTL, then delete → creates cooldown tombstone.
    let cmd = Command::Put {
        pri: 0,
        delay: 0,
        ttr: 60,
        bytes: 5,
        tube: None,
        ext: JobExt {
            idempotency_key: Some(("k1".to_string(), HeldUntil::Deleted(30))),
            ..Default::default()
        },
    };
    s.handle_command(c, cmd, Some(b"hello".to_vec()));
    s.handle_command(c, Command::Delete { id: 1 }, None);
    assert!(
        s.total_job_bytes > 0,
        "tombstone should remain after delete"
    );
    assert_eq!(s.total_job_bytes, recompute_total_job_bytes(&s));

    s.handle_command(
        c,
        Command::FlushTube {
            tube: "default".to_string(),
        },
        None,
    );
    assert_eq!(s.total_job_bytes, 0);
    assert_eq!(recompute_total_job_bytes(&s), 0);
}

#[test]
fn test_memory_accounting_churn_returns_to_zero() {
    // Mixed stream of puts, deletes, reserves, releases. After everything
    // is deleted, the counter must match a from-scratch recomputation
    // (0 in this case since all jobs are gone).
    let mut s = make_state();
    let c = register(&mut s);

    let mut live_ids: Vec<u64> = Vec::new();

    for i in 0..500u32 {
        let body = format!("job-{i}").into_bytes();
        let cmd = put_cmd(0, 0, 60, body.len() as u32);
        if let Response::Inserted(id) = s.handle_command(c, cmd, Some(body)) {
            live_ids.push(id);
        }
    }
    assert_eq!(s.total_job_bytes, recompute_total_job_bytes(&s));

    // Reserve+release a batch — net zero.
    for _ in 0..100 {
        if let Response::Reserved { id, .. } = s.handle_command(c, Command::Reserve, None) {
            s.handle_command(
                c,
                Command::Release {
                    id,
                    pri: 0,
                    delay: 0,
                },
                None,
            );
        }
    }
    assert_eq!(s.total_job_bytes, recompute_total_job_bytes(&s));

    // Reserve+bury+kick a batch — net zero.
    for _ in 0..50 {
        if let Response::Reserved { id, .. } = s.handle_command(c, Command::Reserve, None) {
            s.handle_command(c, Command::Bury { id, pri: 0, reason: None }, None);
        }
    }
    s.handle_command(c, Command::Kick { bound: 100 }, None);
    assert_eq!(s.total_job_bytes, recompute_total_job_bytes(&s));

    // Delete every remaining job.
    for id in live_ids {
        s.handle_command(c, Command::Delete { id }, None);
    }
    assert_eq!(s.total_job_bytes, 0);
    assert_eq!(recompute_total_job_bytes(&s), 0);
}

#[test]
fn test_drift_detector_fires_and_self_heals_on_empty_state() {
    let mut s = make_state();
    // Simulate a missed accounting decrement: counter non-zero, no jobs.
    s.total_job_bytes = 9999;
    assert_eq!(s.stats.accounting_drift_events, 0);

    s.tick();

    assert_eq!(
        s.total_job_bytes, 0,
        "drift detector should reset counter to 0"
    );
    assert_eq!(
        s.stats.accounting_drift_events, 1,
        "drift detector should bump the counter"
    );
}

#[test]
fn test_drift_detector_does_not_fire_with_live_jobs() {
    let mut s = make_state();
    let c = register(&mut s);
    s.handle_command(c, put_cmd(0, 0, 60, 5), Some(b"hello".to_vec()));
    let baseline = s.total_job_bytes;

    // Corrupt the counter upward. With a live job present, the drift
    // detector must not touch it — we can't tell if the extra bytes are
    // drift or real.
    s.total_job_bytes += 1000;
    let corrupted = s.total_job_bytes;

    s.tick();

    assert_eq!(
        s.total_job_bytes, corrupted,
        "detector must only fire on empty state"
    );
    assert_eq!(s.stats.accounting_drift_events, 0);
    // Clean up so the test doesn't leak a weird counter.
    s.total_job_bytes = baseline;
}

#[test]
fn test_parse_bytes_variants() {
    assert_eq!(parse_bytes("1024"), Ok(1024));
    assert_eq!(parse_bytes("1k"), Ok(1024));
    assert_eq!(parse_bytes("1K"), Ok(1024));
    assert_eq!(parse_bytes("2m"), Ok(2 * 1024 * 1024));
    assert_eq!(parse_bytes("2M"), Ok(2 * 1024 * 1024));
    assert_eq!(parse_bytes("3g"), Ok(3 * 1024 * 1024 * 1024));
    assert_eq!(parse_bytes("3G"), Ok(3 * 1024 * 1024 * 1024));
    assert_eq!(parse_bytes("1t"), Ok(1024u64.pow(4)));
    assert_eq!(parse_bytes("2gb"), Ok(2 * 1024 * 1024 * 1024));
    assert_eq!(parse_bytes("2GB"), Ok(2 * 1024 * 1024 * 1024));
    assert_eq!(parse_bytes("500M"), Ok(500 * 1024 * 1024));
    assert!(parse_bytes("").is_err());
    assert!(parse_bytes("nope").is_err());
    assert!(parse_bytes("1.5g").is_err()); // decimals not supported
}

/// A job can be buried without ever being reserved, when its body can't be
/// read. Its group released it before that, so a put that kicks it with a
/// delay doesn't have it wait for the group again, nor does a restart.
#[test]
fn a_released_aft_job_is_not_held_again_by_the_delay_of_a_put_that_kicks_it() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = reopen(dir.path());
    let c = register(&mut s);
    let put = |s: &mut ServerState, delay: u32, idp: Option<&str>, grp: &str, aft: &str| {
        let cmd = Command::Put {
            pri: 0,
            delay,
            ttr: 10,
            bytes: 1,
            tube: None,
            ext: JobExt {
                idempotency_key: idp.map(|key| (key.into(), HeldUntil::Deleted(0))),
                group: Some(grp.into()),
                after_group: Some(aft.into()),
                ..Default::default()
            },
        };
        s.handle_command(c, cmd, Some(b"x".to_vec()))
    };
    // Group a has no jobs yet, so this one is ready at once.
    let Response::Inserted(id) = put(&mut s, 0, Some("k"), "b", "a") else {
        panic!("not inserted")
    };
    let body = s.jobs[&id].body.clone();
    poison_body(&mut s, id);
    let reserve = Command::ReserveWithTimeout { timeout: 0 };
    assert_eq!(s.handle_command(c, reserve, None), Response::InternalError);
    assert_eq!(
        (s.jobs[&id].state, s.jobs[&id].reserve_ct),
        (JobState::Buried, 0)
    );

    // The disk reads again, and group a has a job by now.
    set_body(&mut s, id, body);
    let member = put_tagged(&mut s, c, Some("a"), None);
    assert_eq!(
        put(&mut s, 60, Some("k"), "b", "a"),
        Response::InsertedDup(id, "KICKED", None)
    );
    assert_eq!(s.jobs[&id].state, JobState::Delayed);
    // Nothing in group b waits on a, so a job in a may wait on b.
    let Response::Inserted(after_b) = put(&mut s, 0, None, "a", "b") else {
        panic!("not inserted")
    };

    drop(s);
    let mut s = reopen(dir.path());
    make_ready(&mut s, id);
    assert_eq!(
        s.jobs[&id].state,
        JobState::Ready,
        "held by its group again"
    );
    let c = register(&mut s);
    for id in [id, member, after_b] {
        s.handle_command(c, Command::ReserveJob { id }, None);
        assert_eq!(
            s.handle_command(c, Command::Delete { id }, None),
            Response::Deleted
        );
    }
}

#[test]
fn a_released_aft_job_is_not_held_again_after_a_delayed_release() {
    // Job 1 is put before group g has a job, so it is released at once.
    // Job 2 then joins g. That doesn't hold job 1 again when a release with
    // a delay puts it back in the delay heap, however it comes out.
    let mut s = make_state();
    let c = register(&mut s);
    let put = |s: &mut ServerState, pri: u32, group: Option<&str>, after: Option<&str>| {
        let cmd = Command::Put {
            pri,
            delay: 0,
            ttr: 120,
            bytes: 1,
            tube: None,
            ext: JobExt {
                group: group.map(Into::into),
                after_group: after.map(Into::into),
                ..Default::default()
            },
        };
        s.handle_command(c, cmd, Some(b"x".to_vec()))
    };
    assert_eq!(put(&mut s, 0, None, Some("g")), Response::Inserted(1));
    assert_eq!(put(&mut s, 10, Some("g"), None), Response::Inserted(2));
    let reserve_and_delay = |s: &mut ServerState| {
        assert!(matches!(
            s.handle_command(c, Command::Reserve, None),
            Response::Reserved { id: 1, .. }
        ));
        assert_eq!(
            s.handle_command(
                c,
                Command::Release {
                    id: 1,
                    pri: 0,
                    delay: 60
                },
                None
            ),
            Response::Released
        );
    };

    reserve_and_delay(&mut s);
    make_due(&mut s, 1);
    s.tick();
    assert_eq!(s.jobs[&1].state, JobState::Ready, "due");

    reserve_and_delay(&mut s);
    assert_eq!(
        s.handle_command(c, Command::Kick { bound: 1 }, None),
        Response::Kicked(1)
    );
    assert_eq!(s.jobs[&1].state, JobState::Ready, "kick");

    reserve_and_delay(&mut s);
    assert_eq!(
        s.handle_command(c, Command::KickJob { id: 1 }, None),
        Response::KickedOne
    );

    reserve_and_delay(&mut s);
    assert!(matches!(
        s.handle_command(c, Command::ReserveJob { id: 1 }, None),
        Response::Reserved { id: 1, .. }
    ));
}

#[test]
fn test_reserve_job_respects_after_group() {
    // reserve-job by ID must not bypass after_group dependencies.
    let mut s = make_state();
    let c = register(&mut s);

    // Put a predecessor job in group "g1"
    let resp = s.handle_command(
        c,
        Command::Put {
            pri: 0,
            delay: 0,
            ttr: 10,
            bytes: 4,
            tube: None,
            ext: JobExt {
                group: Some("g1".into()),
                ..Default::default()
            },
        },
        Some(b"pre1".to_vec()),
    );
    assert_eq!(resp, Response::Inserted(1));

    // Put a dependent job with aft:g1
    let resp = s.handle_command(
        c,
        Command::Put {
            pri: 0,
            delay: 0,
            ttr: 10,
            bytes: 4,
            tube: None,
            ext: JobExt {
                after_group: Some("g1".into()),
                ..Default::default()
            },
        },
        Some(b"dep1".to_vec()),
    );
    assert_eq!(resp, Response::Inserted(2));

    // reserve-job 2 should fail — g1 is not complete
    let r = s.handle_command(c, Command::ReserveJob { id: 2 }, None);
    assert!(
        matches!(r, Response::NotFound),
        "reserve-job should block on incomplete after_group, got {:?}",
        r
    );

    // Complete g1: reserve and delete job 1
    let r = s.handle_command(c, Command::ReserveWithTimeout { timeout: 0 }, None);
    assert!(matches!(r, Response::Reserved { id: 1, .. }));
    let r = s.handle_command(c, Command::Delete { id: 1 }, None);
    assert!(matches!(r, Response::Deleted));

    // Now reserve-job 2 should succeed
    let r = s.handle_command(c, Command::ReserveJob { id: 2 }, None);
    assert!(
        matches!(r, Response::Reserved { id: 2, .. }),
        "reserve-job should succeed after group completes, got {:?}",
        r
    );
}

#[test]
fn an_aft_job_whose_group_has_no_members_leaves_no_group_behind() {
    // A put asked whether its aft: group was complete by creating a record
    // for it, which nothing removed: one leaked per name, never counted.
    let mut s = make_state();
    let c = register(&mut s);
    for i in 0..3 {
        let resp = s.handle_command(
            c,
            Command::Put {
                pri: 0,
                delay: 0,
                ttr: 10,
                bytes: 1,
                tube: None,
                ext: JobExt {
                    after_group: Some(format!("g{i}").into()),
                    ..Default::default()
                },
            },
            Some(b"x".to_vec()),
        );
        let Response::Inserted(id) = resp else {
            panic!("put: {resp:?}")
        };
        assert!(matches!(
            s.handle_command(c, Command::ReserveWithTimeout { timeout: 0 }, None),
            Response::Reserved { id: r, .. } if r == id
        ));
        s.handle_command(c, Command::Delete { id }, None);
    }
    assert!(s.jobs.is_empty());
    assert!(s.groups.is_empty(), "groups left: {:?}", s.groups.keys());
}

// --- waiting_ct accounting ---

#[test]
fn test_waiting_ct_reserve_blocks() {
    let mut s = make_state();
    let c = register(&mut s);
    let (tx, _rx) = oneshot::channel();
    s.add_waiter(c, tx, None, None);
    assert_eq!(s.stats.waiting_ct, 1);
    assert_eq!(s.tubes.get("default").unwrap().waiters.len(), 1);
}

#[test]
fn test_waiting_ct_fulfilled_waiter_resets() {
    let mut s = make_state();
    let c = register(&mut s);
    let (tx, _rx) = oneshot::channel();
    s.add_waiter(c, tx, None, None);
    assert_eq!(s.stats.waiting_ct, 1);

    // Put a job — process_queue should wake the waiter
    s.handle_command(c, put_cmd(0, 0, 10, 1), Some(b"x".to_vec()));
    assert_eq!(s.stats.waiting_ct, 0);
    assert_eq!(s.tubes.get("default").unwrap().waiters.len(), 0);
}

#[test]
fn test_waiting_ct_disconnect_clears() {
    let mut s = make_state();
    let c1 = register(&mut s);
    let c2 = register(&mut s);

    // c2 watches an extra tube
    s.handle_command(
        c2,
        Command::Watch {
            tube: "foo".into(),
            weight: 1,
        },
        None,
    );

    let (tx1, _rx1) = oneshot::channel();
    s.add_waiter(c1, tx1, None, None);
    let (tx2, _rx2) = oneshot::channel();
    s.add_waiter(c2, tx2, None, None);

    assert_eq!(s.stats.waiting_ct, 2);
    assert_eq!(s.tubes.get("default").unwrap().waiters.len(), 2);
    assert_eq!(s.tubes.get("foo").unwrap().waiters.len(), 1);

    // Disconnect c1 — its waiter should be removed
    s.unregister_conn(c1);
    assert_eq!(s.stats.waiting_ct, 1);
    assert_eq!(s.tubes.get("default").unwrap().waiters.len(), 1);
    assert_eq!(s.tubes.get("foo").unwrap().waiters.len(), 1);
}

// Point an already-ready job at a non-existent external body. make_state has no
// body_store, so fetch_body returns None and do_reserve yields INTERNAL_ERROR —
// simulating a TOAST read failure without a real on-disk store.
fn poison_body(s: &mut ServerState, id: u64) {
    set_body(s, id, BodyRef::External(BodyId(9999), None));
}

/// Swap job `id`'s body, keeping the memory accounting right.
fn set_body(s: &mut ServerState, id: u64, body: BodyRef) {
    let job = s.jobs.get_mut(&id).unwrap();
    let cost = ServerState::job_memory_cost(job);
    job.body = body;
    s.total_job_bytes = s.total_job_bytes - cost + ServerState::job_memory_cost(job);
}

/// A `reserve-batch` counts once as a batch, and each job it hands over
/// counts as a reserve: an empty one adds no reserves.
#[test]
fn test_reserve_batch_counts_one_batch_and_its_jobs() {
    let mut s = make_state();
    let c = register(&mut s);
    for body in [b"a", b"b", b"c"] {
        s.handle_command(c, put_cmd(0, 0, 10, 1), Some(body.to_vec()));
    }
    let reserve_batch = || Command::ReserveBatch {
        count: 5,
        timeout: None,
    };

    let resp = s.handle_command(c, reserve_batch(), None);
    assert!(
        matches!(&resp, Response::ReservedBatch { jobs, .. } if jobs.len() == 3),
        "{resp:?}"
    );
    assert_eq!(s.stats.op_ct[OP_RESERVE], 3);
    assert_eq!(s.stats.op_ct[OP_RESERVE_BATCH], 1);

    let resp = s.handle_command(c, reserve_batch(), None);
    assert_eq!(resp, Response::ReservedBatch { jobs: Vec::new(), more: false });
    assert_eq!(s.stats.op_ct[OP_RESERVE], 3);
    assert_eq!(s.stats.op_ct[OP_RESERVE_BATCH], 2);
}

const MIB: usize = 1024 * 1024;

/// The ids of a `reserve-batch 1000`, sent now.
fn reserve_batch_ids(s: &mut ServerState, conn: u64) -> Vec<u64> {
    let cmd = Command::ReserveBatch {
        count: 1000,
        timeout: None,
    };
    match s.handle_command(conn, cmd, None) {
        // `more` is for a connection with `reserve-meta on`.
        Response::ReservedBatch { jobs, more: false } => jobs.iter().map(|job| job.id).collect(),
        other => panic!("expected RESERVED_BATCH, got {other:?}"),
    }
}

/// A `reserve-batch` stops before its bodies come to more than 16 MiB, and
/// the jobs it leaves are ready for the next, wherever the bodies are kept.
#[test]
fn a_reserve_batch_stops_at_its_byte_limit() {
    let toast = tempfile::tempdir().unwrap();
    for in_toast in [false, true] {
        let mut s = make_state();
        s.max_job_size = MIB as u32;
        if in_toast {
            s.body_store = Some(Arc::new(
                BodyStore::open(toast.path(), crate::body_store::DEFAULT_SEGMENT_SIZE).unwrap(),
            ));
        }
        let c = register(&mut s);
        for _ in 0..20 {
            s.handle_command(c, put_cmd(0, 0, 10, MIB as u32), Some(vec![b'x'; MIB]));
        }
        // One that would fit in what's left, but isn't next.
        s.handle_command(c, put_cmd(1, 0, 10, 1), Some(b"x".to_vec()));
        let external = matches!(s.jobs[&1].body, BodyRef::External(..));
        assert_eq!(external, in_toast);

        // 16 of 1 MiB are the limit exactly.
        assert_eq!(reserve_batch_ids(&mut s, c), (1..=16).collect::<Vec<_>>());
        assert_eq!(s.jobs[&17].state, JobState::Ready);
        assert_eq!(ready_in(&s, "default"), 5);
        assert_eq!(reserve_batch_ids(&mut s, c), (17..=21).collect::<Vec<_>>());
        assert_eq!(s.stats.op_ct[OP_RESERVE], 21);
    }
}

/// With `reserve-meta on`, a batch cut short by its size says so. One that's
/// short because no more jobs are ready, or full, doesn't.
#[test]
fn reserve_meta_says_when_a_reserve_batch_left_jobs_for_its_size() {
    let mut s = make_state();
    s.max_job_size = MIB as u32;
    let c = meta_on(&mut s);
    for _ in 0..20 {
        s.handle_command(c, put_cmd(0, 0, 10, MIB as u32), Some(vec![b'x'; MIB]));
    }
    let mut first_line = |count| {
        let cmd = Command::ReserveBatch {
            count,
            timeout: None,
        };
        let reply = s.handle_command(c, cmd, None).serialize();
        let end = reply.iter().position(|&b| b == b'\r').unwrap();
        String::from_utf8(reply[..end].to_vec()).unwrap()
    };
    assert_eq!(first_line(2), "RESERVED_BATCH 2");
    assert_eq!(first_line(17), "RESERVED_BATCH 16 more=1");
    assert_eq!(first_line(17), "RESERVED_BATCH 2");
    assert_eq!(first_line(17), "RESERVED_BATCH 0");
}

/// A job over the limit by itself, put before `--max-job-size` was lowered,
/// still goes out, alone.
#[test]
fn a_reserve_batch_hands_over_a_job_that_is_over_its_byte_limit() {
    let mut s = make_state();
    s.max_job_size = 20 * MIB as u32;
    let c = register(&mut s);
    for _ in 0..2 {
        let body = vec![b'x'; 17 * MIB];
        s.handle_command(c, put_cmd(0, 0, 10, body.len() as u32), Some(body));
    }
    s.max_job_size = MIB as u32;
    assert_eq!(reserve_batch_ids(&mut s, c), [1]);
    assert_eq!(reserve_batch_ids(&mut s, c), [2]);
}

/// What a parked `reserve-batch` leaves at the limit goes to the next one
/// parked, rather than waiting for another put.
#[test]
fn the_jobs_a_parked_reserve_batch_leaves_go_to_the_next() {
    let mut s = make_state();
    s.max_job_size = MIB as u32;
    let producer = register(&mut s);
    let mut parked: Vec<_> = (0..2)
        .map(|_| {
            let worker = register(&mut s);
            let (tx, rx) = oneshot::channel();
            s.add_waiter(worker, tx, None, Some(1000));
            rx
        })
        .collect();
    let body = vec![b'x'; MIB];
    let jobs = (0..20)
        .map(|_| batch_job(0, &body, JobExt::default()))
        .collect();
    s.handle_command(producer, put_batch(jobs), None);
    let got = parked.iter_mut().map(|rx| match rx.try_recv() {
        Ok(Response::ReservedBatch { jobs, .. }) => jobs.len(),
        other => panic!("expected RESERVED_BATCH, got {other:?}"),
    });
    assert_eq!(got.collect::<Vec<_>>(), [16, 4]);
}

#[test]
fn test_reserve_batch_surfaces_body_store_error() {
    // The only ready job has an unreadable body. A batch reserve must surface
    // INTERNAL_ERROR, not mask the storage fault as an empty RESERVED_BATCH.
    let mut s = make_state();
    let c = register(&mut s);

    let resp = s.handle_command(c, put_cmd(0, 0, 10, 4), Some(b"poof".to_vec()));
    assert_eq!(resp, Response::Inserted(1));
    poison_body(&mut s, 1);

    let resp = s.handle_command(
        c,
        Command::ReserveBatch {
            count: 5,
            timeout: None,
        },
        None,
    );
    assert!(
        matches!(resp, Response::InternalError),
        "expected INTERNAL_ERROR, got {resp:?}"
    );
}

#[test]
fn test_reserve_batch_partial_wins_over_body_store_error() {
    // A healthy job precedes the poison one (same pri ⇒ ordered by id). The
    // batch returns the good job; the unreadable job is auto-buried so it can't
    // wedge the ready heap, and the error is suppressed for this partial-success
    // call.
    let mut s = make_state();
    let c = register(&mut s);

    assert!(matches!(
        s.handle_command(c, put_cmd(0, 0, 10, 4), Some(b"good".to_vec())),
        Response::Inserted(1)
    ));
    assert!(matches!(
        s.handle_command(c, put_cmd(0, 0, 10, 4), Some(b"poof".to_vec())),
        Response::Inserted(2)
    ));
    poison_body(&mut s, 2);

    let resp = s.handle_command(
        c,
        Command::ReserveBatch {
            count: 5,
            timeout: None,
        },
        None,
    );
    match resp {
        Response::ReservedBatch { jobs, .. } => {
            assert_eq!(jobs.len(), 1, "only the healthy job should be returned");
            assert_eq!(jobs[0].id, 1);
        }
        other => panic!("expected RESERVED_BATCH with one job, got {other:?}"),
    }
    // The unreadable job is auto-buried (not left ready to re-wedge the tube).
    assert_eq!(s.jobs.get(&2).unwrap().state, JobState::Buried);
}

#[test]
fn an_unreadable_job_buried_by_a_reserve_stops_holding_its_con_key() {
    let mut s = make_state();
    let c = register(&mut s);
    s.handle_command(c, put_con_cmd(0, 10, 1, "k", 1), Some(b"a".to_vec()));
    s.handle_command(c, put_con_cmd(0, 10, 1, "k", 3), Some(b"b".to_vec()));
    poison_body(&mut s, 1);

    // Nothing was reserved before the failed read, so the batch reports it.
    let resp = s.handle_command(
        c,
        Command::ReserveBatch {
            count: 5,
            timeout: None,
        },
        None,
    );
    assert_eq!(resp, Response::InternalError);
    assert_eq!(s.jobs.get(&1).unwrap().state, JobState::Buried);
    let declared: Vec<u32> = s.cons.get("k").unwrap().declared.keys().copied().collect();
    assert_eq!(declared, [3], "a buried job's limit doesn't count");
}

fn make_wal_state(dir: &std::path::Path, sync_interval: Duration) -> ServerState {
    let mut s = make_state();
    let config = crate::wal::WalConfig {
        sync_interval,
        ..Default::default()
    };
    s.wal = Some(crate::wal::Wal::open(dir, config).unwrap());
    s
}

fn send_put(
    s: &mut ServerState,
    strict: bool,
    conn_id: u64,
    body: &[u8],
    pending: &mut Vec<(oneshot::Sender<Response>, Response)>,
) -> oneshot::Receiver<Response> {
    let (reply_tx, reply_rx) = oneshot::channel();
    let msg = EngineMsg {
        conn_id,
        payload: EnginePayload::Command {
            cmd: put_cmd(0, 0, 60, body.len() as u32),
            body: Some(body.to_vec()),
            reply_tx,
        },
    };
    process_message(s, strict, msg, pending);
    reply_rx
}

/// Strict mode, one group-commit batch: put 1 is buffered and waiting on the
/// batch fsync when put 2's WAL write fails. Neither is durable, so neither
/// may be acked INSERTED. This used to ack both: the failure set `wal = None`,
/// put 2 then went out as an immediate INSERTED, and `sync_wal` reported a
/// missing WAL as a successful sync, so put 1's deferred ack went out too.
#[test]
fn test_strict_batch_wal_write_failure_acks_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = make_wal_state(dir.path(), Duration::ZERO);
    let c = register(&mut s);
    let strict = s.wal_is_strict();
    assert!(strict);

    let mut pending = Vec::new();
    let _rx1 = send_put(&mut s, strict, c, b"a", &mut pending);
    assert_eq!(pending.len(), 1, "put 1 waits on the batch fsync");

    s.wal.as_mut().unwrap().inject_io_failure();
    let mut rx2 = send_put(&mut s, strict, c, b"b", &mut pending);

    assert!(
        !s.sync_wal(),
        "the batch's writes are not durable, so its acks must fail"
    );
    let r2 = rx2.try_recv();
    assert!(
        matches!(r2, Ok(Response::InternalError)),
        "the put whose write failed must not be acked, got {r2:?}"
    );
}

/// Strict-mode puts from 8 connections that all arrive while the server's one
/// thread is held, as an fsync holds it. How many fsyncs they took.
fn syncs_for_puts_that_arrive_together() -> u64 {
    use std::io::{BufRead, Write};
    use std::sync::atomic::Ordering::Relaxed;

    let dir = tempfile::tempdir().unwrap();
    let state = make_wal_state(dir.path(), Duration::ZERO);
    let syncs = state.wal.as_ref().unwrap().sync_counter();

    // The scheduler `tuber server` runs on. `#[tokio::test]`'s has no slot
    // for a task just woken to run next, so it can't show the engine going
    // ahead of the other connections.
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let listener = rt.block_on(TcpListener::bind("127.0.0.1:0")).unwrap();
    let addr = listener.local_addr().unwrap();
    rt.spawn(serve(listener, state, 65535, None));

    let mut clients: Vec<_> = (0..8)
        .map(|_| std::io::BufReader::new(std::net::TcpStream::connect(addr).unwrap()))
        .collect();
    let ask = |client: &mut std::io::BufReader<std::net::TcpStream>, line: &str| {
        client.get_mut().write_all(line.as_bytes()).unwrap();
    };
    let answer = |client: &mut std::io::BufReader<std::net::TcpStream>| {
        let mut line = String::new();
        client.read_line(&mut line).unwrap();
        line
    };
    for client in &mut clients {
        ask(client, "use t\r\n");
        assert_eq!(answer(client), "USING t\r\n");
    }

    let before = syncs.load(Relaxed);
    let (holding, held) = std::sync::mpsc::channel();
    let (release, released) = std::sync::mpsc::channel::<()>();
    rt.spawn(async move {
        holding.send(()).unwrap();
        let _ = released.recv();
    });
    held.recv().unwrap();
    for client in &mut clients {
        ask(client, "put 0 0 60 1\r\na\r\n");
    }
    // A write to a loopback socket can return before the other end can read
    // it, on macOS at least.
    std::thread::sleep(Duration::from_millis(50));
    release.send(()).unwrap();
    for client in &mut clients {
        let line = answer(client);
        assert!(line.starts_with("INSERTED "), "{line:?}");
    }
    syncs.load(Relaxed) - before
}

/// On one thread, the default, a connection that queues a put wakes the
/// engine, which tokio then runs ahead of the other connections: each put had
/// an fsync to itself, however many had arrived (0.35.0 and 0.36.0).
#[test]
fn puts_that_arrive_together_share_an_fsync_on_one_thread() {
    assert_eq!(syncs_for_puts_that_arrive_together(), 1);
}

/// Once the WAL has failed, puts are refused: there is nowhere to persist
/// them. Holds in relaxed mode too, where the failure is usually first seen
/// by the tick's backstop fsync. State changes on existing jobs still apply
/// in memory: at worst a crash redelivers those jobs.
#[test]
fn test_wal_failure_refuses_later_puts() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = make_wal_state(dir.path(), Duration::from_millis(100));
    let c = register(&mut s);

    let resp = s.handle_command(c, put_cmd(0, 0, 60, 1), Some(b"a".to_vec()));
    assert!(matches!(resp, Response::Inserted(1)), "got {resp:?}");

    s.wal.as_mut().unwrap().inject_io_failure();
    assert!(!s.sync_wal(), "the backstop fsync fails");

    let resp = s.handle_command(c, put_cmd(0, 0, 60, 1), Some(b"b".to_vec()));
    assert!(
        matches!(resp, Response::InternalError),
        "a put after the WAL failed must be refused, got {resp:?}"
    );

    let resp = s.handle_command(c, Command::Delete { id: 1 }, None);
    assert!(matches!(resp, Response::Deleted), "got {resp:?}");
}

/// Relaxed mode: a put whose WAL write fails is answered INTERNAL_ERROR, so
/// it must not run either. It used to be queued anyway and handed straight
/// to a parked worker, so a producer retrying after the error got it run
/// twice.
#[test]
fn a_put_whose_wal_write_fails_is_not_run() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = make_wal_state(dir.path(), Duration::from_millis(100));
    let (producer, worker) = (register(&mut s), register(&mut s));
    let (tx, mut rx) = oneshot::channel();
    s.add_waiter(worker, tx, None, None);

    s.wal.as_mut().unwrap().inject_io_failure();
    let resp = s.handle_command(producer, put_cmd(0, 0, 60, 1), Some(b"a".to_vec()));
    assert_eq!(resp, Response::InternalError);
    assert!(rx.try_recv().is_err(), "the worker must not get the job");
    assert!(s.jobs.is_empty(), "nor may it wait in a queue");
    assert_eq!(ready_in(&s, "default"), 0);
}

/// Many tubes, and one worker parked on `jobs` alone.
fn many_tubes_and_a_worker_parked_on_one() -> (ServerState, u64, oneshot::Receiver<Response>) {
    let mut s = make_state();
    for i in 0..10_000 {
        s.ensure_tube(&format!("t{i}"));
    }
    let (producer, worker) = (register(&mut s), register(&mut s));
    s.handle_command(
        worker,
        Command::Watch {
            tube: "jobs".into(),
            weight: 1,
        },
        None,
    );
    s.handle_command(
        worker,
        Command::Ignore {
            tube: "default".into(),
        },
        None,
    );
    let (tx, rx) = oneshot::channel();
    s.add_waiter(worker, tx, None, None);
    (s, producer, rx)
}

/// Tubes searched for a ready job while `f` runs.
fn tubes_looked_at(f: impl FnOnce()) -> u64 {
    let before = TUBES_LOOKED_AT.with(|n| n.get());
    f();
    TUBES_LOOKED_AT.with(|n| n.get()) - before
}

#[test]
fn a_put_looks_for_a_parked_worker_only_in_its_own_tube() {
    // With any worker parked, each put searched every tube on the server,
    // whether or not the worker watched the put's.
    let (mut s, producer, mut rx) = many_tubes_and_a_worker_parked_on_one();
    let n = tubes_looked_at(|| {
        s.handle_command(producer, put_cmd(0, 0, 60, 1), Some(b"a".to_vec()));
    });
    assert!(
        n < 10,
        "a put into a tube nobody waits on searched {n} tubes"
    );
    assert!(rx.try_recv().is_err());

    s.handle_command(
        producer,
        Command::Use {
            tube: "jobs".into(),
        },
        None,
    );
    let n = tubes_looked_at(|| {
        s.handle_command(producer, put_cmd(0, 0, 60, 1), Some(b"b".to_vec()));
    });
    assert!(n < 10, "a put for the parked worker searched {n} tubes");
    assert!(matches!(
        rx.try_recv(),
        Ok(Response::Reserved { id: 2, .. })
    ));
}

#[test]
fn a_put_that_names_its_tube_looks_for_a_parked_worker_only_there() {
    let into_jobs = |body: &[u8]| BatchJob {
        tube: Some("jobs".into()),
        ..batch_job(0, body, JobExt::default())
    };
    let (mut s, producer, mut rx) = many_tubes_and_a_worker_parked_on_one();
    let cmd = Command::Put {
        pri: 0,
        delay: 0,
        ttr: 60,
        bytes: 1,
        tube: Some("jobs".into()),
        ext: JobExt::default(),
    };
    let n = tubes_looked_at(|| {
        s.handle_command(producer, cmd, Some(b"a".to_vec()));
    });
    assert!(n < 10, "the put searched {n} tubes");
    assert!(matches!(
        rx.try_recv(),
        Ok(Response::Reserved { id: 1, .. })
    ));
    assert_eq!(s.conns[&producer].use_tube, "default");

    // A batch whose jobs all name one tube too, though workers are parked on
    // many others.
    let (mut s, producer, mut rx) = many_tubes_and_a_worker_parked_on_one();
    let mut parked = Vec::new();
    for i in 0..100 {
        let worker = register(&mut s);
        let tube = format!("t{i}");
        s.handle_command(worker, Command::Watch { tube, weight: 1 }, None);
        let (tx, rx) = oneshot::channel();
        s.add_waiter(worker, tx, None, None);
        parked.push(rx);
    }
    let n = tubes_looked_at(|| {
        s.handle_command(
            producer,
            put_batch(vec![into_jobs(b"a"), into_jobs(b"b")]),
            None,
        );
    });
    assert!(n < 10, "the batch searched {n} tubes");
    assert!(matches!(
        rx.try_recv(),
        Ok(Response::Reserved { id: 1, .. })
    ));
}

#[test]
fn a_pass_over_parked_workers_looks_only_in_tubes_they_watch() {
    // The tick's pass, and the one after a delete, release, kick or unpause.
    let (mut s, _, _rx) = many_tubes_and_a_worker_parked_on_one();
    let n = tubes_looked_at(|| s.process_queue());
    assert!(n < 10, "searched {n} tubes for one parked worker");
}

#[test]
fn an_idle_tick_doesnt_search_the_tubes_a_parked_worker_watches() {
    // Every 100 ms tick searched each tube the worker watched, though no
    // job was ready anywhere: at 80k tubes, most of a core while idle.
    let mut s = make_state();
    let worker = register(&mut s);
    for i in 0..10_000 {
        s.handle_command(
            worker,
            Command::Watch {
                tube: format!("t{i}"),
                weight: 1,
            },
            None,
        );
    }
    let (tx, mut rx) = oneshot::channel();
    s.add_waiter(worker, tx, None, None);
    let n = tubes_looked_at(|| s.tick());
    assert!(n < 10, "an idle tick searched {n} tubes");
    assert!(rx.try_recv().is_err());
}

#[test]
fn a_freed_job_goes_to_the_longest_waiting_worker_that_watches_its_tube() {
    let mut s = make_state();
    let producer = register(&mut s);
    let mut parked = Vec::new();
    for watches in [&["x"][..], &["y", "x"], &["y"]] {
        let c = register(&mut s);
        s.handle_command(
            c,
            Command::Ignore {
                tube: "default".into(),
            },
            None,
        );
        for &t in watches {
            s.handle_command(
                c,
                Command::Watch {
                    tube: t.into(),
                    weight: 1,
                },
                None,
            );
        }
        let (tx, rx) = oneshot::channel();
        s.add_waiter(c, tx, None, None);
        parked.push(rx);
    }
    for t in ["x", "y"] {
        s.handle_command(
            producer,
            Command::PauseTube {
                tube: t.into(),
                delay: 60,
            },
            None,
        );
        s.handle_command(producer, Command::Use { tube: t.into() }, None);
        s.handle_command(producer, put_cmd(0, 0, 60, 1), Some(t.as_bytes().to_vec()));
    }
    for t in ["x", "y"] {
        s.tubes.get_mut(t).unwrap().unpause_at = None;
    }

    s.process_queue();
    // The first worker takes x's job; y's goes to the second, which arrived
    // before the third.
    let got: Vec<Option<u64>> = parked
        .iter_mut()
        .map(|rx| match rx.try_recv() {
            Ok(Response::Reserved { id, .. }) => Some(id),
            _ => None,
        })
        .collect();
    assert_eq!(got, [Some(1), Some(2), None]);
}

#[test]
#[ignore = "timing, run by hand"]
fn puts_stay_cheap_with_a_worker_parked_on_many_tubes() {
    // The review's case: a worker parked while watching 200,000 tubes, and
    // each put searching every one of them for it. Run with
    // `cargo test --release --lib puts_stay_cheap -- --ignored --nocapture`.
    let time_puts = |park: bool| {
        let mut s = make_state();
        let (producer, worker) = (register(&mut s), register(&mut s));
        for i in 0..200_000 {
            let name = format!("t{i}");
            s.ensure_tube(&name);
            let conn = s.conns.get_mut(&worker).unwrap();
            conn.watch(&name, 1);
        }
        let _rx = park.then(|| {
            let (tx, rx) = oneshot::channel();
            s.add_waiter(worker, tx, None, None);
            rx
        });
        s.handle_command(
            producer,
            Command::Use {
                tube: "elsewhere".into(),
            },
            None,
        );
        let start = Instant::now();
        for _ in 0..1_000 {
            s.handle_command(producer, put_cmd(0, 0, 60, 1), Some(b"x".to_vec()));
        }
        start.elapsed() / 1_000
    };
    let idle = time_puts(false);
    let parked = time_puts(true);
    eprintln!("per put: {idle:?} with no worker parked, {parked:?} with one parked on 200k tubes");
    assert!(parked < idle * 10, "{parked:?} against {idle:?}");
}

#[test]
#[ignore = "timing, run by hand"]
fn watching_and_ignoring_many_tubes_stays_linear() {
    // `watch` and `ignore` looked for the tube in the connection's whole
    // watch list, so watching N tubes one at a time took O(N²) time: 41 s
    // for 200,000. Run with
    // `cargo test --release --lib watching_and_ignoring -- --ignored --nocapture`.
    let time = |n: usize| {
        let mut s = make_state();
        let conn = register(&mut s);
        let names: Vec<String> = (0..n).map(|i| format!("t{i}")).collect();
        for name in &names {
            s.ensure_tube(name);
        }
        let start = Instant::now();
        for name in &names {
            let tube = name.clone();
            s.handle_command(conn, Command::Watch { tube, weight: 1 }, None);
        }
        let watch = start.elapsed();
        let start = Instant::now();
        for name in &names {
            let tube = name.clone();
            s.handle_command(conn, Command::Ignore { tube }, None);
        }
        (watch, start.elapsed())
    };
    let (watch1, ignore1) = time(25_000);
    let (watch2, ignore2) = time(50_000);
    eprintln!(
        "watch: {watch1:?} for 25k tubes, {watch2:?} for 50k; ignore: {ignore1:?}, {ignore2:?}"
    );
    assert!(watch2 < watch1 * 3, "watch: {watch1:?} then {watch2:?}");
    assert!(
        ignore2 < ignore1 * 3,
        "ignore: {ignore1:?} then {ignore2:?}"
    );
}

#[test]
fn no_parked_worker_could_take_a_job_after_any_command_under_random_ops() {
    // A put looks only at its own tube for a parked worker, and a batch only
    // at its jobs'. That is enough only if, after every command, no parked
    // worker could take a job anywhere. Random puts, batches, reserves, parks, deletes, releases, buries,
    // kicks, delays coming due, pauses and disconnects across three tubes
    // sharing con: keys; after each step, check that, and each tube's index
    // of the reserves parked on it.
    const TUBES: [&str; 3] = ["a", "b", "c"];
    let mut served = 0;
    for seed in 1..=8u64 {
        let mut rng = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15);
        let mut next = move |n: u64| {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            rng % n
        };
        let mut s = make_state();
        let producer = register(&mut s);
        let new_worker = |s: &mut ServerState, next: &mut dyn FnMut(u64) -> u64| {
            let c = register(s);
            let first = next(3) as usize;
            for (i, t) in TUBES.iter().enumerate() {
                if i == first || next(3) == 0 {
                    s.handle_command(
                        c,
                        Command::Watch {
                            tube: (*t).into(),
                            weight: 1,
                        },
                        None,
                    );
                }
            }
            s.handle_command(
                c,
                Command::Ignore {
                    tube: "default".into(),
                },
                None,
            );
            c
        };
        let mut workers: Vec<u64> = (0..5).map(|_| new_worker(&mut s, &mut next)).collect();
        let mut parked: HashMap<u64, oneshot::Receiver<Response>> = HashMap::new();

        for step in 0..2000 {
            // A parked worker whose reserve was answered is free again.
            parked.retain(|_, rx| match rx.try_recv() {
                Err(oneshot::error::TryRecvError::Empty) => true,
                Ok(_) => {
                    served += 1;
                    false
                }
                Err(_) => false,
            });
            let w = workers[next(workers.len() as u64) as usize];
            let free = !parked.contains_key(&w);
            let held: Vec<u64> = s.conns[&w].reserved_jobs.clone();
            let pick = |next: &mut dyn FnMut(u64) -> u64| {
                (!held.is_empty()).then(|| held[next(held.len() as u64) as usize])
            };
            let tube = TUBES[next(3) as usize];
            match next(100) {
                0..=29 => {
                    s.handle_command(producer, Command::Use { tube: tube.into() }, None);
                    let mut job = || BatchJob {
                        pri: next(4) as u32,
                        delay: if next(10) == 0 { 60 } else { 0 },
                        ttr: 120,
                        tube: (next(2) == 0).then(|| TUBES[next(3) as usize].into()),
                        ext: JobExt {
                            concurrency_key: (next(10) < 6)
                                .then(|| (["k", "l"][next(2) as usize].into(), 1 + next(2) as u32)),
                            ..Default::default()
                        },
                        body: b"x".to_vec(),
                    };
                    let BatchJob {
                        pri,
                        delay,
                        ttr,
                        tube,
                        ext,
                        body,
                    } = job();
                    if pri == 0 {
                        let jobs = vec![job(), job(), job()];
                        s.handle_command(producer, put_batch(jobs), None);
                    } else {
                        let cmd = Command::Put {
                            pri,
                            delay,
                            ttr,
                            bytes: 1,
                            tube,
                            ext,
                        };
                        s.handle_command(producer, cmd, Some(body));
                    }
                }
                30..=49 if free => {
                    if reserve_now(&mut s, w).is_none() {
                        let (tx, rx) = oneshot::channel();
                        s.add_waiter(w, tx, None, None);
                        parked.insert(w, rx);
                    }
                }
                50..=61 if free => {
                    if let Some(id) = pick(&mut next) {
                        s.handle_command(w, Command::Delete { id }, None);
                    }
                }
                62..=69 if free => {
                    if let Some(id) = pick(&mut next) {
                        let delay = if next(4) == 0 { 60 } else { 0 };
                        s.handle_command(w, Command::Release { id, pri: 0, delay }, None);
                    }
                }
                70..=74 if free => {
                    if let Some(id) = pick(&mut next) {
                        s.handle_command(w, Command::Bury { id, pri: 0, reason: None }, None);
                    }
                }
                75..=79 => {
                    s.handle_command(producer, Command::Use { tube: tube.into() }, None);
                    let bound = 1 + next(3) as u32;
                    s.handle_command(producer, Command::Kick { bound }, None);
                }
                80..=84 => {
                    let mut delayed: Vec<u64> = s
                        .jobs
                        .values()
                        .filter(|j| j.state == JobState::Delayed)
                        .map(|j| j.id)
                        .collect();
                    delayed.sort_unstable();
                    if !delayed.is_empty() {
                        make_due(&mut s, delayed[next(delayed.len() as u64) as usize]);
                    }
                    s.tick();
                }
                85..=89 => {
                    let delay = if next(2) == 0 { 60 } else { 0 };
                    let cmd = Command::PauseTube {
                        tube: tube.into(),
                        delay,
                    };
                    s.handle_command(producer, cmd, None);
                }
                90..=94 => {
                    s.unregister_conn(w);
                    parked.remove(&w);
                    workers.retain(|&x| x != w);
                    workers.push(new_worker(&mut s, &mut next));
                }
                _ => s.tick(),
            }

            for waiter in &s.waiters {
                assert_eq!(
                    s.find_ready_job_for_conn_inner(waiter.conn_id),
                    None,
                    "seed {seed} step {step}: conn {} is parked with a job it could take",
                    waiter.conn_id
                );
            }
            for (name, tube) in &s.tubes {
                let want: std::collections::BTreeSet<u64> = s
                    .waiters
                    .iter()
                    .filter(|w| s.conns[&w.conn_id].watches_tube(name))
                    .map(|w| w.seq)
                    .collect();
                assert_eq!(tube.waiters, want, "seed {seed} step {step} tube {name}");
                assert_eq!(s.waited_tubes.contains(name.as_str()), !want.is_empty());
            }
            assert!(s.waited_tubes.iter().all(|t| s.tubes.contains_key(&**t)));
        }
    }
    eprintln!("parked reserves served: {served}");
    assert!(served > 200, "only {served} parked reserves were served");
}

/// Taking back a put its group held leaves the tube's held count as it was.
#[test]
fn a_held_put_whose_wal_write_fails_is_not_counted_as_held() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = make_wal_state(dir.path(), Duration::from_millis(100));
    let c = register(&mut s);
    let put = |group: Option<&str>, after_group: Option<&str>| Command::Put {
        pri: 0,
        delay: 0,
        ttr: 60,
        bytes: 1,
        tube: None,
        ext: JobExt {
            group: group.map(Into::into),
            after_group: after_group.map(Into::into),
            ..Default::default()
        },
    };
    let resp = s.handle_command(c, put(Some("g"), None), Some(b"a".to_vec()));
    assert_eq!(resp, Response::Inserted(1));

    s.wal.as_mut().unwrap().inject_io_failure();
    let resp = s.handle_command(c, put(None, Some("g")), Some(b"b".to_vec()));
    assert_eq!(resp, Response::InternalError);
    assert_eq!(s.tubes["default"].stat.held_ct, 0);
}

/// Strict mode: a batch whose fsync fails answers its puts INTERNAL_ERROR,
/// and the worker woken by one of them INTERNAL_ERROR too. The job used to
/// stay reserved by that worker, which never heard of it, and go to the next
/// worker when its TTR ran out.
#[test]
fn a_put_in_a_strict_batch_whose_fsync_fails_is_not_run() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = make_wal_state(dir.path(), Duration::ZERO);
    let strict = s.wal_is_strict();
    let (producer, worker) = (register(&mut s), register(&mut s));
    let (tx, mut worker_rx) = oneshot::channel();
    s.add_waiter(worker, tx, None, None);

    let mut pending = Vec::new();
    let mut put_rx = send_put(&mut s, strict, producer, b"a", &mut pending);
    s.wal.as_mut().unwrap().inject_io_failure();
    commit_batch(&mut s, &mut pending);

    assert_eq!(put_rx.try_recv(), Ok(Response::InternalError));
    assert_eq!(worker_rx.try_recv(), Ok(Response::InternalError));
    assert!(s.jobs.is_empty(), "the job must be gone, not left reserved");
    assert!(s.conns[&worker].reserved_jobs.is_empty());
    assert_eq!(s.stats.reserved_ct, 0);
}

fn con_set(
    s: &mut ServerState,
    c: u64,
    limit: Setting<u32>,
    interval: Setting<Duration>,
) -> Response {
    s.handle_command(c, con_set_cmd("k", limit, interval), None)
}

fn rate_set(s: &mut ServerState, c: u64, ms: Option<u64>) -> Response {
    let rs = RateSet {
        key: "k".into(),
        interval: ms.map(Duration::from_millis),
        if_interval: None,
    };
    s.handle_command(c, Command::RateSet(rs), None)
}

/// Clients send their settings each time they connect, so one that changes
/// nothing mustn't cost a write.
#[test]
fn con_set_writes_only_a_limit_that_changes() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = make_wal_state(dir.path(), Duration::from_millis(100));
    let c = register(&mut s);
    let written = |s: &ServerState| s.wal.as_ref().unwrap().total_disk_bytes();

    con_set(&mut s, c, Setting::Set(4), Setting::Keep);
    let one = written(&s);
    con_set(&mut s, c, Setting::Set(4), Setting::Keep);
    let interval = Setting::Set(Duration::from_secs(1));
    con_set(&mut s, c, Setting::Keep, interval);
    assert_eq!(written(&s), one, "no change of limit");
    con_set(&mut s, c, Setting::Set(5), Setting::Keep);
    assert!(written(&s) > one);

    // Clearing both drops the key's entry, its record with it.
    con_set(&mut s, c, Setting::Clear, Setting::Clear);
    assert!(s.cons.get("k").is_none());
    let cleared = written(&s);
    con_set(&mut s, c, Setting::Clear, Setting::Keep);
    assert_eq!(written(&s), cleared, "nothing to clear");

    drop(s);
    assert!(reopen(dir.path()).cons.get("k").is_none());
}

/// Reserve job `id` on a new connection, then lose it for `reason`.
fn lose(s: &mut ServerState, id: u64, reason: StateChangeReason) {
    let c = register(s);
    let got = s.handle_command(c, Command::ReserveJob { id }, None);
    assert!(matches!(got, Response::Reserved { .. }), "{got:?}");
    if reason == StateChangeReason::Disconnect {
        s.unregister_conn(c);
    } else {
        s.jobs.get_mut(&id).unwrap().deadline_at = Some(Instant::now());
        s.conns.get_mut(&c).unwrap().min_deadline = None;
        s.tick();
    }
}

#[test]
fn a_job_lost_again_and_again_backs_off_then_is_buried() {
    for reason in [StateChangeReason::Timeout, StateChangeReason::Disconnect] {
        let mut s = make_state();
        let c = register(&mut s);
        let put = Command::Put {
            pri: 10,
            delay: 0,
            ttr: 60,
            bytes: 1,
            tube: None,
            ext: JobExt {
                group: Some("g".into()),
                concurrency_key: Some(("k".into(), 1)),
                ..Default::default()
            },
        };
        s.handle_command(c, put, Some(b"x".to_vec()));

        lose(&mut s, 1, reason);
        assert_eq!(s.jobs[&1].state, JobState::Ready, "{reason:?}");
        assert_eq!((s.ready_ct, s.stats.urgent_ct), (1, 1));

        for base in [30, 60, 120] {
            lose(&mut s, 1, reason);
            let job = &s.jobs[&1];
            assert_eq!(job.state, JobState::Delayed, "{reason:?}");
            assert_eq!(
                job.deadline_at.map(|at| (at, 1)),
                s.tubes["default"].delay.peek().map(|(k, _)| *k)
            );
            let left = job.deadline_at.unwrap() - Instant::now();
            let (least, most) = (base * 800 - 1000, base * 1200);
            assert!(
                (least..=most).contains(&left.as_millis()),
                "{base}: {left:?}"
            );
            assert!(job.delay >= left, "{:?}", job.delay);
            assert_eq!((s.ready_ct, s.stats.urgent_ct), (0, 0));
        }

        lose(&mut s, 1, reason);
        let (job, tube) = (&s.jobs[&1], &s.tubes["default"]);
        assert_eq!(job.state, JobState::Buried, "{reason:?}");
        assert_eq!((job.loss_streak, job.bury_ct), (5, 1));
        assert_eq!(job.timeout_ct + job.disconnect_ct, 5);
        assert_eq!(tube.buried, [1]);
        assert_eq!(
            (tube.stat.total_bury_ct, tube.stat.total_loss_bury_ct),
            (1, 1)
        );
        assert_eq!((s.stats.buried_ct, s.stats.loss_bury_ct), (1, 1));
        assert_eq!((s.stats.reserved_ct, tube.stat.reserved_ct), (0, 0));
        // As a worker's own bury, it holds its group back, and frees its key.
        assert_eq!(s.groups["g"].buried, 1);
        assert_eq!(s.cons.running_keys(), 0);

        s.handle_command(c, Command::Kick { bound: 1 }, None);
        assert_eq!(
            (s.jobs[&1].state, s.jobs[&1].loss_streak),
            (JobState::Ready, 0)
        );
    }
}

/// A worker that gives a job up is running, so the job's next loss is its
/// first again. So is a kicked job's: whatever lost it may have been fixed.
#[test]
fn a_release_bury_or_kick_starts_a_job_s_losses_again() {
    let id = 1;
    let reserve = || Command::ReserveJob { id };
    for commands in [
        vec![
            reserve(),
            Command::Release {
                id,
                pri: 0,
                delay: 0,
            },
        ],
        vec![reserve(), Command::Bury { id, pri: 0, reason: None }],
        vec![Command::KickJob { id }],
        vec![Command::Kick { bound: 1 }],
    ] {
        let mut s = make_state();
        let c = register(&mut s);
        s.handle_command(c, put_cmd(0, 0, 60, 1), Some(b"x".to_vec()));
        for _ in 0..2 {
            lose(&mut s, 1, StateChangeReason::Disconnect);
        }
        assert_eq!(s.jobs[&1].loss_streak, 2);
        for cmd in commands {
            s.handle_command(c, cmd, None);
        }
        assert_eq!(s.jobs[&1].loss_streak, 0);
        lose(&mut s, 1, StateChangeReason::Disconnect);
        assert_eq!(s.jobs[&1].state, JobState::Ready);
    }
}

#[test]
fn a_lost_job_s_wait_is_capped_and_either_flag_can_be_off() {
    let secs = |policy: LossPolicy, losses, random| {
        policy.delay_after(losses, random).map(|d| d.as_secs())
    };
    let never_bury = LossPolicy {
        max_losses: 0,
        ..LossPolicy::default()
    };
    for losses in [6, 40, u32::MAX] {
        assert_eq!(secs(never_bury, losses, 0), Some(240));
        assert_eq!(secs(never_bury, losses, 200), Some(300));
        assert_eq!(secs(never_bury, losses, 400), Some(360));
    }
    let no_wait = LossPolicy {
        delay: Duration::ZERO,
        ..LossPolicy::default()
    };
    assert_eq!(secs(no_wait, 4, 7), Some(0));
    assert_eq!(secs(no_wait, 5, 7), None);
}

/// Jobs sort in the order they were buried even if the clock goes back.
#[test]
fn a_bury_is_after_the_last_whatever_the_clock_says() {
    let mut s = make_state();
    let now = s.next_buried_at();
    let ahead = now + 3_600_000_000_000;
    s.last_buried_at = ahead;
    let (a, b) = (s.next_buried_at(), s.next_buried_at());
    assert!(ahead < a && a < b, "{ahead} {a} {b}");
}

#[test]
fn rate_set_writes_only_an_interval_that_changes() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = make_wal_state(dir.path(), Duration::from_millis(100));
    let c = register(&mut s);
    let written = |s: &ServerState| s.wal.as_ref().unwrap().total_disk_bytes();
    let alive = |s: &ServerState| s.wal.as_ref().unwrap().alive_bytes();
    let none = alive(&s);

    rate_set(&mut s, c, Some(500));
    let (one, held) = (written(&s), alive(&s));
    assert!(held > none);
    rate_set(&mut s, c, Some(500));
    assert_eq!(written(&s), one, "no change");
    rate_set(&mut s, c, Some(1000));
    assert!(written(&s) > one);
    assert_eq!(alive(&s), held, "the old record is released");

    // Clearing it drops the key's entry, its record with it.
    rate_set(&mut s, c, None);
    assert!(s.rates.get("k").is_none());
    assert_eq!(alive(&s), none);
    let cleared = written(&s);
    rate_set(&mut s, c, None);
    assert_eq!(written(&s), cleared, "nothing to clear");
    assert!(s.rates.get("k").is_none());

    drop(s);
    assert!(reopen(dir.path()).rates.get("k").is_none());
}

/// As a delete does, they take effect in memory: a pause is most wanted when
/// things are going wrong.
#[test]
fn settings_still_apply_once_the_wal_has_failed() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = make_wal_state(dir.path(), Duration::from_millis(100));
    let c = register(&mut s);
    s.wal.as_mut().unwrap().inject_io_failure();

    let resp = con_set(&mut s, c, Setting::Set(0), Setting::Keep);
    assert!(
        matches!(resp, Response::ConSet { limit: 0, .. }),
        "{resp:?}"
    );
    assert!(s.wal_failed);
    let pause = Command::PauseTube {
        tube: "default".into(),
        delay: 60,
    };
    assert_eq!(s.handle_command(c, pause, None), Response::Paused);
    rate_set(&mut s, c, Some(500));

    assert!(s.cons.blocked("k", 1, Instant::now()));
    assert!(s.tubes["default"].is_paused());
    assert_eq!(s.rates.interval("k"), Some(Duration::from_millis(500)));
}

/// A pause's record pins its segment, so it's let go once the pause is over,
/// on a tube that's kept as on one that isn't.
#[test]
fn a_pause_s_record_is_released_when_it_ends() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = make_wal_state(dir.path(), Duration::from_millis(100));
    let c = register(&mut s);
    s.ensure_tube("idle");
    let alive = |s: &ServerState| s.wal.as_ref().unwrap().alive_bytes();
    let before = alive(&s);
    for tube in ["default", "idle"] {
        let pause = Command::PauseTube {
            tube: tube.into(),
            delay: 60,
        };
        assert_eq!(s.handle_command(c, pause, None), Response::Paused);
    }
    s.tick();
    assert!(alive(&s) > before, "held while paused");

    for tube in ["default", "idle"] {
        s.tubes.get_mut(tube).unwrap().unpause_at = Some(Instant::now());
    }
    s.tick();
    assert_eq!(alive(&s), before);
    assert!(!s.tubes.contains_key("idle"));
}

/// A put taken back leaves nothing behind: its idp: key is free, its group
/// no longer waits on it, its con: limit is gone, and the memory accounting
/// matches the jobs left.
#[test]
fn a_put_taken_back_leaves_no_trace() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = make_wal_state(dir.path(), Duration::ZERO);
    let strict = s.wal_is_strict();
    let c = register(&mut s);
    let (reply_tx, mut rx) = oneshot::channel();
    let msg = EngineMsg {
        conn_id: c,
        payload: EnginePayload::Command {
            cmd: Command::Put {
                pri: 0,
                delay: 0,
                ttr: 60,
                bytes: 1,
                tube: None,
                ext: JobExt {
                    idempotency_key: Some(("k".into(), HeldUntil::Deleted(60))),
                    group: Some("g".into()),
                    concurrency_key: Some(("c".into(), 2)),
                    ..Default::default()
                },
            },
            body: Some(b"a".to_vec()),
            reply_tx,
        },
    };
    let mut pending = Vec::new();
    process_message(&mut s, strict, msg, &mut pending);
    s.wal.as_mut().unwrap().inject_io_failure();
    commit_batch(&mut s, &mut pending);

    assert_eq!(rx.try_recv(), Ok(Response::InternalError));
    let tube = &s.tubes["default"];
    assert!(tube.idempotency_keys.is_empty());
    assert!(
        tube.idempotency_cooldowns.is_empty(),
        "no cooldown, as a delete would"
    );
    assert_eq!(tube.stat.total_jobs_ct, 0);
    assert_eq!(s.stats.total_jobs_ct, 0);
    assert_eq!(s.ready_ct, 0);
    assert_eq!(s.stats.urgent_ct, 0);
    assert_eq!(s.groups.get("g").map_or(0, |g| g.pending), 0);
    assert!(s.cons.is_empty());
    assert_eq!(s.total_job_bytes, recompute_total_job_bytes(&s));
    assert_eq!(s.total_job_bytes, 0);
}

/// The segment file a test WAL in `dir` writes to.
fn wal_segment(dir: &std::path::Path) -> std::path::PathBuf {
    std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| {
            p.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with("binlog.")
        })
        .unwrap()
}

/// Strict mode: dropping a failed WAL flushed its write buffer, putting on
/// disk the records of a batch just answered INTERNAL_ERROR, so a restart
/// could bring them back.
#[test]
fn a_failed_strict_wal_does_not_flush_its_buffer() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = make_wal_state(dir.path(), Duration::ZERO);
    let c = register(&mut s);
    s.handle_command(c, put_cmd(0, 0, 60, 1), Some(b"a".to_vec()));
    assert!(s.sync_wal());
    let synced = std::fs::metadata(wal_segment(dir.path())).unwrap().len();

    s.handle_command(c, put_cmd(0, 0, 60, 1), Some(b"b".to_vec()));
    s.wal.as_mut().unwrap().inject_io_failure();
    assert!(!s.sync_wal());
    assert_eq!(
        std::fs::metadata(wal_segment(dir.path())).unwrap().len(),
        synced
    );
}

/// Relaxed mode: the buffer holds writes already acked, such as a delete,
/// which a crash would lose but a failed WAL needn't. It is flushed as
/// before; dropping it would bring a deleted job back on restart.
#[test]
fn a_failed_relaxed_wal_still_flushes_acked_writes() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = make_wal_state(dir.path(), Duration::from_millis(100));
    let c = register(&mut s);
    s.handle_command(c, put_cmd(0, 0, 60, 1), Some(b"a".to_vec()));
    assert!(s.sync_wal());
    let synced = std::fs::metadata(wal_segment(dir.path())).unwrap().len();

    let resp = s.handle_command(c, Command::Delete { id: 1 }, None);
    assert_eq!(resp, Response::Deleted);
    s.wal.as_mut().unwrap().inject_io_failure();
    assert!(!s.sync_wal());
    assert!(std::fs::metadata(wal_segment(dir.path())).unwrap().len() > synced);
}

/// A test's stand-in for [`exit_after_wal_failure`], which would end the
/// test run.
fn exited() -> ! {
    panic!("exited after a WAL failure")
}

/// A server exits when its WAL fails, as PostgreSQL panics: nothing written
/// since the last sync can be trusted, and its restart recovers from what's
/// on disk.
#[test]
#[should_panic(expected = "exited after a WAL failure")]
fn a_server_exits_when_its_wal_fails() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = make_wal_state(dir.path(), Duration::ZERO);
    s.exit_on_wal_failure = Some(exited);
    let c = register(&mut s);
    s.wal.as_mut().unwrap().inject_io_failure();
    s.handle_command(c, put_cmd(0, 0, 60, 1), Some(b"a".to_vec()));
    let _ = s.sync_wal();
}

/// And when a TOAST fsync fails, compaction's included, which the WAL has no
/// part in: the tick's sync finds TOAST stopped.
#[test]
#[should_panic(expected = "exited after a WAL failure")]
fn a_server_exits_when_a_toast_fsync_fails() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = make_wal_state(dir.path(), Duration::from_millis(100));
    let bs = Arc::new(crate::body_store::BodyStore::open(&dir.path().join("toast"), 4096).unwrap());
    s.wal.as_mut().unwrap().set_body_store(Arc::clone(&bs));
    s.body_store = Some(Arc::clone(&bs));
    s.exit_on_wal_failure = Some(exited);

    bs.write_body(&[7; 300]).unwrap();
    bs.inject_faults(crate::body_store::Faults {
        fsyncs: true,
        failures: Some(1),
        ..Default::default()
    });
    assert!(bs.fsync().is_err());
    s.wal.as_mut().unwrap().note_toast_progress();
    let _ = s.sync_wal();
}

/// `stats` output, as text.
fn stats_text(s: &mut ServerState, c: u64) -> String {
    match s.handle_command(c, Command::Stats, None) {
        Response::Ok(data) => String::from_utf8(data).unwrap(),
        other => panic!("expected Ok, got {other:?}"),
    }
}

#[test]
fn test_stats_say_whether_the_wal_is_on() {
    let mut s = make_state();
    let c = register(&mut s);
    let stats = stats_text(&mut s, c);
    assert!(stats.contains("binlog-enabled: false\n"), "{stats}");

    let dir = tempfile::tempdir().unwrap();
    let mut s = make_wal_state(dir.path(), Duration::from_millis(100));
    let c = register(&mut s);
    s.handle_command(c, put_cmd(0, 0, 60, 1), Some(b"a".to_vec()));
    let stats = stats_text(&mut s, c);
    assert!(stats.contains("binlog-enabled: true\n"), "{stats}");
}

// --- Recurring schedules: firing ---

/// Sync `entries` — (name, tags and spec) — for owner "app" into tube "jobs".
fn sync_schedules(s: &mut ServerState, c: u64, entries: &[(&str, &str)]) {
    let resp = s.handle_command(c, Command::ScheduleBegin { owner: "app".into() }, None);
    assert_eq!(resp, Response::Syncing("app".into()));
    for (name, rest) in entries {
        let line = format!("schedule-put {name} jobs 0 0 60 2 {rest}");
        let cmd = protocol::parse_line(line.as_bytes()).unwrap();
        assert_eq!(s.handle_command(c, cmd, Some(b"{}".to_vec())), Response::Staged);
    }
    let resp = s.handle_command(c, Command::ScheduleCommit, None);
    assert!(matches!(resp, Response::Synced(_)), "got {resp:?}");
}

fn next_fire(s: &ServerState, name: &str) -> jiff::Timestamp {
    s.schedules.get("app", name).unwrap().next_fire.unwrap()
}

fn fired(s: &ServerState, name: &str) -> u64 {
    s.schedules.get("app", name).unwrap().stats.fires()
}

fn ready_in(s: &ServerState, tube: &str) -> usize {
    s.tubes.get(tube).map_or(0, |t| t.ready.len())
}

fn mins(n: i64) -> jiff::SignedDuration {
    jiff::SignedDuration::from_mins(n)
}

fn secs(n: i64) -> jiff::SignedDuration {
    jiff::SignedDuration::from_secs(n)
}

/// Reserve job `id` of tube "jobs", and bury it.
fn fail_job(s: &mut ServerState, c: u64, id: u64) {
    let got = s.handle_command(c, Command::ReserveJob { id }, None);
    assert!(matches!(got, Response::Reserved { .. }), "{got:?}");
    let bury = Command::Bury { id, pri: 0, reason: None };
    assert_eq!(s.handle_command(c, bury, None), Response::Buried);
}

#[test]
fn a_fire_that_kicks_a_buried_job_wakes_a_parked_worker() {
    let mut s = make_state();
    let c = register(&mut s);
    s.handle_command(c, Command::Watch { tube: "jobs".into(), weight: 1 }, None);
    sync_schedules(&mut s, c, &[("poll", "idp:poll every 1m")]);
    s.fire_due_schedules(next_fire(&s, "poll"));
    fail_job(&mut s, c, 1);

    let (tx, mut parked) = oneshot::channel();
    s.add_waiter(c, tx, None, None);
    s.fire_due_schedules(next_fire(&s, "poll"));
    let got = parked.try_recv().expect("the parked worker got no job");
    assert!(matches!(got, Response::Reserved { id: 1, .. }), "{got:?}");
    assert_eq!(s.jobs.len(), 1);
}

#[test]
fn schedule_fires_at_its_tick_and_not_before() {
    let mut s = make_state();
    let c = register(&mut s);
    sync_schedules(&mut s, c, &[("ping", "every 60s")]);
    let t = next_fire(&s, "ping");

    s.fire_due_schedules(t - secs(1));
    assert_eq!(ready_in(&s, "jobs"), 0, "a sync fires nothing, and nor does an early tick");

    s.fire_due_schedules(t);
    assert_eq!(ready_in(&s, "jobs"), 1);
    assert_eq!(next_fire(&s, "ping"), t + mins(1));
    let e = s.schedules.get("app", "ping").unwrap();
    assert_eq!(e.last_fire, Some(t));
    assert_eq!(e.stats.last_result.as_deref(), Some("INSERTED 1"));

    // The same tick again fires nothing more.
    s.fire_due_schedules(t);
    assert_eq!(ready_in(&s, "jobs"), 1);
}

#[test]
fn missed_ticks_fire_once() {
    let mut s = make_state();
    let c = register(&mut s);
    sync_schedules(&mut s, c, &[("ping", "every 60s")]);
    let t = next_fire(&s, "ping");

    // Ten ticks passed unfired: one fire, then the schedule carries on.
    s.fire_due_schedules(t + mins(10) + secs(30));
    assert_eq!(fired(&s, "ping"), 1);
    assert_eq!(next_fire(&s, "ping"), t + mins(11));
}

#[test]
fn catchup_zero_never_fires_a_missed_tick() {
    let mut s = make_state();
    let c = register(&mut s);
    sync_schedules(&mut s, c, &[("ping", "catchup:0 every 60s")]);
    let t = next_fire(&s, "ping");

    s.fire_due_schedules(t + mins(10) + secs(30));
    assert_eq!(fired(&s, "ping"), 0);
    assert_eq!(next_fire(&s, "ping"), t + mins(11));

    // A tick fired a little late is on time, not missed.
    s.fire_due_schedules(t + mins(11) + secs(2));
    assert_eq!(fired(&s, "ping"), 1);
}

#[test]
fn catchup_bound_fires_only_a_recent_missed_tick() {
    let mut s = make_state();
    let c = register(&mut s);
    sync_schedules(&mut s, c, &[("ping", "catchup:30 every 60s")]);
    let t = next_fire(&s, "ping");

    // The latest missed tick, t+10m, is 40 s old: past the bound.
    s.fire_due_schedules(t + mins(10) + secs(40));
    assert_eq!(fired(&s, "ping"), 0);

    // The latest missed tick, t+12m, is 20 s old: within it.
    s.fire_due_schedules(t + mins(12) + secs(20));
    assert_eq!(fired(&s, "ping"), 1);
}

#[test]
fn a_backward_clock_step_fires_nothing_again() {
    let mut s = make_state();
    let c = register(&mut s);
    sync_schedules(&mut s, c, &[("ping", "every 60s")]);
    let t = next_fire(&s, "ping");

    s.fire_due_schedules(t + mins(10));
    assert_eq!(fired(&s, "ping"), 1);
    for back in [mins(5), mins(1), secs(1)] {
        s.fire_due_schedules(t + mins(10) - back);
    }
    assert_eq!(fired(&s, "ping"), 1);
}

#[test]
fn schedule_fire_records_dedups_and_buried_streak() {
    let mut s = make_state();
    let c = register(&mut s);
    sync_schedules(&mut s, c, &[("rollup", "idp:rollup every 60s")]);
    let t = next_fire(&s, "rollup");

    s.fire_due_schedules(t);
    s.fire_due_schedules(t + mins(1));
    {
        let st = &s.schedules.get("app", "rollup").unwrap().stats;
        assert_eq!((st.inserted, st.deduped.ready), (1, 1));
        assert_eq!(st.last_result.as_deref(), Some("INSERTED 1 READY"));
    }

    // The job fails each time it's tried. Each fire kicks it, and counts as
    // having found it buried, not as one that found its key in cooldown.
    for i in 2..=3 {
        fail_job(&mut s, c, 1);
        s.fire_due_schedules(t + mins(i));
    }
    let st = &s.schedules.get("app", "rollup").unwrap().stats;
    assert_eq!((st.deduped.buried, st.deduped.deleted, st.buried_streak), (2, 0, 2));
    assert_eq!(st.last_result.as_deref(), Some("INSERTED 1 KICKED"));
    assert_eq!(s.tubes["jobs"].stat.idp_dedups.buried, 2, "counted on the tube too");

    // One whose body is gone takes the entry's, and is the same failure.
    poison_body(&mut s, 1);
    s.handle_command(c, Command::Watch { tube: "jobs".into(), weight: 1 }, None);
    let reserve = Command::ReserveWithTimeout { timeout: 0 };
    assert_eq!(s.handle_command(c, reserve, None), Response::InternalError);
    s.fire_due_schedules(t + mins(4));
    let st = &s.schedules.get("app", "rollup").unwrap().stats;
    assert_eq!((st.deduped.buried, st.buried_streak), (3, 3));
    assert_eq!(st.last_result.as_deref(), Some("INSERTED 1 KICKED"));
    assert!(s.fetch_body(&s.jobs[&1]).is_some());

    // Any other result ends the run.
    s.fire_due_schedules(t + mins(5));
    let st = &s.schedules.get("app", "rollup").unwrap().stats;
    assert_eq!((st.deduped.ready, st.buried_streak), (2, 0));
}

#[test]
fn a_full_memory_budget_does_not_hide_a_schedule_s_buried_job() {
    // A fire that kicks the buried job adds none, so no room is needed for
    // one. Refused anyway, it left the job buried, and reset the streak that
    // alerts on this.
    let mut s = make_state();
    let c = register(&mut s);
    sync_schedules(&mut s, c, &[("rollup", "idp:rollup every 60s")]);
    let t = next_fire(&s, "rollup");
    s.fire_due_schedules(t);
    s.max_job_bytes = Some(s.memory_in_use());
    for i in 1..=2 {
        fail_job(&mut s, c, 1);
        s.fire_due_schedules(t + mins(i));
    }
    assert_eq!(s.jobs[&1].state, JobState::Ready);
    let st = &s.schedules.get("app", "rollup").unwrap().stats;
    assert_eq!(
        (st.rejected, st.deduped.buried, st.buried_streak),
        (0, 2, 2)
    );
}

// --- Recurring schedules: persistence ---

/// A server started on `dir`'s binlog, as at a restart.
fn reopen(dir: &std::path::Path) -> ServerState {
    start_on(dir, false).unwrap()
}

/// A start on `dir`, with `--wal-skip-corrupt` or not.
fn start_on(dir: &std::path::Path, wal_skip_corrupt: bool) -> std::io::Result<ServerState> {
    build_state(StateConfig {
        max_job_size: 65535,
        max_job_bytes: None,
        max_storage_bytes: Some(1 << 30),
        wal_dir: Some(dir),
        sync_interval: Duration::from_millis(100),
        migrate_wal: false,
        wal_skip_corrupt,
        promote: false,
        wal_format: crate::wal::WAL_VERSION,
        loss_policy: LossPolicy::default(),
        name: None,
        fd_budget: Arc::new(FdBudget::new(Some(0))),
        status: Arc::default(),
        mirror: None,
        segment_sizes: SegmentSizes::default(),
    })
}

/// Copy what's on disk in `from` to `to`, as a crash would leave it: what
/// the WAL still holds in its buffer is lost.
fn copy_dir(from: &std::path::Path, to: &std::path::Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let path = entry.unwrap().path();
        let dest = to.join(path.file_name().unwrap());
        if path.is_dir() {
            copy_dir(&path, &dest);
        } else {
            std::fs::copy(&path, &dest).unwrap();
        }
    }
}

#[test]
fn schedules_survive_a_restart_in_the_wal_alone() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = reopen(dir.path());
    let c = register(&mut s);
    sync_schedules(&mut s, c, &[("ping", "every 60s")]);
    let t = next_fire(&s, "ping");
    s.fire_due_schedules(t);
    drop(s);
    for name in ["schedules", "schedules.fired"] {
        assert!(!dir.path().join(name).exists(), "{name} beside the WAL");
    }

    let s = reopen(dir.path());
    let e = s.schedules.get("app", "ping").unwrap();
    assert_eq!(e.last_fire, Some(t));
    assert_eq!(e.next_fire, Some(t + mins(1)));
}

#[test]
fn a_fire_is_on_disk_before_its_job_is_put() {
    // At most once: a crash after the put mustn't fire the tick again, so
    // the stamp is synced first, not left in the WAL's buffer.
    let dir = tempfile::tempdir().unwrap();
    let mut s = reopen(dir.path());
    let c = register(&mut s);
    sync_schedules(&mut s, c, &[("ping", "every 60s")]);
    let t = next_fire(&s, "ping");
    s.fire_due_schedules(t);
    assert_eq!(ready_in(&s, "jobs"), 1);
    let crashed = tempfile::tempdir().unwrap();
    copy_dir(dir.path(), crashed.path());
    drop(s);

    let mut s = reopen(crashed.path());
    assert_eq!(s.schedules.get("app", "ping").unwrap().last_fire, Some(t));
    s.fire_due_schedules(t + secs(1));
    assert_eq!(fired(&s, "ping"), 0, "the tick isn't fired again");
}

#[test]
fn a_schedule_set_in_the_oldest_segment_is_carried_forward() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = make_state();
    let config = crate::wal::WalConfig {
        max_file_size: Some(1024),
        ..Default::default()
    };
    s.wal = Some(crate::wal::Wal::open(dir.path(), config).unwrap());
    let c = register(&mut s);
    sync_schedules(&mut s, c, &[("report", "@yearly")]);
    let first = dir.path().join("binlog.000001");
    assert!(first.exists());

    // Churn until compaction has moved the set on and GC taken the segment.
    for _ in 0..200 {
        let id = match s.handle_command(c, put_cmd(0, 0, 60, 1), Some(b"x".to_vec())) {
            Response::Inserted(id) => id,
            other => panic!("expected Inserted, got {other:?}"),
        };
        assert_eq!(s.handle_command(c, Command::Delete { id }, None), Response::Deleted);
        s.tick();
        assert!(s.sync_wal());
    }
    assert!(!first.exists(), "the oldest segment was collected");
    drop(s);

    let s = reopen(dir.path());
    assert!(s.schedules.get("app", "report").is_some());
}

#[test]
fn schedule_files_from_an_earlier_tuber_move_into_the_wal() {
    let dir = tempfile::tempdir().unwrap();
    let t = {
        let mut s = make_state();
        let c = register(&mut s);
        sync_schedules(&mut s, c, &[("ping", "every 60s")]);
        let t = next_fire(&s, "ping");
        s.fire_due_schedules(t);
        crate::schedule::store::write_files(dir.path(), &s.schedules).unwrap();
        t
    };

    let s = reopen(dir.path());
    assert_eq!(s.schedules.get("app", "ping").unwrap().last_fire, Some(t));
    for name in ["schedules", "schedules.fired"] {
        assert!(!dir.path().join(name).exists(), "{name} left behind");
    }
    drop(s);

    let s = reopen(dir.path());
    let e = s.schedules.get("app", "ping").unwrap();
    assert_eq!(e.last_fire, Some(t), "restored from the WAL");
}

#[test]
fn a_schedule_commit_the_wal_cannot_take_is_an_internal_error() {
    // The set stands in memory, as a put whose WAL write fails does.
    let dir = tempfile::tempdir().unwrap();
    let mut s = make_wal_state(dir.path(), Duration::from_millis(100));
    let c = register(&mut s);
    s.wal.as_mut().unwrap().inject_io_failure();
    s.handle_command(
        c,
        Command::ScheduleBegin {
            owner: "app".into(),
        },
        None,
    );
    let cmd = protocol::parse_line(b"schedule-put ping jobs 0 0 60 2 every 60s").unwrap();
    s.handle_command(c, cmd, Some(b"{}".to_vec()));
    let resp = s.handle_command(c, Command::ScheduleCommit, None);
    assert_eq!(resp, Response::InternalError);
    assert!(s.wal_failed);
    assert!(s.schedules.get("app", "ping").is_some());
}

/// Sync `app` with an entry per body size, returning the first refusal or
/// the commit's reply.
fn sync_sized(s: &mut ServerState, c: u64, sizes: &[usize]) -> Response {
    let resp = s.handle_command(c, Command::ScheduleBegin { owner: "app".into() }, None);
    assert_eq!(resp, Response::Syncing("app".into()));
    for (i, &len) in sizes.iter().enumerate() {
        let line = format!("schedule-put e{i} jobs 0 0 60 {len} @yearly");
        let cmd = protocol::parse_line(line.as_bytes()).unwrap();
        let resp = s.handle_command(c, cmd, Some(vec![b'x'; len]));
        if resp != Response::Staged {
            s.handle_command(c, Command::ScheduleAbort, None);
            return resp;
        }
    }
    s.handle_command(c, Command::ScheduleCommit, None)
}

#[test]
fn a_schedule_set_over_its_size_cap_is_refused() {
    // An owner's set is one WAL record, written whole on every change. With
    // or without a WAL, so a set that works without -b works with it.
    let mut s = make_state();
    let c = register(&mut s);
    assert_eq!(sync_sized(&mut s, c, &[60_000; 140]), Response::OutOfMemory);
    assert!(s.schedules.is_empty());
    let resp = sync_sized(&mut s, c, &[60_000; 130]);
    assert!(matches!(resp, Response::Synced(_)), "got {resp:?}");
}

#[test]
fn a_schedule_commit_that_grows_its_set_needs_room_for_all_of_it() {
    // The commit writes the whole set again, not just the entry it adds.
    let dir = tempfile::tempdir().unwrap();
    let mut s = reopen(dir.path());
    let c = register(&mut s);
    let resp = sync_sized(&mut s, c, &[50_000; 40]);
    assert!(matches!(resp, Response::Synced(_)), "got {resp:?}");
    let wal = s.wal.as_ref().unwrap();
    let (wal_bytes, reserve) = (wal.total_disk_bytes(), wal.max_file_size() as u64);
    let used = wal_bytes + s.body_store.as_ref().unwrap().total_bytes();
    // Room for the new entry, not for another copy of the set.
    s.max_storage_bytes = Some(used + reserve + 1_000_000);
    let mut grown = vec![50_000; 40];
    grown.push(2);
    assert_eq!(sync_sized(&mut s, c, &grown), Response::OutOfStorage);
    // One that shrinks it still goes through, as a delete does.
    let resp = sync_sized(&mut s, c, &[50_000; 39]);
    assert!(matches!(resp, Response::Synced(_)), "got {resp:?}");
}

#[test]
fn an_entry_dropped_at_startup_is_gone_from_the_wal_after_its_owner_s_next_sync() {
    // An entry whose line no longer parses (its zone gone from tzdata, say)
    // is dropped from memory but stays in the stored set. The app's next
    // sync, without it, changes nothing in memory; it must still rewrite
    // the set, or the removed entry comes back once it parses again.
    let dir = tempfile::tempdir().unwrap();
    let mut s = reopen(dir.path());
    let record = |line: &str| crate::wal::ScheduleRecord {
        line: line.into(),
        body: b"{}".to_vec(),
        synced_at: jiff::Timestamp::now(),
        last_fire: None,
    };
    let set = [record("ping jobs 0 0 60 2 every 60s"), record("gone jobs 0 0 60 2 never")];
    s.wal.as_mut().unwrap().write_schedule_set("app", &set).unwrap();
    assert!(s.sync_wal());
    drop(s);

    let mut s = reopen(dir.path());
    assert!(s.schedules.get("app", "gone").is_none());
    let c = register(&mut s);
    s.handle_command(c, Command::ScheduleBegin { owner: "app".into() }, None);
    let cmd = protocol::parse_line(b"schedule-put ping jobs 0 0 60 2 every 60s").unwrap();
    s.handle_command(c, cmd, Some(b"{}".to_vec()));
    let resp = s.handle_command(c, Command::ScheduleCommit, None);
    let unchanged = crate::schedule::SyncCounts {
        unchanged: 1,
        ..Default::default()
    };
    assert_eq!(resp, Response::Synced(unchanged));
    drop(s);

    let mut wal = crate::wal::Wal::open(dir.path(), Default::default()).unwrap();
    wal.replay().unwrap();
    let lines: Vec<String> = wal.take_replayed_schedules().sets["app"]
        .0
        .iter()
        .map(|r| r.line.clone())
        .collect();
    assert_eq!(lines, ["ping jobs 0 0 60 2 every 60s"]);
}

#[test]
fn a_schedule_file_that_cannot_be_removed_does_not_stop_startup() {
    // The WAL holds the schedules; removing the old files only tidies up.
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join("schedules.tmp")).unwrap();
    let mut s = reopen(dir.path());
    let c = register(&mut s);
    sync_schedules(&mut s, c, &[("ping", "every 60s")]);
    drop(s);
    let s = reopen(dir.path());
    assert!(s.schedules.get("app", "ping").is_some());
}

#[test]
fn a_schedule_sync_that_only_respells_a_spec_reaches_the_wal() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = reopen(dir.path());
    let c = register(&mut s);
    sync_schedules(&mut s, c, &[("ping", "every 60s")]);
    sync_schedules(&mut s, c, &[("ping", "every 1m")]);
    assert_eq!(fired(&s, "ping"), 0);
    drop(s);
    let s = reopen(dir.path());
    assert_eq!(
        s.schedules.get("app", "ping").unwrap().line.spec_text,
        "every 1m"
    );
}

#[test]
fn a_schedule_sync_that_changes_nothing_writes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = reopen(dir.path());
    let c = register(&mut s);
    sync_schedules(&mut s, c, &[("ping", "every 60s")]);
    let written = s.wal.as_ref().unwrap().total_disk_bytes();
    sync_schedules(&mut s, c, &[("ping", "every 60s")]);
    assert_eq!(s.wal.as_ref().unwrap().total_disk_bytes(), written);
}

#[test]
fn a_tick_due_while_draining_waits_for_the_drain_to_end() {
    let mut s = make_state();
    let c = register(&mut s);
    sync_schedules(&mut s, c, &[("ping", "every 60s")]);
    let t = next_fire(&s, "ping");

    s.handle_command(c, Command::Drain, None);
    s.fire_due_schedules(t);
    // Neither fired nor stamped: the tick is still due, and `catchup:`
    // decides what becomes of it when the drain ends or the server restarts.
    assert_eq!(fired(&s, "ping"), 0);
    assert_eq!(s.schedules.get("app", "ping").unwrap().last_fire, None);
    assert_eq!(next_fire(&s, "ping"), t);

    s.handle_command(c, Command::Undrain, None);
    s.fire_due_schedules(t + jiff::SignedDuration::from_secs(2));
    assert_eq!(ready_in(&s, "jobs"), 1);
}

#[test]
fn a_tick_due_after_the_wal_failed_waits_for_the_restart() {
    let mut s = make_state();
    let c = register(&mut s);
    sync_schedules(&mut s, c, &[("ping", "every 60s")]);
    let t = next_fire(&s, "ping");

    s.wal_failed = true;
    s.fire_due_schedules(t);
    assert_eq!(fired(&s, "ping"), 0);
    assert_eq!(s.schedules.get("app", "ping").unwrap().last_fire, None);
    assert_eq!(next_fire(&s, "ping"), t);
}

#[test]
fn a_fire_refused_for_memory_is_lost_but_not_recorded_as_a_fire() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = reopen(dir.path());
    let c = register(&mut s);
    sync_schedules(&mut s, c, &[("ping", "every 60s")]);
    let t = next_fire(&s, "ping");

    s.max_job_bytes = Some(s.memory_in_use());
    s.fire_due_schedules(t);
    let e = s.schedules.get("app", "ping").unwrap();
    assert_eq!((e.stats.rejected, e.stats.inserted), (1, 0));
    assert_eq!(e.stats.last_result.as_deref(), Some("OUT_OF_MEMORY"));
    assert_eq!(s.health().refused, 1);
    // Lost like any refused put: the next attempt is the next tick.
    assert_eq!(next_fire(&s, "ping"), t + mins(1));
    // But no job was queued, so last-fire doesn't move — in memory or on
    // disk — and an alert on its staleness still sees the gap.
    assert_eq!(e.last_fire, None);
    drop(s);
    let restored = reopen(dir.path()).schedules;
    assert_eq!(restored.get("app", "ping").unwrap().last_fire, None);
}

#[test]
fn a_fire_refused_as_a_cycle_is_lost_but_not_recorded_as_a_fire() {
    // The entry's jobs join y and wait on x, and x already waits on y, so
    // its fire is refused before anything is queued, as for memory.
    let dir = tempfile::tempdir().unwrap();
    let mut s = reopen(dir.path());
    let c = register(&mut s);
    sync_schedules(&mut s, c, &[("ping", "grp:y aft:x every 60s")]);
    let put = |s: &mut ServerState, group: &str, after: Option<&str>| {
        let cmd = Command::Put {
            pri: 0,
            delay: 0,
            ttr: 60,
            bytes: 1,
            tube: None,
            ext: JobExt {
                group: Some(group.into()),
                after_group: after.map(Into::into),
                ..Default::default()
            },
        };
        s.handle_command(c, cmd, Some(b"x".to_vec()))
    };
    assert_eq!(put(&mut s, "y", None), Response::Inserted(1));
    assert_eq!(put(&mut s, "x", Some("y")), Response::Inserted(2));
    let t = next_fire(&s, "ping");

    s.fire_due_schedules(t);
    let e = s.schedules.get("app", "ping").unwrap();
    assert_eq!((e.stats.rejected, e.stats.inserted), (1, 0));
    assert_eq!(e.stats.last_result.as_deref(), Some("BAD_FORMAT CYCLE"));
    assert_eq!(next_fire(&s, "ping"), t + mins(1));
    assert_eq!(e.last_fire, None);
    drop(s);
    let restored = reopen(dir.path()).schedules;
    assert_eq!(restored.get("app", "ping").unwrap().last_fire, None);
}

#[test]
fn a_fire_whose_body_store_write_fails_is_not_recorded_as_a_fire() {
    // Refused before anything was queued, like a fire refused for memory.
    // The put answers INTERNAL_ERROR, but nothing reached the WAL to come
    // back at a restart.
    let dir = tempfile::tempdir().unwrap();
    let toast = tempfile::tempdir().unwrap();
    let mut s = make_wal_state(dir.path(), Duration::from_millis(100));
    let c = register(&mut s);
    s.body_store = Some(Arc::new(
        crate::body_store::BodyStore::open(toast.path(), 4096).unwrap(),
    ));
    // The first write can't create its segment.
    std::fs::remove_dir_all(toast.path()).unwrap();

    let body = vec![b'x'; crate::job::HEAP_INLINE_MAX + 1];
    let resp = s.handle_command(
        c,
        Command::ScheduleBegin {
            owner: "app".into(),
        },
        None,
    );
    assert_eq!(resp, Response::Syncing("app".into()));
    let line = format!("schedule-put ping jobs 0 0 60 {} every 60s", body.len());
    let cmd = protocol::parse_line(line.as_bytes()).unwrap();
    assert_eq!(s.handle_command(c, cmd, Some(body)), Response::Staged);
    let resp = s.handle_command(c, Command::ScheduleCommit, None);
    assert!(matches!(resp, Response::Synced(_)), "got {resp:?}");
    let t = next_fire(&s, "ping");

    s.fire_due_schedules(t);
    assert!(!s.wal_failed);
    let e = s.schedules.get("app", "ping").unwrap();
    assert_eq!(e.stats.last_result.as_deref(), Some("INTERNAL_ERROR"));
    assert_eq!(ready_in(&s, "jobs"), 0);
    assert_eq!(e.last_fire, None);
    drop(s);
    let restored = reopen(dir.path()).schedules;
    assert_eq!(restored.get("app", "ping").unwrap().last_fire, None);
}

#[test]
fn of_a_tick_s_fires_only_the_one_that_failed_the_wal_is_recorded() {
    // Its record may be on disk and come back at a restart, so it counts
    // as fired. The fires after it are refused before anything is
    // written, like a tick due once the WAL has failed.
    let dir = tempfile::tempdir().unwrap();
    let mut s = reopen(dir.path());
    let c = register(&mut s);
    sync_schedules(&mut s, c, &[("ping", "every 60s"), ("pong", "every 60s")]);
    let t = next_fire(&s, "ping").max(next_fire(&s, "pong"));

    // Both stamps and their sync go through; ping's put fails the WAL.
    s.wal.as_mut().unwrap().inject_io_failure_after(3);
    s.fire_due_schedules(t);
    assert!(s.wal_failed);
    assert_eq!(ready_in(&s, "jobs"), 0);
    let last_fire = |s: &crate::schedule::Schedules, name| s.get("app", name).unwrap().last_fire;
    assert_eq!(last_fire(&s.schedules, "ping"), Some(t));
    assert_eq!(last_fire(&s.schedules, "pong"), None);
    drop(s);

    // Putting pong's stamp back needed the WAL, so after a restart its tick
    // counts as fired too: lost, not caught up. Still at most once.
    let restored = reopen(dir.path()).schedules;
    assert_eq!(last_fire(&restored, "ping"), Some(t));
    assert_eq!(last_fire(&restored, "pong"), Some(t));
}

#[test]
fn a_fire_that_cannot_be_stamped_is_not_put() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = make_wal_state(dir.path(), Duration::from_millis(100));
    let c = register(&mut s);
    sync_schedules(&mut s, c, &[("ping", "every 60s")]);
    let t = next_fire(&s, "ping");

    s.wal.as_mut().unwrap().inject_io_failure();
    s.fire_due_schedules(t);
    assert_eq!(ready_in(&s, "jobs"), 0, "at most once: unstamped means unfired");
    let e = s.schedules.get("app", "ping").unwrap();
    assert_eq!(e.last_fire, None);
    assert_eq!((e.stats.rejected, e.stats.inserted), (1, 0));
    assert_eq!(e.stats.last_result.as_deref(), Some("INTERNAL_ERROR"));
}

#[test]
fn a_fire_stamped_by_a_clock_far_ahead_does_not_silence_the_entry() {
    let mut s = make_state();
    let c = register(&mut s);
    sync_schedules(&mut s, c, &[("ping", "every 60s")]);
    let t = next_fire(&s, "ping");

    // It fires while the clock reads a month ahead, then the clock is put
    // right. Waiting for the clock to pass the bogus last fire would
    // silence the entry for a month: it resumes from now instead.
    s.fire_due_schedules(t + jiff::SignedDuration::from_hours(24 * 30));
    assert_eq!(fired(&s, "ping"), 1);
    s.fire_due_schedules(t + mins(1));
    assert_eq!(next_fire(&s, "ping"), t + mins(2));
    s.fire_due_schedules(t + mins(2));
    assert_eq!(fired(&s, "ping"), 2);
}

#[test]
fn a_sync_under_a_clock_far_ahead_does_not_silence_the_entry() {
    let mut s = make_state();
    let c = register(&mut s);
    sync_schedules(&mut s, c, &[("ping", "every 60s")]);
    let t = next_fire(&s, "ping");
    // As restored from a sync committed while the clock read a month ahead.
    let ahead = t + jiff::SignedDuration::from_hours(24 * 30);
    let e = s.schedules.get_mut("app", "ping").unwrap();
    e.synced_at = ahead;
    e.next_fire = e.line.spec.next_after(ahead);

    s.fire_due_schedules(t);
    assert_eq!(next_fire(&s, "ping"), t + mins(1));
}

#[test]
fn a_large_response_does_not_leave_its_buffer_behind() {
    let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
    let mut buf = Vec::with_capacity(256);
    let mut wire = Vec::new();
    let body = vec![b'x'; 1024 * 1024];
    let resp = Response::ReservedBatch { jobs: vec![ReservedJob {
        id: 1,
        body: body.clone(),
        meta: None,
    }], more: false };
    rt.block_on(send_response(&mut wire, &mut buf, &resp)).unwrap();

    assert_eq!(&wire[wire.len() - body.len() - 2..wire.len() - 2], &body[..]);
    assert!(
        buf.capacity() < body.len(),
        "the connection keeps a {} byte buffer after sending a {} byte body",
        buf.capacity(),
        body.len(),
    );
}

#[test]
fn a_long_command_line_does_not_leave_its_buffer_behind() {
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    rt.block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut client = tokio::net::TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (server, _) = listener.accept().await.unwrap();
        let (reader, _writer) = server.into_split();
        let mut reader = BufReader::new(reader);
        // The longest line there is: a full delete-batch of 20-digit ids.
        let ids = vec![u64::MAX.to_string(); MAX_DELETE_BATCH].join(" ");
        let long = format!("delete-batch {ids}\r\n");
        client.write_all(long.as_bytes()).await.unwrap();
        client.write_all(b"stats\r\n").await.unwrap();

        let (engine_tx, _engine_rx) = mpsc::channel(1);
        let mut line_buf = Vec::new();
        let mut last_activity = Instant::now();
        for expected in [long.as_bytes(), &b"stats\r\n"[..]] {
            line_buf.clear();
            let read =
                read_command_line(&mut reader, &mut line_buf, 1, &engine_tx, None, &mut last_activity)
                    .await;
            assert!(matches!(read, LineRead::Line));
            assert_eq!(line_buf, expected);
        }
        assert!(
            line_buf.capacity() < long.len(),
            "the connection keeps a {} byte line buffer after a {} byte line",
            line_buf.capacity(),
            long.len(),
        );
    });
}

#[test]
fn a_burst_of_jobs_does_not_leave_its_bookkeeping_behind() {
    // Hash maps, heaps and deques keep their capacity when emptied, so a
    // burst that has drained would otherwise hold its peak until restart.
    const N: usize = 30_000;
    let toast = tempfile::tempdir().unwrap();
    let mut s = make_state();
    s.body_store = Some(Arc::new(
        BodyStore::open(toast.path(), crate::body_store::DEFAULT_SEGMENT_SIZE).unwrap(),
    ));
    let c = register(&mut s);
    let body = vec![b'x'; crate::job::HEAP_INLINE_MAX + 1];
    let put = |delay, key: Option<String>| Command::Put {
        pri: 0,
        delay,
        ttr: 60,
        bytes: body.len() as u32,
        tube: None,
        ext: JobExt {
            idempotency_key: key.map(|k| (k, HeldUntil::Deleted(0))),
            ..Default::default()
        },
    };
    for i in 0..N {
        s.handle_command(c, put(0, None), Some(body.clone()));
        s.handle_command(c, put(3600, Some(format!("k{i}"))), Some(body.clone()));
    }
    // Reserve and bury the ready ones, so the buried list peaks too.
    for _ in 0..N {
        let Response::Reserved { id, .. } = s.handle_command(c, Command::Reserve, None) else {
            panic!("expected a reserve");
        };
        s.handle_command(c, Command::Bury { id, pri: 0, reason: None }, None);
    }
    // Kick them back rather than delete them in the job table's order: a
    // delete searches the buried list for its job, from the front.
    assert_eq!(s.handle_command(c, Command::Kick { bound: N as u32 }, None), Response::Kicked(N as u32));
    let ids: Vec<u64> = s.jobs.keys().copied().collect();
    for id in ids {
        assert_eq!(s.handle_command(c, Command::Delete { id }, None), Response::Deleted);
    }
    s.tick();

    let tube = &s.tubes["default"];
    for (what, capacity) in [
        ("job table", s.jobs.capacity()),
        ("ready queue", tube.ready.capacity()),
        ("delay heap", tube.delay.capacity()),
        ("buried list", tube.buried.capacity()),
        ("idp: key index", tube.idempotency_keys.capacity()),
        ("TOAST index", s.body_store.as_ref().unwrap().index_capacity()),
    ] {
        assert!(capacity < N / 2, "the {what} has room for {capacity} after {N} drained");
    }
}

#[test]
fn a_reserved_body_is_written_without_being_copied_into_the_response_buffer() {
    let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
    let mut buf = Vec::with_capacity(256);
    let mut wire = Vec::new();
    let body = vec![b'x'; 1024 * 1024];
    for (what, resp) in [
        ("RESERVED", Response::Reserved { id: 1, body: body.clone(), meta: None }),
        ("FOUND", Response::Found { id: 1, body: body.clone() }),
    ] {
        wire.clear();
        rt.block_on(send_response(&mut wire, &mut buf, &resp)).unwrap();
        let mut expected = Vec::new();
        resp.serialize_into(&mut expected);
        assert!(wire == expected, "{what} went out differently");
        assert_eq!(buf.capacity(), 256, "{what}'s body was copied into the buffer");
    }
}

#[test]
fn a_burst_of_groups_con_keys_and_tubes_does_not_leave_its_bookkeeping_behind() {
    const N: usize = 20_000;
    let mut s = make_state();
    let producer = register(&mut s);
    let worker = register(&mut s);
    for i in 0..N {
        let tube = format!("t{i}");
        s.handle_command(producer, Command::Use { tube: tube.clone() }, None);
        let put = Command::Put {
            pri: 0,
            delay: 0,
            ttr: 60,
            bytes: 1,
            tube: None,
            ext: JobExt {
                group: Some(format!("g{i}")),
                concurrency_key: Some((format!("k{i}"), 1)),
                rate_key: Some(format!("r{i}").into()),
                ..Default::default()
            },
        };
        s.handle_command(producer, put, Some(b"x".to_vec()));
        s.handle_command(worker, Command::Watch { tube, weight: 1 }, None);
    }
    // Reserving the jobs holds their con: keys; deleting them ends their
    // groups.
    let ids: Vec<u64> = s.jobs.keys().copied().collect();
    for &id in &ids {
        let reserved = s.handle_command(worker, Command::ReserveJob { id }, None);
        assert!(matches!(reserved, Response::Reserved { .. }), "{reserved:?}");
    }
    for id in ids {
        assert_eq!(s.handle_command(worker, Command::Delete { id }, None), Response::Deleted);
    }
    // A reserve parked on every tube, then gone with its connection.
    let (tx, _rx) = oneshot::channel();
    s.add_waiter(worker, tx, None, None);
    assert!(s.waited_tubes.len() > N);
    s.unregister_conn(worker);
    s.unregister_conn(producer);
    s.tick();

    for (what, len, capacity) in [
        ("tube table", s.tubes.len(), s.tubes.capacity()),
        ("parked tube set", s.waited_tubes.len(), s.waited_tubes.capacity()),
        ("group table", s.groups.len(), s.groups.capacity()),
        ("con: key table", s.cons.len(), s.cons.capacity()),
        ("rate: key table", s.rates.size().0, s.rates.size().1),
    ] {
        assert!(len <= 1, "the {what} still holds {len}");
        assert!(capacity < N / 2, "the {what} has room for {capacity} after {N} drained");
    }
}

/// Bury `N` jobs, then take each off the front of the buried list with
/// `remove`, as a cleanup loop of `peek-buried` and a command on its id does.
/// Each removal should cost the same whatever is buried behind it.
fn clear_buried_from_the_front(what: &str, remove: impl Fn(&mut ServerState, u64, u64) -> Response) {
    const N: usize = 40_000;
    let mut s = make_state();
    let c = register(&mut s);
    let put = Command::Put {
        pri: 0,
        delay: 0,
        ttr: 60,
        bytes: 1,
        tube: None,
        ext: JobExt::default(),
    };
    for _ in 0..N {
        s.handle_command(c, put.clone(), Some(b"x".to_vec()));
        let Response::Reserved { id, .. } = s.handle_command(c, Command::Reserve, None) else {
            panic!("expected a reserve");
        };
        s.handle_command(c, Command::Bury { id, pri: 0, reason: None }, None);
    }
    let start = Instant::now();
    while let Response::Found { id, .. } = s.handle_command(c, Command::PeekBuried, None) {
        remove(&mut s, c, id);
    }
    let took = start.elapsed();
    assert!(s.tubes["default"].buried.is_empty());
    assert!(
        took < Duration::from_secs(3),
        "{what} of {N} buried jobs, oldest first, took {took:?}"
    );
}

#[test]
fn deleting_buried_jobs_oldest_first_does_not_scan_the_buried_list() {
    clear_buried_from_the_front("delete", |s, c, id| {
        let resp = s.handle_command(c, Command::Delete { id }, None);
        assert_eq!(resp, Response::Deleted);
        resp
    });
}

#[test]
fn kicking_buried_jobs_oldest_first_does_not_scan_the_buried_list() {
    clear_buried_from_the_front("kick-job", |s, c, id| {
        let resp = s.handle_command(c, Command::KickJob { id }, None);
        assert_eq!(resp, Response::KickedOne);
        resp
    });
}

#[test]
fn reserving_buried_jobs_oldest_first_does_not_scan_the_buried_list() {
    clear_buried_from_the_front("reserve-job", |s, c, id| {
        let resp = s.handle_command(c, Command::ReserveJob { id }, None);
        assert!(matches!(resp, Response::Reserved { .. }), "reserve-job {id} got {resp:?}");
        resp
    });
}

#[test]
fn a_long_lived_group_keeps_only_its_waiting_jobs_for_the_cycle_check() {
    // Group x stays open on job 1 while 1,000 of its aft:y jobs come and go.
    // Each was kept as a job x waits on y by; those since kicked or deleted
    // mustn't pile up behind the ones still waiting.
    let mut s = make_state();
    let c = register(&mut s);
    let put = |s: &mut ServerState, delay: u32, group: &str, after: Option<&str>| {
        let cmd = Command::Put {
            pri: 0,
            delay,
            ttr: 120,
            bytes: 1,
            tube: None,
            ext: JobExt {
                group: Some(group.into()),
                after_group: after.map(Into::into),
                ..Default::default()
            },
        };
        match s.handle_command(c, cmd, Some(b"x".to_vec())) {
            Response::Inserted(id) => id,
            other => panic!("put: {other:?}"),
        }
    };
    put(&mut s, 0, "x", None);
    let mut waiting = Vec::new();
    for i in 0..1000 {
        let id = put(&mut s, 60, "x", Some("y"));
        if i % 100 == 0 {
            waiting.push(id);
        } else if i % 2 == 0 {
            assert_eq!(
                s.handle_command(c, Command::KickJob { id }, None),
                Response::KickedOne
            );
        } else {
            assert_eq!(
                s.handle_command(c, Command::Delete { id }, None),
                Response::Deleted
            );
        }
    }
    let kept = s.groups["x"].waits_on["y"].ids.len();
    assert!(
        kept <= 64,
        "kept {kept} ids for {} waiting jobs",
        waiting.len()
    );

    // Those still waiting are still found: y can't wait on x.
    let cmd = Command::Put {
        pri: 0,
        delay: 60,
        ttr: 120,
        bytes: 1,
        tube: None,
        ext: JobExt {
            group: Some("y".into()),
            after_group: Some("x".into()),
            ..Default::default()
        },
    };
    assert_eq!(
        s.handle_command(c, cmd, Some(b"x".to_vec())),
        Response::Cycle
    );
}

#[test]
fn building_a_long_group_chain_or_a_wide_fan_in_stays_cheap() {
    // The cycle check walked everything the aft: group waits on, however
    // much: each link added to a chain walked the chain so far, and each
    // job waiting on a group that waits on many looked at all of those.
    // Neither new group had anything waiting on it, so neither put could
    // close a cycle.
    let mut s = make_state();
    let c = register(&mut s);
    let put = |s: &mut ServerState, group: &str, after: &str| {
        let cmd = Command::Put {
            pri: 0,
            delay: 60,
            ttr: 120,
            bytes: 1,
            tube: None,
            ext: JobExt {
                group: Some(group.into()),
                after_group: Some(after.into()),
                ..Default::default()
            },
        };
        s.handle_command(c, cmd, Some(b"x".to_vec()))
    };
    let looked_at = |f: &mut dyn FnMut()| {
        let before = WAITS_LOOKED_AT.with(|n| n.get());
        f();
        WAITS_LOOKED_AT.with(|n| n.get()) - before
    };

    let n = 1000;
    let chain = looked_at(&mut || {
        for i in 1..=n {
            assert!(matches!(
                put(&mut s, &format!("g{i}"), &format!("g{}", i - 1)),
                Response::Inserted(_)
            ));
        }
    });
    assert!(chain <= 4 * n, "a chain of {n} looked at {chain} waits");

    let fan = looked_at(&mut || {
        for i in 0..n {
            assert!(matches!(
                put(&mut s, "reports", &format!("order-{i}")),
                Response::Inserted(_)
            ));
        }
        for i in 0..100 {
            assert!(matches!(
                put(&mut s, &format!("z{i}"), "reports"),
                Response::Inserted(_)
            ));
        }
    });
    assert!(fan <= 4 * (n + 100), "the fan-in looked at {fan} waits");

    // Both still close a cycle where they should.
    assert_eq!(put(&mut s, "g0", &format!("g{n}")), Response::Cycle);
    assert_eq!(put(&mut s, "order-7", "z3"), Response::Cycle);
}

#[test]
fn a_long_lived_group_keeps_only_the_waits_it_still_has() {
    // Group emails stays open on job 1 while 1,000 of its jobs each wait on
    // a group of their own and are kicked. The waits they leave mustn't
    // pile up, in either direction, and a group's waits go when it does.
    let mut s = make_state();
    let c = register(&mut s);
    let put = |s: &mut ServerState, delay: u32, group: &str, after: Option<&str>| {
        let cmd = Command::Put {
            pri: 0,
            delay,
            ttr: 120,
            bytes: 1,
            tube: None,
            ext: JobExt {
                group: Some(group.into()),
                after_group: after.map(Into::into),
                ..Default::default()
            },
        };
        match s.handle_command(c, cmd, Some(b"x".to_vec())) {
            Response::Inserted(id) => id,
            other => panic!("put: {other:?}"),
        }
    };
    put(&mut s, 0, "emails", None);
    for i in 0..1000 {
        let id = put(&mut s, 60, "emails", Some(&format!("order-{i}")));
        assert_eq!(
            s.handle_command(c, Command::KickJob { id }, None),
            Response::KickedOne
        );
    }
    let kept = s.groups["emails"].waits_on.len();
    assert!(kept <= 64, "emails kept {kept} waits");
    assert!(
        s.group_waiters.len() <= 64,
        "{} groups waited on",
        s.group_waiters.len()
    );

    let id = put(&mut s, 60, "a", Some("b"));
    assert_eq!(
        s.handle_command(c, Command::Delete { id }, None),
        Response::Deleted
    );
    assert!(!s.groups.contains_key("a"));
    assert!(!s.group_waiters.contains_key("b"));
}

#[test]
fn the_cycle_check_matches_a_brute_force_search_and_nothing_deadlocks() {
    // Random puts across five groups, any with grp: and aft: (its own group
    // included), some a duplicate that joins its group to a job there
    // (#68), mixed with reserves, deletes, releases, kicks, reserve-job
    // and delays coming due. Each put is refused as a cycle exactly when a
    // search of the waits rebuilt from the job table says so. Then every
    // job is let run: with no cycle let in, all of them complete.
    const GROUPS: [&str; 5] = ["a", "b", "c", "d", "e"];
    let still_waits = |j: &Job| j.state == JobState::Delayed && j.reserve_ct == 0;
    let (mut refused, mut joined, mut refused_joins) = (0, 0, 0);
    for seed in 1..=8u64 {
        let mut rng = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15);
        let mut next = move |n: u64| {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            rng % n
        };
        let mut s = make_state();
        let c = register(&mut s);

        for _ in 0..3000 {
            match next(100) {
                0..=39 => {
                    let pick = |next: &mut dyn FnMut(u64) -> u64| {
                        (next(3) != 0).then(|| GROUPS[next(5) as usize].to_string())
                    };
                    let (group, after) = (pick(&mut next), pick(&mut next));
                    let delay = if next(3) == 0 { 60 } else { 0 };
                    let key = (next(2) == 0).then(|| format!("k{}", next(8)));
                    // The job the key names, if any. The put's `aft:` is
                    // dropped then, and it's that job's that counts.
                    let dup = key
                        .as_ref()
                        .and_then(|k| s.tubes["default"].idempotency_keys.get(k))
                        .copied();

                    // What the job table says: the waits as they stand, and
                    // whether this job would add one that closes a cycle.
                    let waits: HashSet<(String, String)> = s
                        .jobs
                        .values()
                        .filter(|j| still_waits(j))
                        .flat_map(|j| {
                            let after = j.after_group().map(str::to_owned);
                            j.groups()
                                .filter_map(move |g| Some((g.to_owned(), after.clone()?)))
                        })
                        .collect();
                    let in_already =
                        |g: &str| dup.is_some_and(|id| s.jobs[&id].groups().any(|of| of == g));
                    let waits_for = match dup {
                        Some(id) => s.jobs[&id].after_group().map(str::to_owned),
                        None => after.clone(),
                    };
                    let expect_cycle = match (&group, &waits_for) {
                        (Some(g), Some(a)) if !in_already(g) => {
                            let adds_wait = match dup {
                                Some(id) => still_waits(&s.jobs[&id]),
                                None => {
                                    let members =
                                        s.jobs.values().any(|j| j.groups().any(|of| of == a));
                                    delay > 0 || members || g == a
                                }
                            };
                            let mut seen = HashSet::from([a.clone()]);
                            let mut todo = vec![a.clone()];
                            while let Some(n) = todo.pop() {
                                for (from, to) in &waits {
                                    if *from == n && seen.insert(to.clone()) {
                                        todo.push(to.clone());
                                    }
                                }
                            }
                            adds_wait && seen.contains(g)
                        }
                        _ => false,
                    };
                    let joins = dup.is_some() && group.as_deref().is_some_and(|g| !in_already(g));
                    let cmd = Command::Put {
                        pri: next(4) as u32,
                        delay,
                        ttr: 120,
                        bytes: 1,
                        tube: None,
                        ext: JobExt {
                            idempotency_key: key.map(|k| (k, HeldUntil::Deleted(0))),
                            group: group.clone(),
                            after_group: after.as_deref().map(Into::into),
                            ..Default::default()
                        },
                    };
                    let resp = s.handle_command(c, cmd, Some(b"x".to_vec()));
                    assert_eq!(
                        resp == Response::Cycle,
                        expect_cycle,
                        "seed {seed}: put grp:{group:?} aft:{after:?} delay {delay} got {resp:?}"
                    );
                    refused += expect_cycle as u32;
                    joined += (joins && !expect_cycle) as u32;
                    refused_joins += (joins && expect_cycle) as u32;
                    assert_groups_agree(&s);
                }
                40..=59 => {
                    if let Some(id) = reserve_now(&mut s, c) {
                        s.handle_command(c, Command::Delete { id }, None);
                    }
                }
                60..=67 => {
                    if let Some(id) = reserve_now(&mut s, c) {
                        let delay = if next(2) == 0 { 60 } else { 0 };
                        s.handle_command(c, Command::Release { id, pri: 1, delay }, None);
                    }
                }
                68..=73 => {
                    s.handle_command(
                        c,
                        Command::Kick {
                            bound: 1 + next(3) as u32,
                        },
                        None,
                    );
                }
                74..=79 => {
                    let id = 1 + next(s.next_job_id.max(1));
                    s.handle_command(c, Command::KickJob { id }, None);
                }
                80..=85 => {
                    let id = 1 + next(s.next_job_id.max(1));
                    if let Response::Reserved { id, .. } =
                        s.handle_command(c, Command::ReserveJob { id }, None)
                    {
                        s.handle_command(c, Command::Delete { id }, None);
                    }
                }
                86..=91 => {
                    let id = 1 + next(s.next_job_id.max(1));
                    s.handle_command(c, Command::Delete { id }, None);
                }
                _ => {
                    let due: Vec<u64> = s
                        .jobs
                        .values()
                        .filter(|j| j.state == JobState::Delayed && j.deadline_at.is_some())
                        .map(|j| j.id)
                        .collect();
                    if !due.is_empty() {
                        make_due(&mut s, due[next(due.len() as u64) as usize]);
                        s.tick();
                    }
                }
            }
        }

        // Let everything run.
        for _ in 0..10_000 {
            if s.jobs.is_empty() {
                break;
            }
            let due: Vec<u64> = s
                .jobs
                .values()
                .filter(|j| j.state == JobState::Delayed && j.deadline_at.is_some())
                .map(|j| j.id)
                .collect();
            for id in due {
                make_due(&mut s, id);
            }
            s.tick();
            while let Some(id) = reserve_now(&mut s, c) {
                s.handle_command(c, Command::Delete { id }, None);
            }
        }
        let left: Vec<_> = s
            .jobs
            .values()
            .map(|j| {
                (
                    j.id,
                    j.state,
                    j.groups().collect::<Vec<_>>(),
                    j.after_group(),
                )
            })
            .collect();
        assert!(left.is_empty(), "seed {seed}: deadlocked {left:?}");
        assert!(s.groups.is_empty(), "seed {seed}: left {:?}", s.groups);
    }
    assert!(refused > 50, "only {refused} puts were refused as cycles");
    assert!(joined > 50, "only {joined} duplicates joined a group");
    assert!(
        refused_joins > 50,
        "only {refused_joins} joins were refused as cycles"
    );
}

#[test]
fn a_cycle_restored_from_the_wal_is_searched_safely_and_freed_by_a_delete() {
    // Groups x and y wait on each other, and so do p and q, as a WAL
    // written before cycles were refused can hold. A search with a cycle on
    // both sides ends, one that would close another cycle through them is
    // refused, other work goes on, and deleting x's job frees the rest.
    let mut s = make_state();
    let mut jobs = IdMap::default();
    for (id, group, after) in [(1, "x", "y"), (2, "y", "x"), (3, "p", "q"), (4, "q", "p")] {
        let mut job = Box::new(Job::new(
            id,
            0,
            Duration::ZERO,
            Duration::from_secs(60),
            b"j".to_vec(),
            Arc::from("default"),
        ));
        job.set_ext(crate::job::JobExt {
            group: Some(group.into()),
            after_group: Some(after.into()),
            ..Default::default()
        });
        job.state = JobState::Delayed;
        jobs.insert(id, job);
    }
    s.restore_jobs(jobs, 5, Vec::new());
    s.tick();
    assert_eq!(s.groups["x"].waiting_jobs, [2]);
    assert_eq!(s.groups["y"].waiting_jobs, [1]);

    let c = register(&mut s);
    let put = |s: &mut ServerState, delay: u32, group: Option<&str>, after: Option<&str>| {
        let cmd = Command::Put {
            pri: 0,
            delay,
            ttr: 60,
            bytes: 1,
            tube: None,
            ext: JobExt {
                group: group.map(Into::into),
                after_group: after.map(Into::into),
                ..Default::default()
            },
        };
        s.handle_command(c, cmd, Some(b"x".to_vec()))
    };
    // p waits on z, so the search for z's job goes forward round x and y,
    // and back round p and q.
    assert_eq!(put(&mut s, 60, Some("p"), Some("z")), Response::Inserted(5));
    assert_eq!(put(&mut s, 0, Some("z"), Some("x")), Response::Inserted(6));
    assert_eq!(put(&mut s, 0, Some("x"), Some("z")), Response::Cycle);

    assert_eq!(put(&mut s, 0, None, None), Response::Inserted(7));
    assert_eq!(reserve_now(&mut s, c), Some(7));
    assert_eq!(
        s.handle_command(c, Command::Delete { id: 7 }, None),
        Response::Deleted
    );

    assert_eq!(
        s.handle_command(c, Command::Delete { id: 1 }, None),
        Response::Deleted
    );
    assert_eq!(s.jobs[&2].state, JobState::Ready);
    assert_eq!(s.jobs[&6].state, JobState::Ready);
}

#[test]
fn a_burst_of_group_waits_gives_its_room_back_once_pruned() {
    // Group x holds 5,000 waiting jobs on y at once, and emails 20,000 each
    // on a group of its own, past what a collection keeps however empty.
    // All are kicked, so stale, and so are the jobs after them until the
    // stale ones are dropped: the room they took mustn't stay allocated.
    let mut s = make_state();
    let c = register(&mut s);
    let put_and_kick = |s: &mut ServerState, group: &str, after: &str, kick: bool| {
        let cmd = Command::Put {
            pri: 0,
            delay: 60,
            ttr: 120,
            bytes: 1,
            tube: None,
            ext: JobExt {
                group: Some(group.into()),
                after_group: Some(after.into()),
                ..Default::default()
            },
        };
        let Response::Inserted(id) = s.handle_command(c, cmd, Some(b"x".to_vec())) else {
            panic!("put refused");
        };
        if kick {
            assert_eq!(
                s.handle_command(c, Command::KickJob { id }, None),
                Response::KickedOne
            );
        }
        id
    };
    let n = 20_000;
    let mut burst = Vec::new();
    for i in 0..n {
        if i < 5000 {
            burst.push(put_and_kick(&mut s, "x", "y", false));
        }
        burst.push(put_and_kick(&mut s, "emails", &format!("order-{i}"), false));
    }
    for id in burst {
        assert_eq!(
            s.handle_command(c, Command::KickJob { id }, None),
            Response::KickedOne
        );
    }
    let x_ids = |s: &ServerState| s.groups["x"].waits_on["y"].ids.len();
    let emails_waits = |s: &ServerState| s.groups["emails"].waits_on.len();
    for i in 0..2 * n {
        if x_ids(&s) < 100 && emails_waits(&s) < 100 {
            break;
        }
        put_and_kick(&mut s, "x", "y", true);
        put_and_kick(&mut s, "emails", &format!("later-{i}"), true);
    }
    assert!(x_ids(&s) < 100 && emails_waits(&s) < 100, "never pruned");
    let room = s.groups["x"].waits_on["y"].ids.capacity();
    assert!(
        room <= crate::shrink::MIN_CAPACITY,
        "x's waits on y keep room for {room}"
    );
    // A map's capacity is rounded up: room for 4,096 is room for 7,168.
    let room = s.groups["emails"].waits_on.capacity();
    assert!(
        room < 2 * crate::shrink::MIN_CAPACITY,
        "emails' waits keep room for {room}"
    );
}

fn batch_job(pri: u32, body: &[u8], ext: JobExt) -> BatchJob {
    BatchJob {
        pri,
        delay: 0,
        ttr: 60,
        tube: None,
        ext,
        body: body.to_vec(),
    }
}

fn put_batch(jobs: Vec<BatchJob>) -> Command {
    Command::PutBatch {
        count: jobs.len() as u32,
        bytes: 0,
        jobs,
    }
}

fn tagged(idp: Option<&str>, grp: Option<&str>, aft: Option<&str>) -> JobExt {
    JobExt {
        idempotency_key: idp.map(|k| (k.to_string(), HeldUntil::Deleted(0))),
        group: grp.map(Into::into),
        after_group: aft.map(Into::into),
        ..JobExt::default()
    }
}

/// A batch's jobs go into the `use` tube, in order, each answered as a put
/// would be, and each counted as a put.
#[test]
fn put_batch_inserts_in_order_into_the_use_tube() {
    let mut s = make_state();
    let c = register(&mut s);
    s.handle_command(c, Command::Use { tube: "t".into() }, None);
    let jobs = (0..3)
        .map(|i| batch_job(i, &[b'a' + i as u8], JobExt::default()))
        .collect();
    let resp = s.handle_command(c, put_batch(jobs), None);
    assert_eq!(
        resp,
        Response::InsertedBatch(vec![
            Response::Inserted(1),
            Response::Inserted(2),
            Response::Inserted(3),
        ])
    );
    for id in 1..=3 {
        assert_eq!(&*s.jobs[&id].tube_name, "t");
    }
    assert_eq!(s.tubes["t"].ready.len(), 3);
    assert_eq!(s.stats.op_ct[OP_PUT], 3);
    assert_eq!(s.stats.op_ct[OP_PUT_BATCH], 1);
    assert!(s.conns[&c].is_producer());
}

/// A batch into two tubes, with a worker parked on one of them and then
/// another on both: the first parked is served first, though the batch's
/// first job is in a tube only the second watches. Serving a tube at a time
/// would give the second worker the more urgent job, and the first none.
#[test]
fn put_batch_into_several_tubes_serves_the_longest_parked_first() {
    let mut s = make_state();
    let c = register(&mut s);
    let mut park = |tubes: &[&str]| {
        let worker = register(&mut s);
        for tube in tubes {
            let tube = tube.to_string();
            s.handle_command(worker, Command::Watch { tube, weight: 1 }, None);
        }
        let (tx, rx) = oneshot::channel();
        s.add_waiter(worker, tx, None, None);
        rx
    };
    let mut first = park(&["b"]);
    let mut second = park(&["a", "b"]);
    let job = |tube: &str, pri| BatchJob {
        tube: Some(tube.into()),
        ..batch_job(pri, b"x", JobExt::default())
    };
    let resp = s.handle_command(c, put_batch(vec![job("a", 5), job("b", 0)]), None);
    assert_eq!(
        resp,
        Response::InsertedBatch(vec![Response::Inserted(1), Response::Inserted(2)])
    );
    assert!(matches!(
        first.try_recv(),
        Ok(Response::Reserved { id: 2, .. })
    ));
    assert!(matches!(
        second.try_recv(),
        Ok(Response::Reserved { id: 1, .. })
    ));
}

/// A dedup hit isn't a refusal: the batch carries on past it.
#[test]
fn put_batch_carries_on_past_a_dedup() {
    let mut s = make_state();
    let c = register(&mut s);
    let jobs = vec![
        batch_job(0, b"a", tagged(Some("k"), None, None)),
        batch_job(0, b"b", tagged(Some("k"), None, None)),
        batch_job(0, b"c", JobExt::default()),
    ];
    let resp = s.handle_command(c, put_batch(jobs), None);
    assert_eq!(
        resp,
        Response::InsertedBatch(vec![
            Response::Inserted(1),
            Response::InsertedDup(1, "READY", None),
            Response::Inserted(2),
        ])
    );
}

/// The first refusal ends the batch: it is the last reply, the jobs after
/// it aren't tried, even one that would fit, and only the jobs tried count
/// as puts.
#[test]
fn put_batch_stops_at_the_first_refusal() {
    // Room for three 1-byte jobs.
    let mut s = make_state_with_limit(Some(3 * memory::JOB));
    let c = register(&mut s);
    let jobs = (0..5)
        .map(|_| batch_job(0, b"x", JobExt::default()))
        .collect();
    let resp = s.handle_command(c, put_batch(jobs), None);
    assert_eq!(
        resp,
        Response::InsertedBatch(vec![
            Response::Inserted(1),
            Response::Inserted(2),
            Response::Inserted(3),
            Response::OutOfMemory,
        ])
    );
    assert_eq!(s.jobs.len(), 3);
    assert_eq!(s.stats.op_ct[OP_PUT], 4);
    assert_eq!(s.stats.op_ct[OP_PUT_BATCH], 1);
}

/// Stopping is what keeps an `aft:` job from getting in while a job of its
/// group before it was refused: the `aft:` job would otherwise run before
/// that one is resent.
#[test]
fn put_batch_refusal_keeps_the_aft_job_out() {
    let mut s = make_state_with_limit(Some(100 + memory::JOB));
    let c = register(&mut s);
    let jobs = vec![
        batch_job(0, &[b'x'; 200], tagged(None, Some("g"), None)),
        batch_job(0, b"y", tagged(None, None, Some("g"))),
    ];
    let resp = s.handle_command(c, put_batch(jobs), None);
    assert_eq!(resp, Response::InsertedBatch(vec![Response::OutOfMemory]));
    assert!(s.jobs.is_empty());
}

/// Parked reserves are served once the whole batch is in: a waiting
/// `reserve-batch` gets every job, not just the first.
#[test]
fn put_batch_fills_a_waiting_reserve_batch() {
    let mut s = make_state();
    let (producer, worker) = (register(&mut s), register(&mut s));
    let (tx, mut rx) = oneshot::channel();
    s.add_waiter(worker, tx, None, Some(10));
    let jobs = (0..3)
        .map(|_| batch_job(0, b"x", JobExt::default()))
        .collect();
    s.handle_command(producer, put_batch(jobs), None);
    match rx.try_recv() {
        Ok(Response::ReservedBatch { jobs: got, .. }) => {
            assert_eq!(
                got.iter().map(|job| job.id).collect::<Vec<_>>(),
                [1, 2, 3]
            );
        }
        other => panic!("expected RESERVED_BATCH, got {other:?}"),
    }
    // The parked batch's jobs count as reserves when it's served.
    assert_eq!(s.stats.op_ct[OP_RESERVE], 3);
}

/// ... and a waiting `reserve` gets the batch's most urgent job, as it
/// would have had the jobs been there when it asked.
#[test]
fn put_batch_gives_a_waiting_reserve_its_most_urgent_job() {
    let mut s = make_state();
    let (producer, worker) = (register(&mut s), register(&mut s));
    let (tx, mut rx) = oneshot::channel();
    s.add_waiter(worker, tx, None, None);
    let jobs = [5, 1, 3]
        .iter()
        .map(|&p| batch_job(p, b"x", JobExt::default()))
        .collect();
    s.handle_command(producer, put_batch(jobs), None);
    assert!(matches!(
        rx.try_recv(),
        Ok(Response::Reserved { id: 2, .. })
    ));
}

/// Strict mode: a batch whose fsync fails is answered INTERNAL_ERROR, and
/// every job it put is taken back, including from the worker woken by it.
#[test]
fn a_put_batch_whose_fsync_fails_takes_back_every_job() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = make_wal_state(dir.path(), Duration::ZERO);
    let strict = s.wal_is_strict();
    let (producer, worker) = (register(&mut s), register(&mut s));
    let (tx, mut worker_rx) = oneshot::channel();
    s.add_waiter(worker, tx, None, Some(2));

    let (reply_tx, mut rx) = oneshot::channel();
    let jobs = (0..3)
        .map(|_| batch_job(0, b"x", JobExt::default()))
        .collect();
    let msg = EngineMsg {
        conn_id: producer,
        payload: EnginePayload::Command {
            cmd: put_batch(jobs),
            body: None,
            reply_tx,
        },
    };
    let mut pending = Vec::new();
    process_message(&mut s, strict, msg, &mut pending);
    assert_eq!(pending.len(), 1, "the batch's ack waits for the fsync");
    s.wal.as_mut().unwrap().inject_io_failure();
    commit_batch(&mut s, &mut pending);

    assert_eq!(rx.try_recv(), Ok(Response::InternalError));
    assert_eq!(worker_rx.try_recv(), Ok(Response::InternalError));
    assert!(s.jobs.is_empty(), "every job must be gone, not left queued");
    assert!(s.conns[&worker].reserved_jobs.is_empty());
    assert_eq!(s.ready_ct, 0);
    assert_eq!(s.stats.total_jobs_ct, 0);
}

/// A put-batch counts toward the group-commit cap as the jobs it tried.
#[test]
fn a_put_batch_ack_weighs_its_jobs() {
    assert_eq!(ack_weight(&Response::Inserted(1)), 1);
    assert_eq!(ack_weight(&Response::Deleted), 1);
    let batch = Response::InsertedBatch(vec![Response::Inserted(1), Response::OutOfMemory]);
    assert_eq!(ack_weight(&batch), 2);
    assert_eq!(ack_weight(&Response::InsertedBatch(Vec::new())), 1);
}

/// Strict mode: a WAL write that fails partway through a batch drops the
/// unsynced buffer holding the jobs before it, so none of them is durable.
/// The batch is answered INTERNAL_ERROR whole and every job taken back, as
/// for a failed fsync; it used to answer them INSERTED and leave them queued.
#[test]
fn a_put_batch_whose_wal_write_fails_partway_takes_back_every_job() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = make_wal_state(dir.path(), Duration::ZERO);
    let strict = s.wal_is_strict();
    let (producer, worker) = (register(&mut s), register(&mut s));
    let (tx, mut worker_rx) = oneshot::channel();
    s.add_waiter(worker, tx, None, None);
    s.wal.as_mut().unwrap().inject_io_failure_after(1);

    let (reply_tx, mut rx) = oneshot::channel();
    let jobs = (0..3).map(|_| batch_job(0, b"x", JobExt::default())).collect();
    let msg = EngineMsg {
        conn_id: producer,
        payload: EnginePayload::Command {
            cmd: put_batch(jobs),
            body: None,
            reply_tx,
        },
    };
    let mut pending = Vec::new();
    process_message(&mut s, strict, msg, &mut pending);
    commit_batch(&mut s, &mut pending);

    assert!(s.wal_failed);
    assert_eq!(rx.try_recv(), Ok(Response::InternalError));
    assert!(worker_rx.try_recv().is_err(), "no worker may be handed a job");
    assert!(s.jobs.is_empty(), "every job must be gone, not left queued");
    assert_eq!(s.ready_ct, 0);
    assert_eq!(s.stats.total_jobs_ct, 0);
}

/// Relaxed mode keeps what it wrote before the failure, as it does for puts
/// sent one at a time: the WAL's buffer is still flushed.
#[test]
fn a_relaxed_put_batch_whose_wal_write_fails_partway_keeps_the_jobs_before() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = make_wal_state(dir.path(), Duration::from_millis(100));
    let c = register(&mut s);
    s.wal.as_mut().unwrap().inject_io_failure_after(1);
    let jobs = (0..3).map(|_| batch_job(0, b"x", JobExt::default())).collect();
    let resp = s.handle_command(c, put_batch(jobs), None);
    assert_eq!(
        resp,
        Response::InsertedBatch(vec![Response::Inserted(1), Response::InternalError])
    );
    assert_eq!(s.jobs.len(), 1);
}

/// A put-batch frame's buffer starts at one chunk however long the line says
/// the frame is, then at most doubles what has arrived, ending on the frame.
#[test]
fn test_frame_grow_to() {
    let mib = 1024 * 1024;
    assert_eq!(frame_grow_to(0, 16 * mib), FRAME_FIRST_CHUNK);
    assert_eq!(
        frame_grow_to(FRAME_FIRST_CHUNK, 16 * mib),
        2 * FRAME_FIRST_CHUNK
    );
    assert_eq!(frame_grow_to(mib, 16 * mib), 2 * mib);
    assert_eq!(frame_grow_to(10 * mib, 16 * mib), 16 * mib);
    // A frame under one chunk is allocated whole.
    assert_eq!(frame_grow_to(0, 100), 100);
    // Every step grows the buffer until the frame is in.
    let total = 16 * mib + 1024;
    let (mut filled, mut steps) = (0, 0);
    while filled < total {
        let next = frame_grow_to(filled, total);
        assert!(next > filled && next <= total);
        assert!(next <= 2 * filled.max(FRAME_FIRST_CHUNK));
        filled = next;
        steps += 1;
    }
    assert_eq!(steps, 10);
}

// --- reserve-meta (issue #1) ---

fn meta_of(resp: Response) -> Option<String> {
    match resp {
        Response::Reserved { meta, .. } => meta,
        other => panic!("expected RESERVED, got {other:?}"),
    }
}

fn meta_on(s: &mut ServerState) -> u64 {
    let c = register(s);
    assert_eq!(
        s.handle_command(c, Command::ReserveMeta { on: true }, None),
        Response::ReserveMeta(true)
    );
    c
}

/// beanstalkd clients never send `reserve-meta`, so they keep beanstalkd's
/// `RESERVED <id> <bytes>`.
#[test]
fn a_reserve_carries_no_meta_until_the_connection_asks() {
    let mut s = make_state();
    let c = register(&mut s);
    s.handle_command(c, put_cmd(0, 0, 10, 5), Some(b"hello".to_vec()));
    assert_eq!(meta_of(s.handle_command(c, Command::Reserve, None)), None);
}

#[test]
fn reserve_meta_puts_the_job_s_stats_on_the_reserved_line() {
    let mut s = make_state();
    let c = meta_on(&mut s);
    s.handle_command(
        c,
        Command::Use {
            tube: "fetch".into(),
        },
        None,
    );
    s.handle_command(
        c,
        Command::Watch {
            tube: "fetch".into(),
            weight: 1,
        },
        None,
    );
    s.handle_command(c, put_cmd(100, 0, 120, 5), Some(b"hello".to_vec()));
    assert_eq!(
        meta_of(s.handle_command(c, Command::Reserve, None)).as_deref(),
        Some(
            "tube=fetch pri=100 delay=0 ttr=120 age=0 time-ready=0 reserves=1 timeouts=0 \
             disconnects=0 loss-streak=0 releases=0 buries=0 kicks=0 releases-since-kick=0"
        )
    );
}

/// The counts include the reserve being answered, and `delay` is the
/// latest one: a release's, once there has been one.
#[test]
fn reserve_meta_counts_the_job_s_earlier_tries() {
    let mut s = make_state();
    let c = meta_on(&mut s);
    s.handle_command(c, put_cmd(5, 0, 60, 1), Some(b"x".to_vec()));
    s.handle_command(c, Command::Reserve, None);
    s.handle_command(
        c,
        Command::Release {
            id: 1,
            pri: 7,
            delay: 30,
        },
        None,
    );
    assert_eq!(
        meta_of(s.handle_command(c, Command::ReserveJob { id: 1 }, None)).as_deref(),
        Some(
            "tube=default pri=7 delay=30 ttr=60 age=0 time-ready=0 reserves=2 timeouts=0 \
             disconnects=0 loss-streak=0 releases=1 buries=0 kicks=0 releases-since-kick=1"
        )
    );
}

/// The put tags follow the counts, under `stats-job`'s names, each only
/// when the job has it.
#[test]
fn reserve_meta_adds_the_tags_the_job_was_put_with() {
    let mut s = make_state();
    let c = meta_on(&mut s);
    let put = Command::Put {
        pri: 0,
        delay: 0,
        ttr: 60,
        bytes: 1,
        tube: None,
        ext: JobExt {
            idempotency_key: Some(("isbn-978".into(), HeldUntil::Deleted(60))),
            group: Some("import".into()),
            after_group: Some("fetch".into()),
            concurrency_key: Some(("api".into(), 5)),
            ..Default::default()
        },
    };
    assert_eq!(
        s.handle_command(c, put, Some(b"x".to_vec())),
        Response::Inserted(1)
    );
    let meta = meta_of(s.handle_command(c, Command::Reserve, None)).unwrap();
    assert!(
        meta.ends_with(
            " kicks=0 releases-since-kick=0 idempotency-key=isbn-978 idempotency-ttl=60 \
             idempotency-until=deleted group=import after-group=fetch \
             concurrency-key=api concurrency-limit=5 concurrency-interval=0"
        ),
        "meta: {meta}"
    );

    s.handle_command(c, put_con_cmd(0, 60, 1, "db", 1), Some(b"y".to_vec()));
    let meta = meta_of(s.handle_command(c, Command::Reserve, None)).unwrap();
    assert!(
        meta.ends_with(
            " releases-since-kick=0 concurrency-key=db concurrency-limit=1 concurrency-interval=0"
        ),
        "meta: {meta}"
    );
}

#[test]
fn reserve_meta_off_drops_the_fields_again() {
    let mut s = make_state();
    let c = meta_on(&mut s);
    assert_eq!(
        s.handle_command(c, Command::ReserveMeta { on: false }, None),
        Response::ReserveMeta(false)
    );
    s.handle_command(c, put_cmd(0, 0, 10, 1), Some(b"x".to_vec()));
    assert_eq!(meta_of(s.handle_command(c, Command::Reserve, None)), None);
}

/// It's the connection's setting: another connection's reserves don't
/// get the fields.
#[test]
fn reserve_meta_is_per_connection() {
    let mut s = make_state();
    let _on = meta_on(&mut s);
    let off = register(&mut s);
    s.handle_command(off, put_cmd(0, 0, 10, 1), Some(b"x".to_vec()));
    assert_eq!(meta_of(s.handle_command(off, Command::Reserve, None)), None);
}

#[test]
fn reserve_meta_goes_on_every_job_of_a_reserve_batch() {
    let mut s = make_state();
    let c = meta_on(&mut s);
    for _ in 0..2 {
        s.handle_command(c, put_cmd(0, 0, 10, 1), Some(b"x".to_vec()));
    }
    match s.handle_command(
        c,
        Command::ReserveBatch {
            count: 5,
            timeout: None,
        },
        None,
    ) {
        Response::ReservedBatch { jobs, .. } => {
            assert_eq!(jobs.len(), 2);
            for job in &jobs {
                assert!(
                    job.meta
                        .as_deref()
                        .is_some_and(|m| m.starts_with("tube=default ")),
                    "{jobs:?}"
                );
            }
        }
        other => panic!("expected RESERVED_BATCH, got {other:?}"),
    }
}

/// A reserve that waited is answered by the put that came in, from another
/// connection: it still gets the fields its own connection asked for.
#[test]
fn reserve_meta_goes_on_a_parked_reserve_s_job() {
    let mut s = make_state();
    let worker = meta_on(&mut s);
    let producer = register(&mut s);

    let (tx, mut rx) = oneshot::channel();
    s.add_waiter(worker, tx, None, None);
    s.handle_command(producer, put_cmd(0, 0, 10, 1), Some(b"x".to_vec()));
    let meta = meta_of(rx.try_recv().expect("the put should serve the waiter"));
    assert!(meta.is_some_and(|m| m.starts_with("tube=default ")));

    let (tx, mut rx) = oneshot::channel();
    s.add_waiter(worker, tx, None, Some(10));
    s.handle_command(producer, put_cmd(0, 0, 10, 1), Some(b"x".to_vec()));
    match rx.try_recv() {
        Ok(Response::ReservedBatch { jobs, .. }) => {
            assert_eq!(jobs.len(), 1);
            assert!(
                jobs[0]
                    .meta
                    .as_deref()
                    .is_some_and(|m| m.starts_with("tube=default "))
            );
        }
        other => panic!("expected RESERVED_BATCH, got {other:?}"),
    }
}

#[test]
fn stats_counts_reserve_meta() {
    let mut s = make_state();
    let c = meta_on(&mut s);
    s.handle_command(c, Command::ReserveMeta { on: false }, None);
    let Response::Ok(data) = s.handle_command(c, Command::Stats, None) else {
        panic!("expected Ok")
    };
    let yaml = String::from_utf8(data).unwrap();
    assert!(yaml.contains("\ncmd-reserve-meta: 2\n"), "yaml:\n{yaml}");
}

/// `total-jobs-created` counts the ids handed out: one for each job a put or
/// a batch adds, and none for a duplicate, or a put refused before its job
/// got an id. A delete doesn't take one back.
#[test]
fn stats_counts_the_jobs_created() {
    let mut s = make_state();
    let c = register(&mut s);
    let created = |s: &mut ServerState| -> u64 {
        ask(s, c, "stats")
            .lines()
            .find_map(|l| l.strip_prefix("total-jobs-created: "))
            .expect("no total-jobs-created")
            .parse()
            .unwrap()
    };
    assert_eq!(created(&mut s), 0);

    assert_eq!(say(&mut s, c, "put 0 0 60 1"), Response::Inserted(1));
    assert_eq!(say(&mut s, c, "put 0 0 60 1 idp:k"), Response::Inserted(2));
    assert!(!matches!(
        say(&mut s, c, "put 0 0 60 1 idp:k"),
        Response::Inserted(_)
    ));
    let batch = vec![
        batch_job(0, b"a", JobExt::default()),
        batch_job(0, b"b", JobExt::default()),
    ];
    s.handle_command(c, put_batch(batch), None);
    s.drain_mode = true;
    assert_eq!(say(&mut s, c, "put 0 0 60 1"), Response::Draining);
    s.drain_mode = false;
    assert_eq!(say(&mut s, c, "delete 1"), Response::Deleted);
    assert_eq!(created(&mut s), 4);

    assert_eq!(say(&mut s, c, "put 0 0 60 1"), Response::Inserted(5));
    assert_eq!(created(&mut s), 5);
}

/// One field of a reply, as sent.
fn field<'a>(reply: &'a str, key: &str) -> &'a str {
    (reply.lines())
        .find_map(|l| l.strip_prefix(key)?.strip_prefix(": "))
        .unwrap_or_else(|| panic!("no {key} in:\n{reply}"))
}

fn bury(s: &mut ServerState, c: u64, id: u64) {
    assert_eq!(
        say(s, c, &format!("reserve-job {id}")),
        Response::Reserved {
            id,
            body: b"x".to_vec(),
            meta: None,
        }
    );
    assert_eq!(say(s, c, &format!("bury {id} 0")), Response::Buried);
}

/// `stats-group` names its buried members, oldest bury first, and `stats`
/// counts the groups whose `aft:` jobs wait on one.
#[test]
fn stats_group_names_its_buried_jobs() {
    let mut s = make_state();
    let c = register(&mut s);
    let stuck = |s: &mut ServerState| field(&ask(s, c, "stats"), "current-groups-stuck").to_owned();
    let listed = |s: &mut ServerState, group: &str| {
        field(&ask(s, c, &format!("stats-group {group}")), "buried-jobs").to_owned()
    };
    for id in 1..=3 {
        assert_eq!(say(&mut s, c, "put 0 0 60 1 grp:g"), Response::Inserted(id));
    }
    assert_eq!(say(&mut s, c, "put 0 0 60 1 aft:g"), Response::Inserted(4));
    assert_eq!(listed(&mut s, "g"), "[]");
    assert_eq!(stuck(&mut s), "0");

    // In bury order, not by id.
    bury(&mut s, c, 3);
    bury(&mut s, c, 1);
    let g = ask(&mut s, c, "stats-group g");
    assert_eq!(field(&g, "buried"), "2");
    assert_eq!(field(&g, "buried-jobs"), "[3, 1]");
    assert_eq!(field(&g, "waiting-jobs"), "1");
    assert_eq!(stuck(&mut s), "1");

    // A buried member holds nothing back while no aft: job waits.
    assert_eq!(say(&mut s, c, "put 0 0 60 1 grp:h"), Response::Inserted(5));
    bury(&mut s, c, 5);
    assert_eq!(listed(&mut s, "h"), "[5]");
    assert_eq!(stuck(&mut s), "1");

    // A job in two groups, buried, holds up the second, which list-jobs
    // doesn't name.
    assert_eq!(
        say(&mut s, c, "put 0 0 60 1 idp:k grp:a"),
        Response::Inserted(6)
    );
    assert_eq!(
        say(&mut s, c, "put 0 0 60 1 idp:k grp:b"),
        Response::InsertedDup(6, "READY", None)
    );
    assert_eq!(say(&mut s, c, "put 0 0 60 1 aft:b"), Response::Inserted(7));
    bury(&mut s, c, 6);
    assert_eq!(listed(&mut s, "b"), "[6]");
    assert_eq!(stuck(&mut s), "2");

    assert_eq!(say(&mut s, c, "kick-job 3"), Response::KickedOne);
    assert_eq!(listed(&mut s, "g"), "[1]");
    assert_eq!(stuck(&mut s), "2");
    assert_eq!(say(&mut s, c, "kick-job 1"), Response::KickedOne);
    let g = ask(&mut s, c, "stats-group g");
    assert_eq!(field(&g, "buried-jobs"), "[]");
    assert_eq!(field(&g, "waiting-jobs"), "1");
    assert_eq!(stuck(&mut s), "1");
    assert_eq!(say(&mut s, c, "delete 6"), Response::Deleted);
    assert_eq!(stuck(&mut s), "0");
}

/// A restart puts a held `aft:` job back on its group's waiting list before
/// it serves anyone, so the stats don't miss it. Nothing here ticks: a
/// server's first tick can come after its first command.
#[test]
fn an_aft_job_is_counted_as_held_from_the_start_after_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = reopen(dir.path());
    let c = register(&mut s);
    let member = put_new(&mut s, c, "put 0 0 60 1 grp:g");
    let held = put_new(&mut s, c, "put 0 0 60 1 aft:g");
    let delayed = put_new(&mut s, c, "put 0 600 60 1 aft:g");
    bury(&mut s, c, member);
    let before = ask(&mut s, c, "stats");
    drop(s);

    let mut s = reopen(dir.path());
    let c = register(&mut s);
    let after = ask(&mut s, c, "stats");
    for (name, want) in [
        ("current-groups-stuck", "1"),
        ("current-jobs-held", "1"),
        // The one still in its delay, which looks at its group after that.
        ("current-jobs-delayed", "1"),
    ] {
        assert_eq!(field(&before, name), want, "{name} before");
        assert_eq!(field(&after, name), want, "{name} after");
    }
    let group = ask(&mut s, c, "stats-group g");
    assert_eq!(field(&group, "waiting-jobs"), "1");

    // Its group still lets it go, and only it.
    assert_eq!(say(&mut s, c, &format!("delete {member}")), Response::Deleted);
    assert_eq!(s.jobs[&held].state, JobState::Ready);
    assert_eq!(s.jobs[&delayed].state, JobState::Delayed);
    assert_eq!(field(&ask(&mut s, c, "stats"), "current-jobs-held"), "0");
}

/// An `aft:` job whose group finished before the restart, with its release
/// not written, isn't held: the first tick releases it, and writes that.
#[test]
fn an_aft_job_whose_group_is_done_is_released_after_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = reopen(dir.path());
    let c = register(&mut s);
    // Due by the restart, and with no tick to have looked at its group.
    let id = put_new(&mut s, c, "put 0 1 60 1 aft:g");
    drop(s);
    std::thread::sleep(Duration::from_millis(1100));

    let mut s = reopen(dir.path());
    assert_eq!(s.tubes["default"].stat.held_ct, 0);
    s.tick();
    assert_eq!(s.jobs[&id].state, JobState::Ready);

    // Written, so a job that joins the group since doesn't hold it again.
    let c = register(&mut s);
    put_new(&mut s, c, "put 0 0 60 1 grp:g");
    drop(s);
    let s = reopen(dir.path());
    assert_eq!(s.jobs[&id].state, JobState::Ready);
}

/// A group with more buried members than `buried-jobs` holds names the
/// ones buried first, and `buried` counts them all.
#[test]
fn stats_group_names_the_oldest_buried_jobs() {
    let mut s = make_state();
    let c = register(&mut s);
    let n = MAX_GROUP_BURIED_IDS as u64 + 2;
    for id in 1..=n {
        assert_eq!(say(&mut s, c, "put 0 0 60 1 grp:g"), Response::Inserted(id));
    }
    for id in (1..=n).rev() {
        bury(&mut s, c, id);
    }
    let g = ask(&mut s, c, "stats-group g");
    assert_eq!(field(&g, "buried"), n.to_string());
    let oldest: Vec<String> = (3..=n).rev().map(|id| id.to_string()).collect();
    assert_eq!(field(&g, "buried-jobs"), format!("[{}]", oldest.join(", ")));
}

fn con_set_cmd(key: &str, limit: Setting<u32>, interval: Setting<Duration>) -> Command {
    Command::ConSet(ConSet {
        key: key.into(),
        limit,
        interval,
        if_limit: None,
        if_interval: None,
    })
}

/// The engine's timer is set for the key's last start plus its interval,
/// and only while a reserve is parked: with none, nothing needs waking.
#[test]
fn key_wake_is_the_last_start_plus_the_interval() {
    let mut s = make_state();
    let c = register(&mut s);
    let interval = Duration::from_millis(100);
    let set = con_set_cmd("k", Setting::Set(2), Setting::Set(interval));
    s.handle_command(c, set, None);
    for body in [b"a", b"b"] {
        s.handle_command(c, put_con_cmd(0, 60, 1, "k", 1), Some(body.to_vec()));
    }
    assert!(reserve_now(&mut s, c).is_some());
    let started = s.cons.get("k").unwrap().last_start.unwrap();
    assert_eq!(s.cons.next_wake(), Some(started + interval));
    assert_eq!(s.next_key_wake(), None, "no reserve is parked");

    let worker = register(&mut s);
    assert_eq!(reserve_now(&mut s, worker), None, "the key is in its interval");
    let (tx, mut rx) = oneshot::channel();
    s.add_waiter(worker, tx, None, None);
    assert_eq!(s.next_key_wake(), Some(started + interval));

    // A wake before the interval ends leaves the reserve parked.
    s.key_wake();
    if Instant::now() < started + interval {
        assert!(rx.try_recv().is_err(), "served before the interval ended");
    }

    std::thread::sleep((started + interval).saturating_duration_since(Instant::now()));
    s.key_wake();
    assert!(matches!(rx.try_recv(), Ok(Response::Reserved { .. })));
    assert_eq!(s.next_key_wake(), None, "nothing is parked now");
}

/// `k` keys, each with one ready job at priority 0 and waiting out a
/// day-long interval with nothing running, so a reserve has to step past
/// every one of them to reach any other job.
fn keys_in_their_interval(k: usize) -> (ServerState, u64) {
    let mut s = make_state();
    let c = register(&mut s);
    for i in 0..k {
        let key = format!("site-{i}");
        let set = con_set_cmd(&key, Setting::Set(10), Setting::Set(crate::con::MAX_INTERVAL));
        s.handle_command(c, set, None);
        for body in [b"a", b"b"] {
            s.handle_command(c, put_con_cmd(0, 60, 1, &key, 1), Some(body.to_vec()));
        }
        let id = reserve_now(&mut s, c).unwrap();
        s.handle_command(c, Command::Delete { id }, None);
    }
    (s, c)
}

/// How long a reserve takes to step past keys waiting out their intervals,
/// and a timer wake with workers parked behind them. Prints; run with
/// `cargo test --release --lib con_interval_scan_cost -- --ignored --nocapture`.
///
/// On an M-series Mac, 2026-12-09: about 90 ns a key, linear, for both. 100
/// keys 8 µs, 1,000 keys 90 µs, 10,000 keys 1.2 ms. Each job of a key with
/// an interval costs about two and a half walks (the wake that starts it,
/// the pass after that finds nothing, the worker's next reserve), so 1,000
/// keys at `interval=5000` spend about 45 ms of CPU a second, and at
/// `interval=500` about 450 ms.
#[test]
#[ignore = "a measurement, not a check"]
fn con_interval_scan_cost() {
    for k in [100, 1_000, 10_000] {
        // One reserve, stepping past `k` blocked keys to a free job behind
        // them.
        let (mut s, c) = keys_in_their_interval(k);
        const ROUNDS: u32 = 200;
        let mut spent = Duration::ZERO;
        for _ in 0..ROUNDS {
            s.handle_command(c, put_cmd(1, 0, 60, 1), Some(b"x".to_vec()));
            let t = Instant::now();
            let id = reserve_now(&mut s, c).expect("the free job");
            spent += t.elapsed();
            s.handle_command(c, Command::Delete { id }, None);
        }
        let reserve = spent / ROUNDS;

        // A timer wake with 50 reserves parked and nothing for them: every
        // waited tube walks every blocked key.
        let (mut s, _) = keys_in_their_interval(k);
        for _ in 0..50 {
            let w = register(&mut s);
            let (tx, rx) = oneshot::channel();
            std::mem::forget(rx);
            s.add_waiter(w, tx, None, None);
        }
        let t = Instant::now();
        for _ in 0..ROUNDS {
            s.process_queue();
        }
        let wake = t.elapsed() / ROUNDS;
        eprintln!("{k:>6} keys in their interval: reserve {reserve:?}, wake {wake:?}");
    }
}

/// A put whose job a parked reserve can't take (its key blocked, or it's
/// delayed) doesn't walk the tube's blocked keys to find that out; one it
/// can take does, and is handed over.
#[test]
fn a_put_nobody_can_take_skips_the_pass_over_parked_workers() {
    let mut s = make_state();
    let producer = register(&mut s);
    let paused = con_set_cmd("k", Setting::Set(0), Setting::Keep);
    s.handle_command(producer, paused, None);
    let worker = register(&mut s);
    let (tx, mut rx) = oneshot::channel();
    s.add_waiter(worker, tx, None, None);

    let n = tubes_looked_at(|| {
        let put = put_con_cmd(0, 60, 1, "k", 1);
        s.handle_command(producer, put, Some(b"a".to_vec()));
        s.handle_command(producer, put_cmd(0, 60, 60, 1), Some(b"b".to_vec()));
        let batch = Command::PutBatch {
            count: 1,
            bytes: 0,
            jobs: vec![BatchJob {
                pri: 0,
                delay: 0,
                ttr: 60,
                tube: None,
                ext: JobExt {
                    concurrency_key: Some(("k".into(), 1)),
                    ..JobExt::default()
                },
                body: b"c".to_vec(),
            }],
        };
        s.handle_command(producer, batch, None);
    });
    assert_eq!(n, 0, "puts nobody could take searched {n} tubes");
    assert!(rx.try_recv().is_err());

    s.handle_command(producer, put_cmd(5, 0, 60, 1), Some(b"d".to_vec()));
    assert!(matches!(rx.try_recv(), Ok(Response::Reserved { id: 4, .. })));
}

/// As if job `id` had been in its state for `secs` already.
fn backdate(s: &mut ServerState, id: u64, secs: u64) {
    let mut job = s.take_job(id).unwrap();
    job.state_since = job.state_since.checked_sub(Duration::from_secs(secs)).unwrap();
    s.insert_job(id, job);
}

fn ok_yaml(resp: Response) -> String {
    match resp {
        Response::Ok(data) => String::from_utf8(data).unwrap(),
        other => panic!("expected OK, got {other:?}"),
    }
}

/// A number from `stats-job`, or `stats-tube default` if `id` is 0.
fn stat(s: &mut ServerState, id: u64, field: &str) -> f64 {
    let yaml = ok_yaml(match id {
        0 => s.cmd_stats_tube("default"),
        id => s.cmd_stats_job(id),
    });
    let line = yaml.lines().find_map(|l| l.strip_prefix(&format!("{field}: ")));
    line.unwrap_or_else(|| panic!("no {field} in:\n{yaml}")).parse().unwrap()
}

/// Every way into the ready queue starts `time-ready` again, and `age` never
/// does.
#[test]
fn time_ready_starts_again_each_time_a_job_becomes_ready() {
    type Way = (&'static str, fn(&mut ServerState, u64));
    let ways: [Way; 6] = [
        ("release", |s, c| {
            s.handle_command(c, Command::Reserve, None);
            backdate(s, 1, 30);
            s.handle_command(c, Command::Release { id: 1, pri: 0, delay: 0 }, None);
        }),
        ("delayed release", |s, c| {
            s.handle_command(c, Command::Reserve, None);
            s.handle_command(c, Command::Release { id: 1, pri: 0, delay: 30 }, None);
            backdate(s, 1, 30);
            assert_eq!(stat(s, 1, "time-ready"), 0.0);
            make_due(s, 1);
            s.tick();
        }),
        ("kick of a buried job", |s, c| {
            s.handle_command(c, Command::Reserve, None);
            s.handle_command(c, Command::Bury { id: 1, pri: 0, reason: None }, None);
            backdate(s, 1, 30);
            s.handle_command(c, Command::KickJob { id: 1 }, None);
        }),
        ("kick of a delayed job", |s, c| {
            s.handle_command(c, Command::Reserve, None);
            s.handle_command(c, Command::Release { id: 1, pri: 0, delay: 99 }, None);
            backdate(s, 1, 30);
            s.handle_command(c, Command::KickJob { id: 1 }, None);
        }),
        ("timeout", |s, _| lose(s, 1, StateChangeReason::Timeout)),
        ("disconnect", |s, _| lose(s, 1, StateChangeReason::Disconnect)),
    ];
    for (way, become_ready) in ways {
        let mut s = make_state();
        let c = register(&mut s);
        s.handle_command(c, put_cmd(0, 0, 60, 1), Some(b"x".to_vec()));
        backdate(&mut s, 1, 50);
        let mut job = s.take_job(1).unwrap();
        job.created_at = job.created_at.checked_sub(Duration::from_secs(50)).unwrap();
        s.insert_job(1, job);
        assert_eq!(stat(&mut s, 1, "time-ready"), 50.0, "{way}");

        become_ready(&mut s, c);
        assert_eq!(s.jobs[&1].state, JobState::Ready, "{way}");
        assert_eq!(stat(&mut s, 1, "time-ready"), 0.0, "{way}");
        assert_eq!(stat(&mut s, 1, "age"), 50.0, "{way}");
    }
}

/// An `aft:` job isn't ready while its group holds it.
#[test]
fn time_ready_leaves_out_the_wait_for_a_group() {
    let mut s = make_state();
    let c = register(&mut s);
    let put = |ext| Command::Put { pri: 0, delay: 0, ttr: 60, bytes: 1, tube: None, ext };
    let member = JobExt { group: Some("g".into()), ..Default::default() };
    let after = JobExt { after_group: Some("g".into()), ..Default::default() };
    s.handle_command(c, put(member), Some(b"m".to_vec()));
    s.handle_command(c, put(after), Some(b"a".to_vec()));
    backdate(&mut s, 2, 50);
    assert_eq!(stat(&mut s, 2, "time-ready"), 0.0);
    s.handle_command(c, Command::Delete { id: 1 }, None);
    assert_eq!(s.jobs[&2].state, JobState::Ready);
    assert_eq!(stat(&mut s, 2, "time-ready"), 0.0);
    backdate(&mut s, 2, 20);
    assert_eq!(stat(&mut s, 2, "time-ready"), 20.0);
}

/// The wait that a reserve ends is recorded, and on its `RESERVED` line.
/// `stats-job` has gone on to how long it's been reserved.
#[test]
fn a_reserve_records_how_long_the_job_was_ready() {
    let mut s = make_state();
    let c = meta_on(&mut s);
    s.handle_command(c, put_cmd(0, 0, 60, 1), Some(b"x".to_vec()));
    backdate(&mut s, 1, 50);
    let meta = meta_of(s.handle_command(c, Command::Reserve, None)).unwrap();
    assert!(meta.contains(" time-ready=50 "), "{meta}");

    backdate(&mut s, 1, 20);
    assert_eq!(stat(&mut s, 1, "time-ready"), 0.0);
    assert_eq!(stat(&mut s, 1, "time-reserved"), 20.0);
    let longest = stat(&mut s, 0, "longest-time-reserved");
    assert!((20.0..=21.0).contains(&longest), "{longest}");
    assert_eq!(stat(&mut s, 0, "longest-time-ready"), 0.0);

    s.handle_command(c, Command::Release { id: 1, pri: 0, delay: 0 }, None);
    assert_eq!(stat(&mut s, 0, "longest-time-reserved"), 0.0);
    backdate(&mut s, 1, 10);
    let meta = meta_of(s.handle_command(c, Command::Reserve, None)).unwrap();
    assert!(meta.contains(" time-ready=10 "), "{meta}");
    assert_eq!(stat(&mut s, 0, "time-ready-samples"), 2.0);
    assert_eq!(stat(&mut s, 0, "time-ready-sum").round(), 60.0);
    assert_eq!(stat(&mut s, 0, "time-ready-mean").round(), 30.0);
}

/// However a worker's hold on a job ends, how long it was is recorded: a job
/// that always times out costs its worker the time too.
#[test]
fn time_reserved_counts_every_way_a_hold_can_end() {
    type Way = (&'static str, fn(&mut ServerState, u64));
    let ways: [Way; 6] = [
        ("delete", |s, c| {
            s.handle_command(c, Command::Delete { id: 1 }, None);
        }),
        ("release", |s, c| {
            s.handle_command(c, Command::Release { id: 1, pri: 0, delay: 0 }, None);
        }),
        ("delayed release", |s, c| {
            s.handle_command(c, Command::Release { id: 1, pri: 0, delay: 9 }, None);
        }),
        ("bury", |s, c| {
            s.handle_command(c, Command::Bury { id: 1, pri: 0, reason: None }, None);
        }),
        ("timeout", |s, c| {
            s.jobs.get_mut(&1).unwrap().deadline_at = Some(Instant::now());
            s.conns.get_mut(&c).unwrap().min_deadline = None;
            s.tick();
        }),
        ("disconnect", |s, c| s.unregister_conn(c)),
    ];
    for (way, end) in ways {
        let mut s = make_state();
        let (producer, c) = (register(&mut s), register(&mut s));
        s.handle_command(producer, put_cmd(0, 0, 60, 1), Some(b"x".to_vec()));
        backdate(&mut s, 1, 7);
        s.handle_command(c, Command::Reserve, None);
        backdate(&mut s, 1, 30);
        end(&mut s, c);
        let sum = stat(&mut s, 0, "time-reserved-sum").round();
        let samples = stat(&mut s, 0, "time-reserved-samples");
        assert_eq!((sum, samples), (30.0, 1.0), "{way}");
        assert_eq!(stat(&mut s, 0, "time-reserved-ewma").round(), 30.0, "{way}");
        let finished = if way == "delete" { 1.0 } else { 0.0 };
        assert_eq!(stat(&mut s, 0, "time-total-samples"), finished, "{way}");
    }
}

/// `stats-tube` shows the kinds of job a tube has, by how long they run.
#[test]
fn stats_tube_shows_the_groups_of_run_times() {
    let mut s = make_state();
    let c = register(&mut s);
    let groups = |s: &mut ServerState| {
        let yaml = ok_yaml(s.cmd_stats_tube("default"));
        let of = |l: &&str| l.contains("-groups: ") || l.contains("-recent: ");
        yaml.lines().filter(of).map(String::from).collect::<Vec<_>>()
    };
    let none = ["time-reserved-groups: {}", "time-reserved-recent: {}"];
    assert_eq!(groups(&mut s), none);

    for i in 0..40 {
        let id = i + 1;
        s.handle_command(c, put_cmd(0, 0, 600, 1), Some(b"x".to_vec()));
        s.handle_command(c, Command::Reserve, None);
        backdate(&mut s, id, if i % 4 == 0 { 100 } else { 2 });
        s.handle_command(c, Command::Delete { id }, None);
    }
    let found = groups(&mut s);
    assert_eq!(found[0], "time-reserved-groups: {1.96: 0.75, 91.4: 0.25}");
    assert!(found[1].ends_with(" 100.663296: 10}"), "{}", found[1]);
}

/// Deleting a job no worker holds finishes nothing, and ends no hold.
#[test]
fn deleting_a_job_nobody_holds_is_not_timed() {
    let mut s = make_state();
    let c = register(&mut s);
    s.handle_command(c, put_cmd(0, 0, 60, 1), Some(b"x".to_vec()));
    s.handle_command(c, Command::Delete { id: 1 }, None);
    assert_eq!(stat(&mut s, 0, "time-total-samples"), 0.0);
    assert_eq!(stat(&mut s, 0, "time-reserved-samples"), 0.0);
}

/// A tube whose jobs hang until they time out costs its workers that long,
/// though it's never had one deleted, so `weighted-fair` picks it less.
#[test]
fn weighted_fair_counts_the_time_lost_to_failures() {
    let mut s = make_state();
    let c = register(&mut s);
    let mode = "weighted-fair".to_string();
    s.handle_command(c, Command::ReserveMode { mode }, None);
    for tube in ["hangs", "works"].map(String::from) {
        s.handle_command(c, Command::Use { tube: tube.clone() }, None);
        for _ in 0..200 {
            s.handle_command(c, put_cmd(0, 0, 60, 1), Some(b"x".to_vec()));
        }
        // Each tube's first 20 jobs: held a minute and buried, or done in 1 s.
        let first = if tube == "hangs" { 1 } else { 201 };
        for id in first..first + 20 {
            s.handle_command(c, Command::ReserveJob { id }, None);
            backdate(&mut s, id, if tube == "hangs" { 60 } else { 1 });
            let done = match tube.as_str() {
                "hangs" => Command::Bury { id, pri: 0, reason: None },
                _ => Command::Delete { id },
            };
            s.handle_command(c, done, None);
        }
        s.handle_command(c, Command::Watch { tube, weight: 1 }, None);
    }
    let mut hangs = 0;
    for _ in 0..100 {
        let Response::Reserved { id, .. } = s.handle_command(c, Command::Reserve, None) else {
            panic!("expected RESERVED");
        };
        hangs += (id <= 200) as u32;
        s.handle_command(c, Command::Release { id, pri: 0, delay: 9 }, None);
    }
    // 1 in 61 of the reserves would be its fair share, to begin with.
    assert!(hangs < 20, "{hangs} of 100 reserves were of jobs that hang");
}

/// A tube's jobs get slow, and then quick again. `weighted-fair` goes by the
/// last few dozen, however many came before.
#[test]
fn weighted_fair_keeps_up_with_a_tube_that_slows_down() {
    let mut s = make_state();
    let c = register(&mut s);
    for tube in ["varies", "steady"].map(String::from) {
        s.handle_command(c, Command::Use { tube: tube.clone() }, None);
        s.handle_command(c, put_cmd(0, 0, 60, 1), Some(b"x".to_vec()));
        s.handle_command(c, Command::Watch { tube: tube.clone(), weight: 1 }, None);
        hold(&mut s, &tube, 0.1, 5000);
    }
    // How many picks in 1000 are of the tube that varies.
    let picks = |s: &mut ServerState| {
        (0..1000).filter(|_| s.select_weighted_fair_job(c) == Some(1)).count()
    };
    let even = picks(&mut s);
    assert!((400..600).contains(&even), "{even}");

    // A fair share of the time is now 1 pick in 101.
    hold(&mut s, "varies", 10.0, 45);
    let slow = picks(&mut s);
    assert!(slow < 40, "{slow} picks once slow");

    hold(&mut s, "varies", 0.1, 90);
    let quick = picks(&mut s);
    assert!((400..600).contains(&quick), "{quick} picks once quick again");
}

/// Until 1.0 the old names keep their old meaning: a job's whole age at each
/// reserve.
#[test]
fn queue_time_is_still_the_job_s_age() {
    let mut s = make_state();
    let c = register(&mut s);
    s.handle_command(c, put_cmd(0, 0, 60, 1), Some(b"x".to_vec()));
    let mut job = s.take_job(1).unwrap();
    job.created_at = job.created_at.checked_sub(Duration::from_secs(50)).unwrap();
    s.insert_job(1, job);
    s.handle_command(c, Command::Reserve, None);
    assert_eq!(stat(&mut s, 0, "queue-time-max").round(), 50.0);
    assert_eq!(stat(&mut s, 0, "time-ready-sum").round(), 0.0);
}

/// `reserve-job` can take a delayed or buried job, which wasn't waiting for a
/// worker.
#[test]
fn reserving_a_job_that_is_not_ready_records_no_time_ready() {
    let mut s = make_state();
    let c = meta_on(&mut s);
    s.handle_command(c, put_cmd(0, 99, 60, 1), Some(b"x".to_vec()));
    for _ in 0..2 {
        backdate(&mut s, 1, 50);
        let meta = meta_of(s.handle_command(c, Command::ReserveJob { id: 1 }, None)).unwrap();
        assert!(meta.contains(" time-ready=0 "), "{meta}");
        s.handle_command(c, Command::Bury { id: 1, pri: 0, reason: None }, None);
    }
    assert_eq!(stat(&mut s, 0, "time-ready-samples"), 0.0);
}

/// An urgent job put a moment ago is the next out, and hides no longer wait.
#[test]
fn longest_time_ready_sees_past_the_front_of_the_queue() {
    let mut s = make_state();
    let c = register(&mut s);
    s.handle_command(c, put_cmd(100, 0, 60, 1), Some(b"x".to_vec()));
    backdate(&mut s, 1, 50);
    s.handle_command(c, put_cmd(0, 0, 60, 1), Some(b"y".to_vec()));
    assert_eq!(stat(&mut s, 0, "oldest-ready-id"), 2.0);
    let longest = stat(&mut s, 0, "longest-time-ready");
    assert!((50.0..=51.0).contains(&longest), "{longest}");

    // Raising a job's priority with a duplicate put doesn't start it again.
    let idp = |pri| Command::Put {
        pri,
        delay: 0,
        ttr: 60,
        bytes: 1,
        tube: None,
        ext: JobExt {
            idempotency_key: Some(("k".into(), HeldUntil::Deleted(0))),
            ..Default::default()
        },
    };
    s.handle_command(c, idp(90), Some(b"z".to_vec()));
    backdate(&mut s, 3, 70);
    s.handle_command(c, idp(80), Some(b"z".to_vec()));
    assert_eq!(stat(&mut s, 3, "time-ready"), 70.0);
    let longest = stat(&mut s, 0, "longest-time-ready");
    assert!((70.0..=71.0).contains(&longest), "{longest}");

    for id in [1, 3] {
        s.handle_command(c, Command::Delete { id }, None);
    }
    assert!(stat(&mut s, 0, "longest-time-ready") <= 1.0);
}

/// What 10 more seconds, spent as things are now, add to the default tube's
/// `time-short-of-workers`.
fn short_in_10s(s: &mut ServerState) -> f64 {
    let before = stat(s, 0, "time-short-of-workers");
    s.short_of_workers_at = Instant::now().checked_sub(Duration::from_secs(10));
    s.tick();
    let searched = tubes_looked_at(|| s.tick());
    assert_eq!(searched, 0, "it's only looked for once a second");
    (stat(s, 0, "time-short-of-workers") - before).round()
}

/// A tube is short of workers while a job only lacks one, not while there are
/// none, or all of them are held back by something more workers won't change.
#[test]
fn time_short_of_workers_counts_while_a_job_could_start() {
    let mut s = make_state();
    let (c, worker) = (register(&mut s), register(&mut s));
    let pause = |delay| Command::PauseTube { tube: "default".into(), delay };
    assert_eq!(short_in_10s(&mut s), 0.0, "no jobs");

    s.handle_command(c, put_cmd(0, 0, 60, 1), Some(b"x".to_vec()));
    assert_eq!(short_in_10s(&mut s), 10.0, "a job, and no worker");
    assert_eq!(short_in_10s(&mut s), 10.0, "and again");

    s.handle_command(c, pause(60), None);
    assert_eq!(short_in_10s(&mut s), 0.0, "paused");
    s.handle_command(c, pause(0), None);
    assert_eq!(short_in_10s(&mut s), 10.0, "unpaused");

    let (tx, mut rx) = oneshot::channel();
    s.add_waiter(worker, tx, None, None);
    assert_eq!(short_in_10s(&mut s), 0.0, "a worker comes for it");
    assert!(matches!(rx.try_recv(), Ok(Response::Reserved { id: 1, .. })));
    assert_eq!(stat(&mut s, 0, "time-short-of-workers").round(), 30.0);
}

/// Jobs behind a `con:` or `rate:` key wait however many workers there are.
#[test]
fn time_short_of_workers_leaves_out_throttled_jobs() {
    let mut s = make_state();
    let (c, worker) = (register(&mut s), register(&mut s));
    let put = |s: &mut ServerState, con: bool, rate: bool| {
        let ext = JobExt {
            concurrency_key: con.then(|| ("k".into(), 1)),
            rate_key: rate.then(|| "k".into()),
            ..Default::default()
        };
        let put = Command::Put { pri: 0, delay: 0, ttr: 60, bytes: 1, tube: None, ext };
        s.handle_command(c, put, Some(b"x".to_vec()));
    };

    // Two with a con: key that one may run of at once.
    put(&mut s, true, false);
    put(&mut s, true, false);
    assert_eq!(short_in_10s(&mut s), 10.0, "one could start");
    assert_eq!(reserve_now(&mut s, worker), Some(1));
    assert_eq!(short_in_10s(&mut s), 0.0, "con: key full");
    s.handle_command(worker, Command::Delete { id: 1 }, None);
    assert_eq!(short_in_10s(&mut s), 10.0, "con: key free");
    con_set(&mut s, c, Setting::Set(0), Setting::Keep);
    assert_eq!(short_in_10s(&mut s), 0.0, "con: key paused");

    // And two with a rate: key, the first just started.
    rate_set(&mut s, c, Some(60_000));
    put(&mut s, false, true);
    put(&mut s, false, true);
    assert_eq!(short_in_10s(&mut s), 10.0, "one could start");
    assert_eq!(reserve_now(&mut s, worker), Some(3));
    assert_eq!(short_in_10s(&mut s), 0.0, "rate: key waiting");

    // One job that's not held back is enough.
    s.handle_command(c, put_cmd(9, 0, 60, 1), Some(b"x".to_vec()));
    assert_eq!(short_in_10s(&mut s), 10.0, "an untagged job behind them");
    s.handle_command(c, Command::Delete { id: 5 }, None);
    assert_eq!(short_in_10s(&mut s), 0.0, "all held back again");
    rate_set(&mut s, c, None);
    assert_eq!(short_in_10s(&mut s), 10.0, "rate: key with no interval");
}

/// A WAL replay can take minutes, with every job in it ready.
#[test]
fn time_short_of_workers_starts_from_the_first_tick() {
    let mut s = make_state();
    let c = register(&mut s);
    s.handle_command(c, put_cmd(0, 0, 60, 1), Some(b"x".to_vec()));
    assert_eq!(s.short_of_workers_at, None);
    s.tick();
    assert_eq!(stat(&mut s, 0, "time-short-of-workers"), 0.0);
    assert!(s.short_of_workers_at.is_some());
}

/// Whatever is done to the jobs, the ones counted as ready are those in the
/// ready queue, and the longest wait is the longest of theirs. Likewise the
/// reserved ones.
#[test]
fn state_times_keep_in_step_with_the_jobs() {
    let mut s = make_state();
    let mut conns: Vec<u64> = (0..3).map(|_| register(&mut s)).collect();
    let mut seed = 42u64;
    let mut rand = |n: u64| {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        (seed >> 33) % n
    };
    let mut ready_seen = 0;
    for step in 0..6_000 {
        let which = rand(3) as usize;
        let c = conns[which];
        let last = s.next_job_id;
        let id = 1 + rand(last.max(1));
        let pri = rand(4) as u32;
        let delay = if rand(3) == 0 { 60 } else { 0 };
        match rand(16) {
            0..=3 => {
                let ext = JobExt {
                    idempotency_key: (rand(3) == 0)
                        .then(|| (format!("i{}", rand(5)), HeldUntil::Deleted(0))),
                    group: (rand(6) == 0).then(|| "g".to_string()),
                    after_group: (rand(6) == 0).then(|| "h".into()),
                    concurrency_key: (rand(4) == 0).then(|| ("c".to_string(), 2)),
                    rate_key: (rand(4) == 0).then(|| "r".into()),
                    joined: None,
                };
                let put = Command::Put { pri, delay, ttr: 60, bytes: 1, tube: None, ext };
                s.handle_command(c, put, Some(b"x".to_vec()));
            }
            4..=6 => {
                s.handle_command(c, Command::ReserveWithTimeout { timeout: 0 }, None);
            }
            7 => {
                s.handle_command(c, Command::ReserveJob { id }, None);
            }
            8 => {
                s.handle_command(c, Command::Release { id, pri, delay }, None);
            }
            9 => {
                s.handle_command(c, Command::Bury { id, pri, reason: None }, None);
            }
            10 => {
                s.handle_command(c, Command::Kick { bound: 2 }, None);
            }
            11 | 12 => {
                s.handle_command(c, Command::Delete { id }, None);
            }
            13 => {
                let due = s.jobs.values().find(|j| j.deadline_at.is_some() && j.state == JobState::Delayed);
                if let Some(id) = due.map(|j| j.id) {
                    make_due(&mut s, id);
                }
                s.tick();
            }
            14 if rand(20) == 0 => {
                s.unregister_conn(c);
                conns[which] = register(&mut s);
            }
            15 if rand(100) == 0 => {
                s.handle_command(c, Command::FlushTube { tube: "default".into() }, None);
            }
            _ => {
                if s.jobs.contains_key(&id) {
                    backdate(&mut s, id, 10 + rand(50));
                }
            }
        }
        let ready = s.tubes["default"].ready.ids();
        ready_seen = ready_seen.max(ready.len());
        let reserved: Vec<u64> = conns.iter().flat_map(|c| s.conns[c].reserved_jobs.clone()).collect();
        let counts = (ready.len() as u64, reserved.len() as u64);
        assert_eq!(s.state_times.counts("default"), counts, "step {step}");
        let now = Instant::now();
        for (ids, counted) in [
            (&ready, s.state_times.longest_ready("default", now)),
            (&reserved, s.state_times.longest_reserved("default", now)),
        ] {
            let longest = ids.iter().map(|id| now - s.jobs[id].state_since).max();
            let off = longest.unwrap_or_default().as_secs_f64() - counted.as_secs_f64();
            assert!(off.abs() <= 1.0, "step {step}: off by {off}");
        }
    }
    assert!(ready_seen > 20, "only ever {ready_seen} ready at once");
}

/// Where `--http-port` and `--http-listen` put the HTTP front.
#[test]
fn the_http_front_listens_where_the_flags_say() {
    let at = |port, listen| http_front_addr(port, listen).unwrap();
    assert_eq!(at(None, None), None);
    // Loopback, not the queue's address: it's for a proxy in front.
    assert_eq!(at(Some(8080), None), Some(("127.0.0.1".into(), 8080)));
    assert_eq!(
        at(Some(8080), Some("10.0.0.1")),
        Some(("10.0.0.1".into(), 8080))
    );
    // A Unix socket needs no port, and ignores one.
    for port in [None, Some(8080)] {
        assert_eq!(
            at(port, Some("unix:/run/h.sock")),
            Some(("unix:/run/h.sock".into(), 0))
        );
    }
    let refused = http_front_addr(None, Some("10.0.0.1")).unwrap_err();
    assert_eq!(refused.kind(), io::ErrorKind::InvalidInput);
}

/// What the HTTP front answers `request` with.
async fn http_front_answer(front: &HttpFront, request: &str) -> String {
    let (client, server) = tokio::io::duplex(64 * 1024);
    let (mut client_read, mut client_write) = tokio::io::split(client);
    client_write.write_all(request.as_bytes()).await.unwrap();
    let (server_read, server_write) = tokio::io::split(server);
    http_connection(server_read, server_write, front).await;
    let mut reply = String::new();
    tokio::io::AsyncReadExt::read_to_string(&mut client_read, &mut reply)
        .await
        .unwrap();
    reply
}

/// While the server starts, the HTTP front says so on `/status`, and refuses
/// `/tuber` until it serves, rather than staying closed.
#[tokio::test]
async fn the_http_front_refuses_the_protocol_until_the_server_serves() {
    let status = Arc::new(Status::default());
    status.progress.set_fraction("reading WAL", 42, 100);
    let front = HttpFront {
        status: Arc::clone(&status),
        fd_budget: Arc::new(FdBudget::new(None)),
        max_job_size: 1024,
    };
    let upgrade = "GET /tuber HTTP/1.1\r\nConnection: Upgrade\r\nUpgrade: tuber\r\n\r\n";
    let refused = http_front_answer(&front, upgrade).await;
    assert!(
        refused.starts_with("HTTP/1.1 503 Service Unavailable\r\n"),
        "{refused}"
    );

    let starting = http_front_answer(&front, "GET /status HTTP/1.1\r\n\r\n").await;
    assert!(starting.starts_with("HTTP/1.1 503 "), "{starting}");
    assert!(
        starting.contains(r#"{"state":"starting","step":"reading WAL","percent":42}"#),
        "{starting}"
    );

    let metrics = http_front_answer(&front, "GET /metrics HTTP/1.1\r\n\r\n").await;
    assert!(metrics.starts_with("HTTP/1.1 503 "), "{metrics}");

    status.stopping();
    let refused = http_front_answer(&front, upgrade).await;
    assert!(refused.starts_with("HTTP/1.1 503 "), "{refused}");
}

/// The runtime here has one thread, so this would time out if the work held it.
#[tokio::test]
async fn work_on_its_own_thread_leaves_the_runtime_running() {
    let (tx, rx) = std::sync::mpsc::channel();
    let (done, finished) = oneshot::channel();
    tokio::spawn(async move { tx.send(()).unwrap() });
    on_its_own_thread(move || {
        let _ = done.send(rx.recv_timeout(Duration::from_secs(10)));
    })
    .await;
    assert_eq!(finished.await, Ok(Ok(())));
}

/// A panic ends the wait, as it would end the engine's task.
#[tokio::test]
async fn a_panic_on_its_own_thread_is_not_waited_for() {
    let work = on_its_own_thread(|| panic!("expected, by a test"));
    let waited = tokio::time::timeout(Duration::from_secs(10), work).await;
    assert_eq!(waited, Ok(()));
}

// --- Sessions (#53) ---

use super::sessions::assert_reservations_agree;

/// A connection in session `id`; whether tuber knew it.
fn in_session(s: &mut ServerState, id: &str) -> (u64, bool) {
    let c = register(s);
    let cmd = protocol::parse_line(format!("session {id}").as_bytes()).unwrap();
    match s.handle_command(c, cmd, None) {
        Response::Session { resumed } => (c, resumed),
        other => panic!("{other:?}"),
    }
}

/// Make every reservation's TTR run out, and tick.
fn run_out(s: &mut ServerState) {
    for job in s.jobs.values_mut().filter(|j| j.state == JobState::Reserved) {
        job.deadline_at = Some(Instant::now());
    }
    for conn in s.conns.values_mut() {
        conn.min_deadline = None;
    }
    s.tick();
}

fn put_x(s: &mut ServerState, c: u64) {
    s.handle_command(c, put_cmd(0, 0, 60, 1), Some(b"x".to_vec()));
}

#[test]
fn a_dropped_connection_in_a_session_keeps_its_jobs_for_the_next() {
    let mut s = make_state();
    let other = register(&mut s);
    put_x(&mut s, other);
    s.handle_command(other, put_con_cmd(0, 60, 1, "k", 1), Some(b"x".to_vec()));
    s.handle_command(other, put_con_cmd(0, 60, 1, "k", 1), Some(b"x".to_vec()));

    let (a, resumed) = in_session(&mut s, "worker");
    assert!(!resumed);
    assert_eq!(reserve_now(&mut s, a), Some(1));
    assert_eq!(reserve_now(&mut s, a), Some(2));
    s.unregister_conn(a);
    assert_reservations_agree(&s);
    assert_eq!((s.sessions.len(), s.detached_jobs()), (1, 2));
    // Nothing for another worker: 1 and 2 are held, and 2 holds 3's key.
    assert_eq!(reserve_now(&mut s, other), None);
    let cmd = Command::Delete { id: 1 };
    assert_eq!(s.handle_command(other, cmd, None), Response::NotFound);

    let (b, resumed) = in_session(&mut s, "worker");
    assert!(resumed);
    assert_reservations_agree(&s);
    assert_eq!(s.detached_jobs(), 0);
    assert_eq!(s.handle_command(b, Command::TouchAll, None), Response::TouchedAll(2));
    for id in [1, 2] {
        assert_eq!(s.handle_command(b, Command::Delete { id }, None), Response::Deleted);
    }
    assert_eq!(reserve_now(&mut s, other), Some(3));
    assert_reservations_agree(&s);
    assert_eq!(s.stats.disconnect_ct, 0);
}

#[test]
fn a_session_with_no_jobs_ends_with_its_connection() {
    let mut s = make_state();
    let (a, _) = in_session(&mut s, "worker");
    s.unregister_conn(a);
    assert!(s.sessions.is_empty() && s.conns.is_empty());
    assert!(!in_session(&mut s, "worker").1);
}

#[test]
fn quit_ends_a_session_and_its_jobs_go_back_as_lost() {
    let mut s = make_state();
    let (a, _) = in_session(&mut s, "worker");
    put_x(&mut s, a);
    reserve_now(&mut s, a);
    s.end_session(a);
    s.unregister_conn(a);
    assert_reservations_agree(&s);
    let job = &s.jobs[&1];
    assert_eq!((job.state, job.disconnect_ct, job.loss_streak), (JobState::Ready, 1, 1));
    assert!(!in_session(&mut s, "worker").1);
}

/// When the time of a job nobody came back for runs out, it was lost with its
/// connection: the worker didn't overrun.
#[test]
fn a_job_nobody_came_back_for_counts_as_a_disconnect() {
    let mut s = make_state();
    let (a, _) = in_session(&mut s, "worker");
    put_x(&mut s, a);
    reserve_now(&mut s, a);
    run_out(&mut s);
    assert_eq!((s.jobs[&1].timeout_ct, s.jobs[&1].disconnect_ct), (1, 0));
    // Still connected, so the session goes on.
    assert_eq!(s.sessions.len(), 1);

    reserve_now(&mut s, a);
    s.unregister_conn(a);
    s.tick();
    assert_eq!(s.jobs[&1].state, JobState::Reserved);
    run_out(&mut s);
    assert_eq!((s.jobs[&1].timeout_ct, s.jobs[&1].disconnect_ct), (1, 1));
    assert_reservations_agree(&s);
    assert!(s.sessions.is_empty() && s.conns.is_empty());
}

/// A job that kills its worker each time is still buried on the fifth loss,
/// whether the next worker has a new ID and the job's time has to run out, or
/// has the same one, finds the job and quits.
#[test]
fn a_job_that_kills_its_worker_in_a_session_is_still_buried() {
    for same_id in [false, true] {
        let mut s = make_state();
        let producer = register(&mut s);
        put_x(&mut s, producer);
        for n in 1..=5 {
            let id = if same_id { "worker".into() } else { format!("worker-{n}") };
            let (a, _) = in_session(&mut s, &id);
            assert_eq!(reserve_now(&mut s, a), Some(1), "time {n}");
            s.unregister_conn(a);
            if same_id {
                let (b, resumed) = in_session(&mut s, &id);
                assert!(resumed);
                s.end_session(b);
                s.unregister_conn(b);
            } else {
                run_out(&mut s);
            }
            assert_eq!(s.jobs[&1].loss_streak, n);
            assert_reservations_agree(&s);
            if n < 5 {
                make_ready(&mut s, 1);
            }
        }
        assert_eq!(s.jobs[&1].state, JobState::Buried, "same id: {same_id}");
        assert_eq!(s.stats.loss_bury_ct, 1);
    }
}

/// Let a job wait no longer, if it's waiting.
fn make_ready(s: &mut ServerState, id: u64) {
    if s.jobs[&id].state == JobState::Delayed {
        make_due(s, id);
        s.tick();
    }
}

#[test]
fn a_second_connection_takes_the_session_and_the_first_does_no_more() {
    let mut s = make_state();
    let (a, _) = in_session(&mut s, "worker");
    put_x(&mut s, a);
    reserve_now(&mut s, a);
    let (tx, mut parked) = oneshot::channel();
    s.add_waiter(a, tx, None, None);

    let (b, resumed) = in_session(&mut s, "worker");
    assert!(resumed);
    assert_reservations_agree(&s);
    assert_eq!(parked.try_recv().unwrap(), Response::SessionTaken);
    assert_eq!(s.waiters.len(), 0);

    let delete = || Command::Delete { id: 1 };
    assert_eq!(s.handle_command(a, delete(), None), Response::SessionTaken);
    let put = s.handle_command(a, put_cmd(0, 0, 60, 1), Some(b"y".to_vec()));
    assert_eq!((put, s.jobs.len()), (Response::SessionTaken, 1));
    // Its closing, or its own `quit`, takes nothing from the second.
    s.end_session(a);
    s.unregister_conn(a);
    assert_reservations_agree(&s);
    assert_eq!(s.handle_command(b, delete(), None), Response::Deleted);
}

/// Only before a connection's first reserve, and only once.
#[test]
fn a_session_is_refused_after_a_reserve_or_another() {
    let mut s = make_state();
    let session = || protocol::parse_line(b"session worker").unwrap();
    for first in ["reserve-with-timeout 0", "reserve-batch 2", "reserve-job 9", "session other"] {
        let c = register(&mut s);
        let first = protocol::parse_line(first.as_bytes()).unwrap();
        s.handle_command(c, first.clone(), None);
        let reply = s.handle_command(c, session(), None);
        assert_eq!(reply, Response::BadFormat, "after {first:?}");
        s.unregister_conn(c);
    }
    // A put first is fine.
    let c = register(&mut s);
    put_x(&mut s, c);
    let reply = s.handle_command(c, session(), None);
    assert_eq!(reply, Response::Session { resumed: false });
}

#[test]
fn flushing_a_tube_forgets_a_session_it_leaves_with_nothing() {
    let mut s = make_state();
    let (a, _) = in_session(&mut s, "worker");
    put_x(&mut s, a);
    reserve_now(&mut s, a);
    s.unregister_conn(a);
    let c = register(&mut s);
    s.handle_command(c, Command::FlushTube { tube: "default".into() }, None);
    assert_reservations_agree(&s);
    assert!(s.sessions.is_empty());
}

/// A restart with workers in the middle of jobs: what's in a session waits
/// for its worker, with its `con:` key, and the rest goes back as before.
#[test]
fn a_restart_keeps_a_sessions_jobs_reserved() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = reopen(dir.path());
    let plain = register(&mut s);
    put_x(&mut s, plain);
    s.handle_command(plain, put_con_cmd(0, 60, 1, "k", 1), Some(b"x".to_vec()));
    s.handle_command(plain, put_con_cmd(0, 60, 1, "k", 1), Some(b"x".to_vec()));
    s.handle_command(plain, put_cmd(0, 0, 5, 1), Some(b"x".to_vec()));
    assert_eq!(reserve_now(&mut s, plain), Some(1));
    let (a, _) = in_session(&mut s, "worker");
    let (b, _) = in_session(&mut s, "other");
    assert_eq!(reserve_now(&mut s, a), Some(2));
    assert_eq!(reserve_now(&mut s, b), Some(4));
    drop(s);

    // Twice, since nothing is written about it in between.
    for _ in 0..2 {
        drop(reopen(dir.path()));
    }
    let mut s = reopen(dir.path());
    assert_reservations_agree(&s);
    assert_eq!((s.sessions.len(), s.detached_jobs()), (2, 2));
    // Its whole TTR, or half a minute if that's longer.
    for (id, secs) in [(2, 60), (4, 30)] {
        let left = s.jobs[&id].deadline_at.unwrap() - Instant::now();
        assert!((secs - 2..=secs).contains(&(left.as_secs() + 1)), "{id}: {left:?}");
        assert_eq!((s.jobs[&id].reserve_ct, s.jobs[&id].loss_streak), (1, 0));
    }

    // 1 went back. 2 is held, and holds 3's key; 4 is held.
    let c = register(&mut s);
    assert_eq!(reserve_now(&mut s, c), Some(1));
    assert_eq!(reserve_now(&mut s, c), None);

    // One worker finished its job while tuber was down.
    let (a, resumed) = in_session(&mut s, "worker");
    assert!(resumed);
    assert_eq!(s.handle_command(a, Command::Delete { id: 2 }, None), Response::Deleted);
    assert_eq!(reserve_now(&mut s, c), Some(3));
    // The other never came back.
    run_out(&mut s);
    assert_eq!((s.jobs[&4].state, s.jobs[&4].disconnect_ct), (JobState::Ready, 1));
    assert_reservations_agree(&s);
    s.unregister_conn(a);
    s.unregister_conn(c);
    drop(s);

    let s = reopen(dir.path());
    assert_reservations_agree(&s);
    assert!(s.sessions.is_empty());
    assert!(!s.jobs.contains_key(&2));
}

/// A restart must not bring back a cancelled job, nor start the cooldown its
/// key would have had if it had finished, whatever state it was in.
#[test]
fn a_cancelled_job_stays_cancelled_after_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = reopen(dir.path());
    let c = register(&mut s);
    let put = |s: &mut ServerState, line: &str| {
        let cmd = protocol::parse_line(line.as_bytes()).unwrap();
        s.handle_command(c, cmd, Some(b"x".to_vec()))
    };
    let (a, _) = in_session(&mut s, "worker");
    put(&mut s, "put 0 0 60 1 idp:held:300 con:k");
    assert_eq!(reserve_now(&mut s, a), Some(1));
    put(&mut s, "put 0 0 60 1 idp:ready:300");
    put(&mut s, "put 0 100 60 1 idp:delayed:300");
    put(&mut s, "put 0 0 60 1 con:k");
    s.unregister_conn(a);
    for id in 1..=3 {
        let cancel = Command::Cancel { id };
        assert_eq!(s.handle_command(c, cancel, None), Response::Cancelled);
    }
    assert_reservations_agree(&s);
    assert!(s.sessions.is_empty());
    drop(s);

    let mut s = reopen(dir.path());
    assert_reservations_agree(&s);
    assert_eq!(s.jobs.keys().copied().collect::<Vec<_>>(), [4]);
    for key in ["held", "ready", "delayed"] {
        let reply = s.handle_command(
            c,
            protocol::parse_line(format!("put 9 0 60 1 idp:{key}:300").as_bytes()).unwrap(),
            Some(b"x".to_vec()),
        );
        assert!(matches!(reply, Response::Inserted(_)), "{key}: {reply:?}");
    }
    // Its `con:` key is free.
    assert_eq!(reserve_now(&mut s, c), Some(4));
}

// --- Releases since the last kick (#56) ---

/// `stats-job`'s releases, over the job's life and since its last kick.
fn releases(s: &mut ServerState, c: u64, id: u64) -> (u32, u32) {
    let Response::Ok(body) = s.handle_command(c, Command::StatsJob { id }, None) else {
        panic!("no job {id}");
    };
    let body = String::from_utf8(body).unwrap();
    let field = |name: &str| {
        let line = body.lines().find_map(|l| l.strip_prefix(name)?.strip_prefix(": "));
        line.unwrap().parse().unwrap()
    };
    (field("releases"), field("releases-since-kick"))
}

fn run(s: &mut ServerState, c: u64, line: &str) -> Response {
    let cmd = protocol::parse_line(line.as_bytes()).unwrap();
    s.handle_command(c, cmd, Some(b"x".to_vec()))
}

/// A worker that buries a job after so many releases gives it as many again
/// once it's kicked, whichever way that's done.
#[test]
fn any_kick_starts_the_count_of_releases_again() {
    for kick in ["kick-job 1", "kick 1", "kick-buried default 1", "put 0 0 60 1 idp:k"] {
        let mut s = make_state();
        let c = register(&mut s);
        run(&mut s, c, "put 0 0 60 1 idp:k");
        for n in 1..=2 {
            assert_eq!(reserve_now(&mut s, c), Some(1));
            run(&mut s, c, "release 1 0 0");
            assert_eq!(releases(&mut s, c, 1), (n, n));
        }
        assert_eq!(reserve_now(&mut s, c), Some(1));
        run(&mut s, c, "bury 1 0");
        assert_eq!(releases(&mut s, c, 1), (2, 2), "a bury isn't a kick");
        run(&mut s, c, kick);
        assert_eq!(s.jobs[&1].state, JobState::Ready, "{kick}");
        assert_eq!(releases(&mut s, c, 1), (2, 0), "{kick}");
        reserve_now(&mut s, c);
        run(&mut s, c, "release 1 0 100");
        assert_eq!(releases(&mut s, c, 1), (3, 1), "{kick}");
        // Delayed, not buried: any kick counts.
        run(&mut s, c, "kick-job 1");
        assert_eq!(releases(&mut s, c, 1), (3, 0), "{kick}");
    }
}

/// Losing a job says nothing of how often a worker gave it back.
#[test]
fn a_loss_leaves_the_count_of_releases_alone() {
    let mut s = make_state();
    let c = register(&mut s);
    run(&mut s, c, "put 0 0 60 1");
    reserve_now(&mut s, c);
    run(&mut s, c, "release 1 0 0");
    reserve_now(&mut s, c);
    run_out(&mut s);
    assert_eq!((s.jobs[&1].timeout_ct, releases(&mut s, c, 1)), (1, (1, 1)));

    let gone = register(&mut s);
    assert_eq!(reserve_now(&mut s, gone), Some(1));
    s.unregister_conn(gone);
    assert_eq!((s.jobs[&1].disconnect_ct, releases(&mut s, c, 1)), (1, (1, 1)));
}

/// Whether replay counts the changes, or reads the count from the one record
/// compaction rewrites the job as.
#[test]
fn the_count_of_releases_since_a_kick_survives_a_restart() {
    for compacted in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut s = reopen(dir.path());
        let c = register(&mut s);
        // 1 is kicked and then released again, 2 was never kicked, and 3 has
        // been kicked since its last release.
        for _ in 1..=3 {
            run(&mut s, c, "put 0 0 60 1");
        }
        let release = |s: &mut ServerState, id: u64| {
            run(s, c, &format!("reserve-job {id}"));
            assert_eq!(run(s, c, &format!("release {id} 0 0")), Response::Released);
        };
        let kick = |s: &mut ServerState, id: u64| {
            run(s, c, &format!("reserve-job {id}"));
            run(s, c, &format!("bury {id} 0"));
            assert_eq!(run(s, c, &format!("kick-job {id}")), Response::KickedOne);
        };
        for id in [1, 1, 2, 2, 3] {
            release(&mut s, id);
        }
        kick(&mut s, 1);
        kick(&mut s, 3);
        release(&mut s, 1);
        if compacted {
            for id in 1..=3 {
                s.wal_write_put(id);
            }
        }
        drop(s);

        let mut s = reopen(dir.path());
        let c = register(&mut s);
        for (id, want) in [(1, (3, 1)), (2, (2, 2)), (3, (1, 0))] {
            assert_eq!(releases(&mut s, c, id), want, "job {id}, compacted: {compacted}");
        }
    }
}

/// Whatever rewrites a held job's record keeps its session.
#[test]
fn a_held_jobs_session_outlasts_compaction_and_a_priority_upgrade() {
    for way in ["compaction", "priority"] {
        let dir = tempfile::tempdir().unwrap();
        let mut s = reopen(dir.path());
        let (a, _) = in_session(&mut s, "worker");
        s.handle_command(
            a,
            protocol::parse_line(b"put 9 0 60 1 idp:key").unwrap(),
            Some(b"x".to_vec()),
        );
        assert_eq!(reserve_now(&mut s, a), Some(1));
        if way == "compaction" {
            s.wal_write_put(1);
        } else {
            let put = protocol::parse_line(b"put 2 0 60 1 idp:key").unwrap();
            s.handle_command(a, put, Some(b"x".to_vec()));
        }
        drop(s);
        let mut s = reopen(dir.path());
        assert_reservations_agree(&s);
        assert_eq!(s.jobs[&1].state, JobState::Reserved, "{way}");
        assert!(in_session(&mut s, "worker").1, "{way}");
    }
}
