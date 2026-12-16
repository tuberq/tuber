//! What all the commands should do alike: the answer to one sent without its
//! argument, and a counter for each.

mod common;

use std::collections::{BTreeMap, BTreeSet};

use common::{TestConn, TestServer, scrape};

/// Tuber's own commands that need an argument. `put-batch` is left out, since
/// it closes the connection when it gives no frame length, and `schedule-put`,
/// which is answered as any is outside a sync.
const TUBER: [&str; 19] = [
    "reserve-mode",
    "reserve-meta",
    "reserve-batch",
    "delete-batch",
    "cancel",
    "session",
    "flush-tube",
    "flush-buried",
    "kick-buried",
    "list-jobs",
    "stats-group",
    "stats-idp",
    "stats-con",
    "stats-rate",
    "con-set",
    "rate-set",
    "schedule-begin",
    "stats-schedule",
    // Beanstalkd's, but it answers BAD_FORMAT too.
    "pause-tube",
];

/// Beanstalkd answers these `UNKNOWN_COMMAND`, and so does tuber.
const BEANSTALKD: [&str; 11] = [
    "put", "peek", "delete", "release", "bury", "kick", "kick-job", "touch", "use", "watch",
    "ignore",
];

/// `UNKNOWN_COMMAND` tells a client the server is too old for the command, so
/// a command that's only missing its argument mustn't get it.
#[tokio::test]
async fn a_command_without_its_argument_is_bad_format() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    for verb in TUBER {
        c.ck(verb, "BAD_FORMAT").await;
        c.ck(&format!("{verb} "), "BAD_FORMAT").await;
        // Another word that starts the same isn't the command.
        c.ck(&format!("{verb}x"), "UNKNOWN_COMMAND").await;
        c.ck(&format!("{verb}x 1"), "UNKNOWN_COMMAND").await;
    }
}

#[tokio::test]
async fn a_beanstalkd_command_without_its_argument_is_unknown() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    for verb in BEANSTALKD {
        c.ck(verb, "UNKNOWN_COMMAND").await;
    }
}

/// Each command, in an order that has every one do its work, and the counters
/// that go up with it: its own, and the single command's for a batch's jobs.
/// `quit` has none. A new command belongs here.
const COUNTED: &[(&str, &[(&str, u64)])] = &[
    ("use t", &[("cmd-use", 1)]),
    ("put 0 0 60 1\r\na", &[("cmd-put", 1)]),
    (
        "put-batch 2 26\r\n0 0 60 1\r\nb\r\n0 0 60 1\r\nc",
        &[("cmd-put-batch", 1), ("cmd-put", 2)],
    ),
    ("peek 1", &[("cmd-peek", 1)]),
    ("peek-ready", &[("cmd-peek-ready", 1)]),
    ("peek-delayed", &[("cmd-peek-delayed", 1)]),
    ("peek-buried", &[("cmd-peek-buried", 1)]),
    ("peek-reserved", &[("cmd-peek-reserved", 1)]),
    ("watch t", &[("cmd-watch", 1)]),
    ("ignore default", &[("cmd-ignore", 1)]),
    ("reserve-mode fifo", &[("cmd-reserve-mode", 1)]),
    ("reserve-meta off", &[("cmd-reserve-meta", 1)]),
    ("session s", &[("cmd-session", 1)]),
    ("reserve", &[("cmd-reserve", 1)]),
    ("reserve-with-timeout 0", &[("cmd-reserve-with-timeout", 1)]),
    (
        "reserve-batch 5",
        &[("cmd-reserve-batch", 1), ("cmd-reserve", 1)],
    ),
    ("touch 1", &[("cmd-touch", 1)]),
    ("touch-all", &[("cmd-touch-all", 1)]),
    ("list-reserved", &[("cmd-list-reserved", 1)]),
    ("release 1 0 0", &[("cmd-release", 1)]),
    ("reserve-job 1", &[("cmd-reserve", 1)]),
    ("bury 1 0", &[("cmd-bury", 1)]),
    ("list-jobs t buried", &[("cmd-list-jobs", 1)]),
    ("kick-buried t 1", &[("cmd-kick-buried", 1)]),
    ("kick 1", &[("cmd-kick", 1)]),
    ("kick-job 1", &[("cmd-kick", 1)]),
    ("delete 1", &[("cmd-delete", 1)]),
    (
        "delete-batch 2 3",
        &[("cmd-delete-batch", 1), ("cmd-delete", 2)],
    ),
    ("cancel 1", &[("cmd-cancel", 1)]),
    ("stats", &[("cmd-stats", 1)]),
    ("stats-job 1", &[("cmd-stats-job", 1)]),
    ("stats-tube t", &[("cmd-stats-tube", 1)]),
    ("stats-group g", &[("cmd-stats-group", 1)]),
    ("list-groups", &[("cmd-list-groups", 1)]),
    ("stats-idp t k", &[("cmd-stats-idp", 1)]),
    ("list-tubes", &[("cmd-list-tubes", 1)]),
    ("list-tube-used", &[("cmd-list-tube-used", 1)]),
    ("list-tubes-watched", &[("cmd-list-tubes-watched", 1)]),
    ("pause-tube t 0", &[("cmd-pause-tube", 1)]),
    ("flush-tube t", &[("cmd-flush-tube", 1)]),
    ("flush-buried t", &[("cmd-flush-buried", 1)]),
    ("con-set k limit=1", &[("cmd-con-set", 1)]),
    ("stats-con k", &[("cmd-stats-con", 1)]),
    ("list-cons", &[("cmd-list-cons", 1)]),
    ("rate-set k interval=1000", &[("cmd-rate-set", 1)]),
    ("stats-rate k", &[("cmd-stats-rate", 1)]),
    ("list-rates", &[("cmd-list-rates", 1)]),
    ("schedule-begin o", &[("cmd-schedule-begin", 1)]),
    (
        "schedule-put n t 0 0 60 1 @daily\r\nx",
        &[("cmd-schedule-put", 1)],
    ),
    ("schedule-commit", &[("cmd-schedule-commit", 1)]),
    ("schedule-abort", &[("cmd-schedule-abort", 1)]),
    ("list-schedules", &[("cmd-list-schedules", 1)]),
    ("stats-schedule o n", &[("cmd-stats-schedule", 1)]),
    ("drain", &[("cmd-drain", 1)]),
    ("undrain", &[("cmd-undrain", 1)]),
];

/// Every `cmd-*` in `stats`, without the one this asks with.
async fn counters(c: &mut TestConn) -> BTreeMap<String, u64> {
    let body = c.stats("stats").await;
    let mut counts: BTreeMap<String, u64> = body
        .lines()
        .filter(|l| l.starts_with("cmd-"))
        .map(|l| {
            let (name, n) = l.split_once(": ").unwrap();
            (name.to_string(), n.parse().unwrap())
        })
        .collect();
    *counts.get_mut("cmd-stats").unwrap() -= 1;
    counts
}

#[tokio::test]
async fn each_command_adds_to_its_own_counter_and_no_other() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    let mut asks = srv.connect().await;
    let mut before = counters(&mut asks).await;
    for (asked, (line, expected)) in (1..).zip(COUNTED) {
        // A reply can be any number of lines. The last is the one to a command
        // there isn't, which nothing counts.
        c.send(&format!("{line}\r\nno-such-command\r\n")).await;
        let mut reply = vec![c.readline().await];
        while reply.last().unwrap() != "UNKNOWN_COMMAND" {
            reply.push(c.readline().await);
        }
        assert!(reply.len() > 1, "{line:?} is unknown");
        assert_ne!(reply[0], "BAD_FORMAT", "{line:?}");

        let mut after = counters(&mut asks).await;
        // What asking added.
        *after.get_mut("cmd-stats").unwrap() -= asked;
        let went_up: BTreeMap<&str, u64> = after
            .iter()
            .filter(|(name, n)| **n != before[*name])
            .map(|(name, n)| (name.as_str(), n - before[name]))
            .collect();
        assert_eq!(went_up, expected.iter().copied().collect(), "{line:?}");
        before = after;
    }

    let names: BTreeSet<&str> = before.keys().map(String::as_str).collect();
    let tried = COUNTED.iter().flat_map(|(_, e)| e.iter().map(|(n, _)| *n));
    assert_eq!(names, tried.collect());

    let metrics = scrape(srv.port).await;
    // All but cmd-stats, which the asking added to.
    for (name, n) in before.iter().filter(|(name, _)| *name != "cmd-stats") {
        let label = format!("tuber_cmd_total{{cmd=\"{}\"}} ", &name["cmd-".len()..]);
        assert!(
            metrics.contains(&format!("{label}{n}\n")),
            "{label}{n} in {metrics}"
        );
    }
}
