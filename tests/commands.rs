//! What all the commands should do alike: the answer to one sent without its
//! argument.

mod common;

use common::TestServer;

/// Tuber's own commands that need an argument. `put-batch` is left out, since
/// it closes the connection when it gives no frame length, and `schedule-put`,
/// which is answered as any is outside a sync.
const TUBER: [&str; 18] = [
    "reserve-mode",
    "reserve-meta",
    "reserve-batch",
    "delete-batch",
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
