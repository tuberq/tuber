use std::time::Duration;

use jiff::Timestamp;

use crate::con::{self, ConSet, Expect, Setting};
use crate::job::{HeldUntil, JobExt, MAX_TUBE_NAME_LEN};
use crate::rate::RateSet;
use crate::schedule::spec::Spec;
use crate::schedule::{Catchup, Line, SyncCounts};
use crate::session::SessionId;

/// Commands parsed from the beanstalkd text protocol.
#[derive(Debug, Clone, PartialEq)]
pub enum Command {
    Put {
        pri: u32,
        delay: u32,
        ttr: u32,
        bytes: u32,
        /// The tube its `tube:` tag names, for this job alone; without one
        /// it goes into the connection's `use` tube.
        tube: Option<String>,
        ext: JobExt,
    },
    Use {
        tube: String,
    },
    Reserve,
    ReserveWithTimeout {
        timeout: u32,
    },
    ReserveJob {
        id: u64,
    },
    ReserveMode {
        mode: String,
    },
    /// `reserve-meta on|off`: whether this connection's `RESERVED` lines
    /// carry the job's stats after the byte count.
    ReserveMeta {
        on: bool,
    },
    /// `session <id>`: the connection's reservations outlast it, for the next
    /// one that sends the same ID. See `server::sessions`.
    Session {
        id: SessionId,
    },
    Delete {
        id: u64,
    },
    Release {
        id: u64,
        pri: u32,
        delay: u32,
    },
    Bury {
        id: u64,
        pri: u32,
        reason: Option<Box<str>>,
    },
    Touch {
        id: u64,
    },
    /// Extend the TTR deadline of every job this connection currently holds.
    /// Takes no id list: the engine already tracks the reserved set per
    /// connection, and a batch worker's reserved set is exactly what it wants
    /// to heartbeat. See `ServerState::cmd_touch_all`.
    TouchAll,
    Watch {
        tube: String,
        weight: u32,
    },
    Ignore {
        tube: String,
    },
    Peek {
        id: u64,
    },
    PeekReady,
    PeekDelayed,
    PeekBuried,
    PeekReserved,
    Kick {
        bound: u32,
    },
    KickJob {
        id: u64,
    },
    StatsJob {
        id: u64,
    },
    StatsTube {
        tube: String,
    },
    Stats,
    ListTubes,
    ListTubeUsed,
    ListTubesWatched,
    PauseTube {
        tube: String,
        delay: u32,
    },
    FlushTube {
        tube: String,
    },
    /// Kick a tube's oldest buried jobs, and never its delayed ones.
    KickBuried {
        tube: String,
        bound: u32,
        /// Kick only those buried before this, in nanoseconds since the epoch.
        before: Option<u64>,
        /// Kick only those buried for this.
        reason: Option<Box<str>>,
    },
    FlushBuried {
        tube: String,
    },
    ReserveBatch {
        count: u32,
        /// Optional long-poll timeout in seconds. `None` = non-blocking
        /// (return immediately, even with 0 jobs). `Some(0)` = explicit
        /// non-blocking poll. `Some(t>0)` = block up to `t` seconds for the
        /// first job to arrive.
        timeout: Option<u32>,
    },
    DeleteBatch {
        ids: Vec<u64>,
    },
    /// Delete a job in any state, whoever has it reserved.
    Cancel {
        id: u64,
    },
    /// `put-batch <count> <bytes>`: `count` puts, each into the `use` tube or
    /// the one it names, in a frame of `bytes` after the line. The parser
    /// reads the line; the connection reads the frame into `jobs`
    /// ([`parse_put_batch_frame`]) before the engine sees the command.
    PutBatch {
        count: u32,
        bytes: u32,
        jobs: Vec<BatchJob>,
    },
    StatsGroup {
        group: String,
    },
    ListGroups,
    StatsIdp {
        tube: String,
        key: String,
    },
    /// `con-set <key> [limit=..] [interval=..] [if-limit=..] [if-interval=..]`.
    ConSet(ConSet),
    StatsCon {
        key: String,
    },
    ListCons,
    /// `rate-set <key> interval=.. [if-interval=..]`.
    RateSet(RateSet),
    StatsRate {
        key: String,
    },
    ListRates,
    ListJobs(ListJobs),
    ListReserved,
    Drain,
    Undrain,
    /// Start staging a replacement set of schedule entries for `owner`.
    ScheduleBegin {
        owner: String,
    },
    /// One staged entry. `bytes` is the declared body length when the line
    /// gives one, so the body can be read or drained even when the rest of
    /// the line is refused; a refused line still goes to the engine, as
    /// `Err`, so the sync it belongs to can't commit without it.
    SchedulePut {
        bytes: Option<u32>,
        line: Result<Box<Line>, Response>,
    },
    ScheduleCommit,
    ScheduleAbort,
    ListSchedules {
        owner: Option<String>,
    },
    StatsSchedule {
        owner: String,
        name: String,
    },
    Quit,
}

/// `list-jobs <tube> buried [limit=..] [after=..] [reason=..]`: a page of a
/// tube's buried jobs, oldest bury first.
#[derive(Debug, Clone, PartialEq)]
pub struct ListJobs {
    pub tube: String,
    /// The most to list, up to [`MAX_LIST_JOBS`].
    pub limit: usize,
    /// List those buried after this, in nanoseconds since the epoch, as
    /// `Bury::at` is. 0 for all.
    pub after: u64,
    /// List only those buried for this.
    pub reason: Option<Box<str>>,
}

/// One job of a `put-batch` frame: what a `put` line and its body give.
#[derive(Debug, Clone, PartialEq)]
pub struct BatchJob {
    pub pri: u32,
    pub delay: u32,
    pub ttr: u32,
    /// As `Command::Put`'s.
    pub tube: Option<String>,
    pub ext: JobExt,
    pub body: Vec<u8>,
}

/// One job of a `RESERVED_BATCH`, holding what `Response::Reserved` does.
#[derive(Debug, Clone, PartialEq)]
pub struct ReservedJob {
    pub id: u64,
    pub body: Vec<u8>,
    /// As `Response::Reserved`'s.
    pub meta: Option<String>,
}

/// Responses sent back to the client.
#[derive(Debug, Clone, PartialEq)]
pub enum Response {
    Inserted(u64),
    InsertedDup(u64, &'static str, Option<u32>),
    BuriedId(u64),
    Buried,
    Using(String),
    /// `meta` is the job's fields (`Job::reserve_meta`) for a connection
    /// that sent `reserve-meta on`, sent after the byte count.
    Reserved {
        id: u64,
        body: Vec<u8>,
        meta: Option<String>,
    },
    DeadlineSoon,
    TimedOut,
    Deleted,
    Cancelled,
    Released,
    Touched,
    /// Reply to `touch-all`: how many held jobs had their deadline extended.
    /// A distinct verb from `TOUCHED` rather than `TOUCHED <n>` so a pipelining
    /// client can frame the response stream without lookahead — same reason
    /// `delete-batch` answers `DELETED_BATCH` and not `DELETED <n>`.
    TouchedAll(u32),
    Kicked(u32),
    KickedOne,
    Found { id: u64, body: Vec<u8> },
    NotFound,
    Watching(usize),
    NotIgnored,
    /// `more` puts `more=1` after the count: another job was ready, but its
    /// body didn't fit (`put_batch_bytes_limit`). Only for a connection that
    /// sent `reserve-meta on`, as others may read the line's end as a number.
    ReservedBatch { jobs: Vec<ReservedJob>, more: bool },
    /// Reply to `reserve-mode`: `RESERVE_MODE <mode>`.
    ReserveMode(String),
    /// Reply to `reserve-meta`: `RESERVE_META on` or `RESERVE_META off`.
    ReserveMeta(bool),
    /// Reply to `session`: `SESSION resumed` if tuber knew it, or
    /// `SESSION new`.
    Session { resumed: bool },
    /// Another connection has resumed this one's session. The command isn't
    /// run, and the connection closes.
    SessionTaken,
    DeletedBatch { deleted: u32, not_found: u32 },
    /// Reply to `put-batch`: what `put` would have answered for each job
    /// tried, in order. A refusal is always last, since it stops the batch;
    /// the jobs after it weren't tried and have no reply.
    InsertedBatch(Vec<Response>),
    Ok(Vec<u8>),
    Paused,
    Flushed(u32),
    OutOfMemory,
    OutOfStorage,
    InternalError,
    Draining,
    NotDraining,
    BadFormat,
    /// `BAD_FORMAT CYCLE`: a `put` whose `aft:` group already waits on the
    /// job's own `grp:` group, directly or through others, so neither group
    /// could ever complete. `BAD_FORMAT` first, so a client that reads only
    /// the first word raises the error it already knows.
    Cycle,
    UnknownCommand,
    ExpectedCrlf,
    JobTooBig,
    Syncing(String),
    Staged,
    Synced(SyncCounts),
    Aborted,
    BadSchedule,
    NotSyncing,
    /// Reply to `con-set`: applied (`CON_SET`), or not because an `if-` check
    /// failed (`CON_CHANGED`), with the key's limit and interval in force.
    ConSet {
        changed: bool,
        limit: u32,
        interval: Duration,
    },
    /// Reply to `rate-set`, as `con-set`'s.
    RateSet {
        changed: bool,
        interval: Duration,
    },
}

impl Response {
    /// For a response carrying one job body, `RESERVED` or `FOUND`: writes
    /// the line before the body into `head` and returns the body, so it can
    /// go out without being copied in behind the line. The body is followed
    /// by `\r\n`.
    pub fn split_body(&self, head: &mut Vec<u8>) -> Option<&[u8]> {
        let (word, id, body, meta) = match self {
            Response::Reserved { id, body, meta } => ("RESERVED", id, body, meta.as_deref()),
            Response::Found { id, body } => ("FOUND", id, body, None),
            _ => return None,
        };
        write_job_line(head, word, *id, body.len(), meta);
        Some(body)
    }

    /// Serialize the response into a reusable buffer, avoiding per-call allocation.
    pub fn serialize_into(&self, buf: &mut Vec<u8>) {
        use std::io::Write;
        if let Some(body) = self.split_body(buf) {
            buf.extend_from_slice(body);
            buf.extend_from_slice(b"\r\n");
            return;
        }
        match self {
            Response::Reserved { .. } | Response::Found { .. } => unreachable!("split_body wrote it"),
            Response::Inserted(id) => { let _ = write!(buf, "INSERTED {id}\r\n"); }
            Response::InsertedDup(id, state, None) => { let _ = write!(buf, "INSERTED {id} {state}\r\n"); }
            Response::InsertedDup(id, state, Some(pri)) => { let _ = write!(buf, "INSERTED {id} {state} {pri}\r\n"); }
            Response::BuriedId(id) => { let _ = write!(buf, "BURIED {id}\r\n"); }
            Response::Buried => buf.extend_from_slice(b"BURIED\r\n"),
            Response::Using(name) => { let _ = write!(buf, "USING {name}\r\n"); }
            Response::DeadlineSoon => buf.extend_from_slice(b"DEADLINE_SOON\r\n"),
            Response::TimedOut => buf.extend_from_slice(b"TIMED_OUT\r\n"),
            Response::Deleted => buf.extend_from_slice(b"DELETED\r\n"),
            Response::Cancelled => buf.extend_from_slice(b"CANCELLED\r\n"),
            Response::Released => buf.extend_from_slice(b"RELEASED\r\n"),
            Response::Touched => buf.extend_from_slice(b"TOUCHED\r\n"),
            Response::TouchedAll(n) => { let _ = write!(buf, "TOUCHED_ALL {n}\r\n"); }
            Response::Kicked(n) => { let _ = write!(buf, "KICKED {n}\r\n"); }
            Response::KickedOne => buf.extend_from_slice(b"KICKED\r\n"),
            Response::NotFound => buf.extend_from_slice(b"NOT_FOUND\r\n"),
            Response::Watching(n) => { let _ = write!(buf, "WATCHING {n}\r\n"); }
            Response::NotIgnored => buf.extend_from_slice(b"NOT_IGNORED\r\n"),
            Response::ReservedBatch { jobs, more } => {
                let more = if *more { " more=1" } else { "" };
                let _ = write!(buf, "RESERVED_BATCH {}{more}\r\n", jobs.len());
                for job in jobs {
                    write_job_line(buf, "RESERVED", job.id, job.body.len(), job.meta.as_deref());
                    buf.extend_from_slice(&job.body);
                    buf.extend_from_slice(b"\r\n");
                }
            }
            Response::ReserveMode(mode) => {
                let _ = write!(buf, "RESERVE_MODE {mode}\r\n");
            }
            Response::ReserveMeta(on) => {
                let _ = write!(buf, "RESERVE_META {}\r\n", if *on { "on" } else { "off" });
            }
            Response::Session { resumed } => {
                let _ = write!(buf, "SESSION {}\r\n", if *resumed { "resumed" } else { "new" });
            }
            Response::SessionTaken => buf.extend_from_slice(b"SESSION_TAKEN\r\n"),
            Response::DeletedBatch { deleted, not_found } => {
                let _ = write!(buf, "DELETED_BATCH {deleted} {not_found}\r\n");
            }
            Response::InsertedBatch(replies) => {
                let _ = write!(buf, "INSERTED_BATCH {}\r\n", replies.len());
                for r in replies {
                    r.serialize_into(buf);
                }
            }
            Response::Ok(data) => {
                let _ = write!(buf, "OK {}\r\n", data.len());
                buf.extend_from_slice(data);
                buf.extend_from_slice(b"\r\n");
            }
            Response::Paused => buf.extend_from_slice(b"PAUSED\r\n"),
            Response::Flushed(n) => { let _ = write!(buf, "FLUSHED {n}\r\n"); }
            Response::OutOfMemory => buf.extend_from_slice(b"OUT_OF_MEMORY\r\n"),
            Response::OutOfStorage => buf.extend_from_slice(b"OUT_OF_STORAGE\r\n"),
            Response::InternalError => buf.extend_from_slice(b"INTERNAL_ERROR\r\n"),
            Response::Draining => buf.extend_from_slice(b"DRAINING\r\n"),
            Response::NotDraining => buf.extend_from_slice(b"NOT_DRAINING\r\n"),
            Response::BadFormat => buf.extend_from_slice(b"BAD_FORMAT\r\n"),
            Response::Cycle => buf.extend_from_slice(b"BAD_FORMAT CYCLE\r\n"),
            Response::UnknownCommand => buf.extend_from_slice(b"UNKNOWN_COMMAND\r\n"),
            Response::ExpectedCrlf => buf.extend_from_slice(b"EXPECTED_CRLF\r\n"),
            Response::JobTooBig => buf.extend_from_slice(b"JOB_TOO_BIG\r\n"),
            Response::Syncing(owner) => { let _ = write!(buf, "SYNCING {owner}\r\n"); }
            Response::Staged => buf.extend_from_slice(b"STAGED\r\n"),
            Response::Synced(c) => {
                let _ = write!(buf, "SYNCED {} {} {} {}\r\n", c.added, c.changed, c.removed, c.unchanged);
            }
            Response::Aborted => buf.extend_from_slice(b"ABORTED\r\n"),
            Response::BadSchedule => buf.extend_from_slice(b"BAD_SCHEDULE\r\n"),
            Response::NotSyncing => buf.extend_from_slice(b"NOT_SYNCING\r\n"),
            Response::ConSet { changed, limit, interval } => {
                let word = if *changed { "CON_CHANGED" } else { "CON_SET" };
                let _ = write!(buf, "{word} limit={limit} interval={}\r\n", interval.as_millis());
            }
            Response::RateSet { changed, interval } => {
                let word = if *changed { "RATE_CHANGED" } else { "RATE_SET" };
                let _ = write!(buf, "{word} interval={}\r\n", interval.as_millis());
            }
        }
    }

    /// Serialize the response to bytes for sending over TCP.
    pub fn serialize(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(64);
        self.serialize_into(&mut buf);
        buf
    }
}

/// The line before a job body: `<word> <id> <bytes>`, then a reserve's
/// fields, if it has them, then `\r\n`. The byte count is the body's alone.
fn write_job_line(buf: &mut Vec<u8>, word: &str, id: u64, len: usize, meta: Option<&str>) {
    use std::io::Write;
    let _ = write!(buf, "{word} {id} {len}");
    if let Some(meta) = meta {
        buf.push(b' ');
        buf.extend_from_slice(meta.as_bytes());
    }
    buf.extend_from_slice(b"\r\n");
}

pub(crate) fn is_valid_name_byte(b: u8) -> bool {
    matches!(b,
        b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' |
        b'-' | b'+' | b'/' | b';' | b'.' | b'$' | b'_' | b'(' | b')'
    )
}

fn is_valid_tube_name(name: &str) -> bool {
    let len = name.len();
    len > 0
        && len <= MAX_TUBE_NAME_LEN
        && name.bytes().all(is_valid_name_byte)
        && !name.starts_with('-')
}

/// Parse one command line as read off the wire (without its \r\n).
///
/// `schedule-put` is recognised by its verb before anything else, so a line
/// too broken to parse — not UTF-8, holding a NUL, malformed — is still a
/// schedule-put: refused, but passed on to the engine so that the sync it was
/// meant for aborts, with its body length if one can be read so the body can
/// be consumed. Any other line that isn't UTF-8 is UNKNOWN_COMMAND.
pub fn parse_line(raw: &[u8]) -> Result<Command, Response> {
    if let Some(args) = raw.strip_prefix(b"schedule-put")
        && matches!(args.first(), None | Some(b' '))
    {
        return Ok(parse_schedule_put(args));
    }
    std::str::from_utf8(raw)
        .map_err(|_| Response::UnknownCommand)
        .and_then(parse_command)
}

/// What follows `verb` and its space on `line`, or `None` if the line is some
/// other command. A verb sent alone has no arguments, `""`, which its parser
/// refuses: BAD_FORMAT, where UNKNOWN_COMMAND would tell the client that the
/// server is too old to have the command.
///
/// For tuber's commands and `pause-tube`. Beanstalkd's others are matched with
/// their space, so one sent alone is UNKNOWN_COMMAND.
fn args_of<'a>(line: &'a str, verb: &str) -> Option<&'a str> {
    let rest = line.strip_prefix(verb)?;
    if rest.is_empty() {
        return Some(rest);
    }
    rest.strip_prefix(' ')
}

/// Parse a command line known to be UTF-8 — anything but `schedule-put`,
/// which only [`parse_line`] reads.
pub fn parse_command(line: &str) -> Result<Command, Response> {
    // The line has already been stripped of \r\n by the caller.
    let line = line.trim_end_matches('\0');

    // Check for embedded NULs (malicious input)
    if line.bytes().any(|b| b == 0) {
        return Err(Response::BadFormat);
    }

    if let Some(rest) = line.strip_prefix("put ") {
        parse_put(rest)
    } else if let Some(rest) = args_of(line, "put-batch") {
        parse_put_batch(rest)
    } else if let Some(rest) = line.strip_prefix("peek ") {
        parse_peek(rest)
    } else if line == "peek-ready" {
        Ok(Command::PeekReady)
    } else if line == "peek-delayed" {
        Ok(Command::PeekDelayed)
    } else if line == "peek-buried" {
        Ok(Command::PeekBuried)
    } else if line == "peek-reserved" {
        Ok(Command::PeekReserved)
    } else if let Some(rest) = args_of(line, "reserve-batch") {
        parse_reserve_batch(rest)
    } else if let Some(rest) = args_of(line, "reserve-mode") {
        Ok(Command::ReserveMode {
            mode: rest.to_string(),
        })
    } else if let Some(rest) = args_of(line, "reserve-meta") {
        match rest {
            "on" => Ok(Command::ReserveMeta { on: true }),
            "off" => Ok(Command::ReserveMeta { on: false }),
            _ => Err(Response::BadFormat),
        }
    } else if let Some(rest) = args_of(line, "session") {
        SessionId::new(rest.as_bytes())
            .map(|id| Command::Session { id })
            .ok_or(Response::BadFormat)
    } else if let Some(rest) = line.strip_prefix("reserve-with-timeout ") {
        parse_reserve_with_timeout(rest)
    } else if let Some(rest) = line.strip_prefix("reserve-job ") {
        parse_reserve_job(rest)
    } else if line == "reserve" {
        Ok(Command::Reserve)
    } else if let Some(rest) = args_of(line, "delete-batch") {
        parse_delete_batch(rest)
    } else if let Some(rest) = line.strip_prefix("delete ") {
        parse_uint(rest).map(|id| Command::Delete { id })
    } else if let Some(rest) = args_of(line, "cancel") {
        parse_uint(rest).map(|id| Command::Cancel { id })
    } else if let Some(rest) = line.strip_prefix("release ") {
        parse_release(rest)
    } else if let Some(rest) = line.strip_prefix("bury ") {
        parse_bury(rest)
    } else if let Some(rest) = line.strip_prefix("kick-job ") {
        parse_uint(rest).map(|id| Command::KickJob { id })
    } else if let Some(rest) = line.strip_prefix("kick ") {
        parse_uint(rest).map(|bound| Command::Kick { bound })
    } else if line == "touch-all" {
        Ok(Command::TouchAll)
    } else if let Some(rest) = line.strip_prefix("touch ") {
        parse_uint(rest).map(|id| Command::Touch { id })
    } else if let Some(rest) = line.strip_prefix("stats-job ") {
        parse_uint(rest).map(|id| Command::StatsJob { id })
    } else if let Some(rest) = line.strip_prefix("stats-tube ") {
        parse_stats_tube(rest)
    } else if let Some(rest) = args_of(line, "stats-group") {
        parse_stats_group(rest)
    } else if line == "list-groups" {
        Ok(Command::ListGroups)
    } else if let Some(rest) = args_of(line, "stats-idp") {
        parse_stats_idp(rest)
    } else if let Some(rest) = args_of(line, "stats-con") {
        if !is_valid_key(rest) {
            return Err(Response::BadFormat);
        }
        Ok(Command::StatsCon {
            key: rest.to_string(),
        })
    } else if let Some(rest) = args_of(line, "con-set") {
        parse_con_set(rest)
    } else if line == "list-cons" {
        Ok(Command::ListCons)
    } else if let Some(rest) = args_of(line, "stats-rate") {
        if !is_valid_key(rest) {
            return Err(Response::BadFormat);
        }
        Ok(Command::StatsRate {
            key: rest.to_string(),
        })
    } else if let Some(rest) = args_of(line, "rate-set") {
        parse_rate_set(rest)
    } else if line == "list-rates" {
        Ok(Command::ListRates)
    } else if let Some(rest) = args_of(line, "list-jobs") {
        parse_list_jobs(rest)
    } else if line == "list-reserved" {
        Ok(Command::ListReserved)
    } else if line == "stats" {
        Ok(Command::Stats)
    } else if let Some(rest) = line.strip_prefix("use ") {
        parse_use(rest)
    } else if let Some(rest) = line.strip_prefix("watch ") {
        parse_watch(rest)
    } else if let Some(rest) = line.strip_prefix("ignore ") {
        parse_ignore(rest)
    } else if line == "list-tubes-watched" {
        Ok(Command::ListTubesWatched)
    } else if line == "list-tube-used" {
        Ok(Command::ListTubeUsed)
    } else if line == "list-tubes" {
        Ok(Command::ListTubes)
    } else if line == "quit" {
        Ok(Command::Quit)
    } else if let Some(rest) = args_of(line, "pause-tube") {
        parse_pause_tube(rest)
    } else if let Some(rest) = args_of(line, "flush-tube") {
        parse_flush_tube(rest)
    } else if let Some(rest) = args_of(line, "kick-buried") {
        parse_kick_buried(rest)
    } else if let Some(rest) = args_of(line, "flush-buried") {
        parse_flush_buried(rest)
    } else if let Some(rest) = args_of(line, "schedule-begin") {
        parse_schedule_begin(rest)
    } else if line == "schedule-commit" {
        Ok(Command::ScheduleCommit)
    } else if line == "schedule-abort" {
        Ok(Command::ScheduleAbort)
    } else if line == "list-schedules" {
        Ok(Command::ListSchedules { owner: None })
    } else if let Some(rest) = line.strip_prefix("list-schedules ") {
        parse_list_schedules(rest)
    } else if let Some(rest) = args_of(line, "stats-schedule") {
        parse_stats_schedule(rest)
    } else if line == "drain" {
        Ok(Command::Drain)
    } else if line == "undrain" {
        Ok(Command::Undrain)
    } else {
        Err(Response::UnknownCommand)
    }
}

/// If `cmd_str` is a `put` command line that declares a body length in its 5th
/// whitespace field, return that length — regardless of whether the rest of the
/// line parses (e.g. an invalid extension tag).
///
/// A `put` is always followed by `<bytes>` body bytes plus `\r\n`. When the
/// command line is rejected with `BAD_FORMAT`, the body still arrives on the
/// wire; the server must drain exactly that many bytes (plus the trailing CRLF)
/// or the client's payload gets parsed as commands (protocol desync). This lets
/// the server recover the declared length from a line it couldn't fully parse.
pub fn put_declared_body_len(cmd_str: &str) -> Option<u32> {
    let mut parts = cmd_str.split_whitespace();
    if parts.next()? != "put" {
        return None;
    }
    // After the verb the fields are: pri, delay, ttr, bytes. The byte count is
    // the 4th, parsed independently of the (possibly invalid) preceding fields.
    //
    // Deliberately parsed as u32 (the wire type for `<bytes>`): a declared
    // length above u32::MAX has no trustworthy body length to drain — such a
    // client is malformed and won't stream that many bytes, and a real body
    // that large would exceed JOB_DATA_SIZE_LIMIT_MAX anyway. Returning None
    // here leaves it as a pure BAD_FORMAT with no drain, which is what
    // `test_job_size_invalid` pins down. Draining on an over-u32 value would
    // instead swallow the client's next commands (the real desync).
    parts.nth(3)?.parse::<u32>().ok()
}

fn parse_uint<T: std::str::FromStr>(s: &str) -> Result<T, Response> {
    let s = s.trim();
    if s.is_empty() || s.starts_with('-') {
        return Err(Response::BadFormat);
    }
    s.parse().map_err(|_| Response::BadFormat)
}

fn is_valid_key(s: &str) -> bool {
    is_valid_tube_name(s)
}

/// Fill a slot that a line may give only once.
fn once<T>(slot: &mut Option<T>, v: T) -> Result<(), Response> {
    match slot.replace(v) {
        Some(_) => Err(Response::BadFormat),
        None => Ok(()),
    }
}

/// Parse one `idp:`/`grp:`/`aft:`/`con:`/`rate:` tag into `tags`. `Ok(false)`
/// when `part` is none of them. A job has at most one of each, so a second
/// is refused rather than quietly dropped.
fn parse_tag(tags: &mut JobExt, part: &str) -> Result<bool, Response> {
    if let Some(val) = part.strip_prefix("idp:") {
        // Parse idp:key, idp:key:N or idp:key:until-reserved
        if let Some(colon_pos) = val.rfind(':') {
            let key_part = &val[..colon_pos];
            let ttl_part = &val[colon_pos + 1..];
            if !is_valid_key(key_part) {
                return Err(Response::BadFormat);
            }
            let until = match ttl_part {
                HeldUntil::UNTIL_RESERVED => HeldUntil::Reserved,
                ttl => HeldUntil::Deleted(ttl.parse().map_err(|_| Response::BadFormat)?),
            };
            once(&mut tags.idempotency_key, (key_part.to_string(), until))?;
        } else {
            if !is_valid_key(val) {
                return Err(Response::BadFormat);
            }
            let until = HeldUntil::Deleted(0);
            once(&mut tags.idempotency_key, (val.to_string(), until))?;
        }
    } else if let Some(val) = part.strip_prefix("grp:") {
        if !is_valid_key(val) {
            return Err(Response::BadFormat);
        }
        once(&mut tags.group, val.to_string())?;
    } else if let Some(val) = part.strip_prefix("aft:") {
        if !is_valid_key(val) {
            return Err(Response::BadFormat);
        }
        once(&mut tags.after_group, val.into())?;
    } else if let Some(val) = part.strip_prefix("con:") {
        // Parse con:key or con:key:N
        if let Some(colon_pos) = val.rfind(':') {
            let key_part = &val[..colon_pos];
            let limit_part = &val[colon_pos + 1..];
            if !is_valid_key(key_part) {
                return Err(Response::BadFormat);
            }
            let limit: u32 = limit_part.parse().map_err(|_| Response::BadFormat)?;
            if limit == 0 {
                return Err(Response::BadFormat);
            }
            once(&mut tags.concurrency_key, (key_part.to_string(), limit))?;
        } else {
            if !is_valid_key(val) {
                return Err(Response::BadFormat);
            }
            once(&mut tags.concurrency_key, (val.to_string(), 1))?;
        }
    } else if let Some(val) = part.strip_prefix("rate:") {
        if !is_valid_key(val) {
            return Err(Response::BadFormat);
        }
        once(&mut tags.rate_key, val.into())?;
    } else {
        return Ok(false);
    }
    Ok(true)
}

/// Reject tag combinations that can never run: a job in group X that waits
/// for X counts itself as pending, so it would be held forever. The shortest
/// cycle; `ServerState::put_job` finds the longer ones.
fn check_tags(tags: &JobExt) -> Result<(), Response> {
    if tags.group.is_some() && tags.group.as_deref() == tags.after_group.as_deref() {
        return Err(Response::Cycle);
    }
    Ok(())
}

/// `<pri> <delay> <ttr> <bytes> [tags]`: what follows `put`, and each job
/// line of a `put-batch` frame.
struct JobLine {
    pri: u32,
    delay: u32,
    ttr: u32,
    bytes: u32,
    /// The `tube:` tag. Apart from `tags`, which are kept with the job: this
    /// only says where to put it. `schedule-put` has no such tag, as its line
    /// names the tube already.
    tube: Option<String>,
    tags: JobExt,
}

fn parse_job_line(rest: &str) -> Result<JobLine, Response> {
    let parts: Vec<&str> = rest.split_whitespace().collect();
    if parts.len() < 4 {
        return Err(Response::BadFormat);
    }
    let pri = parts[0].parse::<u32>().map_err(|_| Response::BadFormat)?;
    let delay = parts[1].parse::<u32>().map_err(|_| Response::BadFormat)?;
    let ttr = parts[2].parse::<u32>().map_err(|_| Response::BadFormat)?;
    let bytes = parts[3].parse::<u32>().map_err(|_| Response::BadFormat)?;

    let mut tube = None;
    let mut tags = JobExt::default();
    for part in &parts[4..] {
        if let Some(name) = part.strip_prefix("tube:") {
            if !is_valid_tube_name(name) {
                return Err(Response::BadFormat);
            }
            once(&mut tube, name.to_string())?;
        } else if !parse_tag(&mut tags, part)? {
            return Err(Response::BadFormat);
        }
    }
    check_tags(&tags)?;
    Ok(JobLine {
        pri,
        delay,
        ttr,
        bytes,
        tube,
        tags,
    })
}

fn parse_put(rest: &str) -> Result<Command, Response> {
    let JobLine {
        pri,
        delay,
        ttr,
        bytes,
        tube,
        tags,
    } = parse_job_line(rest)?;
    Ok(Command::Put {
        pri,
        delay,
        ttr,
        bytes,
        tube,
        ext: tags,
    })
}

/// Most jobs one `put-batch` can carry. Before raising, read
/// docs/batch-limits.md: the batch is applied in one engine step.
pub const MAX_PUT_BATCH: u32 = 1000;

/// Largest `put-batch` frame, unless `--max-job-size` needs a larger one
/// ([`put_batch_bytes_limit`]). The connection holds the frame in memory,
/// and the engine applies the batch in one step, so this bounds both.
pub const MAX_PUT_BATCH_BYTES: u32 = 16 * 1024 * 1024;

/// Room for one job line and the CRLFs around its body. The longest line
/// the tags allow is under 1,300 bytes.
const PUT_BATCH_LINE_ROOM: u32 = 1536;

/// The frame limit in force: [`MAX_PUT_BATCH_BYTES`], or enough for one job
/// of `max_job_size` if that's more, so any job `put` takes fits in a batch.
/// `stats` reports it as `max-put-batch-bytes`, and as
/// `max-reserve-batch-bytes`: the bodies of one `reserve-batch` reply stop at
/// the same number.
pub fn put_batch_bytes_limit(max_job_size: u32) -> u32 {
    MAX_PUT_BATCH_BYTES.max(max_job_size.saturating_add(PUT_BATCH_LINE_ROOM))
}

fn parse_put_batch(rest: &str) -> Result<Command, Response> {
    let parts: Vec<&str> = rest.split_whitespace().collect();
    let [count, bytes] = parts[..] else {
        return Err(Response::BadFormat);
    };
    let count: u32 = count.parse().map_err(|_| Response::BadFormat)?;
    let bytes: u32 = bytes.parse().map_err(|_| Response::BadFormat)?;
    if count == 0 || count > MAX_PUT_BATCH {
        return Err(Response::BadFormat);
    }
    Ok(Command::PutBatch {
        count,
        bytes,
        jobs: Vec::new(),
    })
}

/// What follows a command line the parser refused, on the wire.
#[derive(Debug, PartialEq, Eq)]
pub enum Trailer {
    /// Nothing: the next line is the next command.
    None,
    /// This many bytes, a body or a frame, to discard before the next
    /// command, so they aren't read as commands.
    Bytes(u64),
    /// Something with no telling where the next command starts, so the
    /// connection closes: a `put-batch` frame whose length the line doesn't
    /// give, or the rest of an HTTP request ([`is_http`]).
    Unknown,
}

/// Whether a refused line is an HTTP request's: its request line, or its
/// `Host:`. What follows is then headers and a body, and a web page can have a
/// browser POST a body of its choosing to any address it can reach, so none of
/// it may run as commands. The method is looked for first, as a request line
/// with a line break smuggled into its path has commands before its `Host:`.
/// `Host:` is for the methods not named here: a page that DNS rebinding gives
/// the server's own origin can send any word as one. Every HTTP/1.1 request
/// has it, before the body, and no page can leave it out.
///
/// No command of tuber's or beanstalkd's has a capital letter or a colon in
/// its verb.
fn is_http(raw: &[u8]) -> bool {
    const METHODS: [&[u8]; 9] = [
        b"GET", b"HEAD", b"POST", b"PUT", b"DELETE", b"CONNECT", b"OPTIONS", b"TRACE", b"PATCH",
    ];
    let word = raw.split(|&b| b == b' ').next().unwrap_or(raw);
    METHODS.contains(&word)
        || raw
            .get(..5)
            .is_some_and(|start| start.eq_ignore_ascii_case(b"host:"))
}

/// What follows the verb of a line a client meant as `put-batch`: the word,
/// then the end of the line or anything that can't carry on a verb. Only a
/// space after it makes a line [`parse_command`] takes, but after a tab or a
/// NUL, say, the client's frame is coming all the same.
fn put_batch_verb_args(raw: &[u8]) -> Option<&[u8]> {
    let rest = raw.strip_prefix(b"put-batch")?;
    match rest.first() {
        Some(b) if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_') => None,
        _ => Some(rest),
    }
}

/// What a refused command line has coming after it: a `put` line its body
/// and CRLF, if it gives a length ([`put_declared_body_len`]); a `put-batch`
/// line its frame, if it gives one, whatever else is wrong with it; a line of
/// an HTTP request the rest of the request.
pub fn refused_line_trailer(raw: &[u8]) -> Trailer {
    if is_http(raw) {
        return Trailer::Unknown;
    }
    if let Some(args) = put_batch_verb_args(raw) {
        // The frame length is the second field, if whitespace parts the verb
        // from its fields. Run into anything else, the verb gives none.
        let bytes = args
            .first()
            .is_some_and(|b| b.is_ascii_whitespace())
            .then(|| std::str::from_utf8(args).ok())
            .flatten()
            .and_then(|args| args.split_whitespace().nth(1))
            .and_then(|bytes| bytes.parse::<u32>().ok());
        return bytes.map_or(Trailer::Unknown, |bytes| Trailer::Bytes(bytes.into()));
    }
    let Ok(line) = std::str::from_utf8(raw) else {
        return Trailer::None;
    };
    match put_declared_body_len(line) {
        Some(bytes) => Trailer::Bytes(u64::from(bytes) + 2),
        None => Trailer::None,
    }
}

/// Read the `count` jobs of a `put-batch` frame. Each is a job line, what
/// `put` takes after its verb, ending in `\r\n`, then its body and `\r\n`;
/// together they fill the frame exactly. The whole frame is refused on its
/// first fault, with what `put` would answer for it (`BAD_FORMAT`,
/// `BAD_FORMAT CYCLE`, `JOB_TOO_BIG`, `EXPECTED_CRLF`), or `BAD_FORMAT` if
/// the jobs don't fill the frame exactly.
pub fn parse_put_batch_frame(
    frame: &[u8],
    count: u32,
    max_job_size: u32,
) -> Result<Vec<BatchJob>, Response> {
    let mut jobs = Vec::with_capacity(count as usize);
    let mut rest = frame;
    for _ in 0..count {
        let end = rest
            .iter()
            .position(|&b| b == b'\n')
            .ok_or(Response::BadFormat)?;
        let raw = &rest[..end];
        // A bare `\n` ends a line, as it does for a command.
        let raw = raw.strip_suffix(b"\r").unwrap_or(raw);
        rest = &rest[end + 1..];
        let line = std::str::from_utf8(raw).map_err(|_| Response::BadFormat)?;
        let JobLine {
            pri,
            delay,
            ttr,
            bytes,
            tube,
            tags,
        } = parse_job_line(line)?;
        if bytes > max_job_size {
            return Err(Response::JobTooBig);
        }
        let len = bytes as usize;
        if rest.len() < len + 2 {
            return Err(Response::BadFormat);
        }
        if &rest[len..len + 2] != b"\r\n" {
            return Err(Response::ExpectedCrlf);
        }
        jobs.push(BatchJob {
            pri,
            delay,
            ttr,
            tube,
            ext: tags,
            body: rest[..len].to_vec(),
        });
        rest = &rest[len + 2..];
    }
    if !rest.is_empty() {
        return Err(Response::BadFormat);
    }
    Ok(jobs)
}

fn parse_schedule_begin(rest: &str) -> Result<Command, Response> {
    if !is_valid_tube_name(rest) {
        return Err(Response::BadFormat);
    }
    Ok(Command::ScheduleBegin {
        owner: rest.to_string(),
    })
}

/// `schedule-put <name> <tube> <pri> <delay> <ttr> <bytes> [tags] <spec>`,
/// given everything after the verb. Tags are the tokens with a `prefix:`;
/// the spec is everything after them, and no spec token has a colon. A line
/// that isn't UTF-8 or holds a NUL is refused outright, but still yields
/// its body length.
fn parse_schedule_put(args: &[u8]) -> Command {
    // Trailing NULs are dropped, as parse_command drops them.
    let args = &args[..args.iter().rposition(|&b| b != 0).map_or(0, |i| i + 1)];
    let text = String::from_utf8_lossy(args);
    let parts: Vec<&str> = text.split_whitespace().collect();
    let clean = matches!(text, std::borrow::Cow::Borrowed(_)) && !args.contains(&0);
    Command::SchedulePut {
        bytes: parts.get(5).and_then(|b| b.parse().ok()),
        line: if clean {
            parse_schedule_line(&parts).map(Box::new)
        } else {
            Err(Response::BadFormat)
        },
    }
}

/// Parse `schedule-put`'s arguments (everything after the verb). Also how
/// stored entries are read back, so they pass the same checks.
pub fn parse_schedule_put_line(rest: &str) -> Result<Line, Response> {
    parse_schedule_line(&rest.split_whitespace().collect::<Vec<_>>())
}

fn parse_schedule_line(parts: &[&str]) -> Result<Line, Response> {
    let [name, tube, pri, delay, ttr, bytes, rest @ ..] = parts else {
        return Err(Response::BadFormat);
    };
    if !is_valid_tube_name(name) || !is_valid_tube_name(tube) {
        return Err(Response::BadFormat);
    }
    let pri = pri.parse::<u32>().map_err(|_| Response::BadFormat)?;
    let delay = delay.parse::<u32>().map_err(|_| Response::BadFormat)?;
    let ttr = ttr.parse::<u32>().map_err(|_| Response::BadFormat)?;
    bytes.parse::<u32>().map_err(|_| Response::BadFormat)?;

    let mut tags = JobExt::default();
    let mut catchup = None;
    let spec_at = rest.iter().position(|t| !t.contains(':')).unwrap_or(rest.len());
    for part in &rest[..spec_at] {
        if let Some(secs) = part.strip_prefix("catchup:") {
            let value = match secs.parse::<u32>().map_err(|_| Response::BadFormat)? {
                0 => Catchup::Never,
                secs => Catchup::Within(secs),
            };
            once(&mut catchup, value)?;
        } else if !parse_tag(&mut tags, part)? {
            return Err(Response::BadFormat);
        }
    }
    check_tags(&tags)?;
    if spec_at == rest.len() {
        return Err(Response::BadFormat);
    }
    let spec_text = rest[spec_at..].join(" ");
    let spec = Spec::parse(&spec_text).map_err(|e| {
        tracing::info!(name, error = %e, "schedule-put refused");
        Response::BadSchedule
    })?;
    Ok(Line {
        name: name.to_string(),
        tube: tube.to_string(),
        pri,
        delay,
        ttr,
        tags,
        catchup: catchup.unwrap_or(Catchup::Once),
        spec,
        spec_text,
    })
}

fn parse_list_schedules(rest: &str) -> Result<Command, Response> {
    if !is_valid_tube_name(rest) {
        return Err(Response::BadFormat);
    }
    Ok(Command::ListSchedules {
        owner: Some(rest.to_string()),
    })
}

fn parse_stats_schedule(rest: &str) -> Result<Command, Response> {
    let parts: Vec<&str> = rest.split(' ').collect();
    let [owner, name] = parts[..] else {
        return Err(Response::BadFormat);
    };
    if !is_valid_tube_name(owner) || !is_valid_tube_name(name) {
        return Err(Response::BadFormat);
    }
    Ok(Command::StatsSchedule {
        owner: owner.to_string(),
        name: name.to_string(),
    })
}

fn parse_peek(rest: &str) -> Result<Command, Response> {
    parse_uint(rest).map(|id| Command::Peek { id })
}

/// Most jobs one `reserve-batch` can ask for. Its reply stops sooner if the
/// bodies would come to more than [`put_batch_bytes_limit`]. Before raising,
/// read docs/batch-limits.md.
pub const MAX_RESERVE_BATCH: u32 = 1000;

fn parse_reserve_batch(rest: &str) -> Result<Command, Response> {
    let mut parts = rest.split_whitespace();
    let count: u32 = parts
        .next()
        .ok_or(Response::BadFormat)?
        .parse()
        .map_err(|_| Response::BadFormat)?;
    if count == 0 || count > MAX_RESERVE_BATCH {
        return Err(Response::BadFormat);
    }
    let timeout = match parts.next() {
        Some(tok) => Some(tok.parse().map_err(|_| Response::BadFormat)?),
        None => None,
    };
    if parts.next().is_some() {
        return Err(Response::BadFormat);
    }
    Ok(Command::ReserveBatch { count, timeout })
}

/// Before raising, read docs/batch-limits.md — this cap bounds engine-loop
/// time per command (fsync policy dependent) and sizes `MAX_LINE_LEN` in
/// server.rs.
pub const MAX_DELETE_BATCH: usize = 1000;

fn parse_delete_batch(rest: &str) -> Result<Command, Response> {
    let parts: Vec<&str> = rest.split_whitespace().collect();
    if parts.is_empty() || parts.len() > MAX_DELETE_BATCH {
        return Err(Response::BadFormat);
    }
    let mut ids = Vec::with_capacity(parts.len());
    for part in parts {
        let id: u64 = part.parse().map_err(|_| Response::BadFormat)?;
        ids.push(id);
    }
    Ok(Command::DeleteBatch { ids })
}

fn parse_reserve_with_timeout(rest: &str) -> Result<Command, Response> {
    parse_uint(rest).map(|timeout| Command::ReserveWithTimeout { timeout })
}

fn parse_reserve_job(rest: &str) -> Result<Command, Response> {
    parse_uint(rest).map(|id| Command::ReserveJob { id })
}

fn parse_release(rest: &str) -> Result<Command, Response> {
    let parts: Vec<&str> = rest.split_whitespace().collect();
    if parts.len() != 3 {
        return Err(Response::BadFormat);
    }
    let id = parts[0].parse::<u64>().map_err(|_| Response::BadFormat)?;
    let pri = parts[1].parse::<u32>().map_err(|_| Response::BadFormat)?;
    let delay = parts[2].parse::<u32>().map_err(|_| Response::BadFormat)?;
    Ok(Command::Release { id, pri, delay })
}

fn parse_bury(rest: &str) -> Result<Command, Response> {
    let parts: Vec<&str> = rest.split_whitespace().collect();
    let (id, pri, reason) = match parts[..] {
        [id, pri] => (id, pri, None),
        [id, pri, reason] => (id, pri, Some(parse_reason_option(reason)?)),
        _ => return Err(Response::BadFormat),
    };
    let id = id.parse::<u64>().map_err(|_| Response::BadFormat)?;
    let pri = pri.parse::<u32>().map_err(|_| Response::BadFormat)?;
    Ok(Command::Bury { id, pri, reason })
}

/// `reason=<name>`, where it's the only option a command has.
fn parse_reason_option(part: &str) -> Result<Box<str>, Response> {
    parse_reason(part.strip_prefix("reason=").ok_or(Response::BadFormat)?)
}

/// Why a job was buried: a name, as a key is, that can also hold colons, so
/// an exception's class fits (`Net::ReadTimeout`). It can't end in one: a
/// YAML reader would take a `list-jobs` line with `bury-reason=Foo: ` in it
/// for a map.
fn parse_reason(v: &str) -> Result<Box<str>, Response> {
    let ok = (1..=MAX_TUBE_NAME_LEN).contains(&v.len())
        && v.bytes().all(|b| is_valid_name_byte(b) || b == b':')
        && !v.starts_with('-')
        && !v.ends_with(':');
    if ok {
        Ok(v.into())
    } else {
        Err(Response::BadFormat)
    }
}

fn parse_use(rest: &str) -> Result<Command, Response> {
    let name = rest;
    if !is_valid_tube_name(name) {
        return Err(Response::BadFormat);
    }
    Ok(Command::Use {
        tube: name.to_string(),
    })
}

fn parse_watch(rest: &str) -> Result<Command, Response> {
    // Reject leading/trailing whitespace to avoid ambiguity with the weight delimiter
    if rest != rest.trim() {
        return Err(Response::BadFormat);
    }
    let parts: Vec<&str> = rest.split(' ').collect();
    if parts.is_empty() || parts.len() > 2 {
        return Err(Response::BadFormat);
    }
    let name = parts[0];
    if !is_valid_tube_name(name) {
        return Err(Response::BadFormat);
    }
    let weight = if parts.len() == 2 {
        let w = parts[1].parse::<u32>().map_err(|_| Response::BadFormat)?;
        if w == 0 || w > crate::conn::MAX_TUBE_WEIGHT {
            return Err(Response::BadFormat);
        }
        w
    } else {
        1
    };
    Ok(Command::Watch {
        tube: name.to_string(),
        weight,
    })
}

fn parse_ignore(rest: &str) -> Result<Command, Response> {
    let name = rest;
    if !is_valid_tube_name(name) {
        return Err(Response::BadFormat);
    }
    Ok(Command::Ignore {
        tube: name.to_string(),
    })
}

fn parse_stats_tube(rest: &str) -> Result<Command, Response> {
    let name = rest;
    if !is_valid_tube_name(name) {
        return Err(Response::BadFormat);
    }
    Ok(Command::StatsTube {
        tube: name.to_string(),
    })
}

fn parse_stats_group(rest: &str) -> Result<Command, Response> {
    let name = rest;
    if !is_valid_key(name) {
        return Err(Response::BadFormat);
    }
    Ok(Command::StatsGroup {
        group: name.to_string(),
    })
}

fn parse_stats_idp(rest: &str) -> Result<Command, Response> {
    let parts: Vec<&str> = rest.split(' ').collect();
    let [tube, key] = parts[..] else {
        return Err(Response::BadFormat);
    };
    if !is_valid_tube_name(tube) || !is_valid_key(key) {
        return Err(Response::BadFormat);
    }
    Ok(Command::StatsIdp {
        tube: tube.to_string(),
        key: key.to_string(),
    })
}

/// `con-set`'s arguments: a key, then `name=value` fields, each at most once
/// and at least one of them a setting. `-` clears a setting or, in an `if-`
/// check, expects none; an interval of 0 means the same.
fn parse_con_set(rest: &str) -> Result<Command, Response> {
    fn limit(v: &str) -> Result<Option<u32>, Response> {
        match v {
            "-" => Ok(None),
            _ => parse_uint::<u32>(v).map(Some),
        }
    }
    fn setting<T>(v: Option<T>) -> Setting<T> {
        v.map_or(Setting::Clear, Setting::Set)
    }

    let mut parts = rest.split_whitespace();
    let key = parts.next().ok_or(Response::BadFormat)?;
    if !is_valid_key(key) {
        return Err(Response::BadFormat);
    }
    let (mut set_limit, mut set_interval, mut if_limit, mut if_interval) =
        (None, None, None, None);
    for part in parts {
        let (name, value) = part.split_once('=').ok_or(Response::BadFormat)?;
        match name {
            "limit" => once(&mut set_limit, setting(limit(value)?))?,
            "interval" => once(&mut set_interval, setting(parse_interval(value)?))?,
            "if-limit" => once(&mut if_limit, Expect::from(limit(value)?))?,
            "if-interval" => once(&mut if_interval, Expect::from(parse_interval(value)?))?,
            _ => return Err(Response::BadFormat),
        }
    }
    if set_limit.is_none() && set_interval.is_none() {
        return Err(Response::BadFormat);
    }
    Ok(Command::ConSet(ConSet {
        key: key.to_string(),
        limit: set_limit.unwrap_or_default(),
        interval: set_interval.unwrap_or_default(),
        if_limit,
        if_interval,
    }))
}

/// An interval in ms: `-` or 0 for none.
fn parse_interval(v: &str) -> Result<Option<Duration>, Response> {
    let ms = match v {
        "-" => return Ok(None),
        _ => parse_uint::<u64>(v)?,
    };
    let interval = Duration::from_millis(ms);
    match ms {
        0 => Ok(None),
        _ if interval > con::MAX_INTERVAL => Err(Response::BadFormat),
        _ => Ok(Some(interval)),
    }
}

/// `rate-set`'s arguments, as `con-set`'s. An `interval` of 0 is refused: it
/// could be meant as a pause, and would be the opposite, so only `-` clears.
fn parse_rate_set(rest: &str) -> Result<Command, Response> {
    let mut parts = rest.split_whitespace();
    let key = parts.next().ok_or(Response::BadFormat)?;
    if !is_valid_key(key) {
        return Err(Response::BadFormat);
    }
    let (mut interval, mut if_interval) = (None, None);
    for part in parts {
        let (name, value) = part.split_once('=').ok_or(Response::BadFormat)?;
        match name {
            "interval" => {
                let v = parse_interval(value)?;
                if v.is_none() && value != "-" {
                    return Err(Response::BadFormat);
                }
                once(&mut interval, v)?;
            }
            "if-interval" => once(&mut if_interval, Expect::from(parse_interval(value)?))?,
            _ => return Err(Response::BadFormat),
        }
    }
    Ok(Command::RateSet(RateSet {
        key: key.to_string(),
        interval: interval.ok_or(Response::BadFormat)?,
        if_interval,
    }))
}

/// Most jobs one `list-jobs` can list. The engine writes the reply in one
/// step, so this bounds how long the other connections wait: see
/// docs/batch-limits.md.
pub const MAX_LIST_JOBS: usize = 1000;

/// `list-jobs`' arguments: a tube, the state to list, then `name=value`
/// fields, each at most once. The state has to be given, though `buried` is
/// the only one yet, so that another can be added.
fn parse_list_jobs(rest: &str) -> Result<Command, Response> {
    let mut parts = rest.split_whitespace();
    let tube = parts.next().ok_or(Response::BadFormat)?;
    if !is_valid_tube_name(tube) || parts.next() != Some("buried") {
        return Err(Response::BadFormat);
    }
    let (mut limit, mut after, mut reason) = (None, None, None);
    for part in parts {
        let (name, value) = part.split_once('=').ok_or(Response::BadFormat)?;
        match name {
            "limit" => once(&mut limit, parse_uint(value)?)?,
            "after" => once(&mut after, parse_time(value)?)?,
            "reason" => once(&mut reason, parse_reason(value)?)?,
            _ => return Err(Response::BadFormat),
        }
    }
    let limit = limit.unwrap_or(MAX_LIST_JOBS);
    if limit == 0 || limit > MAX_LIST_JOBS {
        return Err(Response::BadFormat);
    }
    Ok(Command::ListJobs(ListJobs {
        tube: tube.to_string(),
        limit,
        after: after.unwrap_or(0),
        reason,
    }))
}

/// An RFC 3339 time, in any zone, as nanoseconds since the epoch. One that a
/// `u64` can't hold, before 1970 or after 2554, is the nearest it can.
fn parse_time(v: &str) -> Result<u64, Response> {
    let time: Timestamp = v.parse().map_err(|_| Response::BadFormat)?;
    Ok(u64::try_from(time.as_nanosecond().max(0)).unwrap_or(u64::MAX))
}

fn parse_flush_tube(rest: &str) -> Result<Command, Response> {
    let name = rest;
    if !is_valid_tube_name(name) {
        return Err(Response::BadFormat);
    }
    Ok(Command::FlushTube {
        tube: name.to_string(),
    })
}

/// `kick-buried`'s arguments: a tube, the most jobs to kick, then
/// `name=value` fields, each at most once.
fn parse_kick_buried(rest: &str) -> Result<Command, Response> {
    let mut parts = rest.split_whitespace();
    let tube = parts.next().ok_or(Response::BadFormat)?;
    if !is_valid_tube_name(tube) {
        return Err(Response::BadFormat);
    }
    let bound = parse_uint(parts.next().ok_or(Response::BadFormat)?)?;
    let (mut before, mut reason) = (None, None);
    for part in parts {
        let (name, value) = part.split_once('=').ok_or(Response::BadFormat)?;
        match name {
            "before" => once(&mut before, parse_time(value)?)?,
            "reason" => once(&mut reason, parse_reason(value)?)?,
            _ => return Err(Response::BadFormat),
        }
    }
    Ok(Command::KickBuried {
        tube: tube.to_string(),
        bound,
        before,
        reason,
    })
}

fn parse_flush_buried(rest: &str) -> Result<Command, Response> {
    let name = rest;
    if !is_valid_tube_name(name) {
        return Err(Response::BadFormat);
    }
    Ok(Command::FlushBuried {
        tube: name.to_string(),
    })
}

fn parse_pause_tube(rest: &str) -> Result<Command, Response> {
    let parts: Vec<&str> = rest.split_whitespace().collect();
    if parts.len() != 2 {
        return Err(Response::BadFormat);
    }
    let name = parts[0];
    if !is_valid_tube_name(name) {
        return Err(Response::BadFormat);
    }
    let delay = parts[1].parse::<u32>().map_err(|_| Response::BadFormat)?;
    Ok(Command::PauseTube {
        tube: name.to_string(),
        delay,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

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

    #[test]
    fn test_parse_put() {
        assert_eq!(parse_command("put 0 0 10 5").unwrap(), put_cmd(0, 0, 10, 5));
    }

    #[test]
    fn test_put_declared_body_len() {
        // Valid puts, including ones with a (bad or good) trailing tag.
        assert_eq!(put_declared_body_len("put 0 0 10 5"), Some(5));
        assert_eq!(put_declared_body_len("put 0 0 10 8 bogus:tag"), Some(8));
        assert_eq!(put_declared_body_len("put 0 0 10 0 idp:-bad"), Some(0));
        // Length is recovered even when an earlier field is garbage, because
        // the body still follows on the wire.
        assert_eq!(put_declared_body_len("put x 0 10 12 idp:"), Some(12));
        // Not a put, or no parseable byte count → nothing to drain.
        assert_eq!(put_declared_body_len("delete 1"), None);
        assert_eq!(put_declared_body_len("put 0 0 10"), None);
        assert_eq!(put_declared_body_len("put 0 0 10 notanumber"), None);
        assert_eq!(put_declared_body_len(""), None);
    }

    #[test]
    fn test_parse_put_with_idempotency_key() {
        assert_eq!(
            parse_command("put 0 0 10 5 idp:abc123").unwrap(),
            Command::Put {
                pri: 0,
                delay: 0,
                ttr: 10,
                bytes: 5,
                tube: None,
                ext: JobExt {
                    idempotency_key: Some(("abc123".into(), HeldUntil::Deleted(0))),
                    ..Default::default()
                },
            }
        );
    }

    #[test]
    fn test_parse_put_with_all_extensions() {
        assert_eq!(
            parse_command("put 0 0 10 5 idp:k1 grp:g1 aft:g0 con:c1").unwrap(),
            Command::Put {
                pri: 0,
                delay: 0,
                ttr: 10,
                bytes: 5,
                tube: None,
                ext: JobExt {
                    idempotency_key: Some(("k1".into(), HeldUntil::Deleted(0))),
                    group: Some("g1".into()),
                    after_group: Some("g0".into()),
                    concurrency_key: Some(("c1".into(), 1)),
                    ..Default::default()
                },
            }
        );
    }

    #[test]
    fn test_parse_put_extensions_order_independent() {
        assert_eq!(
            parse_command("put 0 0 10 5 con:c1 idp:k1").unwrap(),
            Command::Put {
                pri: 0,
                delay: 0,
                ttr: 10,
                bytes: 5,
                tube: None,
                ext: JobExt {
                    idempotency_key: Some(("k1".into(), HeldUntil::Deleted(0))),
                    concurrency_key: Some(("c1".into(), 1)),
                    ..Default::default()
                },
            }
        );
    }

    #[test]
    fn test_parse_put_unknown_tag_rejected() {
        assert!(parse_command("put 0 0 10 5 foo:bar").is_err());
    }

    #[test]
    fn test_parse_put_invalid_key_rejected() {
        // Leading dash is invalid
        assert!(parse_command("put 0 0 10 5 idp:-bad").is_err());
        // Empty value
        assert!(parse_command("put 0 0 10 5 idp:").is_err());
        // Space in value (would be split into separate parts, unknown tag)
        assert!(parse_command("put 0 0 10 5 idp:has space").is_err());
    }

    #[test]
    fn test_parse_reserve() {
        assert_eq!(parse_command("reserve").unwrap(), Command::Reserve);
    }

    #[test]
    fn test_parse_reserve_with_timeout() {
        assert_eq!(
            parse_command("reserve-with-timeout 30").unwrap(),
            Command::ReserveWithTimeout { timeout: 30 }
        );
    }

    #[test]
    fn test_parse_reserve_job() {
        assert_eq!(
            parse_command("reserve-job 123").unwrap(),
            Command::ReserveJob { id: 123 }
        );
    }

    #[test]
    fn test_parse_delete() {
        assert_eq!(
            parse_command("delete 123").unwrap(),
            Command::Delete { id: 123 }
        );
    }

    #[test]
    fn test_parse_release() {
        assert_eq!(
            parse_command("release 123 0 0").unwrap(),
            Command::Release {
                id: 123,
                pri: 0,
                delay: 0
            }
        );
    }

    #[test]
    fn test_parse_bury() {
        assert_eq!(
            parse_command("bury 123 0").unwrap(),
            Command::Bury {
                id: 123,
                pri: 0,
                reason: None
            }
        );
        assert_eq!(
            parse_command("bury 123 0 reason=Net::ReadTimeout").unwrap(),
            Command::Bury {
                id: 123,
                pri: 0,
                reason: Some("Net::ReadTimeout".into())
            }
        );
    }

    #[test]
    fn test_parse_list_jobs() {
        let list = |limit, after, reason: Option<&str>| {
            Ok(Command::ListJobs(ListJobs {
                tube: "q".into(),
                limit,
                after,
                reason: reason.map(Into::into),
            }))
        };
        assert_eq!(parse_command("list-jobs q buried"), list(1000, 0, None));
        // In any order, and the time in any zone, to the nanosecond.
        let line =
            "list-jobs q buried reason=KeyError after=1970-01-01T01:00:01.000000002+01:00 limit=5";
        assert_eq!(
            parse_command(line),
            list(5, 1_000_000_002, Some("KeyError"))
        );
        // A time too early or late to have been a bury is still a time.
        let line = "list-jobs q buried after=1969-07-20T20:17:40Z";
        assert_eq!(parse_command(line), list(1000, 0, None));
        let line = "list-jobs q buried after=9999-01-01T00:00:00Z";
        assert_eq!(parse_command(line), list(1000, u64::MAX, None));
    }

    #[test]
    fn test_parse_touch() {
        assert_eq!(
            parse_command("touch 123").unwrap(),
            Command::Touch { id: 123 }
        );
    }

    #[test]
    fn test_parse_touch_all() {
        assert_eq!(parse_command("touch-all").unwrap(), Command::TouchAll);
        // Takes no arguments, and must not be swallowed by the `touch ` arm.
        assert!(parse_command("touch-all 1").is_err());
        assert!(parse_command("touch-all extra").is_err());
    }

    #[test]
    fn test_touched_all_response_encoding() {
        assert_eq!(Response::TouchedAll(0).serialize(), b"TOUCHED_ALL 0\r\n");
        assert_eq!(Response::TouchedAll(42).serialize(), b"TOUCHED_ALL 42\r\n");
    }

    #[test]
    fn test_parse_watch() {
        assert_eq!(
            parse_command("watch foo").unwrap(),
            Command::Watch {
                tube: "foo".into(),
                weight: 1
            }
        );
    }

    #[test]
    fn test_parse_watch_with_weight() {
        assert_eq!(
            parse_command("watch foo 5").unwrap(),
            Command::Watch {
                tube: "foo".into(),
                weight: 5
            }
        );
    }

    #[test]
    fn test_parse_watch_weight_zero_rejected() {
        assert!(parse_command("watch foo 0").is_err());
    }

    #[test]
    fn test_parse_watch_weight_too_large() {
        assert!(parse_command("watch foo 10000").is_err());
    }

    #[test]
    fn test_parse_ignore() {
        assert_eq!(
            parse_command("ignore foo").unwrap(),
            Command::Ignore { tube: "foo".into() }
        );
    }

    #[test]
    fn test_parse_use() {
        assert_eq!(
            parse_command("use foo").unwrap(),
            Command::Use { tube: "foo".into() }
        );
    }

    #[test]
    fn test_parse_kick() {
        assert_eq!(
            parse_command("kick 10").unwrap(),
            Command::Kick { bound: 10 }
        );
    }

    #[test]
    fn test_parse_kick_buried() {
        let kick = |before, reason: Option<&str>| {
            Ok(Command::KickBuried {
                tube: "q".into(),
                bound: 10,
                before,
                reason: reason.map(Into::into),
            })
        };
        assert_eq!(parse_command("kick-buried q 10"), kick(None, None));
        assert_eq!(
            parse_command("kick-buried q 10 reason=Net::ReadTimeout"),
            kick(None, Some("Net::ReadTimeout"))
        );
        assert_eq!(
            parse_command("kick-buried q 10 before=1970-01-01T00:00:01.5Z"),
            kick(Some(1_500_000_000), None)
        );
        assert_eq!(
            parse_command("kick-buried q 10 before=1970-01-01T00:00:01.5Z reason=E"),
            kick(Some(1_500_000_000), Some("E"))
        );
        // `kick` takes no reason: beanstalkd ignores one, and kicks any job.
        assert_eq!(
            parse_command("kick 10 reason=KeyError"),
            Err(Response::BadFormat)
        );
    }

    #[test]
    fn test_parse_kick_job() {
        assert_eq!(
            parse_command("kick-job 123").unwrap(),
            Command::KickJob { id: 123 }
        );
    }

    #[test]
    fn test_parse_stats() {
        assert_eq!(parse_command("stats").unwrap(), Command::Stats);
    }

    #[test]
    fn test_parse_stats_job() {
        assert_eq!(
            parse_command("stats-job 123").unwrap(),
            Command::StatsJob { id: 123 }
        );
    }

    #[test]
    fn test_parse_stats_tube() {
        assert_eq!(
            parse_command("stats-tube foo").unwrap(),
            Command::StatsTube { tube: "foo".into() }
        );
    }

    #[test]
    fn test_parse_list_tubes() {
        assert_eq!(parse_command("list-tubes").unwrap(), Command::ListTubes);
    }

    #[test]
    fn test_parse_list_tube_used() {
        assert_eq!(
            parse_command("list-tube-used").unwrap(),
            Command::ListTubeUsed
        );
    }

    #[test]
    fn test_parse_list_tubes_watched() {
        assert_eq!(
            parse_command("list-tubes-watched").unwrap(),
            Command::ListTubesWatched
        );
    }

    #[test]
    fn test_parse_pause_tube() {
        assert_eq!(
            parse_command("pause-tube foo 60").unwrap(),
            Command::PauseTube {
                tube: "foo".into(),
                delay: 60
            }
        );
    }

    #[test]
    fn test_parse_pause_tube_needs_its_space() {
        // It matched by prefix, so this paused tube "foo".
        assert_eq!(
            parse_command("pause-tubefoo 60"),
            Err(Response::UnknownCommand)
        );
    }

    #[test]
    fn test_parse_reserve_mode() {
        assert_eq!(
            parse_command("reserve-mode weighted").unwrap(),
            Command::ReserveMode {
                mode: "weighted".into()
            }
        );
    }

    #[test]
    fn test_parse_con_set() {
        let ms = Duration::from_millis;
        assert_eq!(
            parse_command("con-set api limit=4 interval=500"),
            Ok(Command::ConSet(ConSet {
                key: "api".into(),
                limit: Setting::Set(4),
                interval: Setting::Set(ms(500)),
                if_limit: None,
                if_interval: None,
            }))
        );
        // Fields in any order; `-` and an interval of 0 clear or expect none.
        assert_eq!(
            parse_command("con-set api if-interval=0 interval=- if-limit=- limit=0"),
            Ok(Command::ConSet(ConSet {
                key: "api".into(),
                limit: Setting::Set(0),
                interval: Setting::Clear,
                if_limit: Some(Expect::Unset),
                if_interval: Some(Expect::Unset),
            }))
        );
        assert_eq!(
            parse_command("con-set api interval=0 if-limit=3 if-interval=86400000"),
            Ok(Command::ConSet(ConSet {
                key: "api".into(),
                limit: Setting::Keep,
                interval: Setting::Clear,
                if_limit: Some(Expect::Is(3)),
                if_interval: Some(Expect::Is(ms(86_400_000))),
            }))
        );
        for line in [
            "con-set",
            "con-set ",
            "con-set api",
            "con-set api if-limit=1",
            "con-set api limit=1 limit=1",
            "con-set api limit=1=2",
            "con-set api limit=+",
            "con-set api limit=-2",
            "con-set api interval=86400001",
            "con-set api if-interval=86400001",
            "con-set api Limit=1",
            "con-set a:b limit=1",
            "con-set api\tlimit=1x",
        ] {
            assert_eq!(parse_command(line), Err(Response::BadFormat), "{line:?}");
        }
        assert_eq!(parse_command("con-setx api limit=1"), Err(Response::UnknownCommand));
        assert_eq!(
            parse_command("stats-con api"),
            Ok(Command::StatsCon { key: "api".into() })
        );
        assert_eq!(parse_command("stats-con a b"), Err(Response::BadFormat));
        assert_eq!(parse_command("list-cons"), Ok(Command::ListCons));
    }

    #[test]
    fn test_con_set_replies() {
        let reply = |changed, limit, interval| {
            String::from_utf8(
                Response::ConSet {
                    changed,
                    limit,
                    interval: Duration::from_millis(interval),
                }
                .serialize(),
            )
            .unwrap()
        };
        assert_eq!(reply(false, 4, 500), "CON_SET limit=4 interval=500\r\n");
        assert_eq!(reply(true, 1, 0), "CON_CHANGED limit=1 interval=0\r\n");
    }

    #[test]
    fn test_parse_reserve_meta() {
        assert_eq!(
            parse_command("reserve-meta on"),
            Ok(Command::ReserveMeta { on: true })
        );
        assert_eq!(
            parse_command("reserve-meta off"),
            Ok(Command::ReserveMeta { on: false })
        );
        for line in [
            "reserve-meta yes",
            "reserve-meta ON",
            "reserve-meta on off",
            "reserve-meta ",
            "reserve-meta",
        ] {
            assert_eq!(parse_command(line), Err(Response::BadFormat), "{line:?}");
        }
    }

    #[test]
    fn test_parse_flush_tube() {
        assert_eq!(
            parse_command("flush-tube foo").unwrap(),
            Command::FlushTube { tube: "foo".into() }
        );
    }

    #[test]
    fn test_parse_flush_tube_bad_name() {
        assert!(parse_command("flush-tube -bad").is_err());
        assert!(parse_command("flush-tube").is_err());
    }

    #[test]
    fn test_parse_quit() {
        assert_eq!(parse_command("quit").unwrap(), Command::Quit);
    }

    #[test]
    fn test_parse_unknown() {
        assert!(matches!(
            parse_command("foobar").unwrap_err(),
            Response::UnknownCommand
        ));
    }

    #[test]
    fn test_parse_bad_format() {
        assert!(parse_command("put abc").is_err());
        assert!(parse_command("delete").is_err());
        assert!(parse_command("release 1 2").is_err());
    }

    #[test]
    fn test_tube_name_validation() {
        assert!(is_valid_tube_name("default"));
        assert!(is_valid_tube_name("my_tube.v2"));
        assert!(is_valid_tube_name("a"));
        assert!(!is_valid_tube_name(""));
        assert!(!is_valid_tube_name("-bad"));
        assert!(!is_valid_tube_name("has space"));
        assert!(!is_valid_tube_name("has\ttab"));
    }

    #[test]
    fn test_tube_name_with_trailing_space_rejected() {
        // Trailing spaces should not be silently trimmed — reject like beanstalkd does
        assert_eq!(parse_command("use ; "), Err(Response::BadFormat));
        assert_eq!(parse_command("use foo "), Err(Response::BadFormat));
        assert_eq!(parse_command("use  foo"), Err(Response::BadFormat));
        assert_eq!(parse_command("watch ; "), Err(Response::BadFormat));
        assert_eq!(parse_command("watch foo "), Err(Response::BadFormat));
        assert_eq!(parse_command("ignore foo "), Err(Response::BadFormat));
    }

    #[test]
    fn test_tube_name_max_length() {
        let name_200 = "a".repeat(200);
        assert!(is_valid_tube_name(&name_200));

        let name_201 = "a".repeat(201);
        assert!(!is_valid_tube_name(&name_201));
    }

    #[test]
    fn test_parse_put_con_key_with_limit() {
        assert_eq!(
            parse_command("put 0 0 10 5 con:api:5").unwrap(),
            Command::Put {
                pri: 0,
                delay: 0,
                ttr: 10,
                bytes: 5,
                tube: None,
                ext: JobExt {
                    concurrency_key: Some(("api".into(), 5)),
                    ..Default::default()
                },
            }
        );
    }

    #[test]
    fn test_parse_put_con_key_default_limit() {
        assert_eq!(
            parse_command("put 0 0 10 5 con:mykey").unwrap(),
            Command::Put {
                pri: 0,
                delay: 0,
                ttr: 10,
                bytes: 5,
                tube: None,
                ext: JobExt {
                    concurrency_key: Some(("mykey".into(), 1)),
                    ..Default::default()
                },
            }
        );
    }

    #[test]
    fn test_parse_put_con_key_limit_zero_rejected() {
        assert!(parse_command("put 0 0 10 5 con:api:0").is_err());
    }

    #[test]
    fn test_parse_put_con_key_limit_non_numeric_rejected() {
        assert!(parse_command("put 0 0 10 5 con:api:abc").is_err());
    }

    #[test]
    fn test_parse_put_con_key_limit_one() {
        assert_eq!(
            parse_command("put 0 0 10 5 con:api:1").unwrap(),
            Command::Put {
                pri: 0,
                delay: 0,
                ttr: 10,
                bytes: 5,
                tube: None,
                ext: JobExt {
                    concurrency_key: Some(("api".into(), 1)),
                    ..Default::default()
                },
            }
        );
    }

    #[test]
    fn test_parse_put_idp_with_ttl() {
        assert_eq!(
            parse_command("put 0 0 10 5 idp:key:60").unwrap(),
            Command::Put {
                pri: 0,
                delay: 0,
                ttr: 10,
                bytes: 5,
                tube: None,
                ext: JobExt {
                    idempotency_key: Some(("key".into(), HeldUntil::Deleted(60))),
                    ..Default::default()
                },
            }
        );
    }

    #[test]
    fn test_parse_put_idp_with_zero_ttl() {
        assert_eq!(
            parse_command("put 0 0 10 5 idp:key:0").unwrap(),
            Command::Put {
                pri: 0,
                delay: 0,
                ttr: 10,
                bytes: 5,
                tube: None,
                ext: JobExt {
                    idempotency_key: Some(("key".into(), HeldUntil::Deleted(0))),
                    ..Default::default()
                },
            }
        );
    }

    #[test]
    fn test_parse_put_idp_ttl_non_numeric_rejected() {
        assert!(parse_command("put 0 0 10 5 idp:key:abc").is_err());
    }


    #[test]
    fn test_parse_peek_reserved() {
        assert_eq!(
            parse_command("peek-reserved").unwrap(),
            Command::PeekReserved
        );
    }

    #[test]
    fn test_response_serialize() {
        assert_eq!(Response::Deleted.serialize(), b"DELETED\r\n");
        assert_eq!(Response::Inserted(42).serialize(), b"INSERTED 42\r\n");
        assert_eq!(Response::NotFound.serialize(), b"NOT_FOUND\r\n");
    }

    #[test]
    fn test_response_inserted_dup_serialize() {
        assert_eq!(
            Response::InsertedDup(42, "READY", None).serialize(),
            b"INSERTED 42 READY\r\n"
        );
        assert_eq!(
            Response::InsertedDup(7, "BURIED", None).serialize(),
            b"INSERTED 7 BURIED\r\n"
        );
        assert_eq!(
            Response::InsertedDup(1, "DELETED", None).serialize(),
            b"INSERTED 1 DELETED\r\n"
        );
    }

    #[test]
    fn test_parse_stats_group() {
        assert_eq!(
            parse_command("stats-group mygroup").unwrap(),
            Command::StatsGroup {
                group: "mygroup".into()
            }
        );
    }

    #[test]
    fn test_parse_stats_group_bad_name() {
        assert!(parse_command("stats-group -bad").is_err());
        assert!(parse_command("stats-group ").is_err());
    }

    #[test]
    fn test_parse_list_groups() {
        assert_eq!(parse_command("list-groups"), Ok(Command::ListGroups));
        assert_eq!(parse_command("list-groups x"), Err(Response::UnknownCommand));
    }

    #[test]
    fn test_parse_stats_idp() {
        assert_eq!(
            parse_command("stats-idp covers cover-9"),
            Ok(Command::StatsIdp { tube: "covers".into(), key: "cover-9".into() })
        );
        for line in [
            "stats-idp covers",
            "stats-idp covers ",
            "stats-idp covers a b",
            "stats-idp covers  cover-9",
            "stats-idp -bad cover-9",
            "stats-idp covers -bad",
            // A key has no TTL here.
            "stats-idp covers cover-9:60",
        ] {
            assert_eq!(parse_command(line), Err(Response::BadFormat), "{line:?}");
        }
    }

    #[test]
    fn test_a_put_can_name_its_tube() {
        let put = |tube: Option<&str>, idp: Option<&str>| Command::Put {
            pri: 1,
            delay: 2,
            ttr: 10,
            bytes: 5,
            tube: tube.map(Into::into),
            ext: JobExt {
                idempotency_key: idp.map(|k| (k.into(), HeldUntil::Deleted(0))),
                ..Default::default()
            },
        };
        for (line, want) in [
            ("put 1 2 10 5", put(None, None)),
            ("put 1 2 10 5 tube:emails", put(Some("emails"), None)),
            // Anywhere among the tags.
            ("put 1 2 10 5 tube:a idp:k", put(Some("a"), Some("k"))),
            ("put 1 2 10 5 idp:k tube:a", put(Some("a"), Some("k"))),
        ] {
            assert_eq!(parse_command(line), Ok(want), "{line}");
        }

        // In a batch, each job for itself.
        let frame = b"0 0 1 1 tube:a\r\nx\r\n0 0 1 1\r\ny\r\n0 0 1 1 tube:b\r\nz\r\n";
        let jobs = parse_put_batch_frame(frame, 3, 65535).unwrap();
        let tubes: Vec<_> = jobs.iter().map(|j| j.tube.as_deref()).collect();
        assert_eq!(tubes, [Some("a"), None, Some("b")]);

        let long = "t".repeat(201);
        for tag in ["tube:", "tube:-bad", "tube:a:b", &format!("tube:{long}")] {
            let line = format!("put 0 0 10 5 {tag}");
            assert_eq!(parse_command(&line), Err(Response::BadFormat), "{tag}");
        }
        // A schedule's line has a place for its tube: not two ways to say it.
        assert!(parse_schedule_put_line("a t 0 0 1 2 @daily").is_ok());
        assert_eq!(
            parse_schedule_put_line("a t 0 0 1 2 tube:b @daily").unwrap_err(),
            Response::BadFormat
        );
    }

    #[test]
    fn test_a_repeated_tag_is_refused() {
        // The last one won, and the rest were dropped without a word.
        for tags in [
            "idp:a idp:b",
            "idp:a:60 idp:a",
            "grp:a grp:b",
            "aft:a aft:b",
            "con:a con:b",
            "con:a con:a",
            "con:a:2 idp:x con:a",
            "tube:a tube:b",
        ] {
            assert_eq!(
                parse_command(&format!("put 0 0 10 5 {tags}")),
                Err(Response::BadFormat),
                "{tags}"
            );
            let frame = format!("0 0 10 1 {tags}\r\nx\r\n");
            assert_eq!(
                parse_put_batch_frame(frame.as_bytes(), 1, 65535).unwrap_err(),
                Response::BadFormat,
                "{tags}"
            );
            assert_eq!(
                parse_schedule_put_line(&format!("a t 0 0 1 2 {tags} @daily")).unwrap_err(),
                Response::BadFormat,
                "{tags}"
            );
        }
        assert_eq!(
            parse_schedule_put_line("a t 0 0 1 2 catchup:0 catchup:60 @daily").unwrap_err(),
            Response::BadFormat
        );
        // One of each is fine, whatever the names.
        assert!(parse_command("put 0 0 10 5 idp:a grp:a con:a aft:b").is_ok());
    }

    #[test]
    fn test_parse_reserve_batch() {
        assert_eq!(
            parse_command("reserve-batch 5").unwrap(),
            Command::ReserveBatch {
                count: 5,
                timeout: None
            }
        );
        assert_eq!(
            parse_command("reserve-batch 1").unwrap(),
            Command::ReserveBatch {
                count: 1,
                timeout: None
            }
        );
        assert_eq!(
            parse_command("reserve-batch 1000").unwrap(),
            Command::ReserveBatch {
                count: 1000,
                timeout: None
            }
        );
        assert_eq!(
            parse_command("reserve-batch 5 10").unwrap(),
            Command::ReserveBatch {
                count: 5,
                timeout: Some(10)
            }
        );
        assert_eq!(
            parse_command("reserve-batch 5 0").unwrap(),
            Command::ReserveBatch {
                count: 5,
                timeout: Some(0)
            }
        );
    }

    #[test]
    fn test_parse_reserve_batch_bad_format() {
        assert!(parse_command("reserve-batch 0").is_err());
        assert!(parse_command("reserve-batch 1001").is_err());
        assert!(parse_command("reserve-batch").is_err());
        assert!(parse_command("reserve-batch abc").is_err());
        assert!(parse_command("reserve-batch -1").is_err());
        assert!(parse_command("reserve-batch 5 abc").is_err());
        assert!(parse_command("reserve-batch 5 10 1").is_err());
    }

    fn reserved(id: u64, body: &[u8], meta: Option<&str>) -> ReservedJob {
        ReservedJob {
            id,
            body: body.to_vec(),
            meta: meta.map(Into::into),
        }
    }

    #[test]
    fn test_response_reserved_batch_serialize() {
        let resp = Response::ReservedBatch { jobs: vec![
            reserved(1, b"hello", None),
            reserved(2, b"world", None),
        ], more: false };
        let out = resp.serialize();
        let expected = b"RESERVED_BATCH 2\r\nRESERVED 1 5\r\nhello\r\nRESERVED 2 5\r\nworld\r\n";
        assert_eq!(out, expected);
    }

    /// The fields go after the byte count, which still counts only the body.
    #[test]
    fn test_response_reserved_with_meta_serialize() {
        let resp = Response::Reserved {
            id: 1,
            body: b"hello".to_vec(),
            meta: Some("tube=a pri=0".into()),
        };
        assert_eq!(resp.serialize(), b"RESERVED 1 5 tube=a pri=0\r\nhello\r\n");
        let resp = Response::ReservedBatch { jobs: vec![
            reserved(1, b"hello", Some("tube=a")),
            reserved(2, b"world", Some("tube=b")),
        ], more: false };
        assert_eq!(
            resp.serialize(),
            b"RESERVED_BATCH 2\r\nRESERVED 1 5 tube=a\r\nhello\r\nRESERVED 2 5 tube=b\r\nworld\r\n"
        );
        assert_eq!(
            Response::ReserveMode("weighted".to_string()).serialize(),
            b"RESERVE_MODE weighted\r\n"
        );
        assert_eq!(
            Response::ReserveMeta(true).serialize(),
            b"RESERVE_META on\r\n"
        );
        assert_eq!(
            Response::ReserveMeta(false).serialize(),
            b"RESERVE_META off\r\n"
        );
    }

    #[test]
    fn test_response_reserved_batch_empty_serialize() {
        let resp = Response::ReservedBatch { jobs: vec![], more: false };
        assert_eq!(resp.serialize(), b"RESERVED_BATCH 0\r\n");
    }

    #[test]
    fn test_parse_delete_batch() {
        assert_eq!(
            parse_command("delete-batch 1 2 3").unwrap(),
            Command::DeleteBatch { ids: vec![1, 2, 3] }
        );
        assert_eq!(
            parse_command("delete-batch 42").unwrap(),
            Command::DeleteBatch { ids: vec![42] }
        );
    }

    #[test]
    fn test_parse_delete_batch_bad_format() {
        // No IDs
        assert!(parse_command("delete-batch").is_err());
        // Non-numeric
        assert!(parse_command("delete-batch abc").is_err());
        // Negative
        assert!(parse_command("delete-batch -1").is_err());
    }

    #[test]
    fn test_parse_delete_batch_max_limit() {
        let ids: Vec<String> = (1..=1000).map(|i| i.to_string()).collect();
        let cmd = format!("delete-batch {}", ids.join(" "));
        assert!(parse_command(&cmd).is_ok());

        let ids: Vec<String> = (1..=1001).map(|i| i.to_string()).collect();
        let cmd = format!("delete-batch {}", ids.join(" "));
        assert!(parse_command(&cmd).is_err());
    }

    #[test]
    fn test_response_deleted_batch_serialize() {
        let resp = Response::DeletedBatch {
            deleted: 3,
            not_found: 1,
        };
        assert_eq!(resp.serialize(), b"DELETED_BATCH 3 1\r\n");
    }

    fn schedule_line(line: &str) -> (Option<u32>, Result<Box<Line>, Response>) {
        match parse_line(line.as_bytes()).unwrap() {
            Command::SchedulePut { bytes, line } => (bytes, line),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn test_parse_schedule_put_splits_tags_from_spec() {
        let (bytes, line) = schedule_line(
            "schedule-put rollup splat.maint 1024 0 120 40 idp:rollup con:1 catchup:300 5 * * * * Australia/Melbourne",
        );
        let line = line.unwrap();
        assert_eq!(bytes, Some(40));
        assert_eq!(line.name, "rollup");
        assert_eq!(line.tube, "splat.maint");
        assert_eq!((line.pri, line.delay, line.ttr), (1024, 0, 120));
        assert_eq!(
            line.tags.idempotency_key,
            Some(("rollup".to_string(), HeldUntil::Deleted(0)))
        );
        assert_eq!(line.tags.concurrency_key, Some(("1".to_string(), 1)));
        assert_eq!(line.tags.to_string(), "idp:rollup con:1");
        assert_eq!(line.catchup, Catchup::Within(300));
        assert_eq!(line.spec_text, "5 * * * * Australia/Melbourne");

        let (_, line) = schedule_line("schedule-put a t 0 0 1 2 catchup:0 every 60s");
        assert_eq!(line.unwrap().catchup, Catchup::Never);
        let (_, line) = schedule_line("schedule-put a t 0 0 1 2 @daily");
        assert_eq!(line.unwrap().catchup, Catchup::Once);
    }

    #[test]
    fn test_parse_schedule_put_keeps_the_body_length_of_a_refused_line() {
        for (line, bytes, err) in [
            ("schedule-put a t x 0 1 2 @daily", Some(2), Response::BadFormat),
            ("schedule-put a t 0 0 1 2 idp:", Some(2), Response::BadFormat),
            ("schedule-put a t 0 0 1 2 nope:x @daily", Some(2), Response::BadFormat),
            ("schedule-put a t 0 0 1 2", Some(2), Response::BadFormat),
            ("schedule-put a t 0 0 1 2 0 0 30 2 *", Some(2), Response::BadSchedule),
            ("schedule-put a t 0 0 1 x @daily", None, Response::BadFormat),
            ("schedule-put a t", None, Response::BadFormat),
            ("schedule-put -a t 0 0 1 2 @daily", Some(2), Response::BadFormat),
        ] {
            let (got_bytes, got) = schedule_line(line);
            assert_eq!(got_bytes, bytes, "{line}");
            assert_eq!(got.unwrap_err(), err, "{line}");
        }
    }

    #[test]
    fn test_job_after_its_own_group_is_bad_format() {
        // A job in group X that waits for X counts itself as pending, so
        // it would wait forever.
        assert_eq!(
            parse_command("put 0 0 60 1 grp:x aft:x").unwrap_err(),
            Response::Cycle
        );
        assert_eq!(
            parse_command("put 0 0 60 1 aft:x grp:x").unwrap_err(),
            Response::Cycle
        );
        assert!(parse_command("put 0 0 60 1 grp:x aft:y").is_ok());
        let (bytes, line) = schedule_line("schedule-put a t 0 0 1 2 grp:x aft:x @daily");
        assert_eq!(bytes, Some(2));
        assert_eq!(line.unwrap_err(), Response::Cycle);
    }

    #[test]
    fn test_parse_schedule_commands() {
        assert_eq!(parse_command("schedule-begin splat").unwrap(), Command::ScheduleBegin { owner: "splat".into() });
        assert_eq!(parse_command("schedule-begin a b").unwrap_err(), Response::BadFormat);
        assert_eq!(parse_command("schedule-commit").unwrap(), Command::ScheduleCommit);
        assert_eq!(parse_command("schedule-abort").unwrap(), Command::ScheduleAbort);
        assert_eq!(parse_command("list-schedules").unwrap(), Command::ListSchedules { owner: None });
        assert_eq!(
            parse_command("list-schedules splat").unwrap(),
            Command::ListSchedules { owner: Some("splat".into()) }
        );
        assert_eq!(
            parse_command("stats-schedule splat rollup").unwrap(),
            Command::StatsSchedule { owner: "splat".into(), name: "rollup".into() }
        );
        assert_eq!(parse_command("stats-schedule splat").unwrap_err(), Response::BadFormat);
        assert_eq!(parse_command("stats-schedule a b c").unwrap_err(), Response::BadFormat);
    }

    #[test]
    fn test_serialize_schedule_responses() {
        assert_eq!(Response::Syncing("splat".into()).serialize(), b"SYNCING splat\r\n");
        assert_eq!(Response::Staged.serialize(), b"STAGED\r\n");
        let synced = Response::Synced(SyncCounts { added: 1, changed: 2, removed: 3, unchanged: 4 });
        assert_eq!(synced.serialize(), b"SYNCED 1 2 3 4\r\n");
        assert_eq!(Response::Aborted.serialize(), b"ABORTED\r\n");
        assert_eq!(Response::BadSchedule.serialize(), b"BAD_SCHEDULE\r\n");
        assert_eq!(Response::NotSyncing.serialize(), b"NOT_SYNCING\r\n");
    }

    #[test]
    fn test_parse_put_batch_header() {
        assert_eq!(
            parse_command("put-batch 3 120").unwrap(),
            Command::PutBatch {
                count: 3,
                bytes: 120,
                jobs: Vec::new()
            }
        );
        assert!(parse_command("put-batch 1000 1").is_ok());
        for bad in [
            "put-batch",
            "put-batch 3",
            "put-batch 0 10",
            "put-batch 1001 10",
            "put-batch x 10",
            "put-batch 3 -1",
            "put-batch 3 4294967296",
            "put-batch 3 10 extra",
        ] {
            assert_eq!(
                parse_command(bad).unwrap_err(),
                Response::BadFormat,
                "{bad}"
            );
        }
        // Not the put-batch verb at all.
        assert_eq!(
            parse_command("put-batchx 1 1").unwrap_err(),
            Response::UnknownCommand
        );
    }

    #[test]
    fn test_refused_line_trailer() {
        use Trailer::*;
        assert_eq!(refused_line_trailer(b"put-batch 0 120"), Bytes(120));
        assert_eq!(refused_line_trailer(b"put-batch x 120"), Bytes(120));
        assert_eq!(refused_line_trailer(b"put-batch 1001 7"), Bytes(7));
        // No frame length to go by: the connection can't find the next command.
        assert_eq!(refused_line_trailer(b"put-batch"), Unknown);
        assert_eq!(refused_line_trailer(b"put-batch 3"), Unknown);
        assert_eq!(refused_line_trailer(b"put-batch 3 x"), Unknown);
        assert_eq!(refused_line_trailer(b"put-batch \xff 3"), Unknown);
        // Whitespace other than a space after the verb: refused, but still
        // a put-batch line, its frame drained as for a space.
        assert_eq!(refused_line_trailer(b"put-batch\t1 22"), Bytes(22));
        assert_eq!(refused_line_trailer(b"put-batch\t1\t22"), Bytes(22));
        assert_eq!(refused_line_trailer(b"put-batch\x0c1 22"), Bytes(22));
        assert_eq!(refused_line_trailer(b"put-batch\t1"), Unknown);
        // The verb run into anything else gives no frame length.
        assert_eq!(refused_line_trailer(b"put-batch\x001 22"), Unknown);
        assert_eq!(refused_line_trailer(b"put-batch\0"), Unknown);
        assert_eq!(refused_line_trailer(b"put-batch:1 22"), Unknown);
        assert_eq!(refused_line_trailer(b"put-batch\xff 1 22"), Unknown);
        // A put drains its body and CRLF, as before.
        assert_eq!(refused_line_trailer(b"put 0 0 1 5 bad"), Bytes(7));
        assert_eq!(refused_line_trailer(b"put 0 0 1 x"), None);
        assert_eq!(refused_line_trailer(b"bogus"), None);
        assert_eq!(refused_line_trailer(b"put-batchx 1 1"), None);
        assert_eq!(refused_line_trailer(b"put-batch-x 1 1"), None);
        assert_eq!(refused_line_trailer(b"put-batch_x 1 1"), None);
        assert_eq!(refused_line_trailer(b"put-batch9 1 1"), None);
        assert_eq!(refused_line_trailer(b"\xff"), None);
        // An HTTP request's lines: what follows isn't commands.
        assert_eq!(refused_line_trailer(b"POST / HTTP/1.1"), Unknown);
        assert_eq!(refused_line_trailer(b"GET /tuber HTTP/1.1"), Unknown);
        // Its path cut short by a line break smuggled into it.
        assert_eq!(refused_line_trailer(b"GET /"), Unknown);
        assert_eq!(refused_line_trailer(b"GET"), Unknown);
        assert_eq!(refused_line_trailer(b"Host: q:11300"), Unknown);
        assert_eq!(refused_line_trailer(b"host:q"), Unknown);
        assert_eq!(refused_line_trailer(b"x / HTTP/1.1"), None);
        assert_eq!(refused_line_trailer(b"get x"), None);
        assert_eq!(refused_line_trailer(b"POSTS x"), None);
        assert_eq!(refused_line_trailer(b"host"), None);
        assert_eq!(refused_line_trailer(b"hosts: x"), None);
    }

    #[test]
    fn test_parse_put_batch_frame() {
        let frame = b"1 0 60 5\r\nhello\r\n2 3 10 0 idp:k grp:g\r\n\r\n";
        let jobs = parse_put_batch_frame(frame, 2, 65535).unwrap();
        assert_eq!(jobs.len(), 2);
        assert_eq!((jobs[0].pri, jobs[0].delay, jobs[0].ttr), (1, 0, 60));
        assert_eq!(jobs[0].body, b"hello");
        assert_eq!(jobs[0].ext, JobExt::default());
        assert_eq!((jobs[1].pri, jobs[1].delay, jobs[1].ttr), (2, 3, 10));
        assert!(jobs[1].body.is_empty());
        assert_eq!(
            jobs[1].ext.idempotency_key,
            Some(("k".into(), HeldUntil::Deleted(0)))
        );
        assert_eq!(jobs[1].ext.group.as_deref(), Some("g"));

        // A body may hold anything, a CRLF and a command included.
        let frame = b"0 0 1 14\r\na\r\ndelete 1\r\nb\r\n";
        assert_eq!(
            parse_put_batch_frame(frame, 1, 65535).unwrap()[0].body,
            b"a\r\ndelete 1\r\nb"
        );
    }

    #[test]
    fn test_parse_put_batch_frame_refusals() {
        let ok = b"0 0 1 2\r\nab\r\n";
        let cases: &[(&[u8], u32, Response)] = &[
            // Fewer jobs than the count, more, or bytes left over.
            (ok, 2, Response::BadFormat),
            (
                b"0 0 1 2\r\nab\r\n0 0 1 2\r\nab\r\n",
                1,
                Response::BadFormat,
            ),
            (b"0 0 1 2\r\nab\r\nx", 1, Response::BadFormat),
            (b"", 1, Response::BadFormat),
            // A body longer than what's left of the frame.
            (b"0 0 1 3\r\nab\r\n", 1, Response::BadFormat),
            // A body shorter than it says: its CRLF isn't where it should be.
            (b"0 0 1 1\r\nab\r\n", 1, Response::ExpectedCrlf),
            // A bad job line, or one that isn't UTF-8.
            (b"0 0 1\r\n\r\n", 1, Response::BadFormat),
            (b"0 0 1 2 bogus:x\r\nab\r\n", 1, Response::BadFormat),
            (b"0 0 \xff 2\r\nab\r\n", 1, Response::BadFormat),
            (b"0 0 1 2", 1, Response::BadFormat),
            // A job in its own aft: group.
            (b"0 0 1 2 grp:a aft:a\r\nab\r\n", 1, Response::Cycle),
            // Over --max-job-size.
            (b"0 0 1 4\r\nabcd\r\n", 1, Response::JobTooBig),
        ];
        for (frame, count, want) in cases {
            let got = parse_put_batch_frame(frame, *count, 3);
            assert_eq!(
                got.as_ref().err(),
                Some(want),
                "{:?}",
                String::from_utf8_lossy(frame)
            );
        }
        // Each fault refuses the whole frame, even after good jobs.
        let frame = b"0 0 1 2\r\nab\r\n0 0 1 2 grp:a aft:a\r\nab\r\n";
        assert_eq!(
            parse_put_batch_frame(frame, 2, 65535).unwrap_err(),
            Response::Cycle
        );
    }

    #[test]
    fn test_put_batch_line_room_fits_the_longest_line() {
        let (n, k) = (u32::MAX, "k".repeat(200));
        let other = "o".repeat(200);
        let line = format!(
            "{n} {n} {n} {n} idp:{k}:{n} grp:{k} aft:{other} con:{k}:{n} rate:{k} tube:{k}"
        );
        assert!(parse_job_line(&line).is_ok());
        let crlfs = 4;
        assert!(line.len() + crlfs <= PUT_BATCH_LINE_ROOM as usize);
    }

    #[test]
    fn test_put_batch_bytes_limit() {
        assert_eq!(put_batch_bytes_limit(65535), MAX_PUT_BATCH_BYTES);
        assert_eq!(put_batch_bytes_limit(1 << 20), MAX_PUT_BATCH_BYTES);
        // A job size over the frame limit raises it to fit one such job.
        assert_eq!(
            put_batch_bytes_limit(64 << 20),
            (64 << 20) + PUT_BATCH_LINE_ROOM
        );
        assert_eq!(put_batch_bytes_limit(u32::MAX), u32::MAX);
    }

    #[test]
    fn test_response_inserted_batch_serialize() {
        let resp = Response::InsertedBatch(vec![
            Response::Inserted(41),
            Response::InsertedDup(7, "READY", None),
            Response::OutOfStorage,
        ]);
        assert_eq!(
            resp.serialize(),
            b"INSERTED_BATCH 3\r\nINSERTED 41\r\nINSERTED 7 READY\r\nOUT_OF_STORAGE\r\n"
        );
    }
}
