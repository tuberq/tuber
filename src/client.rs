use std::collections::HashMap;
use std::io;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader};

use crate::net;

/// A connection's halves, TCP or Unix.
type Reader = Box<dyn AsyncRead + Send + Sync + Unpin>;
type Writer = Box<dyn AsyncWrite + Send + Sync + Unpin>;

pub struct TuberClient {
    reader: BufReader<Reader>,
    writer: Writer,
}

pub enum ReserveResult {
    /// `fields` are what `reserve-meta` put after the byte count, by key:
    /// empty unless [`TuberClient::reserve_meta_on`] said it's on.
    Reserved {
        id: u64,
        body: Vec<u8>,
        fields: HashMap<String, String>,
    },
    TimedOut,
    Error(String),
}

/// The `max-put-batch` and `max-put-batch-bytes` a server reports.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PutBatchLimits {
    /// Most jobs in one batch.
    pub jobs: u32,
    /// Largest frame: every job line, body and CRLF.
    pub bytes: u32,
}

/// The answer to a `put-batch`.
#[derive(Debug, PartialEq, Eq)]
pub enum PutBatchReply {
    /// One reply per job tried, in order, each what `put` would have
    /// answered. Fewer than the jobs sent if one was refused: the refusal is
    /// the last, and the jobs after it weren't tried.
    Tried(Vec<String>),
    /// The whole batch was refused and nothing was put: the server's reply.
    Refused(String),
}

/// A put's tags, checked once: `idp:`, `grp:`, `aft:`, `con:` and `rate:`.
#[derive(Debug, Default)]
pub struct PutTags {
    suffix: String,
}

impl PutTags {
    /// Refuses a value that would break the line: empty, or holding
    /// whitespace or control bytes.
    pub fn new(
        idempotency_key: Option<&str>,
        group: Option<&str>,
        after_group: Option<&str>,
        concurrency_key: Option<&str>,
        rate_key: Option<&str>,
    ) -> io::Result<Self> {
        let mut suffix = String::new();
        for (tag, value) in [
            ("idp", idempotency_key),
            ("grp", group),
            ("aft", after_group),
            ("con", concurrency_key),
            ("rate", rate_key),
        ] {
            if let Some(value) = value {
                validate_token(&format!("{tag}: value"), value)?;
                suffix.push_str(&format!(" {tag}:{value}"));
            }
        }
        Ok(Self { suffix })
    }

    /// `<pri> <delay> <ttr> <bytes> [tags]`, without its CRLF.
    pub fn job_line(&self, pri: u32, delay: u32, ttr: u32, bytes: usize) -> String {
        format!("{pri} {delay} {ttr} {bytes}{}", self.suffix)
    }

    /// The length of a `put-batch` frame holding `bodies`.
    pub fn frame_len(&self, pri: u32, delay: u32, ttr: u32, bodies: &[&[u8]]) -> usize {
        bodies
            .iter()
            .map(|b| self.job_bytes(pri, delay, ttr, b.len()))
            .sum()
    }

    /// What one job of `body_len` adds to a `put-batch` frame: its line, its
    /// body, and both CRLFs.
    pub fn job_bytes(&self, pri: u32, delay: u32, ttr: u32, body_len: usize) -> usize {
        self.job_line(pri, delay, ttr, body_len).len() + body_len + 4
    }
}

/// The refusals tuber and beanstalkd answer commands with, each a whole line
/// (`docs/protocol.md`). A command's reply is one of its own or one of
/// these; anything else is a [`MalformedReply`].
const REFUSALS: [&str; 11] = [
    "BAD_FORMAT",
    "BAD_FORMAT CYCLE",
    "DRAINING",
    "EXPECTED_CRLF",
    "INTERNAL_ERROR",
    "JOB_TOO_BIG",
    "NOT_FOUND",
    "NOT_IGNORED",
    "OUT_OF_MEMORY",
    "OUT_OF_STORAGE",
    "UNKNOWN_COMMAND",
];

fn is_refusal(line: &str) -> bool {
    REFUSALS.contains(&line)
}

/// Digits only: `str::parse` would take a `+` in front too.
fn is_number(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit())
}

/// A put's reply, split on its spaces: `INSERTED <id>`; a duplicate's
/// `INSERTED <id> <STATE>`, with the priority it raised the job to after;
/// or beanstalkd's `BURIED <id>`, a job it put but couldn't queue.
fn is_put_reply(words: &[&str]) -> bool {
    let is_state = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_uppercase());
    match words {
        ["INSERTED", id] | ["BURIED", id] => is_number(id),
        ["INSERTED", id, state] => is_number(id) && is_state(state),
        ["INSERTED", id, state, pri] => is_number(id) && is_state(state) && is_number(pri),
        _ => false,
    }
}

/// `line` if it's a refusal, or a reply of `command`'s own, which `ok` is
/// given split on its spaces to say.
fn reply(command: &'static str, line: String, ok: fn(&[&str]) -> bool) -> io::Result<String> {
    if is_refusal(&line) || ok(&line.split(' ').collect::<Vec<_>>()) {
        return Ok(line);
    }
    Err(MalformedReply::error(command, line))
}

/// A reply the command doesn't have: a word none of its replies start with,
/// or something that isn't a number where its reply has one (`INSERTED
/// one`). What the command did isn't known, a put's job may or may not be
/// in, and nor is where the next reply starts, so the connection is done
/// with.
#[derive(Debug)]
pub struct MalformedReply {
    command: &'static str,
    line: String,
}

impl MalformedReply {
    fn error(command: &'static str, line: String) -> io::Error {
        io::Error::new(io::ErrorKind::InvalidData, Self { command, line })
    }

    pub fn is(e: &io::Error) -> bool {
        e.get_ref()
            .is_some_and(|inner| inner.is::<MalformedReply>())
    }
}

impl std::fmt::Display for MalformedReply {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} answered {:?}, which isn't one of its replies, so what it did isn't known",
            self.command, self.line
        )
    }
}

impl std::error::Error for MalformedReply {}

/// Reject a tube name, tag value or bury reason that would break the
/// line-based protocol. Whitespace or control bytes (notably CR/LF) let a
/// caller inject a second command or desync the stream, so they're refused
/// before anything is sent.
fn validate_token(kind: &str, s: &str) -> io::Result<()> {
    if s.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{kind} must not be empty"),
        ));
    }
    if s.bytes().any(|b| b <= b' ' || b == 0x7f) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{kind} contains whitespace or control characters: {s:?}"),
        ));
    }
    Ok(())
}

impl TuberClient {
    /// Connect to `addr`: `host:port`, `unix:<path>`, or
    /// `http://host[:port][/path]`, a server's `--http-port` or a proxy in
    /// front of one, where it asks to upgrade to tuber first.
    pub async fn connect(addr: &str) -> io::Result<Self> {
        if let Some(http) = net::http_addr(addr) {
            let http = http?;
            let (reader, writer) = http.connect().await?.into_split();
            let mut reader = BufReader::new(Box::new(reader) as Reader);
            let mut writer: Writer = Box::new(writer);
            let (host, path) = (&http.host, &http.path);
            let protocol = crate::http::TUBER_PROTOCOL;
            crate::http::request_upgrade(&mut reader, &mut writer, host, path, protocol).await?;
            return Ok(Self { reader, writer });
        }
        let (reader, writer): (Reader, Writer) = match net::unix_path(addr) {
            Some(path) => {
                let (reader, writer) = net::connect_unix(path).await?.into_split();
                (Box::new(reader), Box::new(writer))
            }
            None => {
                let (reader, writer) = net::connect_tcp(addr).await?.into_split();
                (Box::new(reader), Box::new(writer))
            }
        };
        Ok(Self {
            reader: BufReader::new(reader),
            writer,
        })
    }

    /// `USING <tube>`, or a refusal.
    pub async fn use_tube(&mut self, tube: &str) -> io::Result<String> {
        validate_token("tube name", tube)?;
        self.send_line(&format!("use {tube}")).await?;
        let line = self.read_line().await?;
        reply(
            "use",
            line,
            |w| matches!(w, ["USING", tube] if !tube.is_empty()),
        )
    }

    /// `WATCHING <count>`, or a refusal.
    pub async fn watch(&mut self, tube: &str) -> io::Result<String> {
        validate_token("tube name", tube)?;
        self.send_line(&format!("watch {tube}")).await?;
        let line = self.read_line().await?;
        reply(
            "watch",
            line,
            |w| matches!(w, ["WATCHING", n] if is_number(n)),
        )
    }

    /// `WATCHING <count>`, or a refusal: `NOT_IGNORED` for the last tube
    /// watched.
    pub async fn ignore(&mut self, tube: &str) -> io::Result<String> {
        validate_token("tube name", tube)?;
        self.send_line(&format!("ignore {tube}")).await?;
        let line = self.read_line().await?;
        reply(
            "ignore",
            line,
            |w| matches!(w, ["WATCHING", n] if is_number(n)),
        )
    }

    // One parameter per field of the wire command: `put <pri> <delay> <ttr>
    // <bytes>` plus four of tuber's optional tags ([`PutTags`] has them all).
    // Grouping them would only move the same list behind a struct the
    // protocol doesn't have.
    #[allow(clippy::too_many_arguments)]
    pub async fn put(
        &mut self,
        pri: u32,
        delay: u32,
        ttr: u32,
        body: &[u8],
        idempotency_key: Option<&str>,
        group: Option<&str>,
        after_group: Option<&str>,
        concurrency_key: Option<&str>,
    ) -> io::Result<String> {
        let tags = PutTags::new(idempotency_key, group, after_group, concurrency_key, None)?;
        self.put_tagged(pri, delay, ttr, body, &tags).await
    }

    /// [`TuberClient::put`] with its tags already checked. The reply is
    /// `INSERTED <id>`, a duplicate's `INSERTED <id> <STATE>`, beanstalkd's
    /// `BURIED <id>`, or a refusal; any other is a [`MalformedReply`].
    pub async fn put_tagged(
        &mut self,
        pri: u32,
        delay: u32,
        ttr: u32,
        body: &[u8],
        tags: &PutTags,
    ) -> io::Result<String> {
        let cmd = format!("put {}\r\n", tags.job_line(pri, delay, ttr, body.len()));
        self.writer.write_all(cmd.as_bytes()).await?;
        self.writer.write_all(body).await?;
        self.writer.write_all(b"\r\n").await?;
        self.writer.flush().await?;
        let line = self.read_line().await?;
        reply("put", line, is_put_reply)
    }

    /// The server's `put-batch` limits, from `stats`, or `None` if it has no
    /// `put-batch`: beanstalkd, or a tuber from before it. beanstalkd would
    /// answer the command `UNKNOWN_COMMAND` and then read the frame as
    /// commands, so ask before sending one.
    pub async fn put_batch_limits(&mut self) -> io::Result<Option<PutBatchLimits>> {
        let stats = self.stats().await?;
        let map = parse_yaml_map(&stats);
        let field = |name| map.get(name).and_then(|v| v.parse().ok());
        Ok(
            match (field("max-put-batch"), field("max-put-batch-bytes")) {
                (Some(jobs), Some(bytes)) => Some(PutBatchLimits { jobs, bytes }),
                _ => None,
            },
        )
    }

    /// `put-batch`: put each of `bodies` into the `use` tube with the same
    /// fields, in one command. Check [`TuberClient::put_batch_limits`] first,
    /// and keep the batch within them. A reply that isn't a refusal of the
    /// whole batch, or an answer for between one job and all of them, each a
    /// put's reply and only the last a refusal, is a [`MalformedReply`]:
    /// what went in isn't known, so the jobs mustn't be sent again.
    pub async fn put_batch(
        &mut self,
        pri: u32,
        delay: u32,
        ttr: u32,
        bodies: &[&[u8]],
        tags: &PutTags,
    ) -> io::Result<PutBatchReply> {
        let mut frame = Vec::with_capacity(tags.frame_len(pri, delay, ttr, bodies));
        for body in bodies {
            frame.extend_from_slice(tags.job_line(pri, delay, ttr, body.len()).as_bytes());
            frame.extend_from_slice(b"\r\n");
            frame.extend_from_slice(body);
            frame.extend_from_slice(b"\r\n");
        }
        let cmd = format!("put-batch {} {}\r\n", bodies.len(), frame.len());
        self.writer.write_all(cmd.as_bytes()).await?;
        self.writer.write_all(&frame).await?;
        self.writer.flush().await?;
        let line = self.read_line().await?;
        if is_refusal(&line) {
            return Ok(PutBatchReply::Refused(line));
        }
        let n = match line.strip_prefix("INSERTED_BATCH ") {
            Some(n) if is_number(n) => n.parse().unwrap_or(0),
            _ => 0,
        };
        if n == 0 || n > bodies.len() {
            return Err(MalformedReply::error("put-batch", line));
        }
        let mut replies = Vec::with_capacity(n);
        for i in 0..n {
            let line = self.read_line().await?;
            // The first refusal stops the batch, so it can only be the last.
            if i + 1 < n && is_refusal(&line) {
                return Err(MalformedReply::error("put-batch", line));
            }
            replies.push(reply("put-batch", line, is_put_reply)?);
        }
        // Fewer answers than jobs means one was refused, and is the last.
        let last = replies.last().map_or("", String::as_str);
        if n < bodies.len() && !is_refusal(last) {
            return Err(MalformedReply::error("put-batch", last.to_string()));
        }
        Ok(PutBatchReply::Tried(replies))
    }

    /// Asks for the job's stats on this connection's `RESERVED` lines:
    /// whether the server said they're on. Any other answer, an older
    /// tuber's `UNKNOWN_COMMAND` or beanstalkd's `BAD_FORMAT`, means they
    /// carry none.
    pub async fn reserve_meta_on(&mut self) -> io::Result<bool> {
        self.send_line("reserve-meta on").await?;
        Ok(self.read_line().await? == "RESERVE_META on")
    }

    /// `RESERVED`, `TIMED_OUT`, or `DEADLINE_SOON` or a refusal as
    /// [`ReserveResult::Error`]. Any other reply is a [`MalformedReply`].
    pub async fn reserve_with_timeout(&mut self, timeout: u32) -> io::Result<ReserveResult> {
        self.send_line(&format!("reserve-with-timeout {timeout}"))
            .await?;
        let line = self.read_line().await?;
        if line.starts_with("RESERVED ") {
            let parts: Vec<&str> = line.split(' ').collect();
            // `RESERVED <id> <bytes>`, and reserve-meta's fields after.
            if parts.len() < 3 || !is_number(parts[1]) || !is_number(parts[2]) {
                return Err(MalformedReply::error("reserve-with-timeout", line));
            }
            let id: u64 = parts[1]
                .parse()
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            let bytes: usize = parts[2]
                .parse()
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            // Each field at its first `=`, as the protocol docs say.
            let fields = parts[3..]
                .iter()
                .filter_map(|field| field.split_once('='))
                .map(|(key, value)| (key.to_string(), value.to_string()))
                .collect();
            let mut buf = vec![0u8; bytes + 2]; // +2 for trailing \r\n
            self.reader.read_exact(&mut buf).await?;
            buf.truncate(bytes);
            Ok(ReserveResult::Reserved {
                id,
                body: buf,
                fields,
            })
        } else if line == "TIMED_OUT" {
            Ok(ReserveResult::TimedOut)
        } else if line == "DEADLINE_SOON" || is_refusal(&line) {
            Ok(ReserveResult::Error(line))
        } else {
            Err(MalformedReply::error("reserve-with-timeout", line))
        }
    }

    pub async fn reserve_batch(&mut self, count: u32) -> io::Result<Vec<(u64, Vec<u8>)>> {
        self.send_line(&format!("reserve-batch {count}")).await?;
        let line = self.read_line().await?;
        let n: usize = line
            .strip_prefix("RESERVED_BATCH ")
            .ok_or_else(|| io::Error::other(line.clone()))?
            .trim()
            .parse()
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;

        let mut jobs = Vec::with_capacity(n);
        for _ in 0..n {
            let rline = self.read_line().await?;
            let parts: Vec<&str> = rline.split_whitespace().collect();
            if parts.len() != 3 || parts[0] != "RESERVED" {
                return Err(io::Error::other(format!("unexpected: {rline}")));
            }
            let id: u64 = parts[1]
                .parse()
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            let bytes: usize = parts[2]
                .parse()
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            let mut buf = vec![0u8; bytes + 2];
            self.reader.read_exact(&mut buf).await?;
            buf.truncate(bytes);
            jobs.push((id, buf));
        }
        Ok(jobs)
    }

    pub async fn delete_batch(&mut self, ids: &[u64]) -> io::Result<(u32, u32)> {
        let id_strs: Vec<String> = ids.iter().map(|id| id.to_string()).collect();
        self.send_line(&format!("delete-batch {}", id_strs.join(" ")))
            .await?;
        let line = self.read_line().await?;
        let parts: Vec<&str> = line.split_whitespace().collect();
        if parts.len() != 3 || parts[0] != "DELETED_BATCH" {
            return Err(io::Error::other(line));
        }
        let deleted: u32 = parts[1]
            .parse()
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        let not_found: u32 = parts[2]
            .parse()
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        Ok((deleted, not_found))
    }

    /// `DELETED`, or a refusal.
    pub async fn delete(&mut self, id: u64) -> io::Result<String> {
        self.send_line(&format!("delete {id}")).await?;
        let line = self.read_line().await?;
        reply("delete", line, |w| matches!(w, ["DELETED"]))
    }

    /// `BURIED`, or a refusal.
    pub async fn bury(&mut self, id: u64, pri: u32) -> io::Result<String> {
        self.send_line(&format!("bury {id} {pri}")).await?;
        let line = self.read_line().await?;
        reply("bury", line, |w| matches!(w, ["BURIED"]))
    }

    /// `bury`, saying why. A server that takes no reason, beanstalkd or an
    /// older tuber, refuses the line and leaves the job reserved, so it's
    /// buried without one.
    pub async fn bury_for(&mut self, id: u64, pri: u32, reason: &str) -> io::Result<String> {
        validate_token("bury reason", reason)?;
        self.send_line(&format!("bury {id} {pri} reason={reason}"))
            .await?;
        let line = self.read_line().await?;
        if line == "BAD_FORMAT" {
            return self.bury(id, pri).await;
        }
        reply("bury", line, |w| matches!(w, ["BURIED"]))
    }

    /// `RELEASED`, or a refusal. `BURIED` is one: beanstalkd couldn't queue
    /// the job, for want of memory above all, and buried it, so it runs again
    /// only once it's kicked.
    pub async fn release(&mut self, id: u64, pri: u32, delay: u32) -> io::Result<String> {
        self.send_line(&format!("release {id} {pri} {delay}"))
            .await?;
        let line = self.read_line().await?;
        reply("release", line, |w| matches!(w, ["RELEASED"] | ["BURIED"]))
    }

    /// `TOUCHED`, or a refusal.
    pub async fn touch(&mut self, id: u64) -> io::Result<String> {
        self.send_line(&format!("touch {id}")).await?;
        let line = self.read_line().await?;
        reply("touch", line, |w| matches!(w, ["TOUCHED"]))
    }

    /// Extend the TTR of every job this connection holds. Returns the count
    /// that were still held. Cheaper than one `touch` per job for a worker
    /// draining a `reserve-batch` window, and needs no id bookkeeping.
    pub async fn touch_all(&mut self) -> io::Result<u32> {
        self.send_line("touch-all").await?;
        let line = self.read_line().await?;
        let parts: Vec<&str> = line.split_whitespace().collect();
        if parts.len() != 2 || parts[0] != "TOUCHED_ALL" {
            return Err(io::Error::other(line));
        }
        parts[1]
            .parse()
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
    }

    pub async fn stats_job(&mut self, id: u64) -> io::Result<String> {
        self.send_line(&format!("stats-job {id}")).await?;
        self.read_ok_body().await
    }

    pub async fn stats(&mut self) -> io::Result<String> {
        self.send_line("stats").await?;
        self.read_ok_body().await
    }

    pub async fn stats_tube(&mut self, tube: &str) -> io::Result<String> {
        validate_token("tube name", tube)?;
        self.send_line(&format!("stats-tube {tube}")).await?;
        self.read_ok_body().await
    }

    /// `list-cons`: the `con:` keys with settings.
    pub async fn list_cons(&mut self) -> io::Result<Vec<String>> {
        self.send_line("list-cons").await?;
        Ok(parse_yaml_list(&self.read_ok_body().await?))
    }

    pub async fn stats_con(&mut self, key: &str) -> io::Result<String> {
        validate_token("con: key", key)?;
        self.send_line(&format!("stats-con {key}")).await?;
        self.read_ok_body().await
    }

    /// `list-rates`: the `rate:` keys with an interval.
    pub async fn list_rates(&mut self) -> io::Result<Vec<String>> {
        self.send_line("list-rates").await?;
        Ok(parse_yaml_list(&self.read_ok_body().await?))
    }

    pub async fn stats_rate(&mut self, key: &str) -> io::Result<String> {
        validate_token("rate: key", key)?;
        self.send_line(&format!("stats-rate {key}")).await?;
        self.read_ok_body().await
    }

    pub async fn list_tubes(&mut self) -> io::Result<String> {
        self.send_line("list-tubes").await?;
        self.read_ok_body().await
    }

    /// `list-schedules [<owner>]`, as (owner, name) pairs.
    pub async fn list_schedules(&mut self, owner: Option<&str>) -> io::Result<Vec<(String, String)>> {
        match owner {
            Some(owner) => {
                validate_token("owner", owner)?;
                self.send_line(&format!("list-schedules {owner}")).await?;
            }
            None => self.send_line("list-schedules").await?,
        }
        let body = self.read_ok_body().await?;
        Ok(parse_yaml_list(&body)
            .iter()
            .filter_map(|l| l.split_once(' '))
            .map(|(owner, name)| (owner.to_string(), name.to_string()))
            .collect())
    }

    pub async fn stats_schedule(&mut self, owner: &str, name: &str) -> io::Result<String> {
        validate_token("owner", owner)?;
        validate_token("schedule name", name)?;
        self.send_line(&format!("stats-schedule {owner} {name}")).await?;
        self.read_ok_body().await
    }

    /// Read an `OK <bytes>\r\n<body>\r\n` response and return the body.
    async fn read_ok_body(&mut self) -> io::Result<String> {
        let line = self.read_line().await?;
        if !line.starts_with("OK ") {
            return Err(io::Error::other(line));
        }
        let bytes: usize = line[3..]
            .trim()
            .parse()
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        let mut buf = vec![0u8; bytes + 2]; // +2 for trailing \r\n
        self.reader.read_exact(&mut buf).await?;
        buf.truncate(bytes);
        String::from_utf8(buf).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
    }

    async fn send_line(&mut self, line: &str) -> io::Result<()> {
        self.writer
            .write_all(format!("{line}\r\n").as_bytes())
            .await?;
        self.writer.flush().await
    }

    async fn read_line(&mut self) -> io::Result<String> {
        let mut line = String::new();
        self.reader.read_line(&mut line).await?;
        if line.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "connection closed",
            ));
        }
        let line = line.trim_end();
        // The HTTP port answers a command with a 400, then closes. Said so,
        // as it's the address that's wrong: trying again won't help.
        if line.starts_with("HTTP/1.") {
            let answer = AnsweredInHttp(line.to_string());
            return Err(io::Error::new(io::ErrorKind::InvalidInput, answer));
        }
        Ok(line.to_string())
    }
}

/// The error inside the `io::Error` a command gets when the server answers
/// in HTTP: the address is tuber's HTTP port, given as a plain one. Its own
/// type, so `tuber work` can stop on it and on nothing else a session meets.
#[derive(Debug)]
pub struct AnsweredInHttp(String);

impl AnsweredInHttp {
    pub fn is(e: &io::Error) -> bool {
        e.get_ref()
            .is_some_and(|inner| inner.is::<AnsweredInHttp>())
    }
}

impl std::fmt::Display for AnsweredInHttp {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let wrong_port = "that's tuber's HTTP port, so give it as http://host:port";
        write!(f, "answered {:?}: {wrong_port}", self.0)
    }
}

impl std::error::Error for AnsweredInHttp {}

/// Parse the `key: value` lines of a stats reply into a map, values
/// unquoted. Split on ": ", since values hold colons (times, `con:1`).
pub fn parse_yaml_map(yaml: &str) -> HashMap<&str, &str> {
    let mut map = HashMap::new();
    for line in yaml.lines() {
        if line.starts_with("---") {
            continue;
        }
        if let Some((key, val)) = line.split_once(": ") {
            map.insert(key.trim(), val.trim().trim_matches('"'));
        }
    }
    map
}

/// Parse the `- item` lines of a list reply.
pub fn parse_yaml_list(yaml: &str) -> Vec<String> {
    yaml.lines()
        .filter_map(|line| line.strip_prefix("- ").map(|s| s.trim().to_string()))
        .collect()
}

/// Env vars that name the server for the client subcommands, most preferred
/// first. `TUBER_URL` is what the Ruby gem reads, `TUBER_ADDR` what
/// tuber-cli/tuber-tui read before they adopted `TUBER_URL`, and
/// `BEANSTALKD_URL` the beanstalkd convention. Despite the names, each holds a
/// bare `[host][:port]` or `unix:<path>`, or else an `http://` URL.
pub const ADDR_ENV_VARS: [&str; 3] = ["TUBER_URL", "TUBER_ADDR", "BEANSTALKD_URL"];

/// The address a client subcommand dials: `flag` if given, else the first
/// non-empty var in [`ADDR_ENV_VARS`] (looked up through `env`), else
/// `localhost:11300`. Accepts `host:port`, `host` (port 11300), or `:port`
/// (localhost), as tuber-cli does, or `unix:<path>` or `http://...`.
pub fn resolve_addr(flag: Option<&str>, env: impl Fn(&str) -> Option<String>) -> String {
    let given = flag.map(str::to_string).or_else(|| {
        ADDR_ENV_VARS
            .iter()
            .find_map(|var| env(var).filter(|v| !v.trim().is_empty()))
    });
    let given = given.as_deref().unwrap_or("").trim();
    if given.is_empty() {
        "localhost:11300".to_string()
    } else if let Some(port) = given.strip_prefix(':') {
        format!("localhost:{port}")
    } else if given.contains(':') {
        // `host:port`, `unix:<path>` or `http://...`.
        given.to_string()
    } else {
        format!("{given}:11300")
    }
}

#[cfg(test)]
mod tests {
    use super::{
        MalformedReply, PutBatchReply, PutTags, TuberClient, is_put_reply, resolve_addr,
        validate_token,
    };
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};

    /// A server on a free port that answers each command with the next of
    /// `replies`, having read the command's body or frame, and hands back the
    /// lines it was sent.
    async fn answering(replies: &[&'static str]) -> (String, tokio::task::JoinHandle<Vec<String>>) {
        let replies = replies.to_vec();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let server = tokio::spawn(async move {
            let (mut conn, _) = listener.accept().await.unwrap();
            let (reader, mut writer) = conn.split();
            let mut reader = BufReader::new(reader);
            let mut seen = Vec::new();
            for reply in replies {
                let mut line = String::new();
                if reader.read_line(&mut line).await.unwrap() == 0 {
                    break;
                }
                let line = line.trim_end().to_string();
                let words: Vec<&str> = line.split(' ').collect();
                let body = match words[0] {
                    "put" => words[4].parse::<usize>().unwrap() + 2,
                    "put-batch" => words[2].parse().unwrap(),
                    _ => 0,
                };
                let mut skip = vec![0; body];
                reader.read_exact(&mut skip).await.unwrap();
                seen.push(line);
                writer.write_all(reply.as_bytes()).await.unwrap();
            }
            seen
        });
        (addr, server)
    }

    #[test]
    fn a_put_reply_is_inserted_buried_or_a_duplicate() {
        for reply in [
            "INSERTED 1",
            "INSERTED 50 READY",
            "INSERTED 50 KICKED 10",
            "BURIED 7",
        ] {
            assert!(
                is_put_reply(&reply.split(' ').collect::<Vec<_>>()),
                "{reply}"
            );
        }
        for reply in [
            "INSERTED one",
            "INSERTED",
            "INSERTED +1",
            "INSERTED 1 ready",
            "INSERTED 1 READY high",
            "INSERTED 1 READY 10 more",
            "INSERTED  1",
            "BURIED",
            "STORED 1",
            "USING default",
        ] {
            assert!(
                !is_put_reply(&reply.split(' ').collect::<Vec<_>>()),
                "{reply}"
            );
        }
    }

    /// `INSERTED one` was taken for a put done, and `STORED 1` for a refusal:
    /// both are replies a put doesn't have.
    #[tokio::test]
    async fn a_reply_a_command_does_not_have_is_malformed() {
        let (addr, server) = answering(&["INSERTED one\r\n"]).await;
        let mut client = TuberClient::connect(&addr).await.unwrap();
        let e = client
            .put(0, 0, 60, b"hi", None, None, None, None)
            .await
            .unwrap_err();
        assert!(MalformedReply::is(&e), "{e}");
        assert_eq!(
            e.to_string(),
            "put answered \"INSERTED one\", which isn't one of its replies, so what it did isn't known"
        );
        server.await.unwrap();

        let (addr, server) = answering(&["STORED 1\r\n"]).await;
        let mut client = TuberClient::connect(&addr).await.unwrap();
        let e = client
            .put(0, 0, 60, b"hi", None, None, None, None)
            .await
            .unwrap_err();
        assert!(MalformedReply::is(&e), "{e}");
        server.await.unwrap();

        let (addr, server) = answering(&["WATCHING two\r\n"]).await;
        let mut client = TuberClient::connect(&addr).await.unwrap();
        assert!(MalformedReply::is(&client.watch("jobs").await.unwrap_err()));
        server.await.unwrap();

        let (addr, server) = answering(&["RESERVED 7 x\r\n"]).await;
        let mut client = TuberClient::connect(&addr).await.unwrap();
        let e = client.reserve_with_timeout(0).await.err().unwrap();
        assert!(MalformedReply::is(&e), "{e}");
        server.await.unwrap();
    }

    /// Another command's reply is what a client a reply behind reads: a
    /// delete's `TOUCHED` was taken for the job's having been lost.
    #[tokio::test]
    async fn a_worker_command_answered_for_another_is_malformed() {
        for (command, answer) in [
            ("delete", "TOUCHED\r\n"),
            ("delete", "DELETED 7\r\n"),
            ("bury", "RELEASED\r\n"),
            ("bury_for", "RELEASED\r\n"),
            ("release", "DELETED\r\n"),
            ("touch", "TIMED_OUT\r\n"),
        ] {
            let (addr, server) = answering(&[answer]).await;
            let mut client = TuberClient::connect(&addr).await.unwrap();
            let e = match command {
                "delete" => client.delete(7).await,
                "bury" => client.bury(7, 0).await,
                "bury_for" => client.bury_for(7, 0, "exit-1").await,
                "release" => client.release(7, 0, 0).await,
                _ => client.touch(7).await,
            }
            .unwrap_err();
            assert!(MalformedReply::is(&e), "{command} {answer:?}: {e}");
            server.await.unwrap();
        }
    }

    #[tokio::test]
    async fn a_worker_commands_own_replies_are_handed_back() {
        let replies = [
            "DELETED\r\n",
            "BURIED\r\n",
            "RELEASED\r\n",
            "BURIED\r\n",
            "TOUCHED\r\n",
            "NOT_FOUND\r\n",
        ];
        let (addr, server) = answering(&replies).await;
        let mut client = TuberClient::connect(&addr).await.unwrap();
        assert_eq!(client.delete(7).await.unwrap(), "DELETED");
        assert_eq!(client.bury_for(7, 0, "exit-1").await.unwrap(), "BURIED");
        assert_eq!(client.release(7, 0, 0).await.unwrap(), "RELEASED");
        assert_eq!(client.release(7, 0, 0).await.unwrap(), "BURIED");
        assert_eq!(client.touch(7).await.unwrap(), "TOUCHED");
        assert_eq!(client.delete(7).await.unwrap(), "NOT_FOUND");
        server.await.unwrap();
    }

    /// The next command is the first the server sees.
    #[tokio::test]
    async fn a_bury_reason_that_would_break_the_line_is_not_sent() {
        let (addr, server) = answering(&["BURIED\r\n"]).await;
        let mut client = TuberClient::connect(&addr).await.unwrap();
        for reason in ["exit-1\r\nflush-tube default", "exit 1", ""] {
            let e = client.bury_for(7, 0, reason).await.unwrap_err();
            assert_eq!(e.kind(), std::io::ErrorKind::InvalidInput, "{reason:?}");
        }
        client.bury(7, 0).await.unwrap();
        assert_eq!(server.await.unwrap(), ["bury 7 0"]);
    }

    /// A refusal is a reply, which the caller reads.
    #[tokio::test]
    async fn a_refusal_is_handed_back() {
        let (addr, server) =
            answering(&["JOB_TOO_BIG\r\n", "BAD_FORMAT CYCLE\r\n", "NOT_IGNORED\r\n"]).await;
        let mut client = TuberClient::connect(&addr).await.unwrap();
        for refusal in ["JOB_TOO_BIG", "BAD_FORMAT CYCLE"] {
            let put = client.put(0, 0, 60, b"hi", None, None, None, None).await;
            assert_eq!(put.unwrap(), refusal);
        }
        assert_eq!(client.ignore("default").await.unwrap(), "NOT_IGNORED");
        server.await.unwrap();
    }

    /// A put-batch's answer that can't be read isn't a refusal of the whole
    /// batch, which `tuber put` would send again a job at a time: the batch
    /// may have gone in.
    #[tokio::test]
    async fn a_put_batch_answer_that_cant_be_read_is_not_a_refusal() {
        let tags = PutTags::default();
        let bodies: [&[u8]; 2] = [b"a", b"b"];
        for answer in [
            "WHAT 2\r\n",
            "INSERTED_BATCH two\r\n",
            "INSERTED_BATCH 0\r\n",
            "INSERTED_BATCH 3\r\nINSERTED 1\r\nINSERTED 2\r\nINSERTED 3\r\n",
            "INSERTED_BATCH 2\r\nDRAINING\r\nINSERTED 2\r\n",
            "INSERTED_BATCH 2\r\nINSERTED 1\r\nUSING x\r\n",
            "INSERTED_BATCH 1\r\nINSERTED 1\r\n",
        ] {
            let (addr, server) = answering(&[answer]).await;
            let mut client = TuberClient::connect(&addr).await.unwrap();
            let e = client
                .put_batch(0, 0, 60, &bodies, &tags)
                .await
                .unwrap_err();
            assert!(MalformedReply::is(&e), "{answer:?}: {e}");
            server.await.unwrap();
        }

        let (addr, server) = answering(&[
            "JOB_TOO_BIG\r\n",
            "INSERTED_BATCH 2\r\nINSERTED 1\r\nOUT_OF_MEMORY\r\n",
            "INSERTED_BATCH 2\r\nINSERTED 1\r\nINSERTED 9 READY\r\n",
        ])
        .await;
        let mut client = TuberClient::connect(&addr).await.unwrap();
        for want in [
            PutBatchReply::Refused("JOB_TOO_BIG".into()),
            PutBatchReply::Tried(vec!["INSERTED 1".into(), "OUT_OF_MEMORY".into()]),
            PutBatchReply::Tried(vec!["INSERTED 1".into(), "INSERTED 9 READY".into()]),
        ] {
            let got = client.put_batch(0, 0, 60, &bodies, &tags).await.unwrap();
            assert_eq!(got, want);
        }
        server.await.unwrap();
    }

    #[tokio::test]
    async fn bury_for_does_without_a_reason_on_an_older_server() {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let server = tokio::spawn(async move {
            let (mut conn, _) = listener.accept().await.unwrap();
            let (reader, mut writer) = conn.split();
            let mut lines = BufReader::new(reader).lines();
            let mut seen = Vec::new();
            for reply in ["BAD_FORMAT\r\n", "BURIED\r\n"] {
                seen.push(lines.next_line().await.unwrap().unwrap());
                writer.write_all(reply.as_bytes()).await.unwrap();
            }
            seen
        });
        let mut client = TuberClient::connect(&addr).await.unwrap();
        let resp = client.bury_for(7, 0, "exit-1").await.unwrap();
        assert_eq!(resp.trim(), "BURIED");
        assert_eq!(
            server.await.unwrap(),
            ["bury 7 0 reason=exit-1", "bury 7 0"]
        );
    }

    fn env<'a>(vars: &'a [(&'a str, &'a str)]) -> impl Fn(&str) -> Option<String> + 'a {
        move |k| {
            vars.iter()
                .find(|(n, _)| *n == k)
                .map(|(_, v)| v.to_string())
        }
    }

    #[test]
    fn resolve_addr_accepts_the_tuber_cli_forms() {
        let none = env(&[]);
        assert_eq!(resolve_addr(None, &none), "localhost:11300");
        assert_eq!(
            resolve_addr(Some("q.internal:1234"), &none),
            "q.internal:1234"
        );
        assert_eq!(resolve_addr(Some("q.internal"), &none), "q.internal:11300");
        assert_eq!(resolve_addr(Some(":1234"), &none), "localhost:1234");
    }

    #[test]
    fn resolve_addr_leaves_a_unix_socket_as_it_is() {
        let none = env(&[]);
        for addr in ["unix:/run/tuber.sock", "unix:tmp/tuber.sock", "unix:a:1"] {
            assert_eq!(resolve_addr(Some(addr), &none), addr);
        }
        let url = env(&[("TUBER_URL", "unix:tmp/tuber.sock")]);
        assert_eq!(resolve_addr(None, &url), "unix:tmp/tuber.sock");
    }

    #[test]
    fn resolve_addr_leaves_an_http_url_as_it_is() {
        let none = env(&[]);
        for addr in ["http://q.example.com", "http://q:11301/tuber"] {
            assert_eq!(resolve_addr(Some(addr), &none), addr);
        }
    }

    #[test]
    fn resolve_addr_prefers_flag_then_env_in_order() {
        let all = env(&[
            ("TUBER_URL", "url:1"),
            ("TUBER_ADDR", "addr:2"),
            ("BEANSTALKD_URL", "bs:3"),
        ]);
        assert_eq!(resolve_addr(Some("flag:0"), &all), "flag:0");
        assert_eq!(resolve_addr(None, &all), "url:1");
        let no_url = env(&[("TUBER_ADDR", "addr:2"), ("BEANSTALKD_URL", "bs:3")]);
        assert_eq!(resolve_addr(None, &no_url), "addr:2");
        let blank_url = env(&[("TUBER_URL", "  "), ("BEANSTALKD_URL", "bs")]);
        assert_eq!(resolve_addr(None, &blank_url), "bs:11300");
    }

    #[test]
    fn validate_token_accepts_plain_and_colon_forms() {
        assert!(validate_token("tube name", "orders").is_ok());
        // con:/idp: values legitimately carry a colon (key:N).
        assert!(validate_token("con: value", "api:5").is_ok());
    }

    #[test]
    fn validate_token_rejects_injection_and_empty() {
        assert!(validate_token("tube name", "").is_err());
        assert!(validate_token("tube name", "a b").is_err());
        assert!(validate_token("tube name", "a\r\nDELETE 1").is_err());
        assert!(validate_token("tube name", "a\tb").is_err());
        assert!(validate_token("tube name", "a\n").is_err());
    }
}
