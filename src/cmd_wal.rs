//! CLI `wal` command: `tuber wal dump`, each record of WAL segments as text
//! or JSON lines ([#100](https://github.com/tuberq/tuber/issues/100)).
//!
//! It reads any segment: a live WAL's, or a `.corrupt` copy a start kept
//! when it cut one at damage, which nothing else reads. It decodes each
//! record as replay does (`wal::read_record`), and goes on past damage to
//! the next record that reads (`wal::scan::Scan`), marking those after it as
//! recovered: replay cut the segment before them, so a lost put's job is
//! gone, and a lost delete's job came back.
//!
//! It only reads, so it can run on a running server's WAL without taking
//! `lock`. The newest segment can end in a record the server is still
//! writing, which is shown as unfinished, not as damage, or in zeros a
//! strict-mode server hasn't used, shown as unused.
//!
//! A session's ID is left out, as `stats` and the log leave it out:
//! whoever has it can take the jobs reserved in it. A record says only that
//! it has one.

use std::fs;
use std::io::{self, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

use clap::{Args, Subcommand};
use jiff::Timestamp;

use crate::body_store::KeptFile;
use crate::job::{BodyId, BodyRef, HeldUntil, JobState};
use crate::wal::scan::{self, Header, Scan, Scanned};
use crate::wal::{
    StateChange, StateChangeReason, StoredSetting, WAL_VERSION_MAX, WAL_VERSION_MIN, WalError,
    WalRecord,
};

/// Exit status: every record read.
pub const CLEAN: i32 = 0;
/// Exit status: damage found, records that don't read or a bad header,
/// and every segment was read past it.
pub const DAMAGED: i32 = 1;
/// Exit status: a segment couldn't be read: a file that won't open, a newer
/// tuber's, or one whose header and first record no version reads. A usage
/// error too, as clap exits.
pub const UNREADABLE: i32 = 2;

#[derive(Args, Debug)]
pub struct WalArgs {
    #[command(subcommand)]
    pub command: WalCommand,
}

#[derive(Subcommand, Debug)]
pub enum WalCommand {
    /// Print each record of WAL segments, a `.corrupt` copy's too, going on
    /// past damage. Only reads, so it can run on a running server's WAL.
    /// Exits 0 if every record reads, 1 if it found damage, 2 if a segment
    /// couldn't be read.
    Dump(DumpArgs),
}

#[derive(Args, Debug)]
pub struct DumpArgs {
    /// Segment files: binlog.NNNNNN, or a .corrupt copy of one
    #[arg(required = true)]
    pub segments: Vec<PathBuf>,

    /// A JSON object a line, in place of text
    #[arg(long)]
    pub json: bool,

    /// Read the records in this WAL version whatever the header says, for a
    /// segment whose header is bad. Without it, such a segment is read in
    /// the newest version its first readable record reads in.
    #[arg(
        long,
        value_parser = clap::value_parser!(u32).range(WAL_VERSION_MIN as i64..=WAL_VERSION_MAX as i64)
    )]
    pub wal_version: Option<u32>,
}

/// Run the command and return the exit status.
pub fn run(args: WalArgs) -> i32 {
    let WalCommand::Dump(args) = args.command;
    let mut out = Out {
        w: BufWriter::new(io::stdout().lock()),
        json: args.json,
    };
    let status = dump(&args, &mut out).and_then(|status| {
        out.w.flush()?;
        Ok(status)
    });
    match status {
        Ok(status) => status,
        // The reader went away: the output ends, and that's all.
        Err(Stop::Closed(status)) => status,
        Err(Stop::Failed(e)) => {
            crate::errln!("tuber wal dump: writing the output: {e}");
            UNREADABLE
        }
    }
}

/// Why the output stopped.
enum Stop {
    /// Its reader went away, with the status so far.
    Closed(i32),
    Failed(io::Error),
}

impl From<io::Error> for Stop {
    fn from(e: io::Error) -> Self {
        Stop::Failed(e)
    }
}

/// Dump each segment in turn. The status is the worst of theirs.
fn dump<W: Write>(args: &DumpArgs, out: &mut Out<W>) -> Result<i32, Stop> {
    let mut status = CLEAN;
    for path in &args.segments {
        let found = dump_segment(path, args.wal_version, out).map_err(|e| match e.kind() {
            io::ErrorKind::BrokenPipe => Stop::Closed(status),
            _ => Stop::Failed(e),
        })?;
        status = status.max(found);
    }
    Ok(status)
}

/// Dump one segment, and return its status. An error is one writing the
/// output; one reading the segment is reported and is its status.
fn dump_segment<W: Write>(
    path: &Path,
    wal_version: Option<u32>,
    out: &mut Out<W>,
) -> io::Result<i32> {
    let file = path.display().to_string();
    let data = match fs::read(path) {
        Ok(data) => data,
        Err(e) => {
            crate::errln!("tuber wal dump: {file}: {e}");
            return Ok(UNREADABLE);
        }
    };
    let bytes = data.len() as u64;
    let mut status = CLEAN;
    let mut fields = vec![("bytes", Value::Num(bytes))];
    let mut prose = format!("{bytes} bytes");
    let version = match scan::header(&data) {
        Header::Short => {
            prose += ", shorter than a WAL header";
            out.note(&file, "segment", &prose, &fields)?;
            out.line(&file, 0, "unfinished", &[("bytes", Value::Num(bytes))])?;
            let end = Totals {
                unfinished: bytes,
                ..Totals::default()
            };
            out.note(&file, "end", &end.prose(), &end.fields())?;
            return Ok(CLEAN);
        }
        Header::Good {
            version,
            generation,
        } => {
            prose += &format!(", WAL v{version}, generation {generation}");
            fields.push(("version", Value::Num(version.into())));
            fields.push(("generation", Value::Num(generation.into())));
            version
        }
        Header::Newer { version } => {
            prose += &format!(
                ", WAL v{version}, written by a newer tuber: this one reads \
                 v{WAL_VERSION_MIN} to v{WAL_VERSION_MAX}"
            );
            fields.push(("version", Value::Num(version.into())));
            if wal_version.is_none() {
                fields.push(("error", Value::Text("newer-version".into())));
                out.note(&file, "segment", &prose, &fields)?;
                return Ok(UNREADABLE);
            }
            version
        }
        Header::Bad(e) => {
            status = DAMAGED;
            let error = header_error(&e);
            prose += &format!(", bad header ({error})");
            fields.push(("error", Value::Text(error.into())));
            match wal_version.or_else(|| scan::guess_version(&data)) {
                Some(version) if wal_version.is_none() => {
                    prose += &format!(
                        ", read as v{version}, the newest its first readable record reads in"
                    );
                    fields.push(("read-as", Value::Num(version.into())));
                    version
                }
                Some(version) => version,
                None => {
                    prose += ", and no version reads a record near its start: name one with --wal-version";
                    out.note(&file, "segment", &prose, &fields)?;
                    return Ok(UNREADABLE);
                }
            }
        }
    };
    if let Some(forced) = wal_version {
        prose += &format!(", read as v{forced} (--wal-version)");
        fields.push(("read-as", Value::Num(forced.into())));
    }
    let version = wal_version.unwrap_or(version);
    let kept = kept_bodies(path, &mut prose, &mut fields);
    out.note(&file, "segment", &prose, &fields)?;

    let mut totals = Totals::default();
    for found in Scan::new(&data, version) {
        match found {
            Scanned::Record {
                at,
                record,
                written_state,
                recovered,
            } => {
                totals.records += 1;
                let body = match &record {
                    WalRecord::FullJob(job) => match job.body {
                        BodyRef::External(id, crc) => Some((id, crc)),
                        _ => None,
                    },
                    _ => None,
                };
                let (kind, mut fields) = record_fields(record, written_state);
                if let (Some((id, crc)), Some(kept)) = (body, &kept) {
                    kept_body(&mut fields, kept, id, crc);
                }
                if recovered {
                    totals.recovered += 1;
                    fields.push(("recovered", Value::Flag));
                }
                out.line(&file, at, kind, &fields)?;
            }
            Scanned::Damaged { at, len, error } => {
                status = DAMAGED;
                totals.damaged += 1;
                totals.damaged_bytes += len as u64;
                let mut fields = vec![
                    ("bytes", Value::Num(len as u64)),
                    ("error", Value::Text(record_error(&error).into())),
                ];
                if let WalError::UnknownRecordType(t) = error {
                    fields.push(("record-type", Value::Num(t.into())));
                }
                out.line(&file, at, "damaged", &fields)?;
            }
            Scanned::Unfinished { at, len } => {
                totals.unfinished += len as u64;
                out.line(
                    &file,
                    at,
                    "unfinished",
                    &[("bytes", Value::Num(len as u64))],
                )?;
            }
            Scanned::Unused { at, len } => {
                totals.unused += len as u64;
                out.line(&file, at, "unused", &[("bytes", Value::Num(len as u64))])?;
            }
        }
    }
    out.note(&file, "end", &totals.prose(), &totals.fields())?;
    Ok(status)
}

/// The bodies a start kept beside a `.corrupt` copy it made of `path`
/// (`wal::kept_bodies_path`), if there are any: `path`'s name and
/// `.bodies`. Said in the segment's first line.
fn kept_bodies(path: &Path, prose: &mut String, fields: &mut Vec<Field>) -> Option<KeptFile> {
    let mut name = path.as_os_str().to_os_string();
    name.push(".bodies");
    let kept_path = PathBuf::from(name);
    match KeptFile::open(&kept_path) {
        Ok(kept) => {
            let n = kept.len() as u64;
            let bodies = if n == 1 { "body" } else { "bodies" };
            *prose += &format!(", with {n} kept {bodies} in {}", kept_path.display());
            fields.push(("kept-bodies", Value::Num(n)));
            if let Some(at) = kept.damaged_at() {
                *prose += &format!(" (whose records from byte {at} on don't read)");
                fields.push(("kept-bodies-damaged-at", Value::Num(at)));
            }
            Some(kept)
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => None,
        Err(e) => {
            *prose += &format!(", and {} doesn't read ({e})", kept_path.display());
            fields.push(("kept-bodies-error", Value::Text(e.to_string())));
            None
        }
    }
}

/// A job's body from the kept bodies, after its id and in place of its
/// CRC, which it was checked against. One the file has that doesn't match
/// is `kept-body-error`.
fn kept_body(fields: &mut Vec<Field>, kept: &KeptFile, id: BodyId, wal_crc: Option<u32>) {
    let field = match kept.read(id, wal_crc) {
        Ok(None) => return,
        Ok(Some(body)) => {
            fields.retain(|(key, _)| *key != "body-crc");
            ("body", Value::Bytes(body))
        }
        Err(e) if e.kind() == io::ErrorKind::InvalidData => ("kept-body-error", text("bad-crc")),
        Err(e) => ("kept-body-error", text(e.to_string())),
    };
    let at = fields
        .iter()
        .rposition(|(key, _)| key.starts_with("body-"))
        .map_or(fields.len(), |i| i + 1);
    fields.insert(at, field);
}

/// What a segment held, for its last line.
#[derive(Default)]
struct Totals {
    records: u64,
    recovered: u64,
    damaged: u64,
    damaged_bytes: u64,
    unfinished: u64,
    unused: u64,
}

impl Totals {
    fn prose(&self) -> String {
        let mut s = count(self.records, "record");
        if self.damaged > 0 {
            s += &format!(
                ", {} of them recovered past {} ({} in all)",
                self.recovered,
                count(self.damaged, "damaged span"),
                count(self.damaged_bytes, "byte"),
            );
        }
        if self.unfinished > 0 {
            s += &format!(
                ", then an unfinished record ({})",
                count(self.unfinished, "byte")
            );
        }
        if self.unused > 0 {
            s += &format!(", then {} not used yet", count(self.unused, "byte"));
        }
        s
    }

    fn fields(&self) -> Vec<Field> {
        vec![
            ("records", Value::Num(self.records)),
            ("recovered", Value::Num(self.recovered)),
            ("damaged", Value::Num(self.damaged)),
            ("damaged-bytes", Value::Num(self.damaged_bytes)),
            ("unfinished-bytes", Value::Num(self.unfinished)),
            ("unused-bytes", Value::Num(self.unused)),
        ]
    }
}

/// `n` of `what`, plural unless it's 1.
fn count(n: u64, what: &str) -> String {
    match n {
        1 => format!("1 {what}"),
        n => format!("{n} {what}s"),
    }
}

/// Why a header is bad, as a word.
fn header_error(e: &WalError) -> &'static str {
    match e {
        WalError::BadMagic => "bad-magic",
        WalError::BadVersion(_) => "bad-version",
        _ => "bad-header",
    }
}

/// Why a record doesn't read, as a word.
fn record_error(e: &WalError) -> &'static str {
    match e {
        WalError::BadCrc => "bad-crc",
        // With a record after it: the length is damaged.
        WalError::Truncated => "length-past-end",
        WalError::InvalidData => "invalid-data",
        WalError::UnknownRecordType(_) => "unknown-type",
        _ => "unreadable",
    }
}

// --- Records as fields ---

type Field = (&'static str, Value);

/// A field's value. Text and JSON show each kind their own way.
enum Value {
    Num(u64),
    Text(String),
    Time(Timestamp),
    /// Text as Rust shows a `Duration` (`120s`, `1.5s`, `250ms`); JSON in
    /// seconds.
    Secs(Duration),
    /// Text in hex; JSON a number.
    Crc(u32),
    /// A word that's there or not: in JSON, `true`.
    Flag,
    List(Vec<String>),
    /// A body: text if it's UTF-8, else hex, under the key with `-hex`.
    Bytes(Vec<u8>),
    /// A schedule set's entries: in text, a line each after the record's.
    Entries(Vec<Vec<Field>>),
}

/// A time in seconds since the epoch, or the number if no time is that far.
fn secs(secs: u64) -> Value {
    i64::try_from(secs)
        .ok()
        .and_then(|s| Timestamp::from_second(s).ok())
        .map_or(Value::Num(secs), Value::Time)
}

/// A time in nanoseconds since the epoch, or the number.
fn nanos(nanos: u64) -> Value {
    Timestamp::from_nanosecond(nanos.into()).map_or(Value::Num(nanos), Value::Time)
}

fn text(s: impl Into<String>) -> Value {
    Value::Text(s.into())
}

fn reason_name(reason: StateChangeReason) -> &'static str {
    match reason {
        StateChangeReason::None => "none",
        StateChangeReason::Reserve => "reserve",
        StateChangeReason::Release => "release",
        StateChangeReason::Bury => "bury",
        StateChangeReason::Kick => "kick",
        StateChangeReason::Timeout => "timeout",
        StateChangeReason::Disconnect => "disconnect",
    }
}

/// A record's type, as `docs/wal-format.md` names it, and its fields, under
/// `stats-job`'s names where it has them. What's 0 or missing is left out,
/// except a job's priority, TTR and creation time.
fn record_fields(record: WalRecord, written_state: Option<JobState>) -> (&'static str, Vec<Field>) {
    let mut f: Vec<Field> = Vec::new();
    let kind = match record {
        WalRecord::FullJob(job) => {
            let state = written_state.unwrap_or(job.state);
            f.push(("id", Value::Num(job.id)));
            f.push(("tube", text(&*job.tube_name)));
            f.push(("state", text(state.as_str())));
            f.push(("pri", Value::Num(job.priority.into())));
            if !job.delay.is_zero() {
                f.push(("delay", Value::Secs(job.delay)));
            }
            f.push(("ttr", Value::Secs(job.ttr)));
            f.push(("created", secs(job.created_at_epoch)));
            match &job.body {
                BodyRef::External(id, crc) => {
                    f.push(("body-id", Value::Num(id.0)));
                    if let Some(crc) = crc {
                        f.push(("body-crc", Value::Crc(*crc)));
                    }
                }
                inline => f.push((
                    "body",
                    Value::Bytes(inline.as_inline_bytes().unwrap_or_default().to_vec()),
                )),
            }
            for (name, count) in [
                ("reserves", job.reserve_ct),
                ("timeouts", job.timeout_ct),
                ("disconnects", job.disconnect_ct),
                ("loss-streak", job.loss_streak),
                ("releases", job.release_ct),
                ("buries", job.bury_ct),
                ("kicks", job.kick_ct),
                ("releases-since-kick", job.releases_since_kick),
            ] {
                if count != 0 {
                    f.push((name, Value::Num(count.into())));
                }
            }
            if let Some((key, until)) = job.idempotency_key() {
                f.push(("idempotency-key", text(key)));
                match until {
                    HeldUntil::Reserved => f.push(("idempotency-until", text(until.as_str()))),
                    HeldUntil::Deleted(0) => {}
                    HeldUntil::Deleted(ttl) => {
                        f.push(("idempotency-ttl", Value::Num((*ttl).into())))
                    }
                }
            }
            let groups: Vec<String> = job.groups().map(String::from).collect();
            if !groups.is_empty() {
                f.push(("groups", Value::List(groups)));
            }
            if let Some(after) = job.after_group() {
                f.push(("after-group", text(after)));
            }
            if let Some((key, limit)) = job.concurrency_key() {
                f.push(("concurrency-key", text(key)));
                f.push(("concurrency-limit", Value::Num((*limit).into())));
            }
            if let Some(key) = job.rate_key() {
                f.push(("rate-key", text(key)));
            }
            if let Some(bury) = &job.bury {
                if bury.at != 0 {
                    f.push(("buried-at", nanos(bury.at)));
                }
                if let Some(reason) = &bury.reason {
                    f.push(("bury-reason", text(&**reason)));
                }
            }
            if job.session.is_some() {
                f.push(("in-session", Value::Flag));
            }
            "full-job"
        }
        WalRecord::StateChange(StateChange {
            job_id,
            new_state,
            new_priority,
            new_delay_nanos,
            expiry_epoch_secs,
            reason,
            change_epoch_secs,
            buried_at,
            bury_reason,
            session,
            joined_group,
        }) => {
            f.push(("id", Value::Num(job_id)));
            f.push(("state", text(new_state.map_or("deleted", |s| s.as_str()))));
            if reason != StateChangeReason::None {
                f.push(("reason", text(reason_name(reason))));
            }
            f.push(("pri", Value::Num(new_priority.into())));
            if new_delay_nanos != 0 {
                f.push(("delay", Value::Secs(Duration::from_nanos(new_delay_nanos))));
            }
            if expiry_epoch_secs != 0 {
                f.push(("cooldown-until", secs(expiry_epoch_secs)));
            }
            if change_epoch_secs != 0 {
                f.push(("changed", secs(change_epoch_secs)));
            }
            if buried_at != 0 {
                f.push(("buried-at", nanos(buried_at)));
            }
            if let Some(reason) = bury_reason {
                f.push(("bury-reason", text(reason)));
            }
            if session.is_some() {
                f.push(("in-session", Value::Flag));
            }
            if let Some(group) = joined_group {
                f.push(("joined-group", text(group)));
            }
            "state-change"
        }
        WalRecord::Tombstone {
            job_id,
            tube,
            key,
            expires_epoch_secs,
        } => {
            f.push(("id", Value::Num(job_id)));
            f.push(("tube", text(tube)));
            f.push(("idempotency-key", text(key)));
            if expires_epoch_secs == 0 {
                f.push(("clears", Value::Flag));
            } else {
                f.push(("expires", secs(expires_epoch_secs)));
            }
            "tombstone"
        }
        WalRecord::IdMark { high_water } => {
            f.push(("high-water", Value::Num(high_water)));
            "id-mark"
        }
        WalRecord::ToastMark(point) => {
            f.push(("toast-seq", Value::Num(point.seq)));
            f.push(("toast-offset", Value::Num(point.offset)));
            "toast-mark"
        }
        WalRecord::ScheduleSet { owner, entries } => {
            f.push(("owner", text(owner)));
            let entries = entries
                .into_iter()
                .map(|entry| {
                    let mut e = vec![
                        ("line", text(entry.line)),
                        ("body", Value::Bytes(entry.body)),
                        ("synced", Value::Time(entry.synced_at)),
                    ];
                    if let Some(fire) = entry.last_fire {
                        e.push(("last-fire", Value::Time(fire)));
                    }
                    e
                })
                .collect();
            f.push(("entries", Value::Entries(entries)));
            "schedule-set"
        }
        WalRecord::ScheduleFired {
            owner,
            name,
            last_fire,
        } => {
            f.push(("owner", text(owner)));
            f.push(("name", text(name)));
            if let Some(fire) = last_fire {
                f.push(("last-fire", Value::Time(fire)));
            }
            "schedule-fired"
        }
        WalRecord::Setting(setting) => {
            let cleared = ("cleared", Value::Flag);
            match setting {
                StoredSetting::ConLimit { key, limit } => {
                    f.push(("kind", text("con-limit")));
                    f.push(("concurrency-key", text(key)));
                    f.push(limit.map_or(cleared, |n| ("limit", Value::Num(n.into()))));
                }
                StoredSetting::RateInterval { key, interval } => {
                    f.push(("kind", text("rate-interval")));
                    f.push(("rate-key", text(key)));
                    f.push(interval.map_or(cleared, |d| ("interval", Value::Secs(d))));
                }
                StoredSetting::TubePause { tube, pause } => {
                    f.push(("kind", text("tube-pause")));
                    f.push(("tube", text(tube)));
                    match pause {
                        Some(pause) => {
                            f.push(("pause", Value::Secs(pause.length)));
                            f.push(("until", Value::Time(pause.ends_at)));
                        }
                        None => f.push(cleared),
                    }
                }
                StoredSetting::Unknown => f.push(("kind", text("unknown"))),
            }
            "setting"
        }
    };
    (kind, f)
}

// --- Output ---

struct Out<W: Write> {
    w: W,
    json: bool,
}

impl<W: Write> Out<W> {
    /// A segment's first or last line. Text: `# <file>: <prose>`.
    fn note(&mut self, file: &str, kind: &str, prose: &str, fields: &[Field]) -> io::Result<()> {
        if self.json {
            let mut s = String::from("{");
            json_pair(&mut s, "file", &Value::Text(file.into()));
            json_pair(&mut s, "type", &Value::Text(kind.into()));
            for (key, value) in fields {
                json_pair(&mut s, key, value);
            }
            s.push('}');
            writeln!(self.w, "{s}")
        } else {
            writeln!(self.w, "# {file}: {prose}")
        }
    }

    /// What's at `offset`. Text: `<offset> <type> <key>=<value>...`, then a
    /// line for each schedule entry.
    fn line(&mut self, file: &str, offset: usize, kind: &str, fields: &[Field]) -> io::Result<()> {
        let mut s = String::new();
        if self.json {
            s.push('{');
            json_pair(&mut s, "file", &Value::Text(file.into()));
            json_pair(&mut s, "offset", &Value::Num(offset as u64));
            json_pair(&mut s, "type", &Value::Text(kind.into()));
            for (key, value) in fields {
                json_pair(&mut s, key, value);
            }
            s.push('}');
        } else {
            s += &format!("{offset} {kind}");
            text_fields(&mut s, fields);
            for (_, value) in fields {
                if let Value::Entries(entries) = value {
                    for entry in entries {
                        s += "\n  entry";
                        text_fields(&mut s, entry);
                    }
                }
            }
        }
        writeln!(self.w, "{s}")
    }
}

/// ` key=value` for each field, `key` alone for a flag, and a schedule set's
/// entries as their count.
fn text_fields(s: &mut String, fields: &[Field]) {
    for (key, value) in fields {
        s.push(' ');
        match value {
            Value::Flag => s.push_str(key),
            Value::Num(n) => *s += &format!("{key}={n}"),
            Value::Text(t) => *s += &format!("{key}={}", text_value(t)),
            Value::Time(t) => *s += &format!("{key}={t}"),
            Value::Secs(d) => *s += &format!("{key}={d:?}"),
            Value::Crc(c) => *s += &format!("{key}={c:08x}"),
            Value::List(items) => {
                let items: Vec<String> = items.iter().map(|i| text_value(i)).collect();
                *s += &format!("{key}={}", items.join(","));
            }
            Value::Bytes(b) => match std::str::from_utf8(b) {
                Ok(t) => *s += &format!("{key}={}", text_value(t)),
                Err(_) => *s += &format!("{key}-hex={}", hex(b)),
            },
            Value::Entries(entries) => *s += &format!("{key}={}", entries.len()),
        }
    }
}

/// A text value as it is if it's plain ASCII with nothing that would read
/// as a separator, else quoted, with Rust's escapes.
fn text_value(t: &str) -> String {
    let plain = !t.is_empty()
        && t.bytes()
            .all(|b| b.is_ascii_graphic() && !matches!(b, b'"' | b'\\' | b','));
    if plain {
        t.to_string()
    } else {
        format!("{t:?}")
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// `"key":value`, after a comma unless it's the object's first. A key's
/// dashes are underscores.
fn json_pair(s: &mut String, key: &str, value: &Value) {
    if !s.ends_with('{') {
        s.push(',');
    }
    let mut key = key.replace('-', "_");
    if let Value::Bytes(b) = value
        && std::str::from_utf8(b).is_err()
    {
        key += "_hex";
    }
    json_string(s, &key);
    s.push(':');
    json_value(s, value);
}

fn json_value(s: &mut String, value: &Value) {
    match value {
        Value::Num(n) => *s += &n.to_string(),
        Value::Text(t) => json_string(s, t),
        Value::Time(t) => json_string(s, &t.to_string()),
        Value::Secs(d) => *s += &json_secs(*d),
        Value::Crc(c) => *s += &c.to_string(),
        Value::Flag => s.push_str("true"),
        Value::List(items) => {
            s.push('[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    s.push(',');
                }
                json_string(s, item);
            }
            s.push(']');
        }
        Value::Bytes(b) => match std::str::from_utf8(b) {
            Ok(t) => json_string(s, t),
            Err(_) => json_string(s, &hex(b)),
        },
        Value::Entries(entries) => {
            s.push('[');
            for (i, entry) in entries.iter().enumerate() {
                if i > 0 {
                    s.push(',');
                }
                s.push('{');
                for (key, value) in entry {
                    json_pair(s, key, value);
                }
                s.push('}');
            }
            s.push(']');
        }
    }
}

/// Seconds, with as many decimals as it takes and no more.
fn json_secs(d: Duration) -> String {
    let nanos = d.subsec_nanos();
    if nanos == 0 {
        return d.as_secs().to_string();
    }
    let frac = format!("{nanos:09}");
    format!("{}.{}", d.as_secs(), frac.trim_end_matches('0'))
}

/// Add `t` to `s` as a JSON string, quotes and all.
pub fn json_string(s: &mut String, t: &str) {
    s.push('"');
    for c in t.chars() {
        match c {
            '"' => s.push_str("\\\""),
            '\\' => s.push_str("\\\\"),
            '\n' => s.push_str("\\n"),
            '\r' => s.push_str("\\r"),
            '\t' => s.push_str("\\t"),
            c if (c as u32) < 0x20 || c == '\u{7f}' => *s += &format!("\\u{:04x}", c as u32),
            c => s.push(c),
        }
    }
    s.push('"');
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wal::{WAL_VERSION, deserialize_record, serialize_record};

    fn fixture(segment: &str) -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures")
            .join(segment)
    }

    const V10: &str = "wal-v10/binlog.000002";

    /// Dump `segments` as `tuber wal dump` would, and return its status and
    /// output.
    fn run_dump(segments: &[PathBuf], json: bool, wal_version: Option<u32>) -> (i32, String) {
        let args = DumpArgs {
            segments: segments.to_vec(),
            json,
            wal_version,
        };
        let mut out = Out {
            w: Vec::new(),
            json,
        };
        let status = match dump(&args, &mut out) {
            Ok(status) => status,
            Err(Stop::Closed(_)) => panic!("closed"),
            Err(Stop::Failed(e)) => panic!("{e}"),
        };
        (status, String::from_utf8(out.w).unwrap())
    }

    /// `data` written to a file `name` in `dir`.
    fn write(dir: &Path, name: &str, data: &[u8]) -> PathBuf {
        let path = dir.join(name);
        fs::write(&path, data).unwrap();
        path
    }

    /// A segment header.
    fn header(version: u32) -> Vec<u8> {
        let mut h = b"TWAL".to_vec();
        h.extend_from_slice(&version.to_le_bytes());
        h.extend_from_slice(&0u32.to_le_bytes());
        h
    }

    /// Each line but the first and last, without its offset.
    fn records(text: &str) -> Vec<&str> {
        let lines: Vec<&str> = text.lines().collect();
        lines[1..lines.len() - 1]
            .iter()
            .map(|line| line.split_once(' ').map_or(*line, |(_, rest)| rest))
            .collect()
    }

    #[test]
    fn a_released_segment_dumps_every_record_and_no_session_id() {
        let (status, text) = run_dump(&[fixture(V10)], false, None);
        assert_eq!(status, CLEAN);
        assert!(text.starts_with(&format!(
            "# {}: 2307 bytes, WAL v10, generation 0\n",
            fixture(V10).display()
        )));
        assert!(text.ends_with(": 31 records\n"), "{text}");
        for expected in [
            "12 id-mark high-water=43514\n",
            "101 full-job id=6 tube=buried state=buried pri=61 ttr=60s \
             created=2026-12-21T09:18:40Z body=buried reserves=1 buries=1 \
             buried-at=2026-12-21T09:18:40.44079Z bury-reason=Net::ReadTimeout\n",
            "358 full-job id=10 tube=joined state=ready pri=100 ttr=60s \
             created=2026-12-21T09:18:40Z body=joined idempotency-key=joined-10 \
             groups=first,second\n",
            "1153 full-job id=11 tube=session state=reserved pri=110 ttr=4000000000s \
             created=2026-12-21T09:18:40Z body=session reserves=1 in-session\n",
            "1474 tombstone id=12 tube=gone idempotency-key=paid-12 \
             expires=2153-09-22T16:25:20Z\n",
            "1967 state-change id=43516 state=reserved reason=reserve pri=160 \
             changed=2026-12-21T09:18:41Z in-session\n",
            "2275 setting kind=con-limit concurrency-key=shopify limit=4\n",
        ] {
            assert!(text.contains(expected), "{expected}\nnot in\n{text}");
        }
        // Whoever has a session's ID can take its jobs.
        assert!(!text.contains("worker-"), "{text}");

        let (status, json) = run_dump(&[fixture(V10)], true, None);
        assert_eq!(status, CLEAN);
        assert!(!json.contains("worker-"));
        let lines: Vec<serde_json::Value> = json
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(lines.len(), 33);
        assert_eq!(lines[0]["type"], "segment");
        assert_eq!(lines[0]["version"], 10);
        assert_eq!(lines[32]["type"], "end");
        assert_eq!(lines[32]["records"], 31);
        let job = lines.iter().find(|l| l["id"] == 2).unwrap();
        assert_eq!(job["offset"], 232);
        assert_eq!(job["idempotency_ttl"], 600);
        assert_eq!(job["groups"], serde_json::json!(["batch"]));
        assert_eq!(job["rate_key"], "api");
        // Every nanosecond, which an f64 can't hold.
        assert!(json.contains(r#""offset":581,"type":"state-change","id":5,"state":"delayed","pri":50,"delay":3999999999.433096792,"#));
        assert_eq!(lines.iter().filter(|l| l["in_session"] == true).count(), 2);
    }

    /// The same records written in v11 dump the same, but for where each
    /// is: what `tuber wal dump` is for, while v11 is new.
    #[test]
    fn a_segment_written_again_in_v11_dumps_the_same_records() {
        let data = fs::read(fixture(V10)).unwrap();
        let mut v11 = header(WAL_VERSION_MAX);
        let mut at = 12;
        while at < data.len() {
            let (record, len) = deserialize_record(&data[at..], WAL_VERSION).unwrap();
            v11.extend_from_slice(&serialize_record(&record, WAL_VERSION_MAX));
            at += len;
        }
        let dir = tempfile::tempdir().unwrap();
        let v11 = write(dir.path(), "binlog.000002", &v11);
        let (_, v10_text) = run_dump(&[fixture(V10)], false, None);
        let (status, v11_text) = run_dump(&[v11], false, None);
        assert_eq!(status, CLEAN);
        assert!(v11_text.contains(", WAL v11, generation 0\n"), "{v11_text}");
        assert_eq!(records(&v11_text), records(&v10_text));
    }

    #[test]
    fn damage_is_reported_and_the_records_past_it_are_recovered() {
        let mut data = fs::read(fixture(V10)).unwrap();
        // A bit flipped in job 1's record, at 628 to 727, and the last
        // record cut short.
        data[680] ^= 0x10;
        data.truncate(data.len() - 10);
        let dir = tempfile::tempdir().unwrap();
        let copy = write(dir.path(), "binlog.000002.corrupt", &data);
        let (status, text) = run_dump(std::slice::from_ref(&copy), false, None);
        assert_eq!(status, DAMAGED);
        let lines: Vec<&str> = text.lines().collect();
        let damaged = lines.iter().position(|l| l.starts_with("628 ")).unwrap();
        assert_eq!(lines[damaged], "628 damaged bytes=99 error=bad-crc");
        assert!(lines[damaged - 1].starts_with("581 state-change"));
        assert!(!lines[damaged - 1].ends_with(" recovered"));
        for line in &lines[damaged + 1..lines.len() - 2] {
            assert!(line.ends_with(" recovered"), "{line}");
        }
        assert_eq!(lines[lines.len() - 2], "2275 unfinished bytes=22");
        assert!(
            text.ends_with(
                ": 29 records, 21 of them recovered past 1 damaged span (99 bytes in all), \
                 then an unfinished record (22 bytes)\n"
            ),
            "{text}"
        );

        let (_, json) = run_dump(&[copy], true, None);
        let lines: Vec<serde_json::Value> = json
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        let damaged = lines.iter().find(|l| l["type"] == "damaged").unwrap();
        assert_eq!(damaged["offset"], 628);
        assert_eq!(damaged["bytes"], 99);
        assert_eq!(damaged["error"], "bad-crc");
        let recovered = lines.iter().find(|l| l["offset"] == 727).unwrap();
        assert_eq!(recovered["recovered"], true);
        let end = lines.last().unwrap();
        assert_eq!(end["damaged_bytes"], 99);
        assert_eq!(end["unfinished_bytes"], 22);
    }

    /// A newest segment the server is still writing ends in a record cut
    /// short, which isn't damage.
    #[test]
    fn an_unfinished_last_record_is_not_damage() {
        let data = fs::read(fixture(V10)).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let live = write(dir.path(), "binlog.000002", &data[..data.len() - 1]);
        let (status, text) = run_dump(&[live], false, None);
        assert_eq!(status, CLEAN);
        assert!(text.contains("\n2275 unfinished bytes=31\n"), "{text}");

        let short = write(dir.path(), "binlog.000003", b"TWAL\x0a");
        let (status, text) = run_dump(&[short], false, None);
        assert_eq!(status, CLEAN);
        assert!(text.contains(": 5 bytes, shorter than a WAL header\n0 unfinished bytes=5\n"));
    }

    /// Nor do the zeros a strict-mode server writes ahead of its records.
    #[test]
    fn zeros_not_used_yet_are_not_damage() {
        let mut data = fs::read(fixture(V10)).unwrap();
        let end = data.len();
        data.resize(end + 4000, 0);
        let dir = tempfile::tempdir().unwrap();
        let live = write(dir.path(), "binlog.000002", &data);
        let (status, text) = run_dump(std::slice::from_ref(&live), false, None);
        assert_eq!(status, CLEAN);
        assert!(
            text.contains(&format!("\n{end} unused bytes=4000\n")),
            "{text}"
        );
        assert!(text.ends_with(", then 4000 bytes not used yet\n"), "{text}");
        let (_, json) = run_dump(&[live], true, None);
        let end: serde_json::Value = serde_json::from_str(json.lines().last().unwrap()).unwrap();
        assert_eq!(
            (&end["unused_bytes"], &end["damaged_bytes"]),
            (&4000.into(), &0.into())
        );
    }

    #[test]
    fn a_bad_header_is_read_in_the_version_its_first_record_reads_in() {
        let mut data = fs::read(fixture(V10)).unwrap();
        data[..4].copy_from_slice(b"XXXX");
        let dir = tempfile::tempdir().unwrap();
        let bad = write(dir.path(), "binlog.000002.corrupt", &data);
        let (status, text) = run_dump(std::slice::from_ref(&bad), false, None);
        assert_eq!(status, DAMAGED);
        assert!(
            text.contains(
                ": 2307 bytes, bad header (bad-magic), read as v10, the newest its first \
                 readable record reads in\n"
            ),
            "{text}"
        );
        assert!(text.ends_with(": 31 records\n"), "{text}");

        // The damage may go on into that one.
        data[12] = 0xEE;
        let worse = write(dir.path(), "binlog.000003.corrupt", &data);
        let (status, text) = run_dump(&[worse], false, None);
        assert_eq!(status, DAMAGED);
        assert!(text.contains(", read as v10, "), "{text}");
        assert!(
            text.contains(": 30 records, 30 of them recovered"),
            "{text}"
        );

        // Named, it's read in that version, which here is wrong: v9 has no
        // setting records.
        let (status, text) = run_dump(std::slice::from_ref(&bad), false, Some(9));
        assert_eq!(status, DAMAGED);
        assert!(text.contains("bad header (bad-magic), read as v9 (--wal-version)\n"));
        assert!(
            text.contains("\n1514 damaged bytes=103 error=unknown-type record-type=8\n"),
            "{text}"
        );

        // With nothing that reads after it, it can't be read.
        let mut junk = b"XXXX".to_vec();
        junk.extend_from_slice(&[0xEE; 40]);
        let junk = write(dir.path(), "junk", &junk);
        let (status, text) = run_dump(&[junk], false, None);
        assert_eq!(status, UNREADABLE);
        assert!(
            text.contains("no version reads a record near its start"),
            "{text}"
        );
    }

    #[test]
    fn a_newer_tubers_segment_or_a_missing_one_is_unreadable_and_the_rest_dumped() {
        let dir = tempfile::tempdir().unwrap();
        let newer = write(dir.path(), "binlog.000009", &header(WAL_VERSION_MAX + 1));
        let missing = dir.path().join("binlog.000010");
        let (status, text) = run_dump(&[newer, missing, fixture(V10)], false, None);
        assert_eq!(status, UNREADABLE);
        assert!(text.contains(&format!(
            "written by a newer tuber: this one reads v{WAL_VERSION_MIN} to v{WAL_VERSION_MAX}\n"
        )));
        assert!(text.ends_with(": 31 records\n"), "{text}");
    }

    #[test]
    fn bodies_and_names_that_need_it_are_quoted_or_in_hex() {
        let mut job = crate::job::Job::new(
            7,
            1,
            Duration::from_millis(1500),
            Duration::from_secs(1),
            b"two words\n\"quoted\"".to_vec(),
            "t".to_string(),
        );
        job.created_at_epoch = 1_700_000_000;
        let mut binary = job.clone();
        binary.id = 8;
        binary.body = BodyRef::new_inline(vec![0xff, 0x00, 0x7f]);
        let mut data = header(WAL_VERSION);
        for job in [job, binary] {
            data.extend_from_slice(&crate::wal::serialize_full_job(&job, WAL_VERSION));
        }
        let dir = tempfile::tempdir().unwrap();
        let path = write(dir.path(), "binlog.000001", &data);

        let (_, text) = run_dump(std::slice::from_ref(&path), false, None);
        assert!(
            text.contains(
                r#" delay=1.5s ttr=1s created=2023-11-14T22:13:20Z body="two words\n\"quoted\"""#
            ),
            "{text}"
        );
        assert!(text.contains(" body-hex=ff007f"), "{text}");

        let (_, json) = run_dump(&[path], true, None);
        let lines: Vec<serde_json::Value> = json
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(lines[1]["body"], "two words\n\"quoted\"");
        assert_eq!(lines[1]["delay"], 1.5);
        assert_eq!(lines[2]["body_hex"], "ff007f");
        assert!(lines[2].get("body").is_none());
    }

    /// `tuber wal dump ... | head` ends the output, not with an error.
    #[test]
    fn a_reader_that_goes_away_stops_the_output() {
        struct Closed;
        impl Write for Closed {
            fn write(&mut self, _: &[u8]) -> io::Result<usize> {
                Err(io::ErrorKind::BrokenPipe.into())
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }
        let args = DumpArgs {
            segments: vec![fixture(V10)],
            json: false,
            wal_version: None,
        };
        let mut out = Out {
            w: Closed,
            json: false,
        };
        assert!(matches!(dump(&args, &mut out), Err(Stop::Closed(CLEAN))));
    }

    #[test]
    fn a_copys_kept_bodies_are_shown_as_its_jobs_bodies() {
        // Job 1's body is text and job 2's isn't. Job 3's is kept with other
        // bytes than its record says, and job 4's wasn't kept.
        let dir = tempfile::tempdir().unwrap();
        let bs = crate::body_store::BodyStore::open(&dir.path().join("toast"), 64 * 1024).unwrap();
        let bodies: Vec<(BodyId, u32)> = [b'a', 0xFF, b'c', b'd']
            .into_iter()
            .map(|byte| bs.write_body_with_crc(&[byte; 300]).unwrap())
            .collect();
        let mut data = header(WAL_VERSION);
        for (i, &(body, crc)) in bodies.iter().enumerate() {
            let mut job = crate::job::Job::new(
                i as u64 + 1,
                1,
                Duration::ZERO,
                Duration::from_secs(60),
                Vec::new(),
                "t".to_string(),
            );
            job.created_at_epoch = 1_700_000_000;
            let crc = if i == 2 { !crc } else { crc };
            job.body = BodyRef::External(body, Some(crc));
            data.extend_from_slice(&crate::wal::serialize_full_job(&job, WAL_VERSION));
        }
        let path = write(dir.path(), "binlog.000001.corrupt", &data);
        let kept = dir.path().join("binlog.000001.corrupt.bodies");
        let to_keep: Vec<_> = bodies[..3].iter().map(|&(id, _)| (id, None)).collect();
        bs.keep(&to_keep, &kept).unwrap();

        let (status, text) = run_dump(std::slice::from_ref(&path), false, None);
        assert_eq!(status, CLEAN);
        let first = text.lines().next().unwrap();
        assert!(
            first.ends_with(&format!(", with 3 kept bodies in {}", kept.display())),
            "{first}"
        );
        let job = |id: u64| {
            format!(
                "full-job id={id} tube=t state=ready pri=1 ttr=60s created=2023-11-14T22:13:20Z body-id={}",
                id - 1
            )
        };
        assert_eq!(
            records(&text),
            [
                format!("{} body={}", job(1), "a".repeat(300)),
                format!("{} body-hex={}", job(2), "ff".repeat(300)),
                format!(
                    "{} body-crc={:08x} kept-body-error=bad-crc",
                    job(3),
                    !bodies[2].1
                ),
                format!("{} body-crc={:08x}", job(4), bodies[3].1),
            ]
        );

        let (_, json) = run_dump(std::slice::from_ref(&path), true, None);
        let lines: Vec<serde_json::Value> = json
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(lines[0]["kept_bodies"], 3);
        assert_eq!(lines[1]["body"], "a".repeat(300));
        assert!(lines[1].get("body_crc").is_none());
        assert_eq!(lines[2]["body_hex"], "ff".repeat(300));
        assert_eq!(lines[3]["kept_body_error"], "bad-crc");
        assert!(lines[4].get("body").is_none());

        // A file cut short is read up to the record it cuts.
        let len = fs::metadata(&kept).unwrap().len();
        fs::File::options()
            .write(true)
            .open(&kept)
            .unwrap()
            .set_len(len - 1)
            .unwrap();
        let (status, text) = run_dump(std::slice::from_ref(&path), false, None);
        assert_eq!(status, CLEAN);
        let damaged_at = 16 + 2 * (20 + 300);
        assert!(
            text.lines().next().unwrap().ends_with(&format!(
                ", with 2 kept bodies in {} (whose records from byte {damaged_at} on don't read)",
                kept.display()
            )),
            "{text}"
        );
        assert!(records(&text)[2].ends_with(&format!("body-crc={:08x}", !bodies[2].1)));

        // One that isn't a file of bodies says so, and the dump goes on.
        fs::write(&kept, b"TWAL").unwrap();
        let (status, text) = run_dump(std::slice::from_ref(&path), false, None);
        assert_eq!(status, CLEAN);
        assert!(
            text.lines()
                .next()
                .unwrap()
                .contains(" doesn't read (not a file of kept bodies"),
            "{text}"
        );
        assert_eq!(records(&text).len(), 4);
    }
}
