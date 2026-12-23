//! CLI `check` command: what a start on a WAL directory would do, found by
//! running one on a copy ([#17](https://github.com/tuberq/tuber/issues/17)).
//!
//! A start changes the directory: it cuts torn tails, sets damaged segments
//! aside, removes empty ones and writes a new segment. A read-only mode
//! would need a dry run on each of those paths, so this copies the
//! directory instead and runs the server's own startup on the copy
//! (`server::check_startup`), which also exercises the code a real start
//! runs. `fs::copy` clones a file where the filesystem can (APFS, btrfs,
//! XFS), so a copy beside the directory costs little there.
//!
//! The source is only read: opened, copied, and its `lock` taken shared, so
//! a running server, which holds it exclusively, is refused rather than
//! copied mid-write, and a server can't start on it during the copy.

use std::fs::{self, File};
use std::io;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, PoisonError};
use std::time::Instant;

use clap::Args;

use crate::body_store::{TOAST_VERSION, TOAST_VERSION_NO_HEADER_CRC};
use crate::outln;
use crate::server::{CheckConfig, StartupCheck};
use crate::standby::{self, Ask, MirrorFile, Request, State};
use crate::wal::{
    ChangeAction, Damaged, FormatVersions, NewerFormat, WAL_VERSION, WAL_VERSION_MAX,
    WAL_VERSION_MIN, Wal, WalConfig, format_bytes,
};

/// Exit status: it opens cleanly.
pub const OPENS: i32 = 0;
/// Exit status: it refuses to start, and nothing is lost.
pub const REFUSES: i32 = 1;
/// Exit status: it would lose data, or refuses to start because of damage
/// that the way past (`--wal-skip-corrupt`) would lose.
pub const LOSES_DATA: i32 = 2;
/// Exit status: the check itself couldn't run, a usage error included
/// (`cli::run`), since clap's usual 2 would read as `LOSES_DATA`, and a
/// start on the copy that failed for want of what the check gave it, such
/// as scratch space.
pub const COULD_NOT_CHECK: i32 = 3;

/// The `check` subcommand's flags. Those that change what a start does are
/// the server's, env vars included, so a check run where the server runs
/// checks the start it would make.
#[derive(Args, Debug)]
pub struct CheckArgs {
    /// WAL directory to check. Only read: the start runs on a copy.
    #[arg(short = 'b', long, env = "TUBER_BINLOG_DIR")]
    pub binlog_dir: PathBuf,

    /// Folder to copy the WAL directory into, outside it; the copy is
    /// removed afterwards. On the same filesystem, where it can clone
    /// files, the copy costs little; elsewhere it takes the directory's
    /// size.
    #[arg(long, required_unless_present = "on_copy")]
    pub scratch: Option<PathBuf>,

    /// The directory is a copy already, a standby's own in its `mirror-check`
    /// folder: start on it as it is, which changes it.
    // How a standby checks that its copy can be promoted
    // (`ee/replication/check.rs`).
    #[arg(long, hide = true, conflicts_with = "scratch")]
    pub on_copy: bool,

    /// As for `tuber server`: the largest job body.
    #[arg(
        short = 'z',
        long,
        default_value_t = crate::job::JOB_DATA_SIZE_LIMIT_DEFAULT,
        value_parser = crate::cli::parse_max_job_size,
        env = "TUBER_MAX_JOB_SIZE"
    )]
    pub max_job_size: u32,

    /// As for `tuber server`: a start over it serves, but refuses puts.
    /// 0 for unlimited.
    #[arg(
        long,
        default_value_t = crate::job::JOBS_SIZE_LIMIT_DEFAULT,
        value_parser = crate::server::parse_bytes,
        env = "TUBER_MAX_JOBS_SIZE"
    )]
    pub max_jobs_size: u64,

    /// As for `tuber server`. Without it, an older WAL is reported as a
    /// refusal, and the copy is migrated anyway, to show the result.
    #[arg(long, env = "TUBER_MIGRATE_WAL")]
    pub migrate_wal: bool,

    /// As for `tuber server`: start past damage, without what it held.
    #[arg(long, env = "TUBER_WAL_SKIP_CORRUPT")]
    pub wal_skip_corrupt: bool,

    /// Say what a start would do once `tuber promote` has asked it to serve
    /// from a standby's copy. Without it, one is reported as a refusal, and the
    /// copy of that is promoted anyway, to show the result.
    // Hidden as `tuber promote` is.
    #[arg(long, hide = true)]
    pub promote: bool,

    /// As for `tuber server`: the WAL version the start writes, which an
    /// older WAL needs --migrate-wal for.
    // Hidden as the server's is.
    #[arg(long, env = "TUBER_WAL_FORMAT", hide = true, value_parser = crate::cli::parse_wal_format)]
    pub wal_format: Option<u32>,

    /// A running server whose `stats` to put beside the counts, e.g. the
    /// one whose snapshot this is.
    #[arg(long)]
    pub compare: Option<String>,

    /// Show the start's log (-V for info, -VV for debug)
    #[arg(short = 'V', action = clap::ArgAction::Count)]
    pub verbose: u8,
}

/// Run the check, print the report, and return the exit status.
pub async fn run(args: CheckArgs) -> i32 {
    use tokio::signal::unix::{SignalKind, signal};
    if args.verbose > 0 {
        crate::telemetry::init(if args.verbose == 1 {
            tracing::Level::INFO
        } else {
            tracing::Level::DEBUG
        });
    }
    // Before the copy exists, so no signal finds it unguarded.
    let (mut int, mut term) = match (
        signal(SignalKind::interrupt()),
        signal(SignalKind::terminate()),
    ) {
        (Ok(int), Ok(term)) => (int, term),
        (Err(e), _) | (_, Err(e)) => {
            crate::errln!("tuber check: {e}");
            return COULD_NOT_CHECK;
        }
    };
    let signo = tokio::select! {
        status = check_and_report(args) => return status,
        _ = int.recv() => libc::SIGINT,
        _ = term.recv() => libc::SIGTERM,
    };
    // Exiting doesn't run `Copy`'s drop, and the start may still be
    // running: remove the copy here, then die of the signal, as a shell
    // running this in a script expects.
    remove_copy();
    crate::server::die_of(signo)
}

async fn check_and_report(args: CheckArgs) -> i32 {
    // On a thread of its own, so `run` can answer a signal meanwhile.
    let work = tokio::task::spawn_blocking(move || {
        let mut report = Report::default();
        let outcome = check(&args, &mut report);
        (args, report, outcome)
    });
    let done = work.await.map_err(|e| e.to_string());
    let (args, mut report, status) = match done.and_then(|(a, r, outcome)| Ok((a, r, outcome?))) {
        Ok(done) => done,
        Err(e) => {
            crate::errln!("tuber check: {e}");
            return COULD_NOT_CHECK;
        }
    };
    if let Some(addr) = &args.compare {
        report.line("Compare", compare(addr).await);
    }
    if let Err(e) = outln!("{}", report.0.trim_end()) {
        crate::errln!("tuber check: {e}");
        return COULD_NOT_CHECK;
    }
    status
}

/// The report: one `Field      value` line per field.
#[derive(Default)]
struct Report(String);

impl Report {
    fn line(&mut self, field: &str, value: impl std::fmt::Display) {
        // Continuation lines line up under the first.
        let value = value.to_string().replace('\n', "\n           ");
        self.0.push_str(&format!("{field:<10} {value}\n"));
    }
}

/// Copy, start, and report; `Err` when the check itself can't run.
fn check(args: &CheckArgs, report: &mut Report) -> Result<i32, String> {
    let source = &args.binlog_dir;
    if !source.is_dir() {
        return Err(format!("{} is not a directory", source.display()));
    }
    let wal_format = args.wal_format.unwrap_or(WAL_VERSION);
    report.line(
        "Binary",
        format!(
            "tuber {}, writes WAL v{wal_format} (reads v{WAL_VERSION_MIN}-v{WAL_VERSION_MAX}) and \
             TOAST v{TOAST_VERSION} (reads v{TOAST_VERSION_NO_HEADER_CRC}-v{TOAST_VERSION})",
            env!("CARGO_PKG_VERSION")
        ),
    );

    // Held until this returns: dropping it removes the copy.
    let made;
    let copy: &Path = match &args.scratch {
        Some(scratch) => {
            made = copy_to(scratch, source, report)?;
            &made.0
        }
        // A start changes what it's run on.
        None if source.file_name() != Some(standby::CHECK_FOLDER.as_ref()) => {
            return Err(format!(
                "--on-copy is only for a standby's {} folder, not {}",
                standby::CHECK_FOLDER,
                source.display()
            ));
        }
        None => {
            report.line("Directory", format!("{}, a copy already", source.display()));
            source
        }
    };
    // Paths in what the start says are the copy's; name the source's.
    let in_source =
        |text: &str| text.replace(&copy.display().to_string(), &source.display().to_string());

    // A directory that isn't a primary's, which a start refuses until it's
    // asked to promote it. Then it first makes a standby's copy what the copy's
    // list says, so only the segments that leaves count below.
    let is_standbys = standby::is_standbys(copy).map_err(|e| e.to_string())?;
    let mut wal_skip_corrupt = args.wal_skip_corrupt;
    let mut promoted = None;
    let mut all_was_durable = false;
    if is_standbys {
        let asked = Request::pending(copy).map_err(|e| e.to_string())?;
        let asked = asked.map(|r| r.ask);
        wal_skip_corrupt |= asked == Some(Ask::Promote { skip_corrupt: true });
        if let Err(e) = standby::settle_as_promoted(copy, wal_skip_corrupt) {
            return stopped(report, &e, &in_source);
        }
        let state = MirrorFile::read(copy).map_err(|e| e.to_string())?.state;
        all_was_durable = matches!(state, State::Following(_));
        let (why, does) = match state {
            State::Following(_) => ("it's a standby's copy", "promoting a standby's copy"),
            State::Promoting { .. } => ("promoting it failed", "finishing a promotion"),
            State::Replaced { .. } => (
                "another server has replaced it",
                "going back to a server that was replaced",
            ),
        };
        let given = args.promote
            || matches!(asked, Some(Ask::Promote { .. }))
            || matches!(state, State::Promoting { .. })
                && (Request::goes_on_promoting(copy).map_err(|e| e.to_string())?).is_ok();
        promoted = Some((why, does, given));
    }

    // The format gate, first, as a start has it: a refusal only without
    // --migrate-wal. The copy is migrated either way, to show the result.
    let versions = match Wal::open(copy, WalConfig::default()) {
        Ok(wal) => {
            let versions = wal.format_versions().map_err(|e| e.to_string())?;
            report.line(
                "WAL",
                match &versions {
                    None => "no segments yet".to_string(),
                    Some(v) => format!(
                        "{} segment{}, {}, {}",
                        wal.file_count(),
                        if wal.file_count() == 1 { "" } else { "s" },
                        format_bytes(wal.total_disk_bytes()),
                        segment_versions(v),
                    ),
                },
            );
            versions
        }
        Err(e) => return stopped(report, &e, &in_source),
    };
    let needs_migrate = versions.filter(|v| v.newest < wal_format).map(|v| v.min());

    let max_job_bytes = (args.max_jobs_size != 0).then_some(args.max_jobs_size);
    let started = Instant::now();
    let outcome = crate::server::check_startup(CheckConfig {
        dir: copy,
        max_job_size: args.max_job_size,
        max_job_bytes,
        migrate_wal: args.migrate_wal || needs_migrate.is_some(),
        wal_skip_corrupt,
        promote: is_standbys,
        wal_format,
    });
    let mut check = match outcome {
        Ok(check) => check,
        Err(e) => return stopped(report, &e, &in_source),
    };
    // A start takes what it can't read at the end of the newest segment for what
    // a crash left there. But a standby lists only what it has fsynced, so in
    // its copy that's damage.
    for change in &mut check.changes {
        change.lost |= all_was_durable && matches!(change.action, ChangeAction::Cut { .. });
    }
    let took = started.elapsed().as_secs_f64();

    let loses_data = check.missing_bodies > 0 || check.changes.iter().any(|c| c.lost);
    // What this directory takes a flag for: the flag, why, what the start then
    // does, and whether the check was given it.
    let mut takes = Vec::new();
    if let Some(v) = needs_migrate {
        takes.push((
            "--migrate-wal",
            format!("the WAL holds v{v} segments"),
            format!("migrating v{v} segments"),
            args.migrate_wal,
        ));
    }
    if let Some((why, does, given)) = promoted {
        takes.push(("tuber promote", why.into(), does.into(), given));
    }
    let needs: Vec<String> = (takes.iter().filter(|(.., given)| !given))
        .map(|(flag, why, ..)| format!("{flag} ({why})"))
        .collect();
    let (startup, status) = if loses_data {
        (
            "would lose data: it starts, but without what Changes and Bodies list".to_string(),
            LOSES_DATA,
        )
    } else if !needs.is_empty() {
        (
            format!(
                "refuses: needs {}. With {}, it starts with what follows",
                needs.join(" and "),
                if needs.len() == 1 { "it" } else { "them" }
            ),
            REFUSES,
        )
    } else {
        let mut opens = "opens cleanly".to_string();
        for (flag, _, does, _) in &takes {
            opens.push_str(&format!(", {does} ({flag})"));
        }
        if max_job_bytes.is_some_and(|max| check.memory > max) {
            opens.push_str(", but refuses puts until it's under --max-jobs-size (see Memory)");
        }
        (opens, OPENS)
    };
    report.line("Startup", startup);
    report.line("Took", format!("{took:.1} s to start"));
    write_counts(report, &check, &in_source);
    report.line(
        "Memory",
        match max_job_bytes {
            Some(max) => format!(
                "{} of {} (--max-jobs-size)",
                format_bytes(check.memory),
                format_bytes(max)
            ),
            None => format!("{} (no --max-jobs-size)", format_bytes(check.memory)),
        },
    );
    Ok(status)
}

/// Copy `source` into a folder of its own in `scratch`.
fn copy_to(scratch: &Path, source: &Path, report: &mut Report) -> Result<Copy, String> {
    if !scratch.is_dir() {
        return Err(format!(
            "--scratch {} is not a directory",
            scratch.display()
        ));
    }
    let canonical = |p: &Path| fs::canonicalize(p).map_err(|e| format!("{}: {e}", p.display()));
    if canonical(scratch)?.starts_with(canonical(source)?) {
        return Err(format!(
            "--scratch {} is inside {}: put the copy outside the directory it copies",
            scratch.display(),
            source.display()
        ));
    }
    let lock = share_lock(source)?;
    let copy = Copy::new(scratch.join(format!("tuber-check-{}", std::process::id())))?;
    let started = Instant::now();
    let bytes = copy_dir(source, &copy.0, true)
        .map_err(|e| format!("copying {} to {}: {e}", source.display(), copy.0.display()))?;
    // The source isn't read again, so a server may start on it now.
    drop(lock);
    report.line(
        "Directory",
        format!(
            "{}, copied to {} in {:.1} s ({})",
            source.display(),
            copy.0.display(),
            started.elapsed().as_secs_f64(),
            format_bytes(bytes)
        ),
    );
    Ok(copy)
}

/// The versions a WAL's segments are in, `v10`, or with how many are in each
/// if they differ, `v10 (33), v11 (2)`. A tuber that can't read one of them
/// refuses the directory, wherever that segment is.
fn segment_versions(versions: &FormatVersions) -> String {
    if versions.segments.len() == 1 {
        return format!("v{}", versions.newest);
    }
    let counts: Vec<String> = (versions.segments.iter())
        .map(|(version, segments)| format!("v{version} ({segments})"))
        .collect();
    counts.join(", ")
}

/// Report a start that stopped with `err`, and return its exit status;
/// `Err` when what stopped it was the copy, not the directory.
fn stopped(
    report: &mut Report,
    err: &io::Error,
    in_source: &dyn Fn(&str) -> String,
) -> Result<i32, String> {
    let msg = in_source(&err.to_string());
    let inner = err.get_ref();
    let (verdict, status) = if inner.is_some_and(|e| e.is::<Damaged>()) {
        ("would lose data", LOSES_DATA)
    } else if inner.is_some_and(|e| e.is::<NewerFormat>() || e.is::<standby::Refused>()) {
        // A newer tuber's segment, or a standby's copy that can't be
        // promoted. The --migrate-wal gate is the other refusal, which a
        // start on the copy never reaches: `check` migrates it.
        ("refuses", REFUSES)
    } else {
        // Not something a start refuses on a directory: it failed on the
        // copy, e.g. on a full scratch filesystem, so nothing was checked.
        return Err(format!("the start on the copy failed: {msg}"));
    };
    report.line("Startup", format!("{verdict}: {msg}"));
    Ok(status)
}

fn write_counts(report: &mut Report, check: &StartupCheck, in_source: &dyn Fn(&str) -> String) {
    let changes: Vec<String> = check
        .changes
        .iter()
        .map(|c| in_source(&c.to_string()))
        .collect();
    report.line(
        "Changes",
        if changes.is_empty() {
            "none".to_string()
        } else {
            changes.join("\n")
        },
    );
    report.line(
        "Jobs",
        format!(
            "{} (ready {}, reserved {}, delayed {}, held {}, buried {})",
            check.jobs, check.ready, check.reserved, check.delayed, check.held, check.buried
        ),
    );
    report.line("Cooldowns", check.cooldowns);
    report.line(
        "Schedules",
        format!(
            "{} entries of {} owners",
            check.schedule_entries, check.schedule_owners
        ),
    );
    report.line("Tubes", check.tubes);
    report.line(
        "Bodies",
        format!(
            "{} missing (their jobs dropped), {} of deleted jobs and {} of no job reclaimed",
            check.missing_bodies, check.orphan_bodies, check.stranded_bodies
        ),
    );
}

/// The running server's counts, as `stats` gives them, or why not.
async fn compare(addr: &str) -> String {
    let stats = async {
        let mut client = crate::client::TuberClient::connect(addr).await?;
        client.stats().await
    };
    match stats.await {
        Ok(stats) => {
            let map = crate::client::parse_yaml_map(&stats);
            let n = |key: &str| {
                map.get(key)
                    .and_then(|v| v.parse::<u64>().ok())
                    .unwrap_or(0)
            };
            let fields = ["ready", "reserved", "delayed", "held", "buried"];
            let counts: Vec<u64> = fields
                .iter()
                .map(|f| n(&format!("current-jobs-{f}")))
                .collect();
            format!(
                "{addr} reports {} jobs (ready {}, reserved {}, delayed {}, held {}, buried {})",
                counts.iter().sum::<u64>(),
                counts[0],
                counts[1],
                counts[2],
                counts[3],
                counts[4],
            )
        }
        Err(e) => format!("{addr}: {e}"),
    }
}

/// Take `dir`'s lock shared, without creating it, for as long as the
/// returned file is held. A running server holds it exclusively, and is
/// refused: a copy taken while it writes can show torn tails or missing
/// segments that aren't damage.
fn share_lock(dir: &Path) -> Result<Option<File>, String> {
    use std::os::unix::io::AsRawFd;
    let path = dir.join("lock");
    let file = match File::open(&path) {
        Ok(file) => file,
        // No server has run here, so none is running.
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(format!("{}: {e}", path.display())),
    };
    let ret = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_SH | libc::LOCK_NB) };
    if ret != 0 {
        let e = io::Error::last_os_error();
        return Err(if e.kind() == io::ErrorKind::WouldBlock {
            format!(
                "{} is in use: a running tuber holds its lock. Stop it, or check a copy of \
                 the directory made while it was stopped, or a filesystem snapshot",
                dir.display()
            )
        } else {
            format!("{}: {e}", path.display())
        });
    }
    Ok(Some(file))
}

/// The copy, removed when dropped.
struct Copy(PathBuf);

/// The copy's path, while it exists, for whichever of `Copy`'s drop and a
/// signal (`run`) comes first to remove.
static COPY: Mutex<Option<PathBuf>> = Mutex::new(None);

impl Copy {
    fn new(path: PathBuf) -> Result<Self, String> {
        let mut copy = COPY.lock().unwrap_or_else(PoisonError::into_inner);
        fs::create_dir(&path).map_err(|e| format!("{}: {e}", path.display()))?;
        *copy = Some(path.clone());
        Ok(Copy(path))
    }
}

impl Drop for Copy {
    fn drop(&mut self) {
        remove_copy();
    }
}

/// Remove the copy, if it's still there.
fn remove_copy() {
    // Held while removing, so a signal meanwhile waits for it to finish.
    let mut copy = COPY.lock().unwrap_or_else(PoisonError::into_inner);
    let Some(path) = copy.take() else {
        return;
    };
    // On a signal the start may still be adding files, failing a pass.
    let mut removed = fs::remove_dir_all(&path);
    for _ in 0..3 {
        if removed.is_ok() {
            break;
        }
        removed = fs::remove_dir_all(&path);
    }
    if let Err(e) = removed {
        crate::errln!("tuber check: removing the copy {}: {e}", path.display());
    }
}

/// Copy `from`'s files into the folder `to`, then its folders, so the WAL's
/// segments are copied before TOAST's. The top folder's `lock` stays behind.
/// Returns the bytes copied.
fn copy_dir(from: &Path, to: &Path, top: bool) -> io::Result<u64> {
    // Copy what a start would read: the disk, not pages a failed write left
    // in the cache (`page_cache`). A copy that isn't a clone is read
    // through the cache.
    crate::page_cache::drop_cached(from, "")?;
    let mut bytes = 0;
    let mut folders = Vec::new();
    let mut entries: Vec<_> = fs::read_dir(from)?.collect::<Result<_, _>>()?;
    entries.sort_by_key(|e| e.file_name());
    for entry in entries {
        let name = entry.file_name();
        if entry.file_type()?.is_dir() {
            // A start has no use for a standby's own check copy.
            if !(top && name == standby::CHECK_FOLDER) {
                folders.push(name);
            }
        } else if !(top && name == "lock") {
            let copy = to.join(&name);
            bytes += fs::copy(entry.path(), &copy)?;
            // It keeps the source's mode, and a start opens segments to
            // write: a read-only source's (0444) would fail it.
            let mut perms = fs::metadata(&copy)?.permissions();
            perms.set_mode(perms.mode() | 0o200);
            fs::set_permissions(&copy, perms)?;
        }
    }
    for name in folders {
        fs::create_dir(to.join(&name))?;
        bytes += copy_dir(&from.join(&name), &to.join(&name), false)?;
    }
    Ok(bytes)
}
