//! A check start (`ee/docs/replication.md`, "Running a standby"): now and then a
//! standby copies its copy and runs `tuber check` on that, which starts on it as
//! `tuber promote` would. Nothing else shows that the copy can be started from
//! until it has to be.
//!
//! **The receiver doesn't wait for the copying** ([`copy_to`]). What the
//! `mirror` file lists stays as it is: segments are only added to past where
//! it's listed, and one that's removed can still be read by whoever has it open.
//! So all that has to be done at one moment is to open them.
//!
//! **The start is a process of its own.** It takes the memory a primary would,
//! and if there isn't that much it dies alone, and that's the result. And
//! `tuber promote` doesn't wait for it: it's killed.

use std::ffi::{CString, OsString};
use std::fs::{self, File};
use std::io::{self, Read};
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use jiff::Timestamp;
use tokio::io::AsyncReadExt;
use tokio::process::Command;
use tokio::time::Instant;
use tuber::cmd_check::{COULD_NOT_CHECK, LOSES_DATA, OPENS, REFUSES};
use tuber::mirror::{Durable, Store};
use tuber::server::{ServerConfig, told_to};
use tuber::standby::{CHECK_FOLDER, DirId, MirrorFile, State};
use tuber::wal::format_bytes;

use super::follower::{Ending, Progress};

/// How long a standby runs before its first check, if they aren't more often.
const FIRST: Duration = Duration::from_secs(60);
/// How often to look for a whole copy once a check is due.
const LOOK: Duration = Duration::from_secs(1);
/// Disk a check leaves free. The standby exits if it can't write what its
/// primary sends, so a check mustn't be what fills the disk.
const SPARE: u64 = 1 << 30;
/// How much is copied before looking whether to stop.
const STEP: u64 = 8 << 20;

/// What a check found.
#[derive(Clone, Debug)]
pub struct Checked {
    pub at: Timestamp,
    pub found: Found,
}

impl Checked {
    /// What a promotion that `why` stopped, just now, has found.
    pub fn damaged(why: String) -> Checked {
        Checked {
            at: Timestamp::now(),
            found: Found::Failed { resync: true, why },
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum Found {
    /// It can be promoted, to a server with this many jobs. `seconds` is what
    /// the start took.
    Passed { jobs: u64, seconds: f64 },
    /// It can't, or not without losing something. `resync` is whether copying
    /// everything again may change that.
    Failed { resync: bool, why: String },
    /// There's no telling, for want of disk, say.
    Unknown(String),
}

/// A standby's checks: when the next is due, and how to run it.
pub struct Checks {
    dir: PathBuf,
    /// How often. Zero for never.
    every: Duration,
    due: Instant,
    /// What the start is given.
    settings: Vec<OsString>,
}

impl Checks {
    /// Those of the standby that `config` describes, in `dir`.
    pub fn new(dir: &Path, every: Duration, config: &ServerConfig) -> Checks {
        let mut settings: Vec<OsString> = vec![
            format!("--max-job-size={}", config.max_job_size).into(),
            format!("--max-jobs-size={}", config.max_job_bytes.unwrap_or(0)).into(),
            format!("--wal-format={}", config.wal_format).into(),
        ];
        for (flag, given) in [
            ("--migrate-wal", config.migrate_wal),
            ("--wal-skip-corrupt", config.wal_skip_corrupt),
        ] {
            if given {
                settings.push(flag.into());
            }
        }
        let mut checks = Checks {
            dir: dir.to_path_buf(),
            every,
            due: Instant::now(),
            settings,
        };
        checks.soon();
        checks
    }

    /// Run them as they fall due, and say in `progress` what they find, until
    /// `ending`. The caller has the directory's lock, and there's no copy left
    /// in it, nor anything running on one, once this returns.
    pub async fn run(mut self, progress: Arc<Progress>, mut ending: Ending) -> Checks {
        // One a crash left.
        self.remove_copy().await;
        if self.every.is_zero() {
            told_to(&mut ending).await;
            return self;
        }
        loop {
            tokio::select! {
                _ = tokio::time::sleep_until(self.due) => {}
                _ = told_to(&mut ending) => return self,
            }
            let started = Instant::now();
            let at = Timestamp::now();
            let found = match progress.is_whole() {
                true => self.check(&mut ending).await,
                false => Ok(None),
            };
            self.due = started + self.every;
            match found {
                Ok(Some(found)) => {
                    self.log(&found);
                    progress.checked(Checked { at, found });
                }
                // Once there's a copy to check.
                Ok(None) => self.due = started + LOOK.min(self.every),
                Err(Stopped) => {
                    // There's still one to do, if this goes on being a standby.
                    self.soon();
                    return self;
                }
            }
        }
    }

    /// Have the next be soon: the copy is to be another.
    pub fn soon(&mut self) {
        self.due = Instant::now() + self.every.min(FIRST);
    }

    fn log(&self, found: &Found) {
        let dir = self.dir.display();
        match found {
            Found::Passed { jobs, seconds } => tracing::info!(
                "{dir} can be promoted: a start on a copy of it took {seconds:.1} s, and had \
                 {jobs} jobs"
            ),
            Found::Failed { resync, why } => {
                let so = match resync {
                    true => format!(
                        ". While the primary can still run, `tuber resync -b {dir}` empties it, \
                         and copies everything again"
                    ),
                    false => String::new(),
                };
                tracing::error!(
                    "{dir} can't be promoted as it is, by a start on a copy of it: {why}{so}"
                )
            }
            Found::Unknown(why) => {
                tracing::warn!("couldn't check that {dir} can be promoted: {why}")
            }
        }
    }

    /// Copy the copy, and start on that. `None` if there's no whole one.
    async fn check(&self, ending: &mut Ending) -> Result<Option<Found>, Stopped> {
        let to = self.dir.join(CHECK_FOLDER);
        let stop = Arc::new(AtomicBool::new(false));
        let mut copying = {
            let (dir, to, stop) = (self.dir.clone(), to.clone(), Arc::clone(&stop));
            tokio::task::spawn_blocking(move || copy_to(&dir, &to, SPARE, &stop))
        };
        let copied = tokio::select! {
            copied = &mut copying => Some(copied),
            _ = told_to(ending) => None,
        };
        let found = match copied {
            None => {
                stop.store(true, Ordering::Relaxed);
                let _ = copying.await;
                Err(Stopped)
            }
            Some(copied) => match copied.expect("copying doesn't panic") {
                Ok(true) => self.start_on(&to, ending).await.map(Some),
                Ok(false) => Ok(None),
                Err(e) if is_shortage(&e) => Ok(Some(Found::Unknown(e.to_string()))),
                // Its disk can't be read, or written, and the standby's is
                // the same one.
                Err(e) => Ok(Some(Found::Failed {
                    resync: true,
                    why: format!("it couldn't be made: {e}"),
                })),
            },
        };
        self.remove_copy().await;
        found
    }

    /// `tuber check` on the copy in `to`.
    async fn start_on(&self, to: &Path, ending: &mut Ending) -> Result<Found, Stopped> {
        let mut check = Command::new(own_program());
        check
            .args(["check", "--on-copy", "--promote", "-b"])
            .arg(to)
            .args(&self.settings)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            // A Ctrl-C is for this process, which then kills that one.
            .process_group(0)
            .kill_on_drop(true);
        let mut child = match check.spawn() {
            Ok(child) => child,
            Err(e) => return Ok(Found::Unknown(format!("`tuber check` didn't run: {e}"))),
        };
        let mut stdout = child.stdout.take().expect("it's piped");
        let mut stderr = child.stderr.take().expect("it's piped");
        let (mut report, mut errors) = (Vec::new(), Vec::new());
        let ended = tokio::select! {
            (ended, _, _) = async {
                tokio::join!(
                    child.wait(),
                    stdout.read_to_end(&mut report),
                    stderr.read_to_end(&mut errors),
                )
            } => Some(ended),
            _ = told_to(ending) => None,
        };
        let Some(ended) = ended else {
            if let Err(e) = child.kill().await {
                tracing::warn!("couldn't stop `tuber check`: {e}");
            }
            return Err(Stopped);
        };
        let (report, errors) = (
            String::from_utf8_lossy(&report),
            String::from_utf8_lossy(&errors),
        );
        let found = match ended {
            Ok(ended) => found(ended.code(), &ended.to_string(), &report, &errors),
            Err(e) => Found::Unknown(format!("`tuber check`: {e}")),
        };
        // By the names of what it copied.
        let (copy, own) = (to.display().to_string(), self.dir.display().to_string());
        Ok(match found {
            Found::Failed { resync, why } => Found::Failed {
                resync,
                why: why.replace(&copy, &own),
            },
            Found::Unknown(why) => Found::Unknown(why.replace(&copy, &own)),
            passed => passed,
        })
    }

    async fn remove_copy(&self) {
        let copy = self.dir.join(CHECK_FOLDER);
        let removing = tokio::task::spawn_blocking(move || match fs::remove_dir_all(&copy) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => {
                tracing::warn!("couldn't remove {}: {e}", copy.display());
            }
            _ => {}
        });
        let _ = removing.await;
    }
}

/// It was told to stop, before it had found anything.
struct Stopped;

/// This tuber, though its file has been replaced by another's since it started.
fn own_program() -> PathBuf {
    if cfg!(target_os = "linux") {
        return "/proc/self/exe".into();
    }
    std::env::current_exe().unwrap_or_else(|_| "tuber".into())
}

/// What `tuber check` found, by its exit status and what it printed.
fn found(code: Option<i32>, ended: &str, report: &str, errors: &str) -> Found {
    let says = |name| field(report, name).unwrap_or_default();
    let first = |text: &str| text.split(' ').next().unwrap_or_default().to_string();
    match code {
        Some(OPENS) => {
            let (jobs, took) = (first(&says("Jobs")).parse(), first(&says("Took")).parse());
            match (jobs, took) {
                (Ok(jobs), Ok(seconds)) => Found::Passed { jobs, seconds },
                _ => Found::Unknown(format!("`tuber check` answered with {report:?}")),
            }
        }
        Some(COULD_NOT_CHECK) => Found::Unknown(errors.trim().to_string()),
        // It says why. What a start refuses undamaged, another copy would have
        // too: a WAL that needs `--migrate-wal`, say.
        Some(code @ (REFUSES | LOSES_DATA)) if field(report, "Startup").is_some() => {
            let mut why = says("Startup");
            for more in ["Changes", "Bodies"] {
                if let Some(value) = field(report, more) {
                    why += &format!(". {more}: {value}");
                }
            }
            Found::Failed {
                resync: code == LOSES_DATA,
                why,
            }
        }
        // A panic, or a signal.
        _ => {
            let memory = match code {
                None => ". It may have run out of memory, as a promotion then would",
                Some(_) => "",
            };
            let said = errors.trim();
            let said = match said.is_empty() {
                true => String::new(),
                false => format!(" ({said})"),
            };
            Found::Failed {
                resync: false,
                why: format!("it didn't finish: {ended}{said}{memory}"),
            }
        }
    }
}

/// A field of `tuber check`'s report, whose further lines are indented.
fn field(report: &str, name: &str) -> Option<String> {
    let mut lines = report.lines();
    let first = lines.find_map(|line| line.strip_prefix(name)?.strip_prefix(' '))?;
    let more = lines.take_while(|line| line.starts_with(' '));
    let all: Vec<&str> = std::iter::once(first).chain(more).map(str::trim).collect();
    Some(all.join("; "))
}

/// Make `to` a copy of the standby's in `dir`, for a start. Whether there was a
/// whole one, or, once it's to `stop`, anything. At least `spare` bytes of disk
/// are left free.
pub fn copy_to(dir: &Path, to: &Path, spare: u64, stop: &AtomicBool) -> io::Result<bool> {
    let Some((mirror, segments)) = open_all(dir)? else {
        return Ok(false);
    };
    let mut left: u64 = segments.iter().map(|(_, s, _)| s.len).sum();
    let has_room = |left: u64| {
        let free = free_space(dir)?;
        if free >= left.saturating_add(spare) {
            return Ok(());
        }
        Err(io::Error::new(
            io::ErrorKind::StorageFull,
            format!(
                "a copy needs {} more, and has to leave {}, but only {} is free",
                format_bytes(left),
                format_bytes(spare),
                format_bytes(free)
            ),
        ))
    };
    has_room(left)?;
    match fs::remove_dir_all(to) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
        _ => fs::create_dir(to)?,
    }
    fs::create_dir(Store::Toast.folder(to))?;
    for (store, segment, from) in segments {
        // As a promotion reads it: from the disk.
        let _ = tuber::page_cache::forget(&from);
        let path = store.path(to, segment.seq);
        let mut copy = File::create(&path)?;
        let mut copied = 0;
        while copied < segment.len {
            if stop.load(Ordering::Relaxed) {
                return Ok(false);
            }
            has_room(left)?;
            let step = STEP.min(segment.len - copied);
            // Cloned, where the filesystem can.
            let took = io::copy(&mut (&from).take(step), &mut copy).map_err(|e| {
                let from = store.path(dir, segment.seq);
                io::Error::new(e.kind(), format!("copying {}: {e}", from.display()))
            })?;
            copied += took;
            left -= took;
            if took < step {
                // It's cut short, as the start will find.
                break;
            }
        }
    }
    if let Some(id) = DirId::read(dir)? {
        id.write(to)?;
    }
    mirror.write(to)?;
    Ok(true)
}

type Opened = (Store, Durable, File);

/// What the standby in `dir` holds, if it's whole, and each of its segments,
/// open. One that's missing, though it's listed, is left out.
fn open_all(dir: &Path) -> io::Result<Option<(MirrorFile, Vec<Opened>)>> {
    loop {
        let Some(mirror) = whole(dir)? else {
            return Ok(None);
        };
        let State::Following(held) = &mirror.state else {
            unreachable!("that's what a whole one is");
        };
        let mut open = Vec::new();
        let mut missing = false;
        for store in [Store::Wal, Store::Toast] {
            for segment in held.segments(store) {
                match File::open(store.path(dir, segment.seq)) {
                    Ok(file) => open.push((store, *segment, file)),
                    Err(e) if e.kind() == io::ErrorKind::NotFound => missing = true,
                    Err(e) => return Err(e),
                }
            }
        }
        match whole(dir)? {
            // It was emptied meanwhile, for a resync.
            None => return Ok(None),
            // The receiver removes a segment once it has listed what's left.
            Some(now) if missing && now != mirror => {}
            Some(_) => return Ok(Some((mirror, open))),
        }
    }
}

/// `dir`'s `mirror` file, if it's a standby's whose copy is whole.
fn whole(dir: &Path) -> io::Result<Option<MirrorFile>> {
    let mirror = match MirrorFile::read(dir) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        mirror => mirror?,
    };
    let whole = matches!(&mirror.state, State::Following(held) if held.updated.is_some());
    Ok(whole.then_some(mirror))
}

/// Whether `e` is for want of something, which says nothing of the copy.
fn is_shortage(e: &io::Error) -> bool {
    use io::ErrorKind::{OutOfMemory, QuotaExceeded, StorageFull};
    matches!(e.kind(), StorageFull | QuotaExceeded | OutOfMemory)
        || matches!(e.raw_os_error(), Some(libc::EMFILE | libc::ENFILE))
}

/// Bytes free on `dir`'s filesystem, for this user.
#[allow(clippy::unnecessary_cast)] // They're narrower on macOS.
fn free_space(dir: &Path) -> io::Result<u64> {
    let path = CString::new(dir.as_os_str().as_bytes())?;
    let mut fs = std::mem::MaybeUninit::<libc::statvfs>::uninit();
    // SAFETY: `path` ends in a nul, and `fs` is only read once it's been set.
    let fs = unsafe {
        if libc::statvfs(path.as_ptr(), fs.as_mut_ptr()) != 0 {
            return Err(io::Error::last_os_error());
        }
        fs.assume_init()
    };
    Ok((fs.f_bavail as u64).saturating_mul(fs.f_frsize as u64))
}

#[cfg(test)]
mod tests {
    use super::*;

    const REPORT: &str = "\
Binary     tuber 1.0
Startup    would lose data: it starts, but without what Changes and Bodies list
Took       0.3 s to start
Changes    /d/binlog.000001: cut
           /d/binlog.000002: gone
Jobs       12 (ready 12)
Bodies     1 missing
";

    #[test]
    fn a_reports_fields_are_read_with_their_further_lines() {
        let two = "/d/binlog.000001: cut; /d/binlog.000002: gone";
        assert_eq!(field(REPORT, "Changes").as_deref(), Some(two));
        assert_eq!(field(REPORT, "Took").as_deref(), Some("0.3 s to start"));
        assert_eq!(field(REPORT, "Job"), None);
    }

    #[test]
    fn what_a_check_found_goes_by_how_it_ended() {
        let passed = Found::Passed {
            jobs: 12,
            seconds: 0.3,
        };
        assert_eq!(found(Some(OPENS), "", REPORT, ""), passed);
        let failed = |code, report, errors| match found(code, "it ended", report, errors) {
            Found::Failed { resync, why } => {
                assert_eq!(resync, code == Some(LOSES_DATA), "{why}");
                why
            }
            other => panic!("{other:?}"),
        };
        let why = failed(Some(LOSES_DATA), REPORT, "");
        assert!(why.contains("would lose data") && why.contains("binlog.000002: gone"));
        assert!(why.contains("1 missing"), "{why}");
        failed(Some(REFUSES), REPORT, "");
        // Killed for memory, and a panic.
        assert!(failed(None, "", "").contains("out of memory"));
        let why = failed(Some(101), "", "panicked\n");
        assert!(why.contains("panicked") && !why.contains("memory"), "{why}");
        let unknown = Found::Unknown("no room".into());
        assert_eq!(found(Some(COULD_NOT_CHECK), "", "", "no room\n"), unknown);
        // Not what this tuber's prints.
        let Found::Unknown(_) = found(Some(OPENS), "", "hello", "") else {
            panic!("it passed");
        };
    }
}
