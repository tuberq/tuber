//! A standby: `tuber server --follow <primary>` (`ee/docs/replication.md`,
//! "Running a standby"). It connects to its primary, takes what it's sent, and
//! keeps [`Copy`] up to it. It serves no clients, only `/status` and
//! `/metrics` on `--metrics-port`.
//!
//! The link is read here and the disk written on a thread of its own
//! ([`write_copy`]), so a slow fsync doesn't stop the standby saying it's
//! alive.

use std::io;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite, BufReader};
use tokio::sync::{mpsc, watch};
use tokio::time::{Instant, timeout};
use tuber::cli::HookError;
use tuber::http::{self, NotHttp, NotUpgraded};
use tuber::mirror::{Durable, Reports, Store};
use tuber::net::HttpAddr;
use tuber::server::{EXIT_WAL_FAILED, ServerConfig, Status};
use tuber::standby::Held;

use super::copy::{Copy, CopyError};
use super::wire::{Frame, Hello, LINK_VERSION, read_frame, write_frame};
use super::{MIRROR_PATH, MIRROR_PROTOCOL, Timing};

/// How long to wait before connecting again: at first, and at most, doubling
/// between.
const RETRY: (Duration, Duration) = (Duration::from_secs(1), Duration::from_secs(8));
/// How long after being refused. Trying again won't change that by itself, but
/// someone may.
const RETRY_REFUSED: Duration = Duration::from_secs(30);
/// Frames read ahead of the disk: 2 MiB of a segment.
const READ_AHEAD: usize = 8;

/// A standby, ready to run.
pub struct Follower {
    config: ServerConfig,
    dir: PathBuf,
    /// Its primary, as given, and where that is.
    from: String,
    addr: HttpAddr,
    resync: bool,
}

/// Why a connection to the primary ended.
#[derive(Debug)]
pub enum Ended {
    /// It couldn't be made, or broke. The next may do better.
    Link(String),
    /// The primary, or a proxy in front of it, won't have this standby.
    /// `resync` is whether copying everything again would change that.
    Refused { resync: bool, why: String },
    /// The disk failed. The process has to end ([`CopyError::Disk`]).
    Disk(io::Error),
}

impl From<io::Error> for Ended {
    fn from(e: io::Error) -> Self {
        Ended::Link(e.to_string())
    }
}

impl From<CopyError> for Ended {
    fn from(e: CopyError) -> Self {
        match e {
            CopyError::Disk(e) => Ended::Disk(e),
            CopyError::Sent(why) => Ended::Link(why),
        }
    }
}

impl Follower {
    /// The standby of `primary`, the flag's value, that the server `config`
    /// describes would otherwise be.
    pub fn new(config: ServerConfig, primary: &str, resync: bool) -> Result<Follower, HookError> {
        let Some(dir) = config.wal_dir.clone() else {
            return Err("--follow needs --binlog-dir, to keep the primary's files in".into());
        };
        Ok(Follower {
            dir,
            from: primary.to_string(),
            addr: address(primary)?,
            config,
            resync,
        })
    }

    /// Follow the primary until the process is told to stop. Doesn't return
    /// from a disk error: it exits as a server does, for a supervisor to start
    /// it again, which goes by what the disk has.
    pub async fn run(self) -> io::Result<()> {
        use tokio::signal::unix::{SignalKind, signal};
        let mut int = signal(SignalKind::interrupt())?;
        let mut term = signal(SignalKind::terminate())?;

        let progress = Arc::new(Progress::new());
        let status = Arc::new(Status::default());
        status.report_mirror(Arc::clone(&progress) as Arc<dyn Reports>);
        status.following();
        tuber::server::open_metrics(&self.config, &status).await;
        tracing::warn!(
            "tuber v{}: a standby of {}, keeping a copy of its files in {} and serving no \
             clients. Replication is EXPERIMENTAL: not for production use",
            env!("CARGO_PKG_VERSION"),
            self.from,
            self.dir.display(),
        );
        let (dir, from, resync) = (self.dir.clone(), self.from.clone(), self.resync);
        let copy = tokio::task::spawn_blocking(move || Copy::open(&dir, &from, resync)).await??;
        progress.holds(&copy);
        tokio::select! {
            failed = self.follow(copy, &progress) => {
                tracing::error!(
                    "the standby's disk failed: {failed}; exiting with status {EXIT_WAL_FAILED} \
                     to go on from what's on it"
                );
                std::process::exit(EXIT_WAL_FAILED);
            }
            _ = int.recv() => {}
            _ = term.recv() => {}
        }
        tracing::info!("stopping");
        Ok(())
    }

    /// Connect to the primary, again and again, and keep `copy` up to it, until
    /// the disk fails.
    async fn follow(&self, mut copy: Copy, progress: &Arc<Progress>) -> io::Error {
        let mut retry = RETRY.0;
        loop {
            let ended;
            (copy, ended) = match self.connect().await {
                Ok((mut reader, mut writer)) => {
                    let timing = Timing::default();
                    let link = mirror(copy, &mut reader, &mut writer, timing, progress);
                    link.await
                }
                Err(ended) => (copy, ended),
            };
            // One that got as far as copying had nothing wrong with it.
            if progress.disconnected(&ended) {
                retry = RETRY.0;
            }
            match ended {
                Ended::Disk(e) => return e,
                Ended::Refused { resync: true, why } if self.resync => {
                    tracing::warn!(
                        "{} refused this copy: {why}. With --resync, it's emptied and \
                         everything copied again",
                        self.from
                    );
                    copy.give_up();
                }
                Ended::Refused { resync, why } => {
                    let so = match resync {
                        true => ". To empty it and copy everything again, start with --resync",
                        false => "",
                    };
                    tracing::error!("{} refused this standby: {why}{so}", self.from);
                    tokio::time::sleep(RETRY_REFUSED).await;
                }
                Ended::Link(why) => {
                    tracing::warn!("no link to {}: {why}", self.from);
                    tokio::time::sleep(retry).await;
                    retry = (retry * 2).min(RETRY.1);
                }
            }
        }
    }

    /// Dial the primary, and ask it for the mirror's protocol.
    async fn connect(&self) -> Result<(impl AsyncRead + use<>, impl AsyncWrite + use<>), Ended> {
        let connecting = timeout(http::READ_TIMEOUT, self.addr.connect());
        let stream = (connecting.await)
            .map_err(|_| Ended::Link(format!("{} didn't answer", self.addr.connect)))??;
        let (reader, mut writer) = stream.into_split();
        let mut reader = BufReader::with_capacity(64 * 1024, reader);
        let (host, path) = (&self.addr.host, &self.addr.path);
        http::request_upgrade(&mut reader, &mut writer, host, path, MIRROR_PROTOCOL)
            .await
            .map_err(|e| self.not_upgraded(e))?;
        Ok((reader, writer))
    }

    fn not_upgraded(&self, e: io::Error) -> Ended {
        let refused = |why: String| Ended::Refused { resync: false, why };
        if NotHttp::is(&e) {
            return refused(format!(
                "{} didn't answer in HTTP: is that the primary's --replication-listen address?",
                self.addr.connect
            ));
        }
        match NotUpgraded::of(&e).map(|e| e.code) {
            // Starting, stopping, or with a standby already; or a proxy whose
            // primary isn't there.
            None | Some(500..) => Ended::Link(e.to_string()),
            Some(_) => refused(e.to_string()),
        }
    }
}

/// Where `--follow`'s value is: `host:port`, or an `http://` address.
fn address(primary: &str) -> Result<HttpAddr, HookError> {
    let addr = match primary.contains("://") {
        true => primary.to_string(),
        false if primary.contains(':') => format!("http://{primary}"),
        false => return Err(format!("--follow {primary}: expected host:port").into()),
    };
    tuber::net::http_addr_at(&addr, MIRROR_PATH)
        .unwrap_or_else(|| {
            Err(io::Error::other(
                "expected host:port, or an http:// address",
            ))
        })
        .map_err(|e| format!("--follow {primary}: {e}").into())
}

/// Keep `copy` up to the primary on this link, already upgraded, until it ends.
/// Gives the copy back, with why.
pub async fn mirror<R, W>(
    copy: Copy,
    reader: &mut R,
    writer: &mut W,
    timing: Timing,
    progress: &Arc<Progress>,
) -> (Copy, Ended)
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    // Reads the end of every segment.
    let said = tokio::task::spawn_blocking(move || {
        let segments = copy.segments();
        (copy, segments)
    });
    let (copy, segments) = said.await.expect("reading the copy doesn't panic");
    let hello = match segments {
        Ok(segments) => Hello {
            link: LINK_VERSION,
            wal_version: Store::Wal.newest_version(),
            toast_version: Store::Toast.newest_version(),
            generation: copy.generation(),
            segments,
        },
        Err(e) => return (copy, Ended::Disk(e)),
    };
    if let Err(ended) = introduce(hello, reader, writer, timing).await {
        return (copy, ended);
    }
    progress.connected();

    let (held_tx, held) = watch::channel(0);
    let (to_disk, from_link) = mpsc::channel(READ_AHEAD);
    let disk = {
        let progress = Arc::clone(progress);
        tokio::task::spawn_blocking(move || write_copy(copy, from_link, held_tx, &progress))
    };
    let link = async {
        tokio::select! {
            ended = take(reader, to_disk, timing, progress) => ended,
            ended = say(writer, held, timing) => ended,
        }
    };
    let link_ended = link.await;
    // Its channel is closed, so the disk ends once it has written what's in it,
    // or has already, with an error. That's then the reason.
    let (copy, wrote) = disk.await.expect("writing the copy doesn't panic");
    match wrote {
        Ok(()) => (copy, link_ended),
        Err(e) => (copy, e.into()),
    }
}

/// Say what this standby has, and hear whether the primary can go on from it.
async fn introduce<R, W>(
    hello: Hello,
    reader: &mut R,
    writer: &mut W,
    timing: Timing,
) -> Result<(), Ended>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    write_frame(writer, &Frame::Hello(hello)).await?;
    match hear(reader, timing).await? {
        Frame::Welcome => Ok(()),
        Frame::Refused { resync, why } => Err(Ended::Refused { resync, why }),
        _ => Err(Ended::Link("it answered with something else".into())),
    }
}

/// The primary's next frame, which it sends one of at least once a second.
async fn hear<R: AsyncRead + Unpin>(reader: &mut R, timing: Timing) -> Result<Frame, Ended> {
    match timeout(timing.silence, read_frame(reader)).await {
        Ok(frame) => Ok(frame?),
        Err(_) => Err(Ended::Link(format!(
            "nothing heard from it for {} s",
            timing.silence.as_secs_f64()
        ))),
    }
}

/// Take what the primary sends, and pass it to the disk.
async fn take<R: AsyncRead + Unpin>(
    reader: &mut R,
    to_disk: mpsc::Sender<Frame>,
    timing: Timing,
    progress: &Progress,
) -> Ended {
    loop {
        match hear(reader, timing).await {
            Ok(Frame::Latest(number)) => progress.latest(number),
            Ok(frame @ (Frame::Data { .. } | Frame::Manifest(_))) => {
                if to_disk.send(frame).await.is_err() {
                    return Ended::Link("the copy couldn't be written".into());
                }
            }
            Ok(_) => return Ended::Link("it sent what only a standby does".into()),
            Err(ended) => return ended,
        }
    }
}

/// Say which manifest the copy is, when that changes and every
/// [`Timing::beat`].
async fn say<W: AsyncWrite + Unpin>(
    writer: &mut W,
    mut held: watch::Receiver<u64>,
    timing: Timing,
) -> Ended {
    loop {
        let number = *held.borrow_and_update();
        if let Err(e) = write_frame(writer, &Frame::Holds(number)).await {
            return e.into();
        }
        // The disk has ended, with an error that `take` is about to see too.
        if let Ok(Err(_)) = timeout(timing.beat, held.changed()).await {
            return Ended::Link("the copy couldn't be written".into());
        }
    }
}

/// Write what the primary sends to `copy`, and say in `held` which manifest it
/// has become, until the link ends.
fn write_copy(
    mut copy: Copy,
    mut from_link: mpsc::Receiver<Frame>,
    held: watch::Sender<u64>,
    progress: &Progress,
) -> (Copy, Result<(), CopyError>) {
    let mut write = || {
        copy.begin()?;
        progress.holds(&copy);
        while let Some(frame) = from_link.blocking_recv() {
            match frame {
                Frame::Data {
                    store,
                    seq,
                    offset,
                    bytes,
                } => {
                    copy.append(store, seq, offset, &bytes)?;
                    progress.copied(bytes.len() as u64);
                }
                Frame::Manifest(manifest) => {
                    copy.hold(&manifest)?;
                    progress.holds(&copy);
                    progress.is(manifest.number);
                    held.send_replace(manifest.number);
                }
                _ => unreachable!("only these are passed on"),
            }
        }
        Ok(())
    };
    let wrote = write();
    (copy, wrote)
}

/// How far a standby has got, for `/status` and `/metrics`.
pub struct Progress(Mutex<Got>);

struct Got {
    connected: bool,
    /// Why there's no link, if there isn't.
    trouble: Option<String>,
    refused: bool,
    held: Option<Held>,
    generation: u32,
    /// The manifest the copy is, and the primary's newest, by this
    /// connection's numbers.
    number: u64,
    latest: u64,
    /// When it last had everything its primary did, or else when it started.
    up_to_date: Instant,
    copied: u64,
}

impl Default for Progress {
    fn default() -> Self {
        Self::new()
    }
}

impl Progress {
    pub fn new() -> Progress {
        Progress(Mutex::new(Got {
            connected: false,
            trouble: None,
            refused: false,
            held: None,
            generation: 0,
            number: 0,
            latest: 0,
            up_to_date: Instant::now(),
            copied: 0,
        }))
    }

    fn connected(&self) {
        let mut got = self.0.lock().unwrap();
        got.connected = true;
        got.trouble = None;
        got.refused = false;
        got.number = 0;
        got.latest = 0;
    }

    /// Whether there was a link to lose.
    fn disconnected(&self, ended: &Ended) -> bool {
        let mut got = self.0.lock().unwrap();
        (got.trouble, got.refused) = match ended {
            Ended::Link(why) => (Some(why.clone()), false),
            Ended::Refused { why, .. } => (Some(why.clone()), true),
            Ended::Disk(e) => (Some(e.to_string()), false),
        };
        std::mem::take(&mut got.connected)
    }

    fn holds(&self, copy: &Copy) {
        let mut got = self.0.lock().unwrap();
        got.held = copy.held().cloned();
        got.generation = copy.generation();
    }

    fn copied(&self, bytes: u64) {
        self.0.lock().unwrap().copied += bytes;
    }

    /// The copy is the manifest of this number.
    fn is(&self, number: u64) {
        let mut got = self.0.lock().unwrap();
        got.number = number;
        got.latest = got.latest.max(number);
        got.note();
    }

    /// The primary's newest manifest has this number.
    fn latest(&self, number: u64) {
        let mut got = self.0.lock().unwrap();
        got.latest = got.latest.max(number);
        got.note();
    }

    /// The manifest the copy is, by this connection's numbers: 0 before the
    /// first.
    pub fn number(&self) -> u64 {
        self.0.lock().unwrap().number
    }
}

impl Got {
    fn note(&mut self) {
        if self.number > 0 && self.number == self.latest {
            self.up_to_date = Instant::now();
        }
    }

    /// How long since it had everything the primary did, as far as it knows:
    /// a second or so with an idle primary, since that's how often it hears.
    fn behind(&self) -> f64 {
        self.up_to_date.elapsed().as_secs_f64()
    }

    /// Where its WAL ends, to tell which of two standbys is ahead.
    fn wal_end(&self) -> Option<Durable> {
        self.held.as_ref()?.wal.last().copied()
    }
}

impl Reports for Progress {
    fn status(&self) -> String {
        let got = self.0.lock().unwrap();
        let link = match (got.connected, got.refused) {
            (true, _) => "connected",
            (false, true) => "refused",
            (false, false) => "connecting",
        };
        let mut json = format!(r#"{{"link":"{link}""#);
        if let Some(why) = &got.trouble {
            json += r#","trouble":"#;
            tuber::cmd_wal::json_string(&mut json, why);
        }
        // Until it's whole, there's nothing to promote.
        json += &format!(r#","whole":{}"#, got.held.is_some());
        if let Some(at) = got.held.as_ref().and_then(|held| held.updated) {
            json += &format!(r#","changed":"{at:.0}""#);
        }
        if let Some(end) = got.wal_end() {
            json += &format!(r#","wal_segment":{},"wal_offset":{}"#, end.seq, end.len);
        }
        json += &format!(
            r#","behind_seconds":{:.1},"copied_bytes":{}}}"#,
            got.behind(),
            got.copied
        );
        json
    }

    fn metrics(&self) -> String {
        let got = self.0.lock().unwrap();
        let mut out = String::new();
        for (kind, name, help, value) in [
            (
                "gauge",
                "tuber_mirror_connected",
                "Whether this standby is connected to its primary",
                (got.connected as u8).to_string(),
            ),
            (
                "gauge",
                "tuber_mirror_whole",
                "Whether this standby has a whole copy, so that it can be promoted",
                (got.held.is_some() as u8).to_string(),
            ),
            (
                "gauge",
                "tuber_mirror_behind_seconds",
                "Time since this standby had everything its primary did",
                format!("{:.3}", got.behind()),
            ),
            (
                "counter",
                "tuber_mirror_copied_bytes_total",
                "Bytes of segments copied from the primary",
                got.copied.to_string(),
            ),
        ] {
            out += &format!("# HELP {name} {help}\n# TYPE {name} {kind}\n{name} {value}\n\n");
        }
        out
    }

    fn generation(&self) -> Option<u32> {
        let got = self.0.lock().unwrap();
        got.held.is_some().then_some(got.generation)
    }
}
