//! A standby (`ee/docs/replication.md`, "Running a standby"). It connects to its
//! primary, takes what it's sent, and keeps [`Copy`] up to it, until it's told
//! to stop: [`super::node`] runs it while that's what this server is.
//!
//! The link is read here and the disk written on a thread of its own
//! ([`write_copy`]), so a slow fsync doesn't stop the standby saying it's
//! alive.

use std::io;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite, BufReader};
use tokio::sync::{mpsc, watch};
use tokio::time::{Instant, timeout};
use tuber::http::{self, NotHttp, NotUpgraded};
use tuber::mirror::{Durable, Reports, Store};
use tuber::net::HttpAddr;
use tuber::server::told_to;
use tuber::standby::{DirId, Held};

use super::check::{Checked, Found};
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

/// When a follower is to stop: once it's `true`.
pub type Ending = Option<watch::Receiver<bool>>;

/// What follows a primary.
pub struct Follower {
    /// The primary, as given, and where that is.
    from: String,
    addr: HttpAddr,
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
    /// It was told to.
    Told,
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
    /// One of the primary `peer`, the flag's value.
    pub fn new(peer: &str) -> io::Result<Follower> {
        Ok(Follower {
            from: peer.to_string(),
            addr: tuber::net::peer_addr(peer, MIRROR_PATH)?,
        })
    }

    /// Connect to the primary, again and again, and keep `copy` up to it, until
    /// `ending`. Gives it back, with an error if the disk failed.
    pub async fn follow(
        &self,
        mut copy: Copy,
        progress: &Arc<Progress>,
        mut ending: Ending,
    ) -> (Copy, io::Result<()>) {
        let mut retry = RETRY.0;
        loop {
            let resync = match copy.resync_asked() {
                Ok(asked) => asked,
                Err(e) => return (copy, Err(e)),
            };
            if let Some(why) = copy.unfit()
                && !resync
            {
                let why = why.to_string();
                tracing::error!(
                    "{dir} can't follow {}: {why}. `tuber resync -b {dir}` empties it, and copies \
                     everything from there",
                    self.from,
                    dir = copy.dir().display(),
                );
                progress.ended(&Ended::Refused { resync: true, why });
                told_to(&mut ending).await;
                return (copy, Ok(()));
            }
            let connected = tokio::select! {
                connected = self.connect() => connected,
                _ = told_to(&mut ending) => return (copy, Ok(())),
            };
            let ended;
            (copy, ended) = match connected {
                Ok((mut reader, mut writer)) => {
                    let (timing, ending) = (Timing::default(), ending.clone());
                    mirror(copy, &mut reader, &mut writer, timing, progress, ending).await
                }
                Err(ended) => (copy, ended),
            };
            // One that got as far as copying had nothing wrong with it.
            if progress.ended(&ended) {
                retry = RETRY.0;
            }
            let wait = match ended {
                Ended::Told => return (copy, Ok(())),
                Ended::Disk(e) => return (copy, Err(e)),
                Ended::Refused { resync: true, why } if resync => {
                    tracing::warn!(
                        "{} refused this copy: {why}. It's emptied, as `tuber resync` asked, and \
                         everything copied again",
                        self.from
                    );
                    copy.give_up(why);
                    continue;
                }
                Ended::Refused { resync, why } => {
                    let so = match resync {
                        true => format!(
                            ". `tuber resync -b {}` empties it, and copies everything from there",
                            copy.dir().display()
                        ),
                        false => String::new(),
                    };
                    tracing::error!("{} refused this standby: {why}{so}", self.from);
                    RETRY_REFUSED
                }
                Ended::Link(why) => {
                    tracing::warn!("no link to {}: {why}", self.from);
                    let wait = retry;
                    retry = (retry * 2).min(RETRY.1);
                    wait
                }
            };
            tokio::select! {
                _ = tokio::time::sleep(wait) => {}
                _ = told_to(&mut ending) => return (copy, Ok(())),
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

/// Keep `copy` up to the primary on this link, already upgraded, until it ends
/// or `ending`. Gives the copy back, with why.
pub async fn mirror<R, W>(
    copy: Copy,
    reader: &mut R,
    writer: &mut W,
    timing: Timing,
    progress: &Arc<Progress>,
    mut ending: Ending,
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
            id: copy.id(),
            segments,
        },
        Err(e) => return (copy, Ended::Disk(e)),
    };
    let introduced = tokio::select! {
        introduced = introduce(hello, reader, writer, timing) => introduced,
        _ = told_to(&mut ending) => Err(Ended::Told),
    };
    let id = match introduced {
        Ok(id) => id,
        Err(ended) => return (copy, ended),
    };
    progress.connected();

    let (held_tx, held) = watch::channel(0);
    let (to_disk, from_link) = mpsc::channel(READ_AHEAD);
    let disk = {
        let progress = Arc::clone(progress);
        tokio::task::spawn_blocking(move || write_copy(copy, id, from_link, held_tx, &progress))
    };
    let link = async {
        tokio::select! {
            ended = take(reader, to_disk, timing, progress) => ended,
            ended = say(writer, held, timing) => ended,
            _ = told_to(&mut ending) => Ended::Told,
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

/// Say what this standby has, and hear whether the primary can go on from it:
/// its directory's id, if so.
async fn introduce<R, W>(
    hello: Hello,
    reader: &mut R,
    writer: &mut W,
    timing: Timing,
) -> Result<DirId, Ended>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    write_frame(writer, &Frame::Hello(hello)).await?;
    match hear(reader, timing).await? {
        Frame::Welcome(id) => Ok(id),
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

/// Write what the primary, whose directory's id is `id`, sends to `copy`, and say in `held` which manifest it
/// has become, until the link ends.
fn write_copy(
    mut copy: Copy,
    id: DirId,
    mut from_link: mpsc::Receiver<Frame>,
    held: watch::Sender<u64>,
    progress: &Progress,
) -> (Copy, Result<(), CopyError>) {
    let mut write = || {
        copy.begin(id)?;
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
    /// What its directory makes it, [`Copy::state`], and that one's id.
    state: &'static str,
    id: Option<DirId>,
    held: Option<Held>,
    generation: u32,
    /// The manifest the copy is, and the primary's newest, by this
    /// connection's numbers.
    number: u64,
    latest: u64,
    /// When it last had everything its primary did, or else when it started.
    up_to_date: Instant,
    copied: u64,
    /// The last check of whether the copy can be promoted.
    checked: Option<Checked>,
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
            state: "standby",
            id: None,
            held: None,
            generation: 0,
            number: 0,
            latest: 0,
            up_to_date: Instant::now(),
            copied: 0,
            checked: None,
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

    /// There's no link now. Whether there was.
    fn ended(&self, ended: &Ended) -> bool {
        let mut got = self.0.lock().unwrap();
        (got.trouble, got.refused) = match ended {
            Ended::Link(why) => (Some(why.clone()), false),
            Ended::Refused { why, .. } => (Some(why.clone()), true),
            Ended::Disk(e) => (Some(e.to_string()), false),
            Ended::Told => (None, false),
        };
        std::mem::take(&mut got.connected)
    }

    pub(super) fn holds(&self, copy: &Copy) {
        let mut got = self.0.lock().unwrap();
        got.state = copy.state();
        got.id = copy.id();
        got.held = copy.held().cloned();
        got.generation = copy.generation();
        if got.held.is_none() {
            // It was of one that's gone.
            got.checked = None;
        }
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

    /// Whether there's a whole copy.
    pub fn is_whole(&self) -> bool {
        self.0.lock().unwrap().held.is_some()
    }

    pub fn checked(&self, checked: Checked) {
        self.0.lock().unwrap().checked = Some(checked);
    }

    /// Why the copy should be made again, if the last check found that. The
    /// primary can't tell: it compares only the end of each segment.
    pub fn needs_resync(&self) -> Option<String> {
        match &self.0.lock().unwrap().checked.as_ref()?.found {
            Found::Failed { resync: true, why } => Some(why.clone()),
            _ => None,
        }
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
            r#","behind_seconds":{:.1},"copied_bytes":{}"#,
            got.behind(),
            got.copied
        );
        if let Some(Checked { at, found }) = &got.checked {
            json += &format!(r#","check":{{"at":"{at:.0}","result":"#);
            let (result, why) = match found {
                Found::Passed { jobs, seconds } => {
                    json += &format!(r#""passed","jobs":{jobs},"start_seconds":{seconds:.1}}}"#);
                    return json + "}";
                }
                Found::Failed { why, .. } => ("failed", why),
                Found::Unknown(why) => ("unknown", why),
            };
            json += &format!(r#""{result}","why":"#);
            tuber::cmd_wal::json_string(&mut json, why);
            json += "}";
        }
        json + "}"
    }

    fn metrics(&self) -> String {
        let got = self.0.lock().unwrap();
        let mut metrics = vec![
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
        ];
        if let Some(Checked { at, found }) = &got.checked {
            let passed = matches!(found, Found::Passed { .. });
            metrics.push((
                "gauge",
                "tuber_mirror_check_passed",
                "Whether the last start on a copy of this standby's files went as a promotion should",
                (passed as u8).to_string(),
            ));
            metrics.push((
                "gauge",
                "tuber_mirror_check_timestamp_seconds",
                "When that check began",
                at.as_second().to_string(),
            ));
            if let Found::Passed { seconds, .. } = found {
                metrics.push((
                    "gauge",
                    "tuber_mirror_check_start_seconds",
                    "How long that start took",
                    seconds.to_string(),
                ));
            }
        }
        let mut out = String::new();
        for (kind, name, help, value) in metrics {
            out += &format!("# HELP {name} {help}\n# TYPE {name} {kind}\n{name} {value}\n\n");
        }
        out
    }

    fn state(&self) -> &'static str {
        self.0.lock().unwrap().state
    }

    /// Of a whole copy, or of what a server had when it was replaced. Part of
    /// one is of no use to anybody.
    fn generation(&self) -> Option<u32> {
        let got = self.0.lock().unwrap();
        let says = got.held.is_some() || got.state == "replaced";
        says.then_some(got.generation)
    }

    fn id(&self) -> Option<DirId> {
        self.0.lock().unwrap().id
    }
}
