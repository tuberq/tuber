//! `--replication-listen` ([`Door`]), and the primary's end of the mirror's link:
//! what's sent to the standby that connects there (`ee/docs/replication.md`).
//!
//! The engine publishes a manifest after each WAL sync ([`tuber::mirror`]).
//! The sender takes the newest, sends what the standby lacks of each segment
//! it names, TOAST's first, then the manifest itself, and waits for the
//! standby to say its copy is that before it takes the next. So the standby
//! sets the pace. One that's slow skips manifests, and never makes the engine
//! wait.
//!
//! **Nothing is kept for the standby.** A segment compaction or GC has removed
//! by the time it's wanted is left out of the next manifest, so the sender goes
//! on with that one. The only space a standby can hold on the primary's disk
//! is that of one removed segment, the one being read.
//!
//! All of it runs on a thread of its own, so reading files doesn't hold up the
//! server's.

use std::collections::{BTreeMap, VecDeque};
use std::fs::File;
use std::io::{self, Read};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::sync::watch;
use tokio::time::{Instant, timeout};
use tuber::http::{self, Request};
use tuber::mirror::{Hub, Manifest, Reports, Store};
use tuber::net::{Conn, Listener};
use tuber::server::Status;
use tuber::standby::DirId;

use super::copy::tail_crc;
use super::wire::{CHUNK, Frame, Hello, LINK_VERSION, read_frame, write_frame};
use super::{MIRROR_PATH, MIRROR_PROTOCOL, Timing};

/// `--replication-listen`: where the other server comes, for `/status` whatever
/// this one is, and for the mirror while it's a primary.
pub struct Door {
    status: Arc<Status>,
    primary: watch::Sender<Option<Arc<Primary>>>,
}

impl Door {
    pub fn new(status: Arc<Status>) -> Arc<Door> {
        Arc::new(Door {
            status,
            primary: watch::Sender::new(None),
        })
    }

    /// From now on it's `primary` that standbys come to, or nobody. Ends the
    /// connections of those that came before.
    pub fn leads_to(&self, primary: Option<Arc<Primary>>) {
        self.primary.send_replace(primary);
    }

    /// Answer on `listener`, for as long as the process runs.
    pub async fn listen(self: Arc<Self>, listener: Listener) {
        loop {
            let conn = match listener.accept().await {
                Ok(conn) => conn,
                // Such as being out of file descriptors, which passes.
                Err(e) => {
                    tracing::warn!("mirror: can't accept a connection: {e}");
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    continue;
                }
            };
            let door = Arc::clone(&self);
            tokio::spawn(async move {
                let peer = conn.to_string();
                match conn {
                    Conn::Tcp(socket, _) => {
                        let _ = socket.set_nodelay(true);
                        let (reader, writer) = socket.into_split();
                        door.connection(reader, writer, peer).await;
                    }
                    Conn::Unix(socket) => {
                        let (reader, writer) = socket.into_split();
                        door.connection(reader, writer, peer).await;
                    }
                }
            });
        }
    }

    /// Answer one connection.
    pub async fn connection<R, W>(&self, reader: R, mut writer: W, peer: String)
    where
        R: AsyncRead + Unpin,
        W: AsyncWrite + Unpin,
    {
        let mut reader = BufReader::new(reader);
        let refused = match http::accept(&mut reader, &mut writer).await {
            Request::Other(head) if head.path() == "/status" => {
                let _ = tuber::metrics::respond(&head.start, &self.status, &mut writer).await;
                return;
            }
            Request::Other(head) if head.path() == MIRROR_PATH => {
                let mut leads_to = self.primary.subscribe();
                let primary = leads_to.borrow_and_update().clone();
                match (http::check_upgrade(&head, MIRROR_PROTOCOL), primary) {
                    (Err(refused), _) => refused,
                    (Ok(()), None) => http::refusal("503 Not a primary", "Retry-After: 5\r\n"),
                    (Ok(()), Some(primary)) => {
                        tokio::select! {
                            _ = primary.upgraded(&mut reader, &mut writer, &peer) => {}
                            _ = leads_to.changed() => {}
                        }
                        return;
                    }
                }
            }
            Request::Done => return,
            Request::Tuber(_) | Request::Other(_) => http::refusal("404 Not Found", ""),
        };
        let _ = writer.write_all(refused.as_bytes()).await;
    }
}

/// The primary's end: what its connections share.
pub struct Primary {
    dir: PathBuf,
    hub: Arc<Hub>,
    timing: Timing,
    /// The generation its start will serve at, if that's known.
    starts_at: Option<u32>,
    link: Mutex<Link>,
}

/// How the link is doing, for `/status` and `/metrics`.
#[derive(Default)]
struct Link {
    /// Where the connected standby is.
    standby: Option<String>,
    /// The newest manifest published.
    latest: u64,
    /// The manifests no standby is known to hold, oldest first: the number of
    /// the first of a run, and when it was published. Empty while one has the
    /// latest.
    waiting: VecDeque<(u64, Instant)>,
    /// Bytes still to send of the manifest being sent.
    to_send: u64,
    sent: u64,
    /// Whether that standby could go on from what it holds.
    welcomed: bool,
    /// Connections that ended, but for those refused.
    disconnects: u64,
}

/// The most runs [`Link::waiting`] keeps. Past it, runs close together are
/// joined, and the lag of a standby that has caught up part of the way reads a
/// little high: by no more than a hundredth of how long it was away.
const MAX_WAITING: usize = 1024;

impl Link {
    fn published(&mut self, number: u64, now: Instant) {
        if number > self.latest {
            self.waiting.push_back((self.latest + 1, now));
            self.latest = number;
        }
        if self.waiting.len() > MAX_WAITING {
            // Evenly in time, so each half of a long absence keeps its share.
            let apart = self.behind(now) / (MAX_WAITING as u32 / 2);
            let mut kept: Option<Instant> = None;
            self.waiting.retain(|&(_, at)| {
                let keep = kept.is_none_or(|kept| at - kept >= apart);
                if keep {
                    kept = Some(at);
                }
                keep
            });
        }
    }

    /// A standby is here, and hasn't said it has the latest: a new one, or
    /// one that was away.
    fn welcome(&mut self, now: Instant) {
        self.welcomed = true;
        if self.waiting.is_empty() {
            self.waiting.push_back((self.latest, now));
        }
    }

    fn holds(&mut self, number: u64) {
        // The run the first manifest it lacks is in is the oldest that counts.
        while self.waiting.len() > 1 && self.waiting[1].0 <= number + 1 {
            self.waiting.pop_front();
        }
        if number >= self.latest {
            self.waiting.clear();
        }
    }

    /// How long ago the oldest manifest that no standby holds was published:
    /// how much a failover would lose now.
    fn behind(&self, now: Instant) -> Duration {
        (self.waiting.front()).map_or(Duration::ZERO, |&(_, at)| now - at)
    }
}

impl Primary {
    /// The link as of now, which [`Primary::watch_manifests`] may not have
    /// noticed the newest manifest for yet.
    fn link_now(&self) -> MutexGuard<'_, Link> {
        let mut link = self.link.lock().unwrap();
        link.published(self.hub.latest().number, Instant::now());
        link
    }
}

impl Reports for Primary {
    fn generation(&self) -> Option<u32> {
        match self.hub.latest() {
            latest if latest.number > 0 => Some(latest.generation),
            _ => self.starts_at,
        }
    }

    fn id(&self) -> Option<DirId> {
        self.hub.id()
    }

    fn status(&self) -> String {
        let link = self.link_now();
        let mut json = format!(r#"{{"connected":{}"#, link.standby.is_some());
        if let Some(standby) = &link.standby {
            json += r#","standby":"#;
            tuber::cmd_wal::json_string(&mut json, standby);
        }
        json += &format!(
            r#","up_to_date":{},"behind_seconds":{:.1},"to_send_bytes":{},"disconnects":{}}}"#,
            link.standby.is_some() && link.waiting.is_empty(),
            link.behind(Instant::now()).as_secs_f64(),
            link.to_send,
            link.disconnects,
        );
        json
    }

    fn metrics(&self) -> String {
        let link = self.link_now();
        let mut out = String::new();
        let mut metric = |kind: &str, name: &str, help: &str, value: String| {
            out += &format!("# HELP {name} {help}\n# TYPE {name} {kind}\n{name} {value}\n\n");
        };
        metric(
            "gauge",
            "tuber_mirror_connected",
            "Whether a standby is connected",
            (link.standby.is_some() as u8).to_string(),
        );
        metric(
            "gauge",
            "tuber_mirror_behind_seconds",
            "Age of the oldest write no standby has, 0 if there is none",
            format!("{:.3}", link.behind(Instant::now()).as_secs_f64()),
        );
        metric(
            "gauge",
            "tuber_mirror_to_send_bytes",
            "Bytes the standby still lacks of the update being sent",
            link.to_send.to_string(),
        );
        metric(
            "counter",
            "tuber_mirror_sent_bytes_total",
            "Bytes of segments sent to a standby",
            link.sent.to_string(),
        );
        metric(
            "counter",
            "tuber_mirror_disconnects_total",
            "Connections with a standby that ended",
            link.disconnects.to_string(),
        );
        out
    }
}

/// The one place for a standby, given back when it's dropped.
struct Place<'a>(&'a Primary);

impl Drop for Place<'_> {
    fn drop(&mut self) {
        let mut link = self.0.link.lock().unwrap();
        // Before the place is free, so it can't undo what the next one says.
        self.0.hub.standby_holds(None);
        link.standby = None;
        link.to_send = 0;
        link.disconnects += std::mem::take(&mut link.welcomed) as u64;
    }
}

impl Primary {
    /// The end for the server whose WAL is in `dir`, which publishes to `hub`.
    /// `starts_at` is the generation it will be at, if that's known before its
    /// start has read the WAL.
    pub fn new(dir: &Path, hub: Arc<Hub>, timing: Timing, starts_at: Option<u32>) -> Arc<Primary> {
        Arc::new(Primary {
            dir: dir.to_path_buf(),
            hub,
            timing,
            starts_at,
            link: Mutex::default(),
        })
    }

    /// Note when each manifest is published, connected standby or not, so
    /// [`Link::behind`] can say how old what it lacks is.
    pub async fn watch_manifests(self: Arc<Self>) {
        let mut manifests = self.hub.subscribe();
        loop {
            let number = manifests.borrow_and_update().number;
            (self.link.lock().unwrap()).published(number, Instant::now());
            if manifests.changed().await.is_err() {
                return;
            }
        }
    }

    /// Answer a connection that asks for the mirror's protocol.
    async fn upgraded<R, W>(&self, reader: &mut R, writer: &mut W, peer: &str)
    where
        R: AsyncRead + Unpin,
        W: AsyncWrite + Unpin,
    {
        // Nothing to send until the WAL has been read.
        let id = self.hub.id().filter(|_| self.hub.latest().number > 0);
        let refused = match id {
            None => http::unavailable(),
            Some(id) => match self.take_place(peer) {
                Some(_place) => {
                    match self.serve(reader, writer, peer, id).await {
                        Ok(never) => match never {},
                        Err(e) => tracing::warn!("mirror: the standby at {peer} is gone: {e}"),
                    }
                    return;
                }
                // Perhaps the same standby, whose last connection hasn't been
                // found dead yet.
                None => {
                    tracing::warn!("mirror: refused {peer}, as another standby is connected");
                    http::refusal("503 Another standby is connected", "Retry-After: 5\r\n")
                }
            },
        };
        let _ = writer.write_all(refused.as_bytes()).await;
    }

    fn take_place(&self, peer: &str) -> Option<Place<'_>> {
        let mut link = self.link.lock().unwrap();
        if link.standby.is_some() {
            return None;
        }
        link.standby = Some(peer.to_string());
        Some(Place(self))
    }

    /// Mirror to the standby on this connection until it ends, and say why.
    async fn serve<R, W>(
        &self,
        reader: &mut R,
        writer: &mut W,
        peer: &str,
        id: DirId,
    ) -> io::Result<std::convert::Infallible>
    where
        R: AsyncRead + Unpin,
        W: AsyncWrite + Unpin,
    {
        http::switch(writer, MIRROR_PROTOCOL).await?;
        let hello = match timeout(self.timing.silence, read_frame(reader)).await {
            Ok(Ok(Frame::Hello(hello))) => hello,
            Ok(Ok(_)) => return Err(io::Error::other("it didn't start with a hello")),
            Ok(Err(e)) => return Err(e),
            Err(_) => return Err(silent(self.timing.silence)),
        };
        let has = match self.check(&hello, id)? {
            Ok(has) => has,
            Err(refused) => {
                let Refusal { resync, why } = refused;
                tracing::error!("mirror: refused the standby at {peer}: {why}");
                let refused = Frame::Refused { resync, why };
                write_frame(writer, &refused).await?;
                return Err(io::Error::other("it was refused"));
            }
        };
        write_frame(writer, &Frame::Welcome(id)).await?;
        tracing::warn!(
            "mirror: {peer} is this server's standby from now on, holding {} segments already. \
             Replication is EXPERIMENTAL: not for production use",
            has.len()
        );
        self.link.lock().unwrap().welcome(Instant::now());
        // What it holds counts only once it says so of a manifest.
        self.hub.standby_holds(Some(0));
        let (held_tx, held) = watch::channel(0);
        let mut sender = Sender {
            primary: self,
            manifests: self.hub.subscribe(),
            writer,
            has,
            held,
            told: Instant::now(),
            missing: None,
        };
        // Together, so that one blocked on a standby that has stopped reading
        // doesn't keep the other from seeing it has stopped answering.
        tokio::select! {
            ended = sender.run() => ended,
            ended = self.hear(reader, held_tx) => ended,
        }
    }

    /// Hear which manifest the standby holds, which it says once a second at
    /// least. It has gone if it doesn't for [`Timing::silence`]: a connection to
    /// a process that hangs would otherwise never fail.
    async fn hear<R>(
        &self,
        reader: &mut R,
        held: watch::Sender<u64>,
    ) -> io::Result<std::convert::Infallible>
    where
        R: AsyncRead + Unpin,
    {
        loop {
            match timeout(self.timing.silence, read_frame(reader)).await {
                // Not yet any this connection sent.
                Ok(Ok(Frame::Holds(0))) => {}
                Ok(Ok(Frame::Holds(number))) => {
                    self.link.lock().unwrap().holds(number);
                    self.hub.standby_holds(Some(number));
                    held.send_replace(number);
                }
                Ok(Ok(_)) => return Err(io::Error::other("it sent what only a primary does")),
                Ok(Err(e)) => return Err(e),
                Err(_) => return Err(silent(self.timing.silence)),
            }
        }
    }

    /// Whether the standby can go on from what it holds: what it has of each
    /// of this primary's segments. An `io::Error` is this primary's own.
    fn check(&self, hello: &Hello, id: DirId) -> io::Result<Result<Held, Refusal>> {
        let refused = |resync: bool, why: String| Ok(Err(Refusal { resync, why }));
        if hello.link != LINK_VERSION {
            return refused(
                false,
                format!(
                    "the standby's tuber speaks version {} of the mirror's link, and this \
                     primary's version {LINK_VERSION}: run the same release on both",
                    hello.link
                ),
            );
        }
        // Not to be emptied for this one's either: it has some other's jobs.
        if let Some(theirs) = hello.id
            && theirs != id
        {
            return refused(
                false,
                format!(
                    "the standby's directory is another queue's: its id is {theirs}, and this \
                     primary's {id}. Check each server's --peer"
                ),
            );
        }
        let latest = self.hub.latest();
        if hello.generation > latest.generation {
            return refused(
                false,
                format!(
                    "the standby's directory is of generation {}, and this primary is of {}: \
                     another server has been promoted in this one's place, and is the one to \
                     follow. If what's in that directory is to be thrown away for this one's \
                     all the same, empty it by hand",
                    hello.generation, latest.generation
                ),
            );
        }
        // Upgrade the standby first, so it can start on what it's sent.
        for (store, reads) in [
            (Store::Wal, hello.wal_version),
            (Store::Toast, hello.toast_version),
        ] {
            if let Some(newest) = self.newest_version(store, &latest)?
                && newest > reads
            {
                return refused(
                    false,
                    format!(
                        "this primary's {store:?} segments are v{newest}, and the standby's tuber \
                         reads up to v{reads}: upgrade the standby first"
                    ),
                );
            }
        }
        let mut has = Held::new();
        for s in &hello.segments {
            let (store, seq) = (s.store, s.seq);
            let segments = latest.segments(store);
            let Ok(at) = segments.binary_search_by_key(&seq, |d| d.seq) else {
                if segments.last().is_none_or(|newest| seq > newest.seq) {
                    return refused(
                        true,
                        format!(
                            "the standby has {store:?} segment {seq}, which is newer than any of \
                             this primary's, so its copy is of another one"
                        ),
                    );
                }
                // Removed here since, and by the standby at the next manifest.
                continue;
            };
            if s.len > segments[at].len {
                return refused(
                    true,
                    format!(
                        "the standby has {} bytes of {store:?} segment {seq}, and this primary \
                         {}, so its copy is of another one, or of what this one has lost",
                        s.len, segments[at].len
                    ),
                );
            }
            let same = match File::open(store.path(&self.dir, seq)) {
                Ok(file) => tail_crc(&file, s.len)? == s.tail_crc,
                // Removed just now, which the next manifest will say.
                Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                Err(e) => return Err(e),
            };
            if !same {
                return refused(
                    true,
                    format!(
                        "the standby's {store:?} segment {seq} isn't the start of this primary's, \
                         so its copy is of another one"
                    ),
                );
            }
            has.insert((store, seq), s.len);
        }
        Ok(Ok(has))
    }

    /// The newest version among the segments `manifest` names, and those this
    /// tuber will make. `None` for a store with none.
    fn newest_version(&self, store: Store, manifest: &Manifest) -> io::Result<Option<u32>> {
        // The WAL's newest segment is one this server made, in the version it
        // writes. TOAST may have none of its own yet.
        let mut newest = match store {
            Store::Wal => None,
            Store::Toast => Some(store.newest_version()),
        };
        for s in manifest.segments(store) {
            let mut head = Vec::new();
            match File::open(store.path(&self.dir, s.seq)) {
                Ok(file) => file.take(16).read_to_end(&mut head)?,
                Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                Err(e) => return Err(e),
            };
            newest = newest.max(store.version_in(&head));
        }
        Ok(newest)
    }
}

/// Why a standby can't follow this primary, and whether copying everything
/// again would help.
#[derive(Debug)]
struct Refusal {
    resync: bool,
    why: String,
}

/// How much a standby has of each segment.
type Held = BTreeMap<(Store, u64), u64>;

fn silent(silence: Duration) -> io::Error {
    let why = format!("nothing heard from it for {} s", silence.as_secs_f64());
    io::Error::new(io::ErrorKind::TimedOut, why)
}

/// What's sent to one standby.
struct Sender<'a, W> {
    primary: &'a Primary,
    manifests: watch::Receiver<Arc<Manifest>>,
    writer: &'a mut W,
    /// What the standby has, or will once it has read what's been sent.
    has: Held,
    /// The last manifest it said its copy is.
    held: watch::Receiver<u64>,
    /// When it was last told the newest manifest's number.
    told: Instant,
    /// The segment last found gone, and since when.
    missing: Option<(Store, u64, Instant)>,
}

impl<W: AsyncWrite + Unpin> Sender<'_, W> {
    async fn run(&mut self) -> io::Result<std::convert::Infallible> {
        let mut sent = 0;
        loop {
            let manifest = Arc::clone(&self.manifests.borrow_and_update());
            if manifest.number != sent && self.send(&manifest).await? {
                sent = manifest.number;
                // One at a time: a standby slower than the primary gets fewer,
                // larger updates, not a queue of them.
                let mut held = self.held.clone();
                self.telling(async { held.wait_for(|&held| held >= sent).await.map(drop) })
                    .await?;
            }
            // For something new, or for a segment that has gone to be gone from
            // the manifest too.
            let mut manifests = self.manifests.clone();
            self.telling(manifests.changed()).await?;
        }
    }

    /// Send all the standby lacks of `manifest`, then `manifest`. `false` if a
    /// segment it names has been removed, so there's a newer one to send.
    async fn send(&mut self, manifest: &Manifest) -> io::Result<bool> {
        // TOAST first, so the copy never has a record without its body.
        let mut lacks = Vec::new();
        for store in [Store::Toast, Store::Wal] {
            for s in manifest.segments(store) {
                let has = self.has.get(&(store, s.seq)).copied();
                // One it doesn't have at all is sent though nothing of it is
                // durable yet: the manifest names it.
                if has.is_none_or(|has| has < s.len) {
                    lacks.push((store, s.seq, has.unwrap_or(0), s.len));
                }
            }
        }
        let to_send = lacks.iter().map(|(.., has, len)| len - has).sum();
        self.primary.link.lock().unwrap().to_send = to_send;
        for (store, seq, mut at, len) in lacks {
            let file = match File::open(store.path(&self.primary.dir, seq)) {
                Ok(file) => file,
                Err(e) if e.kind() == io::ErrorKind::NotFound => {
                    return self.gone(store, seq).map(|()| false);
                }
                Err(e) => return Err(e),
            };
            loop {
                let mut bytes = vec![0; (len - at).min(CHUNK as u64) as usize];
                file.read_exact_at(&mut bytes, at)?;
                let n = bytes.len() as u64;
                let data = Frame::Data {
                    store,
                    seq,
                    offset: at,
                    bytes,
                };
                write_frame(self.writer, &data).await?;
                at += n;
                self.has.insert((store, seq), at);
                {
                    let mut link = self.primary.link.lock().unwrap();
                    link.to_send -= n;
                    link.sent += n;
                }
                if self.told.elapsed() >= self.primary.timing.beat {
                    self.tell().await?;
                }
                if at == len {
                    break;
                }
            }
        }
        self.missing = None;
        write_frame(self.writer, &Frame::Manifest(manifest.clone())).await?;
        // The standby removes the rest.
        self.has.retain(|&(store, seq), _| {
            let segments = manifest.segments(store);
            segments.binary_search_by_key(&seq, |s| s.seq).is_ok()
        });
        Ok(true)
    }

    /// A segment a manifest names isn't there: compaction or GC removed it,
    /// and the next manifest won't name it. An error if later ones still do,
    /// as then something else removed it, and it can't be sent.
    fn gone(&mut self, store: Store, seq: u64) -> io::Result<()> {
        match self.missing {
            Some((s, n, since)) if (s, n) == (store, seq) => {
                if since.elapsed() > self.primary.timing.silence {
                    return Err(io::Error::other(format!(
                        "this server's own {} is missing, so it can't be sent",
                        store.path(&self.primary.dir, seq).display()
                    )));
                }
            }
            _ => self.missing = Some((store, seq, Instant::now())),
        }
        Ok(())
    }

    /// Say how far the primary has got.
    async fn tell(&mut self) -> io::Result<()> {
        let latest = self.manifests.borrow().number;
        self.told = Instant::now();
        write_frame(self.writer, &Frame::Latest(latest)).await
    }

    /// Wait for `what`, telling the standby how far the primary has got
    /// meanwhile. An error if the server has stopped.
    async fn telling<E>(&mut self, what: impl Future<Output = Result<(), E>>) -> io::Result<()> {
        tokio::pin!(what);
        loop {
            let beat = self.told + self.primary.timing.beat;
            tokio::select! {
                done = &mut what => {
                    return done.map_err(|_| io::Error::other("the server has stopped"));
                }
                _ = tokio::time::sleep_until(beat) => self.tell().await?,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn secs(s: u64) -> Duration {
        Duration::from_secs(s)
    }

    /// How far behind is the age of the oldest manifest not held, whichever
    /// others came since.
    #[test]
    fn a_standby_is_behind_by_the_oldest_manifest_it_lacks() {
        let t = Instant::now();
        let mut link = Link::default();
        assert_eq!(link.behind(t), Duration::ZERO);
        // With no standby at all it's behind from the start.
        link.published(1, t);
        link.published(4, t + secs(2));
        link.published(5, t + secs(3));
        assert_eq!(link.behind(t + secs(10)), secs(10));
        link.holds(1);
        assert_eq!(link.behind(t + secs(10)), secs(8));
        // 2 to 4 are one run: only 4 was seen.
        link.holds(3);
        assert_eq!(link.behind(t + secs(10)), secs(8));
        link.holds(4);
        assert_eq!(link.behind(t + secs(10)), secs(7));
        link.holds(5);
        assert_eq!(link.behind(t + secs(10)), Duration::ZERO);
        // A new standby holds nothing until it says so.
        link.welcome(t + secs(10));
        assert_eq!(link.behind(t + secs(11)), secs(1));
        link.holds(5);
        assert!(link.waiting.is_empty());
    }

    /// However long a standby is away, what's kept to say how far behind it
    /// is stays small, and the oldest stays exact.
    #[test]
    fn a_long_absence_keeps_a_bounded_record_of_what_was_missed() {
        let t = Instant::now();
        let mut link = Link::default();
        for n in 1..=100_000 {
            link.published(n, t + Duration::from_millis(n));
        }
        assert!(link.waiting.len() <= MAX_WAITING);
        let now = t + secs(100);
        assert_eq!(link.behind(now), now - (t + Duration::from_millis(1)));
        // Caught up halfway, it reads no more than a little high.
        link.holds(50_000);
        let (is, reads) = (secs(50), link.behind(now));
        assert!(reads >= is - secs(1) && reads < is + secs(1), "{reads:?}");
    }
}
