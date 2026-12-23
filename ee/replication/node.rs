//! A server that has a peer (`--peer`): one of two, of which one is the primary
//! (`ee/docs/replication.md`, "Changing roles"). Which this is, its directory
//! says ([`tuber::standby`]), and this runs whatever that calls for: the server
//! ([`Node::serve`]), or a standby's receiver ([`Node::stand_by`]). When the
//! directory changes, by a request or because the peer has replaced this one,
//! it goes on with the other in the same process.
//!
//! **A primary asks its peer before it serves, and goes on asking**
//! ([`Own::hears`]). That's what keeps an old one that comes back from handing
//! out old jobs. It doesn't when it can't reach the other, or a primary couldn't
//! restart while its standby was down.

use std::io;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use jiff::Timestamp;
use tokio::sync::watch;
use tuber::cmd_status::{self, Answer};
use tuber::mirror::{Hub, Reports};
use tuber::net::HttpAddr;
use tuber::server::{EXIT_WAL_FAILED, ServerConfig, Status, told_to};
use tuber::standby::{self, Ask, DirId, MirrorFile, Refused, Request, State, Whose};
use tuber::wal::{Damaged, DirLock};

use super::Timing;
use super::check::{Checked, Checks};
use super::copy::Copy;
use super::follower::{Follower, Progress};
use super::primary::{Door, Primary};

/// How often a primary asks its peer.
const ASK: Duration = Duration::from_secs(5);
/// How often to ask when the answer keeps this server from serving.
const ASK_AGAIN: Duration = Duration::from_secs(1);
/// How often to look for a request.
const LOOK: Duration = Duration::from_millis(500);

/// A server with a peer, ready to run.
pub struct Node {
    config: ServerConfig,
    dir: PathBuf,
    /// The other server, as given, and where its `/status` is.
    peer: String,
    status_at: HttpAddr,
    follower: Follower,
    /// How often a standby checks that it can be promoted.
    check_every: Duration,
    door: Arc<Door>,
    /// The last request acted on, so it isn't again.
    seen: Option<Timestamp>,
    /// Why the directory couldn't be made a primary's, once a start has tried.
    failed: Option<String>,
    /// That it's damaged, if that's why: what the next `/status` says, and a
    /// reason to copy everything again.
    damaged: Option<Checked>,
}

/// What to do now.
enum Next {
    /// Start the server.
    Serve,
    /// The directory has changed: see what it makes this server.
    Look,
    Stop,
}

/// When the process has been told to stop.
type Stop = Option<watch::Receiver<bool>>;

impl Node {
    /// The server that `config` describes, whose directory is `dir`, and whose
    /// peer comes to `door`. As a standby, it checks its copy every
    /// `check_every`.
    pub fn new(
        config: ServerConfig,
        dir: PathBuf,
        peer: &str,
        check_every: Duration,
        door: Arc<Door>,
    ) -> io::Result<Node> {
        Ok(Node {
            config,
            dir,
            peer: peer.to_string(),
            status_at: tuber::net::peer_addr(peer, "/status")?,
            follower: Follower::new(peer)?,
            check_every,
            door,
            seen: None,
            failed: None,
            damaged: None,
        })
    }

    fn status(&self) -> &Arc<Status> {
        &self.config.status
    }

    /// Be whichever server the directory says, until the process is told to
    /// stop.
    pub async fn run(mut self) -> io::Result<()> {
        let mut stop = signalled(Arc::clone(self.status()))?;
        tuber::server::open_metrics(&self.config, self.status()).await;
        // It's open for good, whatever this server is.
        self.config.metrics_port = None;
        tracing::warn!(
            "tuber v{}: one of two servers, the other at {}. Replication is EXPERIMENTAL: it may \
             lose or duplicate data, and is not for production use",
            env!("CARGO_PKG_VERSION"),
            self.peer,
        );
        loop {
            // Free by the time there's a server to start, which takes it.
            let next = {
                let lock = DirLock::take(&self.dir)?;
                match Whose::is(&self.dir) {
                    Ok(Whose::Primarys) => self.before_serving(&lock, &mut stop).await?,
                    Ok(Whose::Standbys(file)) if self.goes_on_promoting(&file).await? => {
                        Next::Serve
                    }
                    Ok(Whose::Nobodys | Whose::Standbys(_)) => {
                        self.stand_by(lock, &mut stop).await?
                    }
                    // It says why, and waits to be told what to do about it.
                    Err(e) if e.get_ref().is_some_and(|e| e.is::<Refused>()) => {
                        self.stand_by(lock, &mut stop).await?
                    }
                    Err(e) => return Err(e),
                }
            };
            let next = match next {
                Next::Serve => self.serve(&mut stop).await?,
                next => next,
            };
            if let Next::Stop = next {
                tracing::info!("stopping");
                return Ok(());
            }
        }
    }

    async fn ask(&self) -> io::Result<Answer> {
        let asked = cmd_status::ask(&self.status_at).await;
        if let Err(e) = &asked {
            tracing::debug!("the other server doesn't say what it is: {e}");
        }
        asked
    }

    /// Whether the other server leaves this one free to be promoted, or why not.
    async fn peer_has_stopped(&self) -> Result<(), String> {
        cmd_status::lets_another_be_promoted(&self.ask().await, &self.peer)
    }

    /// The directory is a primary's: ask the peer whether it still is, until
    /// there's nothing against serving from it.
    async fn before_serving(&mut self, lock: &DirLock, stop: &mut Stop) -> io::Result<Next> {
        let own = Own {
            id: DirId::read(&self.dir)?,
            generation: tuber::wal::generation_in(&self.dir)?,
        };
        self.status().report_mirror(Arc::new(own));
        self.status().starting();
        self.status().progress.set("asking its peer");
        let mut said = Said::default();
        loop {
            let answer = tokio::select! {
                answer = self.ask() => answer,
                _ = told_to(stop) => return Ok(Next::Stop),
            };
            match own.hears(answer.as_ref().ok()) {
                Verdict::Serve => return Ok(Next::Serve),
                Verdict::Ignore(why) => {
                    said.error(&self.peer, &why);
                    return Ok(Next::Serve);
                }
                Verdict::Wait(why) => said.error(
                    &self.peer,
                    &format!("{why}. This server serves nothing until that changes"),
                ),
                Verdict::Replaced(generation) => {
                    self.replaced(generation, lock)?;
                    return Ok(Next::Look);
                }
            }
            tokio::select! {
                _ = tokio::time::sleep(ASK_AGAIN) => {}
                _ = told_to(stop) => return Ok(Next::Stop),
            }
        }
    }

    /// Write down that the peer, of a newer `generation`, is the primary now, so
    /// that this server knows it without asking. The caller has the lock.
    fn replaced(&self, generation: u32, _lock: &DirLock) -> io::Result<()> {
        let dir = self.dir.display();
        tracing::error!(
            "{} is the primary now, at generation {generation}: this server has been replaced, \
             and serves nothing. `tuber resync -b {dir}` makes it the other's standby, and throws \
             away what only it has. To go back to it instead, stop the other and `tuber promote \
             -b {dir}`",
            self.peer
        );
        // Asked of the primary this was. Not to be done to what it is now.
        Request::remove(&self.dir)?;
        let file = MirrorFile {
            from: self.peer.clone(),
            state: State::Replaced { generation },
        };
        file.write(&self.dir)
    }

    /// Whether `file` is of a promotion that was cut short, to be finished now.
    /// Not one that failed ([`Request::goes_on_promoting`]). Nor if the other
    /// server has come back meanwhile: it may have been made the primary again.
    async fn goes_on_promoting(&mut self, file: &MirrorFile) -> io::Result<bool> {
        if !matches!(file.state, State::Promoting { .. }) || self.failed.is_some() {
            return Ok(false);
        }
        if let Err(why) = Request::goes_on_promoting(&self.dir)? {
            tracing::warn!("this server isn't made the primary, as it once was to be: {why}");
            self.failed = Some(why);
            return Ok(false);
        }
        let Err(why) = self.peer_has_stopped().await else {
            return Ok(true);
        };
        self.not_promoted(why)?;
        Ok(false)
    }

    /// It couldn't be promoted, and won't be until that's asked for again.
    fn not_promoted(&mut self, why: String) -> io::Result<()> {
        tracing::error!("this server can't be made the primary: {why}");
        if let Some(request) = Request::pending(&self.dir)? {
            request.fail(&self.dir, &why)?;
        }
        self.failed = Some(why);
        Ok(())
    }

    /// Be the server, until it stops or is replaced.
    async fn serve(&mut self, stop: &mut Stop) -> io::Result<Next> {
        let hub = Hub::new();
        if let Some(id) = DirId::read(&self.dir)? {
            hub.set_id(id);
        }
        let now = tuber::wal::generation_in(&self.dir)?;
        let starts_at = match Whose::is(&self.dir)? {
            Whose::Standbys(file) => file.promoted_generation(now),
            Whose::Primarys | Whose::Nobodys => now,
        };
        let timing = Timing::default();
        let primary = Primary::new(&self.dir, Arc::clone(&hub), timing, Some(starts_at));
        hub.report_with(Arc::clone(&primary) as Arc<dyn Reports>);
        let (end, ending) = watch::channel(false);
        let config = ServerConfig {
            mirror: Some(Arc::clone(&hub)),
            stop: Some(ending),
            ..self.config.clone()
        };
        let watching = tokio::spawn(Arc::clone(&primary).watch_manifests());
        self.door.leads_to(Some(primary));
        let mut newer = None;
        let served = {
            let server = tuber::server::run(config);
            tokio::pin!(server);
            loop {
                tokio::select! {
                    served = &mut server => break served,
                    generation = self.is_replaced(&hub), if newer.is_none() => {
                        tracing::error!(
                            "{} is at generation {generation}, newer than this server's: stopping",
                            self.peer
                        );
                        newer = Some(generation);
                        end.send_replace(true);
                    }
                    // It listens for signals itself, but only from when it
                    // serves.
                    _ = told_to(stop), if !*end.borrow() => {
                        end.send_replace(true);
                    }
                }
            }
        };
        self.door.leads_to(None);
        watching.abort();
        match (served, newer) {
            (Ok(()), None) => Ok(Next::Stop),
            (Ok(()), Some(generation)) => {
                self.replaced(generation, &DirLock::take(&self.dir)?)?;
                Ok(Next::Look)
            }
            // A start that was to promote it, and didn't. What was asked of it
            // needs asking differently, so it stays to be asked.
            (Err(e), _) if standby::is_standbys(&self.dir)? => {
                if e.get_ref().is_some_and(|e| e.is::<Damaged>()) {
                    // As a check of it would have found.
                    self.damaged = Some(Checked::damaged(e.to_string()));
                }
                self.not_promoted(e.to_string())?;
                Ok(Next::Look)
            }
            (Err(e), _) => Err(e),
        }
    }

    /// Go on asking the peer while this server serves, until it turns out to
    /// have replaced it. Its generation.
    async fn is_replaced(&self, hub: &Hub) -> u32 {
        let mut said = Said::default();
        loop {
            let latest = hub.latest();
            // Not before the start has read, or raised, its own.
            if latest.number > 0 {
                let own = Own {
                    id: hub.id(),
                    generation: latest.generation,
                };
                match own.hears(self.ask().await.as_ref().ok()) {
                    Verdict::Serve => said = Said::default(),
                    Verdict::Ignore(why) | Verdict::Wait(why) => said.error(&self.peer, &why),
                    Verdict::Replaced(generation) => return generation,
                }
            }
            tokio::time::sleep(ASK).await;
        }
    }

    /// Serve nothing: follow the peer if it's a primary, once it is, until
    /// something else is asked for.
    async fn stand_by(&mut self, lock: DirLock, stop: &mut Stop) -> io::Result<Next> {
        let progress = Arc::new(Progress::new());
        let reports = Arc::clone(&progress) as Arc<dyn Reports>;
        self.status().not_serving(reports);
        let (dir, peer) = (self.dir.clone(), self.peer.clone());
        let opening = tokio::task::spawn_blocking(move || Copy::open(lock, &dir, &peer));
        let mut copy = opening.await??;
        if let (Some(why), Some(unfit)) = (&self.failed, copy.unfit()) {
            let why = format!("it couldn't be made the primary ({why}), and {unfit}");
            copy.give_up(why);
        }
        progress.holds(&copy);
        if let Some(damaged) = self.damaged.take() {
            progress.checked(damaged);
        }
        let mut checks = Checks::new(&self.dir, self.check_every, &self.config);
        loop {
            let (end, ending) = watch::channel(false);
            let checking = tokio::spawn(checks.run(Arc::clone(&progress), Some(ending.clone())));
            let (left, followed, asked) = {
                let following = self.follower.follow(copy, &progress, Some(ending));
                tokio::pin!(following);
                tokio::select! {
                    // Only the disk ends it before it's told to.
                    (copy, followed) = &mut following => (copy, followed, None),
                    asked = self.asked() => {
                        end.send_replace(true);
                        let (copy, followed) = following.await;
                        (copy, followed, Some(asked?))
                    }
                    _ = told_to(stop) => {
                        end.send_replace(true);
                        let (copy, followed) = following.await;
                        (copy, followed, None)
                    }
                }
            };
            copy = left;
            // Whatever comes next has the directory, and the memory, to itself.
            end.send_replace(true);
            checks = checking.await.expect("checking doesn't panic");
            if let Err(failed) = followed {
                tracing::error!(
                    "the standby's disk failed: {failed}; exiting with status {EXIT_WAL_FAILED} \
                     to go on from what's on it"
                );
                std::process::exit(EXIT_WAL_FAILED);
            }
            let Some(request) = asked else {
                return Ok(Next::Stop);
            };
            self.seen = Some(request.at);
            match request.ask {
                // The follower goes by what's asked in the directory.
                Ask::Resync => {
                    tracing::warn!(
                        "asked to empty {} and copy everything from {}",
                        self.dir.display(),
                        self.peer
                    );
                    if let Some(why) = progress.needs_resync() {
                        copy.give_up(why);
                    }
                    checks.soon();
                }
                Ask::Promote { .. } => match self.peer_has_stopped().await {
                    Ok(()) => {
                        self.failed = None;
                        return Ok(Next::Serve);
                    }
                    Err(why) => {
                        tracing::error!("not made the primary, as was asked: {why}");
                        request.fail(&self.dir, &why)?;
                    }
                },
            }
        }
    }

    /// Wait for something to be asked of the directory that hasn't been acted on.
    async fn asked(&self) -> io::Result<Request> {
        loop {
            if let Some(request) = Request::pending(&self.dir)?
                && Some(request.at) != self.seen
            {
                return Ok(request);
            }
            tokio::time::sleep(LOOK).await;
        }
    }
}

/// `true` once the process gets a SIGINT or a SIGTERM. A start isn't to be
/// waited for: one ends that at once, as it does any server's.
fn signalled(status: Arc<Status>) -> io::Result<Stop> {
    use tokio::signal::unix::{SignalKind, signal};
    let mut int = signal(SignalKind::interrupt())?;
    let mut term = signal(SignalKind::terminate())?;
    let (told, stop) = watch::channel(false);
    tokio::spawn(async move {
        let signal = tokio::select! {
            _ = int.recv() => SignalKind::interrupt(),
            _ = term.recv() => SignalKind::terminate(),
        };
        if status.is_starting() {
            tuber::server::die_of(signal.as_raw_value());
        }
        told.send_replace(true);
    });
    Ok(Some(stop))
}

/// What was last said about the peer, so it isn't said every few seconds.
#[derive(Default)]
struct Said(Option<String>);

impl Said {
    fn error(&mut self, peer: &str, why: &str) {
        if self.0.as_deref() != Some(why) {
            tracing::error!("{peer} {why}");
            self.0 = Some(why.to_string());
        }
    }
}

/// What a primary's directory is, to compare with the peer's.
#[derive(Clone, Copy, Debug)]
struct Own {
    /// `None` before its first start with a standby in mind.
    id: Option<DirId>,
    generation: u32,
}

/// What the peer's answer means for a primary.
#[derive(Debug, PartialEq, Eq)]
enum Verdict {
    /// There's nothing against serving.
    Serve,
    /// Nor is there here, but the peer isn't one, and this is why.
    Ignore(String),
    /// Not to serve for now, and why. One that serves already goes on.
    Wait(String),
    /// The peer is the primary, at this generation.
    Replaced(u32),
}

impl Own {
    fn hears(&self, answer: Option<&Answer>) -> Verdict {
        // One with an empty directory has neither, and no other server has an
        // id.
        let Some(Answer {
            state,
            generation: Some(theirs),
            id: Some(id),
            ..
        }) = answer
        else {
            return Verdict::Serve;
        };
        let ours = self.generation;
        // It may have replaced this one, and there's no telling.
        if self.id.is_none() && *theirs > ours {
            return Verdict::Wait(format!(
                "is at generation {theirs}, newer than this one's, {ours}, and may have replaced \
                 this server: this directory has no id to tell by, as no tuber since 0.37.0 has \
                 served from it with --replication-listen. If it has, stop this one, empty its \
                 directory, and start it again, to copy everything from the other. If it's \
                 another queue's server, correct --peer"
            ));
        }
        if self.id != Some(*id) {
            return Verdict::Ignore(format!(
                "is another queue's server, by its directory's id, {id}, so what it says counts \
                 for nothing: check --peer"
            ));
        }
        match theirs.cmp(&ours) {
            // Not a primary yet, and may not become one.
            std::cmp::Ordering::Greater if state == "starting" => Verdict::Wait(format!(
                "is starting at generation {theirs}, newer than this one's, {ours}"
            )),
            std::cmp::Ordering::Greater => Verdict::Replaced(*theirs),
            // `stuck` is serving too, or was.
            std::cmp::Ordering::Equal
                if matches!(
                    state.as_str(),
                    "primary" | "draining" | "stopping" | "stuck"
                ) =>
            {
                Verdict::Wait(format!(
                    "is a primary too, at the same generation, {ours}: was one directory copied \
                     from the other by hand, or is --peer this server itself? Stop the one that \
                     isn't to serve, and empty its directory"
                ))
            }
            _ => Verdict::Serve,
        }
    }
}

/// While it asks, its peer may be asking it.
impl Reports for Own {
    fn status(&self) -> String {
        "{}".into()
    }

    fn generation(&self) -> Option<u32> {
        Some(self.generation)
    }

    fn id(&self) -> Option<DirId> {
        self.id
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ID: DirId = DirId([1; 16]);

    fn answer(state: &str, generation: Option<u32>, id: Option<DirId>) -> Answer {
        Answer {
            state: state.into(),
            generation,
            id,
            ..Answer::default()
        }
    }

    /// What a primary's directory at generation 3 does about each answer.
    #[test]
    fn a_primary_gives_way_only_to_a_newer_generation_of_its_own_queue() {
        let own = Own {
            id: Some(ID),
            generation: 3,
        };
        let hears = |state, generation| own.hears(Some(&answer(state, generation, Some(ID))));
        assert_eq!(own.hears(None), Verdict::Serve);
        for state in ["primary", "draining", "stopping", "stuck", "standby"] {
            assert_eq!(hears(state, Some(4)), Verdict::Replaced(4), "{state}");
            assert_eq!(hears(state, Some(2)), Verdict::Serve, "{state}");
            assert_eq!(hears(state, None), Verdict::Serve, "{state}");
        }
        // It may yet fail to start.
        assert!(matches!(hears("starting", Some(4)), Verdict::Wait(_)));

        for state in ["primary", "draining", "stopping", "stuck"] {
            assert!(matches!(hears(state, Some(3)), Verdict::Wait(_)), "{state}");
        }
        for state in ["starting", "standby", "replaced"] {
            assert_eq!(hears(state, Some(3)), Verdict::Serve, "{state}");
        }
        assert_eq!(
            own.hears(Some(&answer("waiting", None, None))),
            Verdict::Serve
        );
    }

    #[test]
    fn another_queues_server_is_ignored_whatever_its_generation() {
        let own = Own {
            id: Some(ID),
            generation: 3,
        };
        let other = Some(DirId([2; 16]));
        for generation in [2, 3, 4] {
            let heard = own.hears(Some(&answer("primary", Some(generation), other)));
            assert!(matches!(heard, Verdict::Ignore(_)), "{heard:?}");
        }
    }

    /// One that has never had a standby, nor been one, has no id. Nor does an old
    /// primary's from before 0.37.0, which a newer one may have replaced.
    #[test]
    fn with_no_id_a_primary_does_not_serve_beside_a_newer_generation() {
        let own = Own {
            id: None,
            generation: 3,
        };
        let hears = |state, generation| own.hears(Some(&answer(state, generation, Some(ID))));
        for state in ["primary", "starting", "stuck", "standby"] {
            let heard = hears(state, Some(4));
            assert!(matches!(heard, Verdict::Wait(_)), "{state}: {heard:?}");
            for generation in [2, 3] {
                let heard = hears(state, Some(generation));
                assert!(matches!(heard, Verdict::Ignore(_)), "{state}: {heard:?}");
            }
        }
        assert_eq!(own.hears(None), Verdict::Serve);
        assert_eq!(hears("waiting", None), Verdict::Serve);
    }
}
