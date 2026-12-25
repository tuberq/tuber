//! What `GET /status` answers: whether to send clients to this server, and
//! if not, why. `GET /live` answers the same with a code for whether to leave
//! it running ([`Report::live`]).
//!
//! The queue's listener opens only once the server can serve, so a client
//! given two addresses finds the one that's up by trying them. That leaves a
//! loading server looking like a dead one, though, and an open port doesn't
//! mean the engine behind it works. So the HTTP port opens before the WAL is
//! read, and a serving server's engine is asked.

use std::collections::VecDeque;
use std::sync::Mutex;

use super::*;
use crate::mirror::Reports;
use crate::progress::{Progress, Step};

/// How long the engine has to answer before it's called stuck. A client's
/// command would be waiting as long, and health checks commonly give up after
/// 2 to 5 seconds, so it's under those.
const ENGINE_TIMEOUT: Duration = Duration::from_secs(1);

/// What the HTTP endpoints know of the server. One for the process, whatever it
/// does in turn: a standby that's promoted starts a server, and one that's
/// replaced stops it.
#[derive(Default)]
pub struct Status {
    /// What the start is doing, until it's done.
    pub progress: Progress,
    phase: Mutex<Phase>,
    queue_addr: Mutex<Option<String>>,
    /// What the server says of its place beside another, if it has one.
    mirror: Mutex<Option<Arc<dyn Reports>>>,
}

#[derive(Default)]
enum Phase {
    #[default]
    Starting,
    /// With the way to ask the engine. Weak, since the engine stops once no
    /// sender is left, and its state has this: a strong one would keep the
    /// engine, and the WAL's lock, for good.
    Serving(mpsc::WeakSender<EngineMsg>),
    Stopping,
    /// Serves nothing until something changes: a standby, or what else its
    /// [`Reports::state`] says.
    NotServing,
}

/// What the engine says of itself.
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct Health {
    pub(super) draining: bool,
    /// How much of `--max-jobs-size` is used, as [`percent`], or of what the
    /// container's memory limit allows ([`backstop`]) if that's higher. `None`
    /// when there's neither.
    pub(super) memory_percent: Option<f64>,
    /// As `memory_percent`, for `--max-storage-bytes`.
    pub(super) storage_percent: Option<f64>,
    /// Jobs refused in the last [`RECENT_MINUTES`] for want of either.
    pub(super) refused: u64,
    /// The WAL's generation, which a promotion bumps (`Wal::generation`).
    /// `None` without `-b`.
    pub(super) generation: Option<u32>,
}

/// How full something is: at 100, there's no room for another job.
pub(super) fn percent(used: u64, limit: u64) -> f64 {
    if limit == 0 {
        return 100.0;
    }
    100.0 * used as f64 / limit as f64
}

/// How far back [`RecentCount`] counts. A monitor that looks every minute or
/// five, and wants to see something twice before it says so, has time to.
const RECENT_MINUTES: u64 = 15;

/// How many there were in the last [`RECENT_MINUTES`]: each minute that had
/// any, oldest first, and its count.
#[derive(Default)]
pub(super) struct RecentCount(VecDeque<(u64, u64)>);

impl RecentCount {
    /// One more, in `minute`, which never goes back.
    pub(super) fn add(&mut self, minute: u64) {
        match self.0.back_mut() {
            Some((last, count)) if *last == minute => *count += 1,
            _ => {
                self.0.push_back((minute, 1));
                if self.0.len() as u64 > RECENT_MINUTES {
                    self.0.pop_front();
                }
            }
        }
    }

    pub(super) fn total(&self, minute: u64) -> u64 {
        self.0
            .iter()
            .filter(|(then, _)| then + RECENT_MINUTES > minute)
            .map(|(_, count)| count)
            .sum()
    }
}

/// An answer to `GET /status`.
#[derive(Debug, PartialEq, Eq)]
pub struct Report {
    pub code: u16,
    pub json: String,
}

/// Send clients here.
const SERVING: u16 = 200;
/// Don't, but there's nothing wrong.
const NOT_SERVING: u16 = 503;
/// Something's wrong, and a restart is the likeliest thing to fix it.
const BROKEN: u16 = 500;

impl Report {
    fn new(code: u16, state: &str) -> Self {
        Report {
            code,
            json: format!(r#"{{"state":"{state}"}}"#),
        }
    }

    /// The code for `/live`, which asks only whether to leave the process
    /// running: yes, unless it's broken. A supervisor that went by
    /// [`Self::code`] would restart a standby for being one, and a server
    /// partway through a long start.
    pub fn live(&self) -> u16 {
        match self.code {
            BROKEN => BROKEN,
            _ => SERVING,
        }
    }

    fn starting(step: Option<Step>) -> Self {
        let mut report = Self::new(NOT_SERVING, "starting");
        if let Some(Step { name, percent }) = step {
            report.add("step", &format!(r#""{name}""#));
            if let Some(percent) = percent {
                report.add("percent", &percent.to_string());
            }
        }
        report
    }

    /// For a server whose engine answered. Being full doesn't change its
    /// state or its code: its workers still need it, to empty it, and a
    /// restart wouldn't.
    fn of(health: Health) -> Self {
        let mut report = if health.draining {
            Self::new(NOT_SERVING, "draining")
        } else {
            Self::new(SERVING, "primary")
        };
        // Two servers answering `primary` with different generations means
        // a promotion while the old primary still served: a split.
        if let Some(generation) = health.generation {
            report.add("generation", &generation.to_string());
        }
        let (memory, storage) = (health.memory_percent, health.storage_percent);
        // The one that fills first is the one that matters.
        let full = memory.into_iter().chain(storage).reduce(f64::max);
        for (key, percent) in [
            ("percent_full", full),
            ("memory_percent", memory),
            ("storage_percent", storage),
        ] {
            if let Some(percent) = percent {
                report.add(key, &format!("{percent:.1}"));
            }
        }
        report.add("refused_15m", &health.refused.to_string());
        report
    }

    fn add(&mut self, key: &str, value: &str) {
        self.json.pop();
        self.json += &format!(r#","{key}":{value}}}"#);
    }
}

impl Status {
    /// Where the queue listens, once it does: `/metrics` gathers from there.
    pub fn queue_addr(&self) -> Option<String> {
        self.queue_addr.lock().unwrap().clone()
    }

    pub fn set_queue_addr(&self, addr: String) {
        *self.queue_addr.lock().unwrap() = Some(addr);
    }

    /// Have `/status` and `/metrics` say what `reports` does from now on.
    pub fn report_mirror(&self, reports: Arc<dyn Reports>) {
        *self.mirror.lock().unwrap() = Some(reports);
    }

    fn mirror(&self) -> Option<Arc<dyn Reports>> {
        self.mirror.lock().unwrap().clone()
    }

    /// A server is starting, perhaps not this process's first.
    pub fn starting(&self) {
        self.progress.clear();
        *self.phase.lock().unwrap() = Phase::Starting;
    }

    /// There's no server for now, and `reports` says why.
    pub fn not_serving(&self, reports: Arc<dyn Reports>) {
        self.report_mirror(reports);
        *self.queue_addr.lock().unwrap() = None;
        *self.phase.lock().unwrap() = Phase::NotServing;
    }

    pub fn is_starting(&self) -> bool {
        matches!(*self.phase.lock().unwrap(), Phase::Starting)
    }

    pub fn is_not_serving(&self) -> bool {
        matches!(*self.phase.lock().unwrap(), Phase::NotServing)
    }

    /// The link's part of `/metrics`: empty without one.
    pub fn mirror_metrics(&self) -> String {
        self.mirror().map(|m| m.metrics()).unwrap_or_default()
    }

    pub(super) fn serving(&self, engine: &mpsc::Sender<EngineMsg>) {
        *self.phase.lock().unwrap() = Phase::Serving(engine.downgrade());
    }

    pub(super) fn stopping(&self) {
        *self.phase.lock().unwrap() = Phase::Stopping;
    }

    /// The engine, while the server serves, for a connection from the HTTP
    /// front: `None` while it starts or stops, or once the engine is gone.
    pub(super) fn engine(&self) -> Option<mpsc::Sender<EngineMsg>> {
        match &*self.phase.lock().unwrap() {
            Phase::Serving(engine) => engine.upgrade(),
            Phase::Starting | Phase::Stopping | Phase::NotServing => None,
        }
    }

    pub async fn report(&self) -> Report {
        let mirror = self.mirror();
        let (mut report, has_generation) = self.state(mirror.as_deref()).await;
        let Some(mirror) = mirror else {
            return report;
        };
        // Where a serving one has it, so that a monitor, or the other server,
        // can compare the two.
        if !has_generation && let Some(generation) = mirror.generation() {
            report.add("generation", &generation.to_string());
        }
        if let Some(id) = mirror.id() {
            report.add("id", &format!(r#""{id}""#));
        }
        report.add("mirror", &mirror.status());
        report
    }

    /// The state, and whether it says the WAL's generation.
    async fn state(&self, mirror: Option<&dyn Reports>) -> (Report, bool) {
        let engine = match &*self.phase.lock().unwrap() {
            Phase::Starting => return (Report::starting(self.progress.get()), false),
            Phase::Serving(engine) => engine.clone(),
            Phase::Stopping => return (Report::new(NOT_SERVING, "stopping"), false),
            Phase::NotServing => {
                let state = mirror.map_or("standby", |m| m.state());
                return (Report::new(NOT_SERVING, state), false);
            }
        };
        match tokio::time::timeout(ENGINE_TIMEOUT, ask(&engine)).await {
            Ok(Some(health)) => (Report::of(health), health.generation.is_some()),
            // Too slow to answer, or gone.
            Ok(None) | Err(_) => (Report::new(BROKEN, "stuck"), false),
        }
    }
}

/// `None` if the engine is gone. It answers in turn with clients' commands,
/// so it's as slow to answer as it is to serve.
async fn ask(engine: &mpsc::WeakSender<EngineMsg>) -> Option<Health> {
    let engine = engine.upgrade()?;
    let (reply_tx, reply_rx) = oneshot::channel();
    let msg = EngineMsg {
        conn_id: 0,
        payload: EnginePayload::Health { reply_tx },
    };
    engine.send(msg).await.ok()?;
    reply_rx.await.ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn starting_says_how_far_it_has_got() {
        let status = Status::default();
        let mut says = vec![status.report().await.json];
        status.progress.set_fraction("reading WAL", 42, 100);
        says.push(status.report().await.json);
        status.progress.set("restoring jobs");
        says.push(status.report().await.json);
        assert_eq!(
            says,
            [
                r#"{"state":"starting"}"#,
                r#"{"state":"starting","step":"reading WAL","percent":42}"#,
                r#"{"state":"starting","step":"restoring jobs"}"#,
            ]
        );
    }

    /// The HTTP front gets the engine only while the server serves.
    #[test]
    fn the_engine_is_lent_only_while_serving() {
        let status = Status::default();
        assert!(status.engine().is_none(), "starting");
        let (tx, _rx) = mpsc::channel(1);
        status.serving(&tx);
        assert!(status.engine().is_some(), "serving");
        status.stopping();
        assert!(status.engine().is_none(), "stopping");
    }

    #[tokio::test]
    async fn a_dead_engine_is_stuck() {
        let status = Status::default();
        let (tx, rx) = mpsc::channel(8);
        status.serving(&tx);
        drop(rx);
        assert_eq!(status.report().await, Report::new(500, "stuck"));
    }

    /// Alive, but not reading its messages.
    #[tokio::test]
    async fn an_engine_that_does_not_answer_is_stuck() {
        let status = Status::default();
        let (tx, _rx) = mpsc::channel(1);
        status.serving(&tx);
        // One waits for an answer. The other can't even ask: the channel is
        // full.
        let (a, b) = tokio::join!(status.report(), status.report());
        assert_eq!(a, Report::new(500, "stuck"));
        assert_eq!(b, Report::new(500, "stuck"));
    }

    #[test]
    fn it_says_how_full_the_server_is() {
        let health = Health {
            memory_percent: Some(8.04),
            storage_percent: Some(62.36),
            refused: 3,
            ..Default::default()
        };
        assert_eq!(
            Report::of(health).json,
            r#"{"state":"primary","percent_full":62.4,"memory_percent":8.0,"storage_percent":62.4,"refused_15m":3}"#
        );
        // Without `-b`.
        let health = Health {
            storage_percent: None,
            ..health
        };
        assert_eq!(
            Report::of(health).json,
            r#"{"state":"primary","percent_full":8.0,"memory_percent":8.0,"refused_15m":3}"#
        );
        // With no limits at all.
        assert_eq!(
            Report::of(Health::default()).json,
            r#"{"state":"primary","refused_15m":0}"#
        );
    }

    /// Right after the state, since it says which server this is, and only
    /// with `-b`.
    #[test]
    fn it_says_which_generation_it_is() {
        let health = Health {
            generation: Some(2),
            ..Default::default()
        };
        assert_eq!(
            Report::of(health).json,
            r#"{"state":"primary","generation":2,"refused_15m":0}"#
        );
        let draining = Health {
            draining: true,
            ..health
        };
        assert_eq!(
            Report::of(draining).json,
            r#"{"state":"draining","generation":2,"refused_15m":0}"#
        );
    }

    struct Link;
    impl Reports for Link {
        fn status(&self) -> String {
            r#"{"connected":true}"#.into()
        }
        fn metrics(&self) -> String {
            "tuber_mirror_connected 1\n".into()
        }
        fn generation(&self) -> Option<u32> {
            Some(3)
        }
    }

    /// What `/live` answers `request` with, as the metrics port and the HTTP
    /// front do.
    async fn live(status: &Status, request: &str) -> String {
        let mut reply = Vec::new();
        crate::metrics::respond(request, status, &mut reply)
            .await
            .unwrap();
        String::from_utf8(reply).unwrap()
    }

    /// Only a stuck server is one to restart. The rest are waiting, or doing
    /// what they were told.
    #[tokio::test]
    async fn live_fails_only_a_stuck_server() {
        let status = Status::default();
        let get = "GET /live HTTP/1.1";
        let reply = live(&status, get).await;
        assert!(reply.starts_with("HTTP/1.1 200 OK\r\n"), "{reply}");
        assert!(
            reply.ends_with("\r\n\r\n{\"state\":\"starting\"}\n"),
            "{reply}"
        );
        assert!(
            live(&status, "HEAD /live HTTP/1.1")
                .await
                .ends_with("\r\n\r\n")
        );

        let (tx, rx) = mpsc::channel(8);
        status.serving(&tx);
        drop(rx);
        let reply = live(&status, get).await;
        assert!(reply.starts_with("HTTP/1.1 500 "), "{reply}");
        assert!(reply.contains("stuck"), "{reply}");

        status.stopping();
        assert!(live(&status, get).await.starts_with("HTTP/1.1 200 "));
        status.not_serving(Arc::new(Link));
        assert!(live(&status, get).await.starts_with("HTTP/1.1 200 "));
    }

    /// A standby is never one to send clients to, and says which generation
    /// its copy is where a primary says its own.
    #[tokio::test]
    async fn a_standby_reports_its_link_and_its_copys_generation() {
        let status = Status::default();
        status.not_serving(Arc::new(Link));
        let json = r#"{"state":"standby","generation":3,"mirror":{"connected":true}}"#;
        let expected = Report {
            code: 503,
            json: json.into(),
        };
        assert_eq!(status.report().await, expected);
        assert!(status.engine().is_none());
    }

    /// The link's state never changes the primary's own, or its code.
    #[tokio::test]
    async fn a_primary_adds_its_link_to_what_it_says() {
        let status = Status::default();
        status.report_mirror(Arc::new(Link));
        assert_eq!(
            status.report().await.json,
            r#"{"state":"starting","generation":3,"mirror":{"connected":true}}"#
        );
    }

    /// One process, which serves nothing, then starts a server, then stops it.
    #[tokio::test]
    async fn a_status_follows_the_server_from_one_role_to_the_next() {
        struct Waiting;
        impl Reports for Waiting {
            fn status(&self) -> String {
                "{}".into()
            }
            fn state(&self) -> &'static str {
                "waiting"
            }
            fn id(&self) -> Option<crate::standby::DirId> {
                Some(crate::standby::DirId([10; 16]))
            }
        }
        let status = Status::default();
        let waiting = r#"{"state":"waiting","id":"0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a","mirror":{}}"#;
        status.not_serving(Arc::new(Waiting));
        assert_eq!(status.report().await.json, waiting);

        status.report_mirror(Arc::new(Link));
        status.starting();
        status.progress.set("reading");
        assert!(status.report().await.json.contains(r#""step":"reading""#));
        let (tx, _rx) = mpsc::channel(8);
        status.serving(&tx);
        status.set_queue_addr("127.0.0.1:1".into());
        assert!(status.engine().is_some());

        status.not_serving(Arc::new(Waiting));
        assert_eq!(status.report().await.json, waiting);
        assert!(status.engine().is_none() && status.queue_addr().is_none());
        // Not what the first start was at.
        status.starting();
        assert!(!status.report().await.json.contains("step"));
    }

    #[test]
    fn a_full_server_still_serves() {
        let health = Health {
            memory_percent: Some(100.0),
            refused: 9,
            ..Default::default()
        };
        assert_eq!(Report::of(health).code, 200);
    }

    /// `inf` and `NaN` aren't JSON.
    #[test]
    fn a_limit_of_nothing_is_full() {
        assert_eq!(percent(0, 0), 100.0);
        assert_eq!(percent(5, 0), 100.0);
    }

    #[test]
    fn a_recent_count_forgets_after_15_minutes() {
        let mut count = RecentCount::default();
        assert_eq!(count.total(0), 0);
        count.add(2);
        count.add(2);
        count.add(5);
        assert_eq!(count.total(5), 3);
        assert_eq!(count.total(16), 3);
        assert_eq!(count.total(17), 1);
        assert_eq!(count.total(20), 0);

        // One in every minute, so it's holding all it can.
        for minute in 100..200 {
            count.add(minute);
        }
        assert_eq!(count.total(199), 15);
        assert_eq!(count.0.len(), 15);
    }

    #[tokio::test]
    async fn a_server_shutting_down_is_stopping() {
        let status = Status::default();
        let (tx, _rx) = mpsc::channel(8);
        status.serving(&tx);
        status.stopping();
        assert_eq!(status.report().await, Report::new(503, "stopping"));
    }

    /// The engine stops once its senders are gone, and it owns the status.
    #[tokio::test]
    async fn it_does_not_keep_the_engine_running() {
        let status = Status::default();
        let (tx, mut rx) = mpsc::channel(8);
        status.serving(&tx);
        drop(tx);
        assert!(rx.recv().await.is_none());
        assert_eq!(status.report().await, Report::new(500, "stuck"));
    }
}
