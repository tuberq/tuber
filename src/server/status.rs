//! What `GET /status` answers: whether to send clients to this server, and
//! if not, why.
//!
//! The queue's listener opens only once the server can serve, so a client
//! given two addresses finds the one that's up by trying them. That leaves a
//! loading server looking like a dead one, though, and an open port doesn't
//! mean the engine behind it works. So the HTTP port opens before the WAL is
//! read, and a serving server's engine is asked.

use std::sync::{Mutex, OnceLock};

use super::*;
use crate::progress::{Progress, Step};

/// How long the engine has to answer before it's called stuck. A client's
/// command would be waiting as long, and health checks commonly give up after
/// 2 to 5 seconds, so it's under those.
const ENGINE_TIMEOUT: Duration = Duration::from_secs(1);

/// What the HTTP endpoints know of the server.
#[derive(Default)]
pub struct Status {
    /// What the start is doing, until it's done.
    pub progress: Progress,
    phase: Mutex<Phase>,
    queue_addr: OnceLock<String>,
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
}

/// What the engine says of itself.
#[derive(Debug, Clone, Copy)]
pub(super) struct Health {
    pub(super) binlog_failed: bool,
    pub(super) draining: bool,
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

    fn add(&mut self, key: &str, value: &str) {
        self.json.pop();
        self.json += &format!(r#","{key}":{value}}}"#);
    }
}

impl Status {
    /// Where the queue listens, once it does: `/metrics` gathers from there.
    pub fn queue_addr(&self) -> Option<&str> {
        self.queue_addr.get().map(String::as_str)
    }

    /// Set once; later calls do nothing.
    pub fn set_queue_addr(&self, addr: String) {
        let _ = self.queue_addr.set(addr);
    }

    pub(super) fn serving(&self, engine: &mpsc::Sender<EngineMsg>) {
        *self.phase.lock().unwrap() = Phase::Serving(engine.downgrade());
    }

    pub(super) fn stopping(&self) {
        *self.phase.lock().unwrap() = Phase::Stopping;
    }

    pub async fn report(&self) -> Report {
        let engine = match &*self.phase.lock().unwrap() {
            Phase::Starting => return Report::starting(self.progress.get()),
            Phase::Serving(engine) => engine.clone(),
            Phase::Stopping => return Report::new(NOT_SERVING, "stopping"),
        };
        match tokio::time::timeout(ENGINE_TIMEOUT, ask(&engine)).await {
            Ok(Some(health)) if health.binlog_failed => Report::new(BROKEN, "binlog-failed"),
            Ok(Some(health)) if health.draining => Report::new(NOT_SERVING, "draining"),
            Ok(Some(_)) => Report::new(SERVING, "primary"),
            // Too slow to answer, or gone.
            Ok(None) | Err(_) => Report::new(BROKEN, "stuck"),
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

    #[tokio::test]
    async fn a_failed_wal_matters_more_than_draining() {
        let status = Status::default();
        let (tx, mut rx) = mpsc::channel(8);
        status.serving(&tx);
        tokio::spawn(async move {
            while let Some(msg) = rx.recv().await {
                if let EnginePayload::Health { reply_tx } = msg.payload {
                    let _ = reply_tx.send(Health {
                        binlog_failed: true,
                        draining: true,
                    });
                }
            }
        });
        assert_eq!(status.report().await, Report::new(500, "binlog-failed"));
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
