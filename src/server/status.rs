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
use crate::progress::Progress;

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
    /// Whether to send clients here: 200 or 503.
    pub ok: bool,
    /// The state, then after a comma anything more there is to say of it.
    pub text: String,
}

impl Report {
    fn ok(text: &str) -> Self {
        Report {
            ok: true,
            text: text.to_string(),
        }
    }

    fn not_ok(text: impl Into<String>) -> Self {
        Report {
            ok: false,
            text: text.into(),
        }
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
            Phase::Starting => {
                let doing = self.progress.get();
                return Report::not_ok(if doing.is_empty() {
                    "starting".to_string()
                } else {
                    format!("starting, {doing}")
                });
            }
            Phase::Serving(engine) => engine.clone(),
            Phase::Stopping => return Report::not_ok("stopping"),
        };
        match tokio::time::timeout(ENGINE_TIMEOUT, ask(&engine)).await {
            Ok(Some(health)) if health.binlog_failed => {
                Report::not_ok("binlog-failed, puts are refused until a restart")
            }
            Ok(Some(health)) if health.draining => Report::not_ok("draining, puts are refused"),
            Ok(Some(_)) => Report::ok("primary"),
            Ok(None) => Report::not_ok("stuck, the engine has stopped"),
            Err(_) => Report::not_ok("stuck, the engine isn't answering"),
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

    fn not_ok(text: &str) -> Report {
        Report::not_ok(text)
    }

    #[tokio::test]
    async fn starting_says_how_far_it_has_got() {
        let status = Status::default();
        assert_eq!(status.report().await, not_ok("starting"));
        status.progress.set_fraction("reading WAL", 42, 100);
        assert_eq!(status.report().await, not_ok("starting, reading WAL 42%"));
    }

    #[tokio::test]
    async fn a_dead_engine_is_stuck() {
        let status = Status::default();
        let (tx, rx) = mpsc::channel(8);
        status.serving(&tx);
        drop(rx);
        assert_eq!(
            status.report().await,
            not_ok("stuck, the engine has stopped")
        );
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
        assert_eq!(a, not_ok("stuck, the engine isn't answering"));
        assert_eq!(b, not_ok("stuck, the engine isn't answering"));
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
        assert_eq!(
            status.report().await,
            not_ok("binlog-failed, puts are refused until a restart")
        );
    }

    #[tokio::test]
    async fn a_server_shutting_down_is_stopping() {
        let status = Status::default();
        let (tx, _rx) = mpsc::channel(8);
        status.serving(&tx);
        status.stopping();
        assert_eq!(status.report().await, not_ok("stopping"));
    }

    /// The engine stops once its senders are gone, and it owns the status.
    #[tokio::test]
    async fn it_does_not_keep_the_engine_running() {
        let status = Status::default();
        let (tx, mut rx) = mpsc::channel(8);
        status.serving(&tx);
        drop(tx);
        assert!(rx.recv().await.is_none());
        assert_eq!(
            status.report().await,
            not_ok("stuck, the engine has stopped")
        );
    }
}
