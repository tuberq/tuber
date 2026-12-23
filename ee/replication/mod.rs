//! Replication for tuber: a standby that mirrors its primary's files.
//! Licensed under BUSL-1.1, not MIT: see `ee/LICENSE`. Design:
//! `ee/docs/replication.md`.
//!
//! - **`--replication-listen <addr>`** takes a standby's connection there
//!   ([`primary`]).
//! - **`--peer <addr>`** names the other server's, and goes with it: the two are
//!   a primary and its standby, whichever is which for now ([`node`]). The
//!   standby keeps a copy of the primary's WAL and TOAST files, and serves
//!   nothing ([`follower`], [`copy`]).
//! - **`tuber promote`** and **`tuber resync`**, tuber's own commands, change
//!   which is which (`tuber::standby`).
//!
//! It's experimental: the flags and commands are hidden from `--help`, and both
//! servers warn as much.
//!
//! Written as if it were a crate of its own: it reaches tuber only through
//! `tuber::` paths to items tuber makes `pub`, never `crate::` or
//! `pub(crate)` internals, and its own modules through `super::`. That keeps
//! those the only boundary between the MIT and BUSL code, and a move to a
//! separate crate mechanical. `ee/tests/boundary.rs` holds it: the build fails
//! otherwise.

use std::sync::Arc;
use std::time::Duration;

use clap::{Arg, ArgMatches, Command};
use tuber::cli::{HookError, Start};
use tuber::mirror::Hub;
use tuber::net::Listener;
use tuber::server::ServerConfig;

use node::Node;
use primary::{Door, Primary};

pub mod check;
pub mod copy;
pub mod follower;
pub mod node;
pub mod primary;
pub mod wire;

/// Where a standby asks for the upgrade, and what it upgrades to.
pub const MIRROR_PATH: &str = "/mirror";
pub const MIRROR_PROTOCOL: &str = "tuber-mirror";

/// How often each end speaks, and how long it waits for the other.
#[derive(Clone, Copy, Debug)]
pub struct Timing {
    /// Each end says something at least this often.
    pub beat: Duration,
    /// An end that hears nothing for this long takes the other for gone.
    pub silence: Duration,
}

impl Default for Timing {
    fn default() -> Self {
        Timing {
            beat: Duration::from_secs(1),
            silence: Duration::from_secs(30),
        }
    }
}

/// `server` with replication's flags added, hidden from `--help` while it's
/// experimental. They and their env vars still work.
pub fn with_flags(server: Command) -> Command {
    server
        .arg(
            Arg::new("replication_listen")
                .long("replication-listen")
                .env("TUBER_REPLICATION_LISTEN")
                .value_name("ADDR")
                .help("Take a standby's connection on ADDR (host:port, or unix:<path>)")
                .hide(true),
        )
        .arg(
            Arg::new("peer")
                .long("peer")
                .env("TUBER_PEER")
                .value_name("ADDR")
                .help(
                    "The other of two servers, by its --replication-listen (host:port, or \
                     http://host[:port][/path]). The one that isn't the primary keeps a copy of \
                     the other's files, and serves nothing",
                )
                .hide(true),
        )
        .arg(
            Arg::new("mirror_check_interval")
                .long("mirror-check-interval")
                .env("TUBER_MIRROR_CHECK_INTERVAL")
                .value_name("DURATION")
                .default_value("1h")
                .value_parser(parse_check_interval)
                .help(
                    "How often a standby checks that it can be promoted, by a start on a copy of \
                     its files, e.g. 30m or 6h (0 for never)",
                )
                .hide(true),
        )
}

/// A duration with its unit: a number alone would be milliseconds, as it is for
/// `--sync-interval`, and nobody means that here.
fn parse_check_interval(s: &str) -> Result<Duration, String> {
    let every = tuber::cli::parse_duration(s)?;
    if !every.is_zero() && s.trim().ends_with(|c: char| c.is_ascii_digit()) {
        return Err(format!("{s:?} needs a unit, e.g. 30m or 1h"));
    }
    Ok(every)
}

/// The [`tuber::cli::run`] hook: open `--replication-listen` for a server that
/// has it, and given `--peer` too, run one of two servers in its place.
pub fn configure(server: &ArgMatches, config: &mut ServerConfig) -> Result<Start, HookError> {
    let peer = server.get_one::<String>("peer");
    let Some(listen) = server.get_one::<String>("replication_listen") else {
        return match peer {
            None => Ok(Start::Server),
            Some(_) => Err(
                "--peer needs --replication-listen: each of the two servers has to be \
                            able to reach the other"
                    .into(),
            ),
        };
    };
    let Some(dir) = config.wal_dir.clone() else {
        return Err("--replication-listen needs --binlog-dir: a standby copies its files".into());
    };
    let door = Door::new(Arc::clone(&config.status));
    if let Some(peer) = peer {
        // Its address is checked before anything is opened.
        let check_every = *(server.get_one("mirror_check_interval")).expect("it has a default");
        let node = Node::new(config.clone(), dir, peer, check_every, Arc::clone(&door))
            .map_err(|e| format!("--peer {peer}: {e}"))?;
        listen_on(listen, door)?;
        return Ok(Start::Instead(Box::pin(node.run())));
    }
    let hub = Hub::new();
    let primary = Primary::new(&dir, Arc::clone(&hub), Timing::default(), None);
    hub.report_with(Arc::clone(&primary) as Arc<dyn tuber::mirror::Reports>);
    config.mirror = Some(hub);
    tokio::spawn(Arc::clone(&primary).watch_manifests());
    door.leads_to(Some(primary));
    listen_on(listen, door)?;
    tracing::warn!(
        "replication is EXPERIMENTAL: it may lose or duplicate data, it is not for \
         production use, and its wire format may change between versions"
    );
    Ok(Start::Server)
}

/// Open `door` on `addr`, on a thread of its own ([`primary`]).
fn listen_on(addr: &str, door: Arc<Door>) -> Result<(), HookError> {
    let (host, port) = match tuber::net::unix_path(addr) {
        Some(_) => (addr, 0),
        None => addr
            .rsplit_once(':')
            .and_then(|(host, port)| Some((host, port.parse().ok()?)))
            .ok_or_else(|| format!("--replication-listen {addr}: expected host:port"))?,
    };
    let host = host
        .trim_start_matches('[')
        .trim_end_matches(']')
        .to_string();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;

    // Bound before the server starts, so a bad address stops the start rather
    // than leaving a primary that nothing can follow.
    let (bound_tx, bound) = std::sync::mpsc::channel();
    std::thread::Builder::new()
        .name("mirror".into())
        .spawn(move || {
            runtime.block_on(async {
                match Listener::bind(&host, port).await {
                    Ok(listener) => {
                        let _ = bound_tx.send(Ok(()));
                        door.listen(listener).await;
                    }
                    Err(e) => {
                        let _ = bound_tx.send(Err(e));
                    }
                }
            })
        })?;
    bound
        .recv()?
        .map_err(|e| format!("--replication-listen can't listen on {addr}: {e}"))?;
    tracing::info!("the other server comes to {addr}");
    Ok(())
}
