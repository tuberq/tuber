//! Replication for tuber: a standby that mirrors its primary's files.
//! Licensed under BUSL-1.1, not MIT: see `ee/LICENSE`. Design:
//! `ee/docs/replication.md`.
//!
//! - **`--replication-listen <addr>`** on the primary takes a standby's
//!   connection there ([`primary`]).
//! - **`--follow <addr>`** makes a `tuber server` that primary's standby: it
//!   keeps a copy of its WAL and TOAST files, and serves nothing
//!   ([`follower`], [`copy`]).
//! - **`--promote`**, tuber's own flag (`tuber::standby`), starts a server on
//!   the copy once the primary has gone.
//!
//! It's experimental: the flags are hidden from `--help`, and both ends warn
//! as much.
//!
//! Written as if it were a crate of its own: it reaches tuber only through
//! `tuber::` paths to items tuber makes `pub`, never `crate::` or
//! `pub(crate)` internals, and its own modules through `super::`. That keeps
//! those the only boundary between the MIT and BUSL code, and a move to a
//! separate crate mechanical. `ee/tests/boundary.rs` holds it: the build fails
//! otherwise.

use std::sync::Arc;
use std::time::Duration;

use clap::{Arg, ArgAction, ArgMatches, Command};
use tuber::cli::{HookError, Start};
use tuber::mirror::Hub;
use tuber::net::Listener;
use tuber::server::ServerConfig;

pub mod copy;
pub mod follower;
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
            Arg::new("follow")
                .long("follow")
                .env("TUBER_FOLLOW")
                .value_name("ADDR")
                .help(
                    "Serve nothing, and keep a copy of the files of the primary whose \
                     --replication-listen is ADDR (host:port, or http://host[:port][/path])",
                )
                .hide(true),
        )
        .arg(
            Arg::new("resync")
                .long("resync")
                .env("TUBER_RESYNC")
                .action(ArgAction::SetTrue)
                .help(
                    "With --follow: if what's in --binlog-dir can't follow that primary, \
                     empty it and copy everything again",
                )
                .hide(true),
        )
}

/// The [`tuber::cli::run`] hook: open `--replication-listen` for a server that
/// has it, or run a standby in its place, given `--follow`.
pub fn configure(server: &ArgMatches, config: &mut ServerConfig) -> Result<Start, HookError> {
    let listen = server.get_one::<String>("replication_listen");
    let follow = server.get_one::<String>("follow");
    let resync = server.get_flag("resync");
    if let Some(primary) = follow {
        if listen.is_some() {
            return Err(
                "--follow and --replication-listen: a standby can't have a standby of \
                        its own yet"
                    .into(),
            );
        }
        if config.promote {
            return Err(
                "--follow and --promote: a standby is started with one or the other, to \
                        go on following its primary, or to take its place"
                    .into(),
            );
        }
        let standby = follower::Follower::new(std::mem::take(config), primary, resync)?;
        return Ok(Start::Instead(Box::pin(standby.run())));
    }
    if resync {
        tracing::warn!("--resync / TUBER_RESYNC is ignored without --follow");
    }
    if let Some(addr) = listen {
        listen_for_a_standby(addr, config)?;
    }
    Ok(Start::Server)
}

/// Take a standby on `addr` for the server `config` describes, on a thread of
/// its own ([`primary`]).
fn listen_for_a_standby(addr: &str, config: &mut ServerConfig) -> Result<(), HookError> {
    let Some(dir) = &config.wal_dir else {
        return Err("--replication-listen needs --binlog-dir: a standby copies its files".into());
    };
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
    let hub = Hub::new();
    let primary = primary::Primary::new(dir, Arc::clone(&hub), Timing::default());
    hub.report_with(Arc::clone(&primary) as Arc<dyn tuber::mirror::Reports>);
    config.mirror = Some(hub);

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
                        primary.listen(listener).await;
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
    tracing::info!("taking a standby on {addr}");
    tracing::warn!(
        "replication is EXPERIMENTAL: it may lose or duplicate data, it is not for \
         production use, and its wire format may change between versions"
    );
    Ok(())
}
