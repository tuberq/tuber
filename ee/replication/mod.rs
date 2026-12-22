//! Replication for tuber: a standby that mirrors its primary's files.
//! Licensed under BUSL-1.1, not MIT: see `ee/LICENSE`. Design:
//! `ee/docs/replication.md`. Not built yet.

use tuber::cli::{HookError, Start};
use tuber::server::ServerConfig;

/// `server` with replication's flags added.
pub fn with_flags(server: clap::Command) -> clap::Command {
    server
}

/// The [`tuber::cli::run`] hook.
pub fn configure(_: &clap::ArgMatches, _: &mut ServerConfig) -> Result<Start, HookError> {
    Ok(Start::Server)
}
