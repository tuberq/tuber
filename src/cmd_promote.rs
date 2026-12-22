//! `tuber promote` and `tuber resync`: change what one of two servers is, once,
//! without a flag to change on either (design: `ee/docs/replication.md`).
//!
//! Neither does it. They check it makes sense, leave a `request` in the data
//! directory ([`crate::standby::Request`]), and wait for the server that has the
//! directory to do it, or say that the next start will. So they need that
//! directory and no port, and nothing that can reach only a port can ask.

use std::io;
use std::path::{Path, PathBuf};
use std::time::Duration;

use clap::Args;

use crate::net::peer_addr;
use crate::outln;
use crate::standby::{Ask, Held, MirrorFile, Request, State, Whose, ago};
use crate::wal::DirLock;

#[derive(Args, Debug)]
pub struct PromoteArgs {
    /// The standby's WAL directory
    #[arg(short = 'b', long, env = "TUBER_BINLOG_DIR")]
    pub binlog_dir: PathBuf,

    /// Go on without what a damaged copy lacks, as the server's
    /// --wal-skip-corrupt does: for when this copy is all there is
    #[arg(long)]
    pub wal_skip_corrupt: bool,
}

#[derive(Args, Debug)]
pub struct ResyncArgs {
    /// The WAL directory to empty, and copy the other server's into
    #[arg(short = 'b', long, env = "TUBER_BINLOG_DIR")]
    pub binlog_dir: PathBuf,
}

/// How often to see whether it's done.
const LOOK: Duration = Duration::from_millis(100);
/// How often to see whether there's still a server to do it.
const LOOK_FOR_SERVER: Duration = Duration::from_secs(5);

/// Why it wasn't done, or isn't to be.
type Refusal = String;

fn failed(e: io::Error) -> Refusal {
    e.to_string()
}

/// Run `tuber promote`, and return what to exit with.
pub async fn promote(args: PromoteArgs) -> i32 {
    exit(ask_to_promote(&args.binlog_dir, args.wal_skip_corrupt).await)
}

/// Run `tuber resync`, and return what to exit with.
pub async fn resync(args: ResyncArgs) -> i32 {
    exit(ask_to_resync(&args.binlog_dir).await)
}

fn exit(done: Result<String, Refusal>) -> i32 {
    match done {
        Ok(said) => match outln!("{said}") {
            Ok(()) => 0,
            Err(_) => 1,
        },
        Err(why) => {
            crate::errln!("error: {why}");
            1
        }
    }
}

async fn ask_to_promote(dir: &Path, skip_corrupt: bool) -> Result<String, Refusal> {
    let at = dir.display();
    match whose(dir)? {
        Whose::Primarys => return Ok(format!("{at} is a primary's already: nothing to do")),
        // Nothing to say which server to ask about. The one here knows.
        Whose::Nobodys => {}
        Whose::Standbys(MirrorFile { from, state }) => {
            let has = match state {
                State::Following(Held { updated: None, .. }) => {
                    return Err(format!(
                        "{at} is a first copy of {from} that was never finished, so there is \
                         nothing to promote"
                    ));
                }
                State::Following(Held {
                    updated: Some(updated),
                    ..
                }) => Some(format!(
                    "This copy last changed at {updated:.0}, {} ago",
                    ago(updated)
                )),
                State::Replaced { generation } => Some(format!(
                    "This is what the server here had when {from} replaced it, at generation \
                     {generation}"
                )),
                // Under way. It was checked before.
                State::Promoting { .. } => None,
            };
            if let Some(has) = has {
                stopped(&from).await?;
                crate::errln!(
                    "{from} doesn't answer. That doesn't prove it has stopped: if it hasn't, \
                     both serve until it finds out. {has}."
                );
            }
        }
    }
    let done = leave(dir, Ask::Promote { skip_corrupt }).await?;
    if !done {
        return Ok(format!(
            "asked: nothing is running on {at}, so the next start there makes it the primary"
        ));
    }
    let generation = crate::wal::generation_in(dir).map_err(failed)?;
    Ok(format!(
        "promoted: this is the primary now, at generation {generation}"
    ))
}

/// The server `peer` names doesn't answer, or has nothing to serve.
async fn stopped(peer: &str) -> Result<(), Refusal> {
    let addr = peer_addr(peer, "/status").map_err(|e| format!("{peer}: {e}"))?;
    match crate::cmd_status::ask(&addr).await {
        Ok(answer) => answer.lets_another_be_promoted(peer),
        Err(_) => Ok(()),
    }
}

async fn ask_to_resync(dir: &Path) -> Result<String, Refusal> {
    let at = dir.display();
    let from = match whose(dir) {
        Ok(Whose::Primarys) => {
            return Err(format!(
                "{at} is a primary's, and nothing has replaced it: it would be emptied. If another \
                 server is the primary now, start this one with --peer and that one's address, and \
                 it finds out"
            ));
        }
        Ok(Whose::Nobodys) => {
            return Ok(format!(
                "{at} is empty: a server there with --peer copies that one's files anyway"
            ));
        }
        Ok(Whose::Standbys(file)) => format!(" from {}", file.from),
        // What it was is no matter. It's to be emptied.
        Err(why) => {
            crate::errln!("{why}");
            String::new()
        }
    };
    if !leave(dir, Ask::Resync).await? {
        return Ok(format!(
            "asked: nothing is running on {at}, so the next start there, with --peer, empties it \
             and copies everything{from}"
        ));
    }
    Ok(format!(
        "emptied: it's copying everything{from}, and can't be promoted until that's whole"
    ))
}

fn whose(dir: &Path) -> Result<Whose, Refusal> {
    // A mistyped one would pass for an empty one.
    if !dir.is_dir() {
        return Err(format!("{} is not a directory", dir.display()));
    }
    Whose::is(dir).map_err(failed)
}

/// Leave the request in `dir`, and wait until it's done: `false` if there's no
/// server there to do it.
async fn leave(dir: &Path, ask: Ask) -> Result<bool, Refusal> {
    let running = DirLock::is_taken(dir).map_err(failed)?;
    let request = Request::new(ask);
    request.write(dir).map_err(failed)?;
    if !running {
        return Ok(false);
    }
    crate::errln!(
        "asked the server on {}: waiting for it. It goes on if this is interrupted",
        dir.display()
    );
    let (mut looked, mut gone) = (std::time::Instant::now(), 0);
    loop {
        tokio::time::sleep(LOOK).await;
        match Request::read(dir).map_err(failed)? {
            None => return Ok(true),
            Some(now) if now.at != request.at => {
                return Err("something else was asked for since, in place of this".into());
            }
            Some(Request {
                failed: Some(why), ..
            }) => return Err(why),
            Some(_) => {}
        }
        if looked.elapsed() >= LOOK_FOR_SERVER {
            looked = std::time::Instant::now();
            // It lets go of the directory for a moment as it changes.
            gone = match DirLock::is_taken(dir).map_err(failed)? {
                true => 0,
                false => gone + 1,
            };
            if gone == 2 {
                return Err(
                    "the server there has stopped. What it was asked is still to be done, by the \
                     next start"
                        .into(),
                );
            }
        }
    }
}
