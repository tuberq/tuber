use crate::client::{AnsweredInHttp, ReserveResult, TuberClient, parse_yaml_map};
use std::io;
use std::time::Duration;
use tokio::process::Command;
use tokio::signal;
use tokio::sync::watch;

/// The time-to-run (seconds) a job is touched for when the server doesn't
/// say its own. Matches beanstalkd's default.
const DEFAULT_TTR_SECS: u32 = 60;
/// Give up a worker after this many consecutive connect/session failures.
const MAX_CONSECUTIVE_FAILURES: u32 = 10;
/// Reconnect backoff bounds.
const BACKOFF_BASE: Duration = Duration::from_secs(1);
const BACKOFF_MAX: Duration = Duration::from_secs(30);

pub async fn run(addr: &str, tube: &str, parallel: usize) -> io::Result<()> {
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    tokio::spawn(async move {
        wait_for_signal().await;
        crate::errln!("\nShutting down gracefully...");
        let _ = shutdown_tx.send(true);
    });

    let mut handles = Vec::new();
    for worker_id in 0..parallel {
        let addr = addr.to_string();
        let tube = tube.to_string();
        let shutdown_rx = shutdown_rx.clone();
        handles.push(tokio::spawn(async move {
            supervise_worker(worker_id, &addr, &tube, shutdown_rx).await
        }));
    }

    // A worker returns Ok(()) when it stopped because of a graceful shutdown,
    // and Err(..) when it gave up after exhausting reconnect attempts. Exit
    // non-zero only on total failure (every worker gave up).
    let mut total = 0usize;
    let mut failed = 0usize;
    for handle in handles {
        total += 1;
        match handle.await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => {
                failed += 1;
                crate::errln!("worker error: {e}");
            }
            Err(e) => {
                // Join error (panic / cancellation) counts as a failure.
                failed += 1;
                crate::errln!("worker task failed: {e}");
            }
        }
    }

    if total > 0 && failed == total {
        return Err(io::Error::other("all workers exited with errors"));
    }
    Ok(())
}

/// Block until SIGINT (Ctrl-C) or, on unix, SIGTERM is received.
async fn wait_for_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        match signal(SignalKind::terminate()) {
            Ok(mut term) => {
                tokio::select! {
                    _ = signal::ctrl_c() => {}
                    _ = term.recv() => {}
                }
            }
            Err(_) => {
                signal::ctrl_c().await.ok();
            }
        }
    }
    #[cfg(not(unix))]
    {
        signal::ctrl_c().await.ok();
    }
}

/// Supervise a single worker: (re)connect with exponential backoff and run its
/// job loop. Returns Ok(()) on graceful shutdown, Err once reconnect attempts
/// are exhausted.
async fn supervise_worker(
    worker_id: usize,
    addr: &str,
    tube: &str,
    mut shutdown_rx: watch::Receiver<bool>,
) -> io::Result<()> {
    let mut failures = 0u32;
    let mut backoff = BACKOFF_BASE;

    loop {
        if *shutdown_rx.borrow() {
            return Ok(());
        }

        match connect_session(addr, tube).await {
            Ok(mut client) => {
                // A working session resets the failure budget.
                failures = 0;
                backoff = BACKOFF_BASE;
                match worker_loop(worker_id, &mut client, &mut shutdown_rx).await {
                    Ok(()) => return Ok(()), // graceful shutdown
                    Err(e) => {
                        if *shutdown_rx.borrow() {
                            return Ok(());
                        }
                        // Connecting succeeds again each time, which resets
                        // `failures`, so without this it would never stop.
                        // Only on the wrong port: anything else a session
                        // meets, a job's error among them, isn't the address.
                        if AnsweredInHttp::is(&e) {
                            return Err(not_again(worker_id, "session ended", e));
                        }
                        crate::errln!("worker {worker_id}: session ended: {e}");
                    }
                }
            }
            Err(e) => {
                if *shutdown_rx.borrow() {
                    return Ok(());
                }
                if no_use_retrying(&e) {
                    return Err(not_again(worker_id, "connect failed", e));
                }
                crate::errln!("worker {worker_id}: connect failed: {e}");
                failures += 1;
                if failures >= MAX_CONSECUTIVE_FAILURES {
                    return Err(io::Error::other(format!(
                        "worker {worker_id}: giving up after {failures} consecutive failures"
                    )));
                }
            }
        }

        // Wait out the backoff, but wake immediately on shutdown.
        tokio::select! {
            _ = tokio::time::sleep(backoff) => {}
            _ = shutdown_rx.changed() => return Ok(()),
        }
        backoff = (backoff * 2).min(BACKOFF_MAX);
    }
}

/// A connect refused for its credential (a 401 or 403 from an HTTP front),
/// or an address or tube that can't work, such as one port given for the
/// other: trying again changes nothing, and ten tries over minutes would
/// bury why.
fn no_use_retrying(e: &io::Error) -> bool {
    matches!(
        e.kind(),
        io::ErrorKind::PermissionDenied | io::ErrorKind::InvalidInput
    )
}

fn not_again(worker_id: usize, what: &str, e: io::Error) -> io::Error {
    io::Error::new(
        e.kind(),
        format!("worker {worker_id}: {what}: {e}; not trying again"),
    )
}

/// Connect and establish the tube subscription, validating server responses,
/// and ask for each job's stats on its `RESERVED` line.
async fn connect_session(addr: &str, tube: &str) -> io::Result<TuberClient> {
    let mut client = TuberClient::connect(addr).await?;
    if tube != "default" {
        let resp = client.watch(tube).await?;
        if !resp.starts_with("WATCHING") {
            return Err(io::Error::other(format!("watch {tube} failed: {resp:?}")));
        }
        let resp = client.ignore("default").await?;
        // `ignore` returns `WATCHING <n>` on success; anything else (e.g.
        // NOT_IGNORED) means we may still pull from `default` — refuse to run.
        if !resp.starts_with("WATCHING") {
            return Err(io::Error::other(format!("ignore default failed: {resp:?}")));
        }
    }
    // A server that says no is asked `stats-job` for each job instead: see
    // `worker_loop`.
    client.reserve_meta_on().await?;
    Ok(client)
}

/// A reserved job, as its command is told of it. What the server didn't say
/// is `None`.
#[derive(Debug, PartialEq)]
struct Job {
    id: u64,
    tube: Option<String>,
    ttr: Option<u32>,
    /// How many times it has been reserved, this time included.
    reserves: Option<u32>,
}

impl Job {
    /// From `field`, which looks a key up in a `RESERVED` line's fields or a
    /// `stats-job` reply: they have the same keys.
    fn new<'a>(id: u64, field: impl Fn(&str) -> Option<&'a str>) -> Job {
        Job {
            id,
            tube: field("tube").map(str::to_string),
            ttr: field("ttr").and_then(|v| v.parse().ok()),
            reserves: field("reserves").and_then(|v| v.parse().ok()),
        }
    }

    /// The variables its command is given: each is unset if the server
    /// didn't say, rather than left as the worker's own environment has it.
    fn env(&self) -> [(&'static str, Option<String>); 4] {
        [
            ("TUBER_JOB_ID", Some(self.id.to_string())),
            ("TUBER_TUBE", self.tube.clone()),
            ("TUBER_TTR", self.ttr.map(|v| v.to_string())),
            ("TUBER_RESERVES", self.reserves.map(|v| v.to_string())),
        ]
    }
}

enum JobOutcome {
    Finished(std::process::ExitStatus),
    Interrupted,
    /// No shell can be given its body: see [`no_shell_can_run`].
    CantRun(io::Error),
}

async fn worker_loop(
    worker_id: usize,
    client: &mut TuberClient,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> io::Result<()> {
    loop {
        if *shutdown_rx.borrow() {
            break;
        }

        match client.reserve_with_timeout(5).await? {
            ReserveResult::Reserved { id, body, fields } => {
                let body_str = String::from_utf8_lossy(&body).into_owned();
                crate::errln!("worker {worker_id}: executing job {id}: {body_str}");

                // No `ttr` means `reserve-meta` isn't on: an older tuber, or
                // beanstalkd.
                let job = if fields.contains_key("ttr") {
                    Job::new(id, |key| fields.get(key).map(String::as_str))
                } else {
                    stats_job(client, id).await
                };
                let outcome = run_job(client, worker_id, &job, &body_str, shutdown_rx).await?;
                match outcome {
                    JobOutcome::Finished(status) => {
                        if status.success() {
                            let resp = client.delete(id).await?;
                            if resp.trim() == "DELETED" {
                                crate::errln!("worker {worker_id}: job {id} completed");
                            } else {
                                crate::errln!(
                                    "worker {worker_id}: job {id} finished OK but delete returned {resp:?} \
                                     — job may have timed out (TTR) and been reassigned"
                                );
                            }
                        } else {
                            let code = status.code().unwrap_or(-1);
                            let resp = client.bury_for(id, 0, &failure(status)).await?;
                            if resp.trim() == "BURIED" {
                                crate::errln!(
                                    "worker {worker_id}: job {id} failed (exit {code}), buried"
                                );
                            } else {
                                crate::errln!(
                                    "worker {worker_id}: job {id} failed (exit {code}) but bury returned {resp:?} \
                                     — job may have timed out (TTR) and been reassigned"
                                );
                            }
                        }
                    }
                    JobOutcome::CantRun(e) => {
                        let resp = client.bury_for(id, 0, "cannot-run").await?;
                        if resp.trim() == "BURIED" {
                            crate::errln!(
                                "worker {worker_id}: job {id} can't be run ({e}), buried"
                            );
                        } else {
                            crate::errln!(
                                "worker {worker_id}: job {id} can't be run ({e}) but bury returned {resp:?} \
                                 — job may have timed out (TTR) and been reassigned"
                            );
                        }
                    }
                    JobOutcome::Interrupted => {
                        // Shutdown while the job was running: hand it back for
                        // another worker rather than burying it.
                        match client.release(id, 0, 0).await?.as_str() {
                            "RELEASED" => {
                                crate::errln!("worker {worker_id}: shutdown — released job {id}");
                            }
                            "BURIED" => crate::errln!(
                                "worker {worker_id}: shutdown — job {id} couldn't be released, and \
                                 the server buried it: it won't run again until it's kicked"
                            ),
                            refused => crate::errln!(
                                "worker {worker_id}: shutdown — releasing job {id} was answered {refused}"
                            ),
                        }
                        break;
                    }
                }
            }
            ReserveResult::TimedOut => continue,
            ReserveResult::Error(msg) => {
                // Protocol-level error (e.g. DEADLINE_SOON). Pause briefly
                // rather than hot-looping; honour shutdown while waiting.
                crate::errln!("worker {worker_id}: reserve error: {msg}");
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                    _ = shutdown_rx.changed() => break,
                }
            }
        }
    }

    crate::errln!("worker {worker_id}: stopped");
    Ok(())
}

/// How a command failed, as the reason its job is buried for: `exit-1`, or
/// `signal-9` for one a signal killed.
fn failure(status: std::process::ExitStatus) -> String {
    use std::os::unix::process::ExitStatusExt;
    match (status.code(), status.signal()) {
        (Some(code), _) => format!("exit-{code}"),
        (None, Some(signal)) => format!("signal-{signal}"),
        (None, None) => "unknown".to_string(),
    }
}

/// Run a job's body as a shell command, touching it every ~ttr/2 to keep the
/// reservation alive, and aborting if shutdown is requested mid-run.
async fn run_job(
    client: &mut TuberClient,
    worker_id: usize,
    job: &Job,
    body: &str,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> io::Result<JobOutcome> {
    let id = job.id;
    let mut command = Command::new("sh");
    command.arg("-c").arg(body).kill_on_drop(true);
    for (name, value) in job.env() {
        match value {
            Some(value) => command.env(name, value),
            None => command.env_remove(name),
        };
    }
    let spawned = command.spawn();
    let mut child = match spawned {
        Ok(child) => child,
        Err(e) if no_shell_can_run(&e) => return Ok(JobOutcome::CantRun(e)),
        Err(e) => return Err(e),
    };

    let ttr = job.ttr.unwrap_or(DEFAULT_TTR_SECS);
    let touch_period = Duration::from_secs((ttr / 2).max(1) as u64);
    let mut touch_interval = tokio::time::interval(touch_period);
    touch_interval.tick().await; // consume the immediate first tick

    loop {
        tokio::select! {
            status = child.wait() => {
                return Ok(JobOutcome::Finished(status?));
            }
            _ = touch_interval.tick() => {
                let resp = client.touch(id).await?;
                if resp.trim() != "TOUCHED" {
                    crate::errln!(
                        "worker {worker_id}: touch on job {id} returned {resp:?} \
                         — reservation may be lost (job could be reassigned)"
                    );
                }
            }
            _ = shutdown_rx.changed() => {
                let _ = child.kill().await;
                return Ok(JobOutcome::Interrupted);
            }
        }
    }
}

/// A spawn refused for the job's body, which no worker could run: one with a
/// NUL byte, which no argument can hold, or past the system's limit on an
/// argument's length (128 KiB on Linux). Buried, as a failed command is, so
/// it's neither tried again nor taken for a fault of the worker's. Any other
/// spawn error is the worker's, `sh` missing say, and ends its session, so
/// the server puts the job back.
fn no_shell_can_run(e: &io::Error) -> bool {
    matches!(
        e.kind(),
        io::ErrorKind::InvalidInput | io::ErrorKind::ArgumentListTooLong
    )
}

/// A job as `stats-job` describes it, for a server whose `RESERVED` lines
/// don't. Best effort: if the job can't be inspected (NOT_FOUND, say), all
/// but its id is unknown.
async fn stats_job(client: &mut TuberClient, id: u64) -> Job {
    match client.stats_job(id).await {
        Ok(body) => {
            let stats = parse_yaml_map(&body);
            Job::new(id, |key| stats.get(key).copied())
        }
        Err(_) => Job::new(id, |_| None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_job_is_read_from_stats_job() {
        // tuber quotes the tube's name; beanstalkd doesn't.
        for tube in ["\"emails\"", "emails"] {
            let body =
                format!("---\nid: 1\ntube: {tube}\nstate: reserved\nttr: 120\nreserves: 2\n");
            let stats = parse_yaml_map(&body);
            let job = Job::new(1, |key| stats.get(key).copied());
            let want = Job {
                id: 1,
                tube: Some("emails".to_string()),
                ttr: Some(120),
                reserves: Some(2),
            };
            assert_eq!(job, want);
        }
    }

    #[test]
    fn what_the_server_didnt_say_is_left_out() {
        let stats = parse_yaml_map("---\nid: 1\nstate: reserved\nttr: x\n");
        let job = Job::new(1, |key| stats.get(key).copied());
        assert_eq!(job.ttr, None);
        let env = job.env();
        assert_eq!(env[0], ("TUBER_JOB_ID", Some("1".to_string())));
        assert!(env[1..].iter().all(|(_, value)| value.is_none()), "{env:?}");
    }
}
