use crate::client::{PutBatchLimits, PutBatchReply, PutTags, TuberClient};
use std::io;
use tokio::io::{AsyncBufReadExt, AsyncRead, BufReader, Lines};

/// stdin's read buffer, so a piped file fills batches rather than sending
/// one per 8 KiB read.
const STDIN_BUF: usize = 1 << 20;

/// Puts sent, and how many the server turned down. A rejection doesn't stop a
/// stdin run — the remaining lines are still put — but it fails the exit.
#[derive(Default)]
struct Tally {
    sent: usize,
    rejected: usize,
}

impl Tally {
    fn record(&mut self, resp: &str) -> io::Result<()> {
        self.sent += 1;
        // Anything but INSERTED is the server refusing the job: JOB_TOO_BIG,
        // DRAINING, OUT_OF_MEMORY, BAD_FORMAT, ... A dedup hit replies
        // `INSERTED <id> <state>` and is the idempotency key working.
        if !resp.starts_with("INSERTED ") {
            self.rejected += 1;
        }
        crate::outln!("{resp}")?;
        // A dedup hit on a buried job is still not a rejection, but that job
        // failed, and from cron this is all that says so. A server older than
        // this leaves it BURIED, and the put's work dropped: any buried job up
        // to 0.31.0, and up to 0.33.0 one whose body can't be read.
        let mut words = resp.split_whitespace().skip(1);
        match (words.next(), words.next()) {
            (Some(id), Some("KICKED")) => crate::errln!(
                "warning: idempotency key matched buried job {id}, and kicked it; \
                 it will run again, with the body it had (or this one, if \
                 the server can't read that)"
            ),
            (Some(id), Some("BURIED")) => crate::errln!(
                "warning: idempotency key matched buried job {id}; nothing was \
                 queued, and nothing will run until it is kicked or deleted"
            ),
            _ => {}
        }
        Ok(())
    }
}

// One parameter per CLI flag of `tuber put`; clap already owns the grouping.
#[allow(clippy::too_many_arguments)]
pub async fn run(
    addr: &str,
    tube: &str,
    priority: u32,
    delay: u32,
    ttr: u32,
    body: Option<String>,
    idempotency_key: Option<String>,
    group: Option<String>,
    after_group: Option<String>,
    concurrency_key: Option<String>,
    rate_key: Option<String>,
) -> io::Result<()> {
    let mut client = TuberClient::connect(addr).await?;

    if tube != "default" {
        let resp = client.use_tube(tube).await?;
        if !resp.starts_with("USING") {
            return Err(io::Error::other(format!("use tube failed: {resp}")));
        }
    }

    let tags = PutTags::new(
        idempotency_key.as_deref(),
        group.as_deref(),
        after_group.as_deref(),
        concurrency_key.as_deref(),
        rate_key.as_deref(),
    )?;
    let job = Job {
        pri: priority,
        delay,
        ttr,
        tags: &tags,
    };

    let mut tally = Tally::default();
    if let Some(body) = body {
        let resp = client
            .put_tagged(priority, delay, ttr, body.as_bytes(), &tags)
            .await?;
        tally.record(&resp)?;
    } else {
        let stdin = BufReader::with_capacity(STDIN_BUF, tokio::io::stdin());
        let mut lines = stdin.lines();
        match client.put_batch_limits().await? {
            Some(limits) => put_batches(&mut client, &mut lines, limits, &job, &mut tally).await?,
            // beanstalkd, or a tuber without put-batch: one put a line.
            None => {
                while let Some(line) = lines.next_line().await? {
                    if line.is_empty() {
                        continue;
                    }
                    let resp = client
                        .put_tagged(priority, delay, ttr, line.as_bytes(), &tags)
                        .await?;
                    tally.record(&resp)?;
                }
            }
        }
    }

    if tally.rejected > 0 {
        return Err(io::Error::other(format!(
            "{} of {} puts rejected",
            tally.rejected, tally.sent
        )));
    }
    Ok(())
}

/// The fields every line of a stdin run is put with.
struct Job<'a> {
    pri: u32,
    delay: u32,
    ttr: u32,
    tags: &'a PutTags,
}

/// Put stdin's lines with `put-batch`. A batch is the lines already read in
/// when the first arrives, up to the server's limits, so a file piped in
/// goes in batches while lines typed or written slowly go as they come.
async fn put_batches<R: AsyncRead + Unpin>(
    client: &mut TuberClient,
    lines: &mut Lines<BufReader<R>>,
    limits: PutBatchLimits,
    job: &Job<'_>,
    tally: &mut Tally,
) -> io::Result<()> {
    let mut held: Option<String> = None;
    let mut eof = false;
    while !eof || held.is_some() {
        let mut batch: Vec<String> = Vec::new();
        let mut frame = 0;
        loop {
            let line = match held.take() {
                Some(line) => line,
                None if eof => break,
                // Wait for the batch's first line, but not for more.
                None if !batch.is_empty() && !lines.get_ref().buffer().contains(&b'\n') => break,
                None => match lines.next_line().await? {
                    Some(line) => line,
                    None => {
                        eof = true;
                        break;
                    }
                },
            };
            if line.is_empty() {
                continue;
            }
            let bytes = job.tags.job_bytes(job.pri, job.delay, job.ttr, line.len());
            let full = batch.len() >= limits.jobs as usize || frame + bytes > limits.bytes as usize;
            if full && !batch.is_empty() {
                held = Some(line);
                break;
            }
            frame += bytes;
            batch.push(line);
        }
        if !batch.is_empty() {
            put_batch(client, &batch, job, tally).await?;
        }
    }
    Ok(())
}

/// Put `batch`, reporting each line as `put` would. The server stops at the
/// first job it refuses, so the rest are sent again, to be refused or put
/// each in turn as they were one at a time. A batch refused whole, for a
/// line too big say, is put a line at a time, so each gets its own answer.
async fn put_batch(
    client: &mut TuberClient,
    batch: &[String],
    job: &Job<'_>,
    tally: &mut Tally,
) -> io::Result<()> {
    let bodies: Vec<&[u8]> = batch.iter().map(|l| l.as_bytes()).collect();
    let mut rest = &bodies[..];
    while !rest.is_empty() {
        match client
            .put_batch(job.pri, job.delay, job.ttr, rest, job.tags)
            .await?
        {
            PutBatchReply::Tried(replies) => {
                if replies.is_empty() || replies.len() > rest.len() {
                    return Err(io::Error::other(format!(
                        "put-batch of {} answered for {} jobs",
                        rest.len(),
                        replies.len()
                    )));
                }
                for resp in &replies {
                    tally.record(resp)?;
                }
                rest = &rest[replies.len()..];
            }
            PutBatchReply::Refused(_) => {
                for body in rest {
                    let resp = client
                        .put_tagged(job.pri, job.delay, job.ttr, body, job.tags)
                        .await?;
                    tally.record(&resp)?;
                }
                break;
            }
        }
    }
    Ok(())
}
