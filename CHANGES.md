# Changes

## Unreleased

**Building tuber needs Rust 1.100**, where 1.94 was enough. The Docker image is built with it now, as the binaries on the releases page already were.

**With `--sync-interval 0`, puts with bodies over 256 bytes cost less too.** 0.38.0 made each fsync of the WAL cheaper by writing over zeros put there ahead. Larger bodies are in TOAST, which has an fsync of its own, and that one was as before. TOAST's newest segment now gets zeros ahead as well, 1 MiB at a time. On a 4-vCPU cloud VM with ext4, one producer went from about 3,600 puts a second to 5,000 with 1,000-byte bodies, and from 2,600 to 4,300 with 16,000-byte ones; 8 producers with 1,000-byte bodies went from about 14,000 to 24,000. Zeros mean writing each body twice, so an fsync with more than 128 KiB to write goes without: bodies of 100 KB and up, 64 producers, and large batches are no faster, and no slower. The default mode is as it was. `toast-total-bytes` counts the zeros. After a crash, a start now also checks the contents of the bodies no fsync is known to have covered, and drops the first that's incomplete and any after it. In strict mode none of them had been answered for. In the default mode some may have been, in about the last `--sync-interval` (100 ms), which a crash could always lose. A body the disk can't read there is kept, and its job is buried if it still can't be read when it's reserved. **Going back:** nothing changes after a clean stop. After a crash or a `kill -9`, 0.39.0 and earlier cut the zeros off with a warning, and start with every job that was answered. [More](docs/wal-format.md#zeros-ahead-of-the-bodies).

**`reserve-batch` stops at 16 MiB of bodies**, as `put-batch` does, or at one job of `--max-job-size` if that's larger. It was limited to 1,000 jobs but not by size, and tuber builds the reply in memory, twice over: 300 jobs of 1 MiB took it to a peak of 895 MiB, now 57 MiB, and 1,000 would have needed 2 GiB or more, whatever `--max-jobs-size` was, and could get tuber killed in a container. A batch that reaches the limit is shorter, and the jobs left out stay ready. It always has at least one job if one is ready. **Upgrading:** if your jobs average more than about 16 KB, check for a worker that takes a batch shorter than it asked for to mean the queue is empty. It would now stop early: only `RESERVED_BATCH 0` means that. A connection that sent `reserve-meta on` is told when a batch stopped for its size: `RESERVED_BATCH <n> more=1`. The Ruby client, which sends that, reads such a line as before; a client of your own that sends it must allow for words after the count. `stats` reports the limit as `max-reserve-batch-bytes`. [More](docs/batch-limits.md#reserve-batch--bounded-by-response-size).

## v0.39.0

**Upgrading from 0.38.0: if many delayed or buried jobs have a `con:` or `rate:` key each, compare `current-jobs-size` and `max-jobs-size` in `stats` first.** Those jobs count for more than they did (below), so a server near its limit refuses puts sooner. Nothing else needs changing. If you're trying out replication, upgrade both servers, and see that the standby's disk has room for the hourly check (below). The WAL and TOAST formats are the same, and going back to 0.38.0 loses nothing.

**Delayed and buried jobs' `con:` and `rate:` keys count toward `--max-jobs-size`.** A key was charged for only while one of its jobs was ready or reserved. So a server could fill up with delayed jobs that each had a key of their own, and go over its limit once they were due, or kicked, when there was nothing left to refuse: one with a 20 MiB limit used 126% of it. A key is now charged from its first put until its last job is gone, and the same server uses 91%. **Upgrading:** jobs waiting for a retry, or buried, with a key each are charged up to about 1.8 times as much as before with one key, and 2.3 times with both, so if most of a server's jobs are like that, it refuses puts sooner, perhaps from its first start. It starts either way, with every job. Ready jobs, and keys that many jobs share, cost what they did. Compare `current-jobs-size` and `max-jobs-size` in `stats`: [what each job costs](README.md#sizing---max-jobs-size).

**Repairing a damaged WAL segment no longer gives job ids out twice, or loses what an earlier repair kept.** A start that finds a record it can't read in the newest segment cuts the segment there, as does one with `--wal-skip-corrupt` in an older one, and keeps a copy as `.corrupt`. Three things went wrong:

- The next job got the id of the first one cut, though clients had been told the ids after it. So a `cancel` or `stats-job` for a job that was lost could find another. The next id is now above all of them.
- A segment damaged a second time had its second copy written over the first, the only place the jobs of the first cut still were. It's now `.corrupt.1`, and so on. TOAST segments did the same, and are fixed too.
- If the damage took a segment's header and its first record too, the bodies over 256 bytes of all its jobs were dropped, and nothing said so. They're now kept if a record in its first 1 MiB reads, and if none does, an ERROR says they're gone. `tuber wal dump` reads such a copy without `--wal-version` too.

[More](docs/wal-format.md#corruption-handling).

**Three ways a failover could leave two primaries, or bring back an old copy, are closed** (replication, still experimental and hidden from `--help`). `tuber promote` took any answer from the other server that wasn't tuber's `/status` for none, and went ahead: with that one still on 0.36.0, which answers 404, both then served. It now refuses until that's stopped, unless the answer is a proxy's 502, 503 or 504. An old primary last run on 0.36.0 took the standby that had replaced it for another queue's server, and served beside it, if the two had never been connected on 0.37.0. It now serves nothing and says what to do, and `tuber promote` warns of it. And a promotion that failed partway was finished by the standby's next restart if the primary was down just then, without the jobs that one had taken since. It now has to be asked for again. Also, on an old primary that hadn't heard it was replaced, `tuber promote` said only that there was nothing to do; it now says how to keep that one. [More](ee/docs/replication.md#tuber-promote).

**A standby checks once an hour that it can be promoted** (replication, still experimental and hidden from `--help`). It copies its files into `mirror-check/` in its data directory, starts on the copy as `tuber promote` would, removes it, and says in `/status` and `/metrics` whether that passed, with how many jobs, and how long the start took. Until now nothing showed that a standby's copy could be read until it was needed. The disk needs room for the data twice and 1 GiB; without it the check is skipped, and says so. `--mirror-check-interval` changes how often, `0` for never. [More](ee/docs/replication.md#checking-the-copy).

**`tuber promote` refuses a standby's copy with damage at its end.** A start takes a record it can't read in the newest WAL segment for what a crash left, cuts the segment there, and goes on without the jobs past it. That's right for a server's own directory. A standby lists only what it had fsynced, so there it's damage, and those jobs were lost with only an error in the log. It now stops before changing anything, as it did for a segment that's missing or short: copy it again with `tuber resync`, or go on without them with `tuber promote --wal-skip-corrupt`. `tuber check --promote` exited 0 for such a copy, and now exits 2.

**`tuber resync` works on a standby whose copy is damaged**, once a check or a promotion has found that. Its primary compares only the end of each segment, so it would have gone on with the copy, and the resync was refused.

**`tuber promote` can be tried again on a standby with `--http-port`.** A promotion that failed left the HTTP port open, so each one after it failed too, with "Address already in use", until the standby was restarted.

## v0.38.0

**Upgrading from 0.37.0:** nothing to change. The WAL and TOAST formats are the same. Only servers with `--sync-interval 0` work differently, and going back from one loses nothing (below).

**With `--sync-interval 0`, each fsync of the WAL costs less.** An fsync of a file that has grown waits for the filesystem's journal as well as the data. In strict mode tuber now fills its newest WAL segment with zeros ahead of the records, 1 MiB at a time, and writes over them, as beanstalkd and PostgreSQL do. On a 4-vCPU VM with ext4, one producer went from about 1,100 puts a second to 2,300, 8 from 6,100 to 12,600, and 64 from 29,000 to 46,000. One worker's reserves and deletes doubled too. Bodies over 256 bytes gain less, as TOAST is synced as before: with 1,000-byte ones, one producer went from about 590 to 760. On macOS nothing changes, as each fsync there flushes the whole drive. The default mode is as it was: with 10 fsyncs a second there's little to save. `tuber wal dump` shows zeros not used yet as `unused`, and `binlog-total-bytes` counts them. **Going back:** nothing changes after a clean stop. After a crash or a `kill -9`, 0.37.0 and earlier start with every job, but take the zeros for a torn record: they log an ERROR and keep a `.corrupt` copy, which you can delete. [More](docs/wal-format.md#zeros-ahead-of-the-records).

## v0.37.0

**Upgrading from 0.36.0: two things to check, and nothing to change otherwise.** With the Docker image and `TUBER_METRICS_PORT` set, the health check now asks that port, so if something else has it, the container is unhealthy (below). And if you're trying out replication, `--follow`, `--promote` and `--resync` are gone: give both servers `--replication-listen` and `--peer`, and upgrade both (below). The WAL and TOAST formats are unchanged, and without replication, going back to 0.36.0 loses nothing.

**With `--sync-interval 0`, producers share an fsync again on one thread.** Commands that arrive together are meant to be covered by one fsync, so that more producers put more jobs a second. That needed more than one thread, and 0.35.0 made one the default: from then on each put had an fsync to itself, however many producers there were, and a server in strict mode with several lost most of its puts a second in the upgrade. On a 4-vCPU VM, 8 producers went from about 1,200 puts a second to 5,700 on one thread, and 64 from 1,200 to 25,000. One producer is no faster, as each of its puts still waits for an fsync. If you set `--threads 2` to get this back, you can take it out: one thread is now as fast here. The default mode, which syncs every 100 ms, was never affected. [More](docs/architecture.md#how-the-engine-batches-the-drain-loop).

**Failing over is a command, `tuber promote`, and no flag changes** (replication, still experimental and hidden from `--help`). Both servers are given the same two flags, `--replication-listen` and `--peer <the other one>:<port>`, and the data directory says which is the primary. `tuber promote -b <dir>` on the standby makes it the primary, in the same process, once the old one is stopped. An old primary that comes back asks its peer before it serves, and every 5 seconds after: if it's been replaced, it serves nothing, and stops if it was serving. `tuber resync -b <dir>` then makes it the new primary's standby, throwing away what only it has. **Upgrading:** `--follow`, `--promote` and `--resync`, new in 0.36.0, are gone, and so are their variables. Give both servers `--replication-listen` and `--peer`, and upgrade both, as the link's version changed. Their directories stay as they are. `tuber check --promote` is still there. [More](ee/docs/replication.md#two-servers-and-which-is-the-primary).

**`tuber check` counts the WAL's segments in each format version**, as `v10 (33), v11 (2)`, when they aren't all in one. It named the newest segment's version, and the oldest if that was lower, so after turning `--wal-format 11` on and off again it could say only `v10` with v11 segments still there, and 0.35.0 refuses to start while one is.

**`tuber status` prints what a server's `/status` says.** It exits 0 if all's well: a primary, one that's draining, or a standby. It exits 1 for any other state, or no answer in 3 seconds. It asks the metrics port, so it works on a standby and while the server starts, where `tuber stats` can't connect. In a container with `TUBER_METRICS_PORT` set it needs no address: `docker exec tuber tuber status`. [More](README.md#status).

**`GET /live`, for a supervisor that asks only whether to restart tuber.** It answers 500 if the server is `stuck` and 200 otherwise, with the same body as `/status`, on the metrics port and the HTTP port. A Kubernetes liveness probe on `/status` would kill a server partway through a long start, or a standby for being one. [More](README.md#readiness--health-checks).

**The Docker image's health check passes on a standby.** It ran `tuber stats` against the queue's port, which a standby keeps closed, so Docker always called one unhealthy. With `TUBER_METRICS_PORT` set it now runs `tuber status`, and `docker inspect` shows what that said. Without it, the check is as it was. **Upgrading:** if you set `TUBER_METRICS_PORT` and something else has that port, the container is now unhealthy, where before only the log said so.

## v0.36.0

**Upgrading from 0.35.0: compare `current-jobs-size` and `max-jobs-size` in `stats` first.** Jobs with tags count for more than they did (below), so a server near its limit, which is 1 GiB unless `--max-jobs-size` says otherwise, refuses puts sooner, perhaps from its first start. It starts either way, with every job. The WAL and TOAST formats are unchanged unless you ask for v11.

**Going back to 0.35.0: it may need a higher `--max-jobs-size`.** A job with no tags counts for less than it did, so more of them fit. 0.35.0 counts them its own way and refuses to start over the limit, which can happen to a server that was more than three-quarters full. Nothing is lost: raise the limit and it starts, with every job.

**This release reads WAL v11, and still writes v10** ([#99](https://github.com/tuberq/tuber/issues/99)). v11 holds the same records in fewer bytes: its integers are varints, and a job's record leaves out what's 0 or missing. On a sample of a production WAL, its records took 43% less room. Strings such as tube names and keys take as much room as before, so the longer they are, the less it saves. A later release will write it, and needs `--migrate-wal` to start on a v10 WAL, as for any new version. Reading it first means that release can be rolled back to this one, which starts on what it wrote. To try it now, start with `--wal-format 11` (env `TUBER_WAL_FORMAT`; hidden from `--help` until it's the default). On an existing WAL that needs `--migrate-wal`, and 0.35.0 can't then start on the directory; starting this release without the flag goes back to v10, keeping everything. Without the flag the WAL doesn't change, and going back to 0.35.0 from this one loses nothing. [More](docs/wal-format.md#v11-varints).

**A standby that mirrors a primary's files, experimental.** `tuber server --follow <primary>:<port>` serves no clients, and keeps a copy of the WAL and TOAST files of a primary started with `--replication-listen <address>:<port>`. If the primary's machine is lost, start the standby with `--promote` in place of `--follow`: it's then a primary, with everything but the last moment before the loss. A primary that's stopped cleanly waits up to 5 seconds for its standby, so nothing is lost. Failing over is by hand, one standby to a primary, and there's no TLS or authentication on the link, so keep it on a private network. It replaces the stream of WAL records `--replication-listen` used to serve, whose standby was never built. The flags are hidden from `--help`, and nobody has run this in production: try it on a queue you can afford to lose. It's licensed under BUSL-1.1 (`ee/LICENSE`), not MIT. [More](ee/docs/replication.md).

**Read what a start cut from a WAL segment: `tuber wal dump`** ([#100](https://github.com/tuberq/tuber/issues/100)). A start that finds a record it can't read keeps a copy of the segment as `.corrupt` and cuts the segment there. That happens to the newest segment after a crash, and to an older one with `--wal-skip-corrupt`. The jobs put after the damage were lost, and the jobs deleted after it came back, and nothing read the copy to say which. `tuber wal dump` prints each record of a segment, a `.corrupt` copy's too, as text or JSON lines. At damage it says where and why, then goes on from the next record that reads, and marks those after it as recovered: `stats-job` then says whether a recovered delete's job is back, and `cancel` deletes it. It only reads, so it can run on a running server's WAL. A session's ID is left out, as it is everywhere else. [More](README.md#wal-dump).

**A start that cuts a WAL segment keeps the bodies of the jobs it cuts** ([#100](https://github.com/tuberq/tuber/issues/100)). A body over 256 bytes is in TOAST, and the `.corrupt` copy holds only its id. The start that cut the segment then dropped those bodies from TOAST, as no record named them, so a lost job's body was gone by the time anyone read the copy. It now keeps them beside the copy first, as `<segment>.corrupt.bodies`, and `tuber wal dump` shows each as its job's body, so a lost job can be put again. As with the copy, if they can't be written (a full disk, say), a start with `--wal-skip-corrupt` refuses and leaves the segment whole; the newest segment is cut regardless. The start's log and `tuber check` say how many it kept. [More](docs/wal-format.md#corruption-handling).

**`--max-jobs-size` counts what jobs really take** ([#111](https://github.com/tuberq/tuber/issues/111)). Every job was charged 512 bytes and its body. That was too much for a job with no tags, and too little for one with them: tags were free, and a job with an `idp:` key and a `con:` key of its own takes up to 1,390 bytes. So a server could use twice its limit, and in a container the kernel could kill it before it refused a put. Each job is now charged for its tags, each `con:` key, `rate:` key and group once for all its jobs, and a job with no tags 400 bytes. Tests hold the charge to what the allocator says. **Upgrading:** jobs with tags are charged more, so a server near its limit will refuse puts sooner. With a 100-byte body it's about 1.25 times as much with an `idp:` key, 1.6 with shared `con:` and `rate:` keys too, and 2.5 with a `con:` key of its own. Compare `current-jobs-size` and `max-jobs-size` in `stats` first: [what each job costs](README.md#sizing---max-jobs-size). A start over the limit serves (below). A duplicate put that adds a job to its first group is now refused at the limit too, as one adding another was.

**A server that filled up to `--max-jobs-size` starts again.** A start whose jobs came to more than the limit refused, and with no server running, no worker could empty the queue: the way out was to raise the limit. A server could get there by itself. With `-b`, a body of up to 256 bytes stays in memory and is charged for, but the check on a put left it out, so the last put before `OUT_OF_MEMORY` could end up to 256 bytes over, and the next restart refused. That check now counts the body. A start over the limit, after lowering it say, now serves its jobs and answers puts `OUT_OF_MEMORY` until there's room, as a server that fills up while it runs does, and logs a warning. Refusing saved no memory, as the jobs had been read in by then. `tuber check` exits 0 for such a start, where it exited 1, and says that it refuses puts. Its report has a new line, `Memory`: what the jobs are charged, and the limit.

**After a restart, `aft:` jobs are counted as held from the start.** Until its first tick, a server that had just replayed its WAL counted a job held by its group as delayed. So for a moment `stats` could say too little in `current-jobs-held` and `current-groups-stuck`, and `stats-group` in `waiting-jobs`, and an alert on `tuber_groups_stuck` could clear and fire again. No job ran early or was lost.

**`tuber put` no longer takes a reply it can't read for a job put, or puts a batch twice.** It counted any reply starting `INSERTED ` as a job in, so a put answered `INSERTED one` exited 0. And a `put-batch` answered with anything but `INSERTED_BATCH` or a refusal was taken as refused whole, and its lines put again one at a time: if the batch had gone in, each job went in twice. A reply that isn't one the command has, or a refusal, now stops the run with an error naming it, since what the command did isn't known, and nothing after it on that connection can be read. `tuber work` drops such a connection and connects again, where it read on.

**`http://` addresses are checked before anything is sent.** `tuber put` and `tuber work` sent an address's path as written, so a `#` fragment or a space went into the request line, and a line break started a header of its own. A user, a port outside 1 to 65535, a missing host, or an IPv6 host outside its brackets came to light only on connecting, or for `http://::1:8080` not at all. Each is now refused, saying why, before connecting.

**A web page can no longer put jobs through a visitor's browser.** The queue's port answered each line of an HTTP request `UNKNOWN_COMMAND` and went on to the next, so the lines of a POST's body ran as commands. A page can have a browser send a POST to any address it can reach, `localhost:11300` included, and `tuber work` runs a job's body as a shell command. The connection now closes at the request's first line, or at its `Host:` if the method isn't one of HTTP's own, before any of the body is read. The first line is still answered `UNKNOWN_COMMAND`, so a client given the queue's port as an `http://` address can still tell. Anything else that can reach the port can still use it, as there is no authentication. [More](docs/protocol.md).

**`tuber work` drops a connection whose reply to a `delete`, `release`, `bury` or `touch` it can't read.** It took any reply but the one it wanted to mean the job was lost, said it "may have timed out (TTR) and been reassigned", and read on. What the command did isn't known, and nor can anything after it on that connection be read, so it now says so and connects again, as it does after a reserve. If that was a `touch`, the job's command is stopped and the server puts the job back, as when the connection drops.

**`/status` answers `stopping` until the server exits.** The last sync of the WAL held the thread it ran on, and since 0.35.0 a server has only one unless `--threads` says more. So a request during that sync waited for it, and could be cut off by the exit: to a monitor, a clean stop looked like a crash. The sync now has a thread of its own. What it writes hasn't changed, and no job was at risk. [More](README.md#readiness--health-checks).

**`tuber work` says so when the server buries a job it tried to release.** A worker told to stop partway through a job releases it for another. beanstalkd, though not tuber, buries the job instead if it has no memory to queue it, and `tuber work` logged "released job 7 (BURIED)". It now says the job won't run again until it's kicked. Nor does it say "released" of a job that was no longer the worker's to release.

## v0.35.0

**Upgrading from 0.34.1: a busy server may want `--threads`.** The server now runs on one thread unless `--threads` says more, where it ran one per core. In tests on a 4-core VM, one thread took about 20,000 jobs a second, each put, reserved and deleted. A server whose `threads-busy-percent` stays over 70 wants `--threads 2`. The WAL and TOAST formats are unchanged, and going back to 0.34.1 loses nothing but the new fields below. 0.34.1 refuses a flag it doesn't know, so to keep the way back open, set `TUBER_THREADS` rather than `--threads`.

**The server runs on one thread, and uses 40 to 50% less CPU a job: `--threads` for more.** It ran a thread per core, and a job woke a second thread to take a share of the work, which cost more than the share. On a 4-core VM below full load, one thread used 40 to 50% less CPU a job than a thread per core, and was as fast or faster: a put to a lightly loaded server was answered in 0.04 ms, against 0.10. At full load more threads take more: a second raised the most one server could do by a quarter, for clients that wait for each reply, and nearly doubled it for clients that pipeline. `stats` says how busy the threads have been over the last minute, in `threads-busy-percent`. The queue's engine handles every command and can't use more than one thread, so `engine-busy-percent` says how busy it has been: near 100, another thread won't help. `/metrics` has them as `tuber_threads_busy_seconds_total` and `tuber_engine_busy_seconds_total`, with `tuber_threads`. [More](docs/statistics.md#threads). The new [Performance](docs/performance.md) page has where a job's time goes, and how to measure it.

**Finding a job costs less.** Tuber keeps its jobs, connections and TOAST bodies in hash maps keyed by their ids, and a tube's ready queue is a heap with a map from each job to its place in it, written for every job a reserve moves. All of them hashed with SipHash, which is made to stand up to keys a client picks, and each move in the heap wrote two places. Tuber hands these ids out itself, so they now hash with a few multiplies and shifts, and a move writes once. Tube names and other keys a client picks still use SipHash. Tuber's own work falls 19% for a job put, reserved and deleted while a backlog builds, and 8% for a put. Most of a job's time is the kernel's, for the socket, so a server short of CPU gains less: draining 300,000 jobs on one core took 6% less CPU a job, and ran about 8% faster, within the noise of the runs.

## v0.34.1

**Upgrading from 0.34.0: nothing to change.** The WAL and TOAST formats are unchanged, and going back to 0.34.0 loses nothing but the new fields below.

**`stats` says how many jobs a tuber has ever created: `total-jobs-created`.** `total-jobs` starts again at each restart, and counts the jobs a start replays as well as new ones, so it couldn't say. The new field is the newest job's id: ids go up by one and aren't reused, and with `-b` the WAL keeps the counter, so a restart doesn't reset it, even with every job deleted. A duplicate `idp:` put, and a put refused before its job got an id, adds none. `/metrics` has it as `tuber_jobs_created_total`. Without `-b` it counts from the start. [More](docs/statistics.md).

**`stats` counts the groups a buried job holds up, and `stats-group` names the job.** An `aft:` job waits until every job in its group is deleted, so one buried job holds it until someone kicks or deletes that. Nothing said so: `stats-group` counted a group's buried jobs but didn't say which, and they can be in any tube. A job in more than one group shows only its first in `list-jobs`, so looking there could miss it. `stats` now has `current-groups-stuck`, the groups with a buried job and `aft:` jobs waiting, and `/metrics` has it as `tuber_groups_stuck`, to alert on above 0. `stats-group` has `buried-jobs`, the ids of the group's buried jobs, oldest bury first, as a YAML list: `[42, 57]`, at most 50. [More](docs/statistics.md#group-stats-stats-group-name).

## v0.34.0

**Upgrading from 0.33.0: nothing to change.** The WAL and TOAST formats are unchanged, and going back to 0.33.0 loses no jobs. It can forget a kicked job's `releases-since-kick` (below). A put of the `idp:` key of a job whose body tuber couldn't read, once answered `INSERTED <id> BURIED`, now gets `INSERTED <id> KICKED`.

**Delete one job another worker has reserved: `cancel <id>`** ([#64](https://github.com/tuberq/tuber/issues/64)). `delete` from another connection is `NOT_FOUND`, and `flush-tube` takes the whole tube, so the way to get rid of one stuck job was to find its worker, kill it and wait for the TTR. That can be hours if the worker touches its job on a timer, or kept it in a session, and other jobs wait behind its `con:` and `idp:` keys meanwhile. `cancel` deletes a job in any state. It starts no `idp:` cooldown, since the work wasn't finished, and `stats` counts it in `cmd-cancel`. It doesn't stop the worker, which finds out when it next touches or deletes the job, so another job with the same `con:` key can start beside it. Older tubers answer `UNKNOWN_COMMAND`. [More](docs/protocol.md#cancel-idrn).

**A kicked job gets its retries back: `releases-since-kick`** ([#56](https://github.com/tuberq/tuber/issues/56)). A worker that buries a job after so many tries counts them with `releases`, which a kick doesn't reset. So a job buried for using up its tries, then kicked once the bug was fixed, was buried again the first time it failed. The new count goes back to 0 at each kick, of a delayed job too. It's in `stats-job`, `list-jobs`, `list-reserved` and, with `reserve-meta on`, on `RESERVED` lines; `releases` is unchanged. Tuber doesn't bury a job for it. With `-b` a restart keeps it, and the WAL format is still v10: 0.33.0 started on this one's WAL loses no jobs, but can forget a kicked job's count, which then starts from 0. [More](docs/protocol.md#giving-up-on-a-job).

**A put replaces a buried job's body if tuber can't read it** ([#66](https://github.com/tuberq/tuber/issues/66)). When the disk damages a job's body, tuber buries the job. A put of its `idp:` key couldn't kick it, as there was nothing to run, so it was answered `INSERTED <id> BURIED` and its own body was dropped, every time, until someone deleted the job. Now the job takes the put's body, and is kicked and answered `INSERTED <id> KICKED`, as any other buried job is. It keeps its ID, TTR, groups and other tags, so an `aft:` job waiting for it still waits. If the body can't be stored the put is refused, with `OUT_OF_STORAGE` for one, and the job stays as it was. Schedules do the same. No put is answered `BURIED` any more. [More](README.md#a-put-kicks-a-buried-job).

**`tuber work` tells the command which job it's running** ([#16](https://github.com/tuberq/tuber/issues/16)). The command was given only the job's body, so it couldn't log the job's id, or tell a first try from a retry. It now gets `TUBER_JOB_ID`, `TUBER_TUBE`, `TUBER_TTR` and `TUBER_RESERVES`, which counts this try, so it's 1 on the first. The worker also takes the TTR from the `RESERVED` line now, with `reserve-meta`, rather than sending `stats-job` for every job. It still does that against beanstalkd, or a tuber older than 0.20.0. [More](README.md#work).

## v0.33.0

**Upgrading from 0.32.0: check puts with both `idp:` and `grp:`.** A duplicate now adds its group to the job (below), so:

- **An `aft:` job that used to run early waits**, for a buried job too.
- **A duplicate can be refused**, if its job can't join the group.

The WAL and TOAST formats are unchanged. Going back to 0.32.0 loses no jobs, but it forgets the groups duplicates added, so an `aft:` job waiting for one can run early.

**A duplicate put adds its `grp:` group to the job it matched** ([#68](https://github.com/tuberq/tuber/issues/68)). The group used to be dropped without a word. So if two batches wanted the same work, with one `idp:` key, the second was told it was queued, but its `aft:` job didn't wait for it and could run too early. Now the one job is in both groups, and each batch waits for it, across a restart too. If the job can't join, the put is refused and changes nothing: `BAD_FORMAT CYCLE` if the groups would wait on each other, `OUT_OF_MEMORY` past 1,000 groups or a full budget. A retry that names a group the job is in already is never refused. [More](README.md#a-duplicate-joins-its-group).

`stats-job` has two new fields, `groups` and `group-count`, and `reserve-meta`, `list-jobs` and `list-reserved` give `group-count` for a job in more than one. `group` is still the first.

**A put can queue another job while the last one runs: `idp:<key>:until-reserved`** ([#63](https://github.com/tuberq/tuber/issues/63)). A job holds its `idp:` key until it's deleted, so a change made while it runs was dropped as a duplicate, though the job may have read its data already. With `until-reserved`, where a cooldown would go, it holds the key only until a worker reserves it. A put after that queues another job, and more puts are duplicates of that one. A job that's released, lost or buried takes its key back. `tuber put --idp <key>:until-reserved` and schedules take it too. [More](README.md#until-a-worker-reserves-the-job).

`stats-job`, `stats-idp`, `list-jobs`, `list-reserved` and `reserve-meta` have a new field, `idempotency-until`: `deleted` or `reserved`. Tuber 0.32.0 answers the tag `BAD_FORMAT`. Started on this one's WAL, it holds such a key until the job is deleted, and drops any schedule with the tag, with an error in its log, until the app syncs it without.

**A restart no longer delays an `aft:` job a second time.** Once a job's own delay was over and only its group held it, a duplicate put that raised its priority saved that delay again. After a restart the job could then wait up to the whole delay once more, even with its group finished.

## v0.32.0

**Upgrading from 0.31.0: a buried job with an `idp:` key is now tried again by the next put of that key** (below). Check for:

- **Jobs that fail every time.** One that stayed buried is now tried once for each put or schedule fire that finds it so. Work you buried to stop it won't stay stopped while something still puts it: delete the job, or stop the puts.
- **Clients that look for `BURIED` in a put's reply** to kick the job themselves. They'll see `KICKED` instead, and have nothing left to do.

The WAL and TOAST formats are unchanged.

**A put whose `idp:` key names a buried job kicks it, and is answered `INSERTED <id> KICKED`** ([#62](https://github.com/tuberq/tuber/issues/62)). The job used to stay buried, the reply was `INSERTED <id> BURIED`, and nothing was queued. Most producers never looked, and a schedule can't, so one failure quietly stopped that work for good: a mail poll that failed once brought in no mail for six weeks. Now asking for the work again tries it again. There is still only one job for a key, so failures don't pile up. The job runs with its own body, not the new put's, and after the put's delay if it has one. `put-batch` and schedules do the same. A job whose body tuber can't read stays buried, and is answered `BURIED` as before. [More](README.md#a-put-kicks-a-buried-job).

`total-deduped-buried`, `buried-streak` and their metrics count what they did, the puts and fires that found the job buried, so an alert on them now says the job keeps failing rather than that it isn't running. `tuber put` still warns on stderr, and says it kicked the job.

**A put can name its tube: `put 0 0 60 5 tube:emails`.** The tube came only from the last `use` on the connection, so threads sharing one could send each other's jobs to the wrong tube, with nothing in the reply to show it. `tube:` is for that job alone and doesn't change the tube in `use`. Each line of a `put-batch` can have its own, so one batch can go into several tubes. Tuber 0.31.0 answers it `BAD_FORMAT` and puts nothing, and beanstalkd would read the body as commands, so a client should know its server first. [More](docs/protocol.md#naming-the-tube-on-the-put).

With `--max-job-size` over 16 MiB, `max-put-batch-bytes` is 256 bytes larger, to fit the longer line.

**Kick a lot of buried jobs a few at a time: `kick-buried <tube> <count> before=<time>`.** A job that fails again is buried again behind the rest, so kicking 100 at a time, over and over, came round to the same jobs and never ran out. With `before=`, set to when you started, only the jobs that were buried by then are kicked, and `KICKED 0` means they've all been tried. It takes the times `list-jobs` does, and goes with `reason=`. Tuber 0.31.0 answers it `BAD_FORMAT` and kicks nothing. [More](docs/protocol.md#kick-buried-tube-count-beforetime-reasonnamern).

**A start makes sure the names of its WAL and TOAST files are on disk, not only their contents.** If tuber was killed just after creating one, then started again, a power cut could take the whole file, and with it jobs it had answered `INSERTED`. It was found in a simulated crash, not on a real disk: ext4, XFS and btrfs normally save a new file's name with its first fsync.

## v0.31.0

**Upgrading from 0.30.0: check two things.**

- **Anything that reads the times in `stats-schedule`**, which are now quoted (below). The Ruby gem up to 0.18.0 returns them from `schedules.stats` as Strings rather than Times, so update it to 0.19.0 first.
- **Anything that reads the names that changed** in `stats-tube`, `stats-con` and `/metrics` (below): dashboards, alerts and scripts. tuber-cli and tuber-tui up to 0.28.1 show 0 for them. In the Ruby gem, a key's `cons.stats(key).running` is now `.reserved`.

The WAL (v10) and TOAST (v2) formats are unchanged. An older v10 tuber started on this one's WAL skips the bury reasons, and puts back the jobs a session (below) kept reserved, as it does any reserved job.

**List a tube's buried jobs: `list-jobs <tube> buried`.** `peek-buried` shows one job, so finding which others had failed meant kicking or deleting it to see the next. This lists up to 1000 at a time, oldest first, each with when it was buried and the stats `reserve-meta` gives. `after=` takes a time: the last line's `buried-at` for the next page, or any other, for what was buried since a deploy. [More](docs/protocol.md#list-jobs-tube-buried-limitn-aftertime-reasonnamern).

**`bury` takes a reason**: `bury <id> <pri> reason=Net::ReadTimeout`. `list-jobs` and `stats-job` show it, and `list-jobs ... reason=Net::ReadTimeout` lists only those jobs. It's a name, not a message. Tuber says why it buried a job too: `timeout` or `disconnect` for one lost too often, and `unreadable-body`. Beanstalkd and older tubers answer `BAD_FORMAT` and leave the job reserved, so a client can send the `bury` again without it.

**Retry only the jobs a fix covers: `kick-buried <tube> <count> [reason=<name>]`.** It kicks a tube's buried jobs, oldest first, and with a reason only those buried for it. Unlike `kick`, it never kicks delayed jobs. [More](docs/protocol.md#kick-buried-tube-count-beforetime-reasonnamern).

**`tuber work` says why it buried a job**: `exit-1`, say, for a command that failed, `signal-9` for one that was killed, or `cannot-run` for a body no shell can be given.

**`list-reserved` lists the jobs a connection has reserved.** `touch-all` says how many are left, but not which were lost.

**`stats-job` has `buried-at` and `bury-reason`**, and `stats` has `max-list-jobs`.

**A worker can keep its jobs when its connection drops, or tuber restarts** ([#53](https://github.com/tuberq/tuber/issues/53)). A reservation belongs to a connection, so when a proxy in front restarted, the network dropped or tuber was upgraded, every job being worked on went back to the queue and could run twice. A worker can now send `session <id>`, with a random ID of its own, before its first reserve. If its connection then drops, its jobs stay reserved, with their `con:` keys, until their TTR runs out, and the next connection to send the ID gets them; `list-reserved` says which they are. With `-b` that works over a restart too: the jobs come back reserved, and a worker that finished one while tuber was down can reconnect and delete it. `quit` gives them back at once, as before. A worker that sends no `session`, as beanstalkd clients, `tuber work` and the Ruby gem up to 0.18.0 don't, sees no change. [More](README.md#sessions).

`stats` has `current-sessions`, `cmd-session` and `current-jobs-detached`, the reserved jobs waiting for a worker to reconnect; `/metrics` has them as `tuber_sessions_current`, `tuber_cmd_total{cmd="session"}` and `tuber_jobs_detached`.

**`stats-schedule` quotes its times** (`synced-at`, `next-fire`, `next-fire-2`, `next-fire-3` and `last-fire`), as `stats-job` does `buried-at`. Ruby's `YAML.load` refused the whole reply over a bare one.

**One name for each thing.** Two counts went by different names in different places:

| | Was | Is |
|---|---|---|
| `stats-tube` | `total-idp-dedups-<state>` | `total-deduped-<state>`, as in `stats-schedule` |
| `/metrics` | `tuber_tube_idp_dedups_total` | `tuber_tube_deduped_total` |
| `stats-con` | `running` | `reserved`, as in `stats-group` |
| `/metrics` | `tuber_con_running_jobs` | `tuber_con_reserved_jobs` |

**`reserve-mode` is answered `RESERVE_MODE <mode>`.** It was `USING <mode>`, which is what `use` is answered, so `USING weighted` read as a tube called `weighted`. A client that checks for `USING` needs to take either.

**A tuber command sent without its argument is `BAD_FORMAT`.** A bare `flush-tube`, say, was answered `UNKNOWN_COMMAND`, which is how a client tells that a server is too old to have the command. So were `flush-buried`, `reserve-mode`, `reserve-meta`, `reserve-batch`, `delete-batch`, `stats-group`, `stats-idp`, `stats-con`, `stats-rate`, `schedule-begin` and `stats-schedule`. Beanstalkd's own commands answer as they did.

**Every command has a counter in `stats`**, and in `/metrics` as `tuber_cmd_total`. 19 had none of their own, among them `flush-tube`, `flush-buried`, `con-set`, `rate-set`, `drain` and the schedule commands. `stats-group` was counted in `cmd-stats`; it's now in `cmd-stats-group`, so a server asked for groups' stats often will show a lower `cmd-stats`. [More](docs/statistics.md#command-counters).

**The docs say what `flush-tube` deletes**: every job in the tube, reserved ones and `aft:` jobs waiting for their group included, and its `idp:` cooldowns. It always has. [More](docs/protocol.md#flush-tube-tubern).

## v0.30.0

**Upgrading from 0.29.0: nothing to do.** The WAL (v10) and TOAST (v2) formats are unchanged, and the server behaves as before unless it's given `--http-port` or `--http-listen`.

**Clients can connect over HTTP**, the first step to running tuber behind a proxy that adds TLS and, later, authentication. With `--http-port`, a client sends `GET /tuber` with `Upgrade: tuber`, and after tuber's `101 Switching Protocols` the connection carries the ordinary protocol. The `tuber` commands take `-a http://host:port`, and `tuber work` stops at once on a `401` or `403`, or when given one port for the other, rather than retrying for minutes. It answers `/status` and `/metrics` too, so a proxy in front can decide who reaches each, and it opens before the WAL is read, so `/status` there says `starting` while `/tuber` is a `503`. The queue's port is unchanged, so clients can move one at a time. It listens on `127.0.0.1` whatever `-l` is, since it's for a proxy in front; `--http-listen` sets the address, and can be a Unix socket. Nothing changes without the flag, and beanstalkd clients keep the queue's port. [More](README.md#http).

**`tuber work` buries a job no shell can be given**: one whose body has a NUL byte, or is longer than the system allows an argument (128 KiB on Linux). It had ended the worker's session, so the server put the job back, and the next worker failed on it the same way until the server buried it as lost.

**A command that can't connect says where it tried**, as in `couldn't connect to localhost:11300: Connection refused`. It gave only the reason. For an `http://` address without a port, it adds that 80 is the default.

## v0.29.0

**Upgrading from 0.28.0: run tuber under something that restarts it,** since a server whose disk fails now exits (below). And if a check or script reads `binlog-failed` (`tuber_binlog_failed` in `/metrics`), it's gone; tuber-cli, tuber-tui and the Ruby gem read a missing one as false. The WAL (v10) and TOAST (v2) formats are unchanged.

**Every server says its WAL's generation**: `generation` in `/status`, `binlog-generation` in `stats` and `tuber_binlog_generation` in `/metrics`. It's 0 for now. Promoting a standby will raise it, when replication comes, so a monitor watching two servers can tell when both serve. A check that matches the whole of `/status`'s body, rather than its `state`, needs updating; without `-b` the body is unchanged.

**A server whose disk fails exits, with status 74, so run tuber under something that restarts it** (Docker's `--restart`, systemd's `Restart=`). If a write or fsync to the WAL fails, or an fsync to the body store does, tuber used to drop the WAL and carry on, refusing puts until someone restarted it. Now it exits, and the restart recovers from what's on disk, as after a crash. PostgreSQL does the same: after a failed fsync, Linux may drop the data it couldn't write and report the next fsync done, so nothing since the last good one can be trusted, and only a restart from the disk is safe. [More](README.md#when-the-disk-fails).

So `binlog-failed` is gone: from `/status`, from `stats`, and as `tuber_binlog_failed` from `/metrics`. A server can't be in that state now. Alert on the restart instead. `binlog-enabled` (`tuber_binlog_enabled` in `/metrics`) is now false only without `-b`.

**A restart reads the WAL from the disk.** After a failed write, Linux keeps the data it couldn't write in its cache, marked as written, until a reboot. A restart without a reboot, like the one after the exit above, read that data, trusted it, and wrote after it. The next reboot found the hole. tuber refused to start, and starting past the damage lost most of the jobs acknowledged since the restart. Now a start fsyncs each WAL and TOAST file and drops it from the cache before reading it, and `tuber check` does the same. Found on a disk made to fail its writes (dm-flakey), on ext4 with and without its journal and on btrfs. [More](docs/wal-format.md#starting-after-a-failed-write).

**A crash loses less, and the start after it refuses less.** New tests simulate a crash at every point a write or fsync to the WAL or the body store (TOAST) could be cut short, start on what each would leave, and check that what was acknowledged is still there; another kills the real binary while clients work ([#14](https://github.com/tuberq/tuber/issues/14)). They found these:

- **A job whose delete a crash lost could come back without its body.** A delete freed the job's body at once, before the delete reached the disk, so compaction could remove it. A crash before the next sync brought the job back without its body: the start dropped it, logging lost data, and `tuber check` exited 2. Now a body is freed only once its delete is synced.
- **A crash could keep a job's record without its body.** The WAL's writes reach the file between syncs, so a crash could keep a job whose body hadn't been synced. The start dropped the job as lost data and kept the records after it, so a crash could lose one step and keep later ones. Now the start cuts the WAL at that job, as it cuts a torn tail, since none of what it cuts was synced. That's a WARN, and `tuber check` exits 0. The ids it cuts aren't given out again.
- **Two crashes in a row could stop the next start.** A start removes an empty WAL segment a crash left, but didn't make the removal durable. A second crash could bring it back behind a newer segment, and the next start refused it as damage.
- **A failed write to the body store could stop the next start.** On a full disk, a write that failed partway left part of a record, which a later rotation sealed into an older segment. A rotation that failed partway left a new segment behind while writes went on in the old one, so the next start took the old one's unsynced tail for damage. Either way it refused to start without `--wal-skip-corrupt`. Now a failed write is cut off, and a failed rotation leaves nothing a start refuses. Compaction also fsyncs every time before it removes a segment: a pass after one that failed partway found nothing left to move, skipped the fsync, and removed the segment, so a crash then could lose live jobs' bodies.

**Groundwork for replication.** The WAL and body store now keep track of how far each file is fsynced, for a standby to copy. Nothing uses it yet, and nothing changes without one.

## v0.28.0

**Upgrading from 0.27.0 needs nothing,** unless you have a check that matches the whole of `/status`'s body, rather than its `state`: the body now has more fields (below). The WAL (v10) and TOAST (v2) formats are unchanged.

**`/status` says how full tuber is, so a monitor can warn you before it refuses jobs.** At its memory or storage limit, tuber refuses puts. Seeing that coming took two pairs of metrics, and nothing counted the jobs it had refused. Now:

```json
{"state":"primary","percent_full":21.1,"memory_percent":21.1,"storage_percent":8.5,"refused_15m":0}
```

- `percent_full`: at 100, jobs are refused. It's the higher of `memory_percent` (of `--max-jobs-size`) and `storage_percent` (of `--max-storage-bytes`).
- `refused_15m`: how many were refused in the last 15 minutes. Alert if it's over 0.

A full tuber is still `200` and `primary`, as its workers are what will empty it. [More](README.md#readiness--health-checks).

**Refused jobs are counted**, as `puts-refused-memory` and `puts-refused-storage` in `stats`, and `tuber_puts_refused_total` in `/metrics`.

## v0.27.0

**Upgrading from 0.26.0 needs nothing,** unless you have a check that only connects to the metrics port, which now opens sooner (below). The WAL (v10) and TOAST (v2) formats are unchanged.

**`GET /status`: whether to send clients to a server, and if not, why.** With `--metrics-port`, tuber answers it on that port, with a code for load balancers and JSON for monitors:

- `200 {"state":"primary"}`: send clients here.
- `503 {"state":"starting","step":"reading WAL","percent":42}`, or `draining` or `stopping`: don't, but nothing's wrong.
- `500 {"state":"binlog-failed"}`, or `stuck` (the engine isn't answering): it's broken, and probably needs a restart.

A monitor could tell none of those apart before, and a loading server looked like a dead one, since its ports were closed. [More](README.md#readiness--health-checks).

To answer while the WAL is being read, **the metrics port now opens before that**, where it used to open after. `/metrics` answers `503` until the server is serving. So if you have a check that only connects to the metrics port, point it at `/status` instead: it would now pass too soon. The queue's port still opens only once tuber can serve.

**A server that's shutting down closes the queue's port at once.** It used to stop taking connections but leave the port open until it exited, so a client could connect then and wait for nothing.

The metrics port also used to close for good if the server ran out of file descriptors while accepting a connection there. Now it waits and tries again.

## v0.26.0

**Upgrading from 0.25.0 needs nothing,** unless you chart `tuber_tube_time_total_seconds`, which is gone from `/metrics` (below). The WAL (v10) and TOAST (v2) formats are unchanged.

**`time-short-of-workers`: whether more workers would help.** Jobs may be waiting because there's no worker free, or because a `con:` or `rate:` key or a pause is holding them back, and nothing said which. `stats-tube` gains `time-short-of-workers`, and `/metrics` `tuber_tube_short_of_workers_seconds_total`: how many seconds the tube has had a job that could start and no worker free to take it. If jobs wait and it's growing, you need more workers; if it isn't, more would change nothing. [More, with alerts](docs/statistics.md#short-of-workers).

The README had said that growing waits mean you need more workers, which is wrong for jobs held back. And the statistics reference had `*-sum`, `*-samples` and `*-within` as counted since the server started, but they're since the tube was created: one with no jobs, and no connections using or watching it, goes, and its stats with it.

**`/metrics` no longer has `tuber_tube_time_total_seconds`**, which 0.25.0 added. It was 19 series for each tube, and the time from put to delete has the delays and retries in it, so it's hard to act on. `stats-tube` still has `time-total-*`.

The statistics reference now starts with [the few to watch](docs/statistics.md#start-here).

## v0.25.0

**Upgrading from 0.24.0 needs nothing.** The WAL (v10) and TOAST (v2) formats are unchanged. `/metrics` has 59 more series for each tube, where it had 24, so if you have thousands of tubes, check that your Prometheus has room.

**Histograms of how long jobs wait and run.** `stats-tube` gains three, each with a mean, p50, p95, p99, sum, count and the number within each of 16 times from 1 ms to a day, and `/metrics` has them as Prometheus histograms, so "99% started within 30 seconds" is a query:

- `time-ready-*` (`tuber_tube_time_ready_seconds`): how long jobs were ready before a worker reserved them. It starts again each time a job becomes ready, so delays and earlier tries aren't in it.
- `time-reserved-*` (`tuber_tube_time_reserved_seconds`): how long workers held jobs, failures included.
- `time-total-*` (`tuber_tube_time_total_seconds`): how long the jobs workers finished took, from put to delete.

The mean and percentiles are of recent jobs: at least the last 5 minutes and the last 1000. `processing-time-*` and `queue-time-*`, and their metrics, are unchanged but for the fix below. **They're deprecated, and go at 1.0.** `queue-time-*` counts a job's whole age at every reserve, so a delay or an earlier try reads as a wait for a worker.

**`longest-time-ready` and `longest-time-reserved`** in `stats-tube`, and `tuber_tube_longest_time_ready_seconds` and `tuber_tube_longest_time_reserved_seconds` in `/metrics`: how long the tube's longest-waiting job has been ready, and its longest-running one reserved. The first is the one to alert on for a tube falling behind. `oldest-ready-age` is the age of the job next out, so one urgent job put a moment ago hides every job waiting behind it.

**Groups of quick and slow jobs, found for you.** A tube whose jobs are of two or three kinds, such as those with nothing to do and those with real work, has a mean and a median that may be no job's time. `stats-tube` gains `time-reserved-groups`, the typical time and share of each kind: `{0.035: 0.689, 5.82: 0.311}` is 68.9% at about 35 ms and 31.1% at about 5.8 seconds. `time-reserved-recent` has the counts it's worked out from, to chart. [More](docs/statistics.md#groups-of-run-times).

**`weighted-fair` counts the time lost to failures.** It went by how long a tube's jobs took to be deleted, so it never saw the ones that timed out, or were released or buried. A tube with a few jobs that hang looked as quick as its good ones: in a simulation, two tubes of equal weight, 1 in 100 of one's jobs hanging for a 120 second TTR, gave that one 93% of the workers' time. Now it goes by how long workers hold the tube's jobs however that ends, which gives it 51% with 3 workers and 62% with 20. That average is `time-reserved-ewma` in `stats-tube`.

**`time-ready`** in `stats-job`: how long a ready job has waited for a worker. `reserve-meta` has the wait that the reserve ended. The docs had said `age - delay` was that, which is wrong for a job that's been released, kicked, lost or held by a group.

**`processing-time-p50`, `-p95` and `-p99` were wrong for a tube with both quick and slow jobs.** They pooled the last 1000 that took under 100 ms with the last 1000 that took longer, so the slow ones counted as half however few they were. With 1 job in 50 slow, the median was a slow job's. They're now of the last 1000 of either.

## v0.24.0

**Upgrading with `-b`: start once with `--migrate-wal`.** The WAL is now format v10 (below). Nothing is rewritten, but 0.23.0 and older can't read what this version writes. **Back the directory up first, and to roll back, restore the backup.** 0.21.0 to 0.23.0 refuse to start on a directory this version has run on; don't start an older one on it, as it would take the new segments for damage and come up without their jobs.

**A `con:` key's limit and a tube's pause outlast a restart** ([#13](https://github.com/tuberq/tuber/issues/13)). Both were held in memory only, so a restart un-paused every tube and every `limit=0` key, and put limits back to the jobs' `:N`. With `-b` they're now in the WAL. A pause ends when it would have: the time the server is down counts. An app that sends its limit on connect with `if-limit=-` can go on doing so, but now a restart doesn't clear the old one, so to change the app's limit, send the new one without the check. A `con-set` interval is still lost in a restart: use a `rate:` key.

**`rate:` keys: how often jobs start** ([#13](https://github.com/tuberq/tuber/issues/13)). A job has one `con:` key, and since 0.22.0 that key has set both how many of its jobs run at once and how often they start, so a job couldn't have a lock of its own and share a pace with others. Now it can: `con:order-9 rate:shopify`, with `rate-set shopify interval=500` on the server to start `shopify`'s jobs at least 500 ms apart. A key with no interval holds nothing back, so jobs can carry one before there's a limit. `rate-set`, `stats-rate` and `list-rates` work as their `con:` counterparts do, `put` in the CLI takes `--rate`, and with `-b` the intervals survive a restart. `stats-job` and `reserve-meta` gain `rate-key` and `rate-interval`, and `/metrics` `tuber_rate_interval_seconds` and `tuber_rate_ready_jobs`. **`con-set`'s `interval` is deprecated** and goes by 1.0.

**A job that keeps being lost waits, and is then buried** ([#2](https://github.com/tuberq/tuber/issues/2)). A job whose TTR ran out, or whose worker's connection closed, went straight back to ready every time, so one that crashed its worker went on to crash the next. Now it's ready at once only the first time. Lost again before a worker releases or buries it, it waits 30 seconds, then 1 minute, then 2, and the fifth time in a row it's buried. `kick` starts it again. Losses before the upgrade don't count. **This is on by default;** `--max-losses 0 --loss-delay 0` is how it was. Check these before upgrading ([Lost Jobs](README.md#lost-jobs)): workers often killed partway through long jobs, which may want a higher `--max-losses`; `reserve-batch` workers whose last jobs time out, which should send `touch-all`; and jobs with an `idp:` or `grp:` tag, recurring ones above all, since a buried one drops every later put of its key, and holds up the jobs waiting on its group, until it's kicked or deleted. `stats-job` and `reserve-meta` gain `loss-streak`, `stats` `job-loss-buries`, `stats-tube` `total-loss-buries`, and `/metrics` `tuber_job_loss_buries_total`, the one to alert on, and `tuber_tube_loss_buries_total`.

**Buried jobs keep their order when the WAL is compacted.** `kick` and `peek-buried` take a tube's buried jobs oldest first, and that order came from where each job's records were in the WAL. Compaction moves them, so after it and a restart, jobs came back in no particular order. A duplicate `idp:` put that raised a buried job's priority also sent it to the back at the next restart. The WAL now saves when each job was buried. An order already lost before the upgrade stays lost.

**A job's `disconnects` outlasts a restart** ([#13](https://github.com/tuberq/tuber/issues/13)). It was kept in memory only, so with `-b` it started again at 0 where `timeouts` didn't. A job a worker was holding when the server stopped still doesn't count as one.

**WAL v10.** Job and state-change records can end in extra fields, which a tuber that doesn't know them skips, so a later version can store something new about a job without another `--migrate-wal`. `docs/wal-format.md` has the layout, and a table of what each release reads and writes.

**`tuber server` can listen on a Unix socket instead of a TCP port**, so running many on one machine doesn't mean finding each a port. `-l unix:<path>` (env `TUBER_LISTEN`), as beanstalkd takes it, listens there, and `put`, `work`, `stats`, `tubes` and `schedules` connect with `-a unix:<path>` or `TUBER_URL=unix:<path>`. A relative path is relative to where the command runs, so every project can use the same `unix:tmp/tuber.sock`. A clean shutdown removes the socket, and a start replaces one that a killed server left; unlike beanstalkd, it refuses to start on one another server is still listening on. tuber-cli, tuber-tui and the Ruby gem can't connect to one yet. Over TCP, nothing changes.

## v0.23.0

**Upgrading from 0.22.0 needs nothing.** The WAL (v9) and TOAST (v2) formats are unchanged, so rolling back is starting the older image. One thing a client could trip on: a put with two tags of the same kind is now refused (below). From 0.16.0 or older, follow 0.17.0's upgrade note below: start once with `--migrate-wal`.

**A tag given twice is refused.** A put with two `con:` keys, or two `idp:`, `grp:` or `aft:` tags, kept the last and dropped the rest without a word, so a job meant to hold two keys ran under one. Now it gets `BAD_FORMAT`, as do `put-batch` and `schedule-put`, and a second `catchup:`.

**`list-groups` lists the unfinished job groups.** `stats-group` shows why an `aft:` job is stuck, but only once you know which group to ask about. `list-groups` gives the names of those with jobs not yet deleted, or `aft:` jobs waiting.

**`stats-idp <tube> <key>` looks up an `idp:` key.** It shows the job the key names: its id and state, or, in cooldown, `deleted` and the seconds left. `NOT_FOUND` means a put with the key would queue a new job. Until now the only way to ask was to put one.

## v0.22.0

**Upgrading from 0.21.0 needs nothing.** The WAL (v9) and TOAST (v2) formats are unchanged, so rolling back is starting the older image. One reply changes meaning: **`concurrency-limit` in `stats-job` and `reserve-meta` is now the key's limit in force, not the job's own `:N`**, and both carry a new `concurrency-interval` (below). With no `con-set` they differ only for a job whose `:N` isn't its key's strictest. A client reading the field as the job's own declaration should read the tag it put instead. Like 0.21.0, this version refuses a newer tuber's WAL cleanly, so it can be the release that goes in place before one that writes a new format. From 0.16.0 or older, follow 0.17.0's upgrade note below: start once with `--migrate-wal`.

**`con:` keys get settings in the server: a limit, and an interval between starts** ([#12](https://github.com/tuberq/tuber/issues/12)). A key's limit was declared by each of its jobs (`con:<key>:<N>`), so changing it meant re-putting jobs, a raise took effect only once the jobs declaring the old limit were done, and nothing limited how often a key's jobs started: workers slept before `delete`, tying up a worker, or paced themselves each alone. `con-set <key> limit=<n> interval=<ms>` sets them on the key, at once. `limit` overrides every job's `:N`, up or down, and `limit=0` pauses the key, leaving its running jobs to finish. `interval`, from 1 ms to a day, is the least time between reserves of the key's jobs, across every tube and worker, measured from the last, so there are no bursts: `interval=500` is 2 a second. A key waiting out its interval is blocked the way a full one is: `reserve` hands out other jobs, `reserve-batch` takes one of its jobs per interval, `reserve-job` answers `NOT_FOUND`, and a parked reserve starts the moment the interval ends, to the millisecond, not on the next 100 ms tick. `-` clears a setting. `if-limit=<n>` and `if-interval=<ms>` make it a compare-and-set against the values in force, all or nothing, so ten workers throttled at once don't each double the interval: the reply is `CON_SET limit=<n> interval=<ms>` with the values now in force, or `CON_CHANGED` with the current ones and nothing changed. `stats-con <key>` shows a key's limit, whether it's set, interval, time left, and running and ready jobs; `list-cons` lists the keys with settings, and /metrics has `tuber_con_limit`, `tuber_con_interval_seconds`, `tuber_con_running_jobs` and `tuber_con_ready_jobs` for each. At most 10,000 keys have settings (`OUT_OF_MEMORY` past that). **They're held in memory only in this release**: a restart, or a replica's promotion, clears them, so limits go back to the jobs' `:N` and there's no interval. Have apps send theirs on every connect with `if-limit=-` / `if-interval=-`, "only if not set", which puts them back after a restart without undoing values tuned by hand. The next WAL format keeps them. Each key waiting out an interval adds about 90 ns to a reserve that has to step past it, and a start costs a few such passes: 300 keys at `interval=1000` take about 2% of a core, and 1,000 keys at `interval=500` about half of one. `:N` on tags is deprecated, and goes at 1.0. No WAL change.

**A put no longer searches for a parked worker when none could take its job.** A put walked its tube for a parked reserve after every insert, passing every blocked key on the way. Now a job that's delayed, held by `aft:`, or whose key is blocked skips the walk, since a put can only add its own job. That matters most while scraping, when workers sit parked because every key is waiting out its interval while jobs for those keys keep arriving.

## v0.21.0

**Upgrading from 0.20.0 needs nothing.** The WAL (v9) and TOAST (v2) formats are unchanged, so rolling back is starting the older image. Startup changes only on a directory with something wrong with it: a segment from a newer tuber now stops it with a message saying so, and a TOAST segment whose version no tuber wrote is now damage, which `--wal-skip-corrupt` gets past (below). Put 0.21.0 in place before any later release that writes a new WAL format: that release can then be rolled back to 0.21.0, which refuses its segments cleanly, where 0.20.0 and older take them for damage. `tuber check`, also new, tells you what a start would do before you make one. From 0.16.0 or older, follow 0.17.0's upgrade note below: start once with `--migrate-wal`.

**`tuber check` tries a start on a copy of a WAL directory and says what it would do** ([#17](https://github.com/tuberq/tuber/issues/17)). Until now the first answer came from production startup. `tuber check -b <dir> --scratch <dir>` copies the directory, runs the server's own startup on the copy, and reports whether it opens, each segment it would cut, set aside or remove (marking what a crash leaves as such), the jobs that come back by state as `stats` counts them, cooldowns, schedules, tubes, and bodies missing or reclaimed. It exits 0 if the start opens cleanly, 1 if it refuses and nothing is lost (a newer tuber's directory, one that needs `--migrate-wal`, a job set past `--max-jobs-size`), 2 if it would lose data, and 3 if the check couldn't run: a usage error, or a start on the copy that failed for any other reason, a full scratch filesystem say. A refusal for `--migrate-wal` still migrates the copy, so you see the result. The flags that change what a start does are the server's, env vars included, so running it with the server's environment checks the start the server would make. Run the binary you're switching to: the release you're upgrading to, or, for a rollback, the older one, which needs to be 0.21.0 or later to have the command. The directory is only read and can be mounted read-only; a directory whose server is running is refused, since a copy made while it writes can show damage that isn't there. The copy clones files where the filesystem can (APFS, btrfs, XFS); elsewhere it takes the directory's size, and replay takes the job set's memory, as a start does. `--compare <addr>` puts a running server's counts beside the report's.

**A tuber refuses to start on a directory a newer tuber has written to** ([#10](https://github.com/tuberq/tuber/issues/10)). A WAL segment with a version above this binary's was taken for damage. The newest was moved aside as `.corrupt` and the server started without it: compaction moves live jobs into the newest segment, so on a small queue that was every job, and deletes recorded there were lost too, so deleted jobs could come back. An older one stopped startup, but the message suggested `--wal-skip-corrupt`, which would start without it. Now startup stops before touching any segment, with or without `--wal-skip-corrupt`, and says what happened: `WAL segment /var/lib/tuber/binlog.000412 was written by a newer tuber (WAL v10; this binary reads v3-v9). Start the newer version, or restore the backup taken before upgrading. If no newer tuber has run on this directory, the header is damaged: move the segment aside to start without its records.` A TOAST segment with a version above this binary's gets the same message, where it was refused as `TOAST bad version`, and is now refused before any TOAST segment is scanned, so nothing is cut first. "Newer" means 1 to 16 versions above. A version further up is no version a tuber could have written, so it's damage, as before: an older WAL segment stops startup unless `--wal-skip-corrupt` is set, and the newest is moved aside. **A TOAST segment with such a version, or version 0, is now damage like a bad magic**, so `--wal-skip-corrupt` moves it aside, where startup stopped with or without the switch. This protects a rollback *to* this version, so it ships before anything writes WAL v10 ([#13](https://github.com/tuberq/tuber/issues/13)). A newest segment shorter than its header is still removed quietly, as a crash leaves it. No WAL change.

## v0.20.0

**Upgrading from 0.19.0 needs nothing.** The WAL (v9) and TOAST (v2) formats are unchanged, so rolling back is starting the older image. One thing looks different after the first start with `-b`: jobs already queued show their real age, counted from their put, where 0.19.0 counted from its own start (below). So `age` in `stats-job`, `oldest-ready-age`, `oldest-delayed-age` and `oldest-buried-age` in `stats-tube`, and the `queue-time-*` stats and `tuber_tube_queue_time_ewma` can jump up at the upgrade; an alert on any of them may fire. Rolling back resets them again. From 0.16.0 or older, follow 0.17.0's upgrade note below: start once with `--migrate-wal`.

**`reserve-meta on` puts the job's stats on `RESERVED`, so a worker needn't ask `stats-job`** ([#1](https://github.com/tuberq/tuber/issues/1)). A worker watching several tubes had to send `stats-job` for every job to learn which tube it came from, and again for the counts that retry logic needs: the Ruby gem's `process!` does both. Once a connection sends `reserve-meta on`, every job it's handed, by `reserve`, `reserve-with-timeout`, `reserve-job` or in a `RESERVED_BATCH`, carries `key=value` fields after the byte count: `RESERVED 42 5 tube=fetch pri=100 delay=0 ttr=120 age=31 reserves=3 timeouts=0 disconnects=0 releases=2 buries=0 kicks=0 group=import`. The byte count is still the body's alone. The names and values are `stats-job`'s, and each tag (`idempotency-key`, `group`, `after-group`, `concurrency-key`, with the TTL and limit) is sent only when the job has it. No key holds a space or `=`, and no value a space, so the line splits on spaces, and each field at its first `=`. Fields come in no fixed order and more will be added, so a client should find them by key and ignore keys it doesn't know. It's off until a connection asks, so beanstalkd clients see the replies they always did, and any reply but `RESERVE_META on` tells a client it won't get the fields: an older tuber answers `UNKNOWN_COMMAND`, and beanstalkd `BAD_FORMAT`, since it reads the line as a `reserve` with extra text and refuses it without reserving anything. `stats` counts the command as `cmd-reserve-meta`. No WAL change.

**A job's age no longer starts again at 0 when the server restarts.** Replay set each job's creation time to the moment of the restart, though every WAL record has always kept the put time. So after a restart, `age` in `stats-job`, `oldest-ready-age`, `oldest-delayed-age` and `oldest-buried-age` in `stats-tube`, and the `queue-time-*` of jobs reserved soon after, all counted from the restart. Now they count from the put, and a job still delayed becomes ready `delay` after it, so `age - delay` on its first reserve is never below 0. No WAL change: the put time was already there. On macOS, a job put before the machine last booted still counts from the restart.

## v0.19.0

**Upgrading from 0.18.0 needs nothing on disk.** The WAL (v9) and TOAST (v2) formats are unchanged, so rolling back is starting the older image. Two changes can be seen from outside: an empty text field in `stats` and `stats-job` is now `""`, where it was bare, so a YAML reader gets an empty string where it got null; and `--name` (`TUBER_NAME`) now refuses a control character, `"`, `\` and five Unicode characters at startup, so check the name before upgrading. From 0.16.0 or older, follow 0.17.0's upgrade note below: start once with `--migrate-wal`.

**`stats` and `stats-job` quote their text fields, so YAML keeps them strings.** `idempotency-key`, `group`, `after-group` and `concurrency-key` in `stats-job`, and `id`, `name`, `hostname`, `os` and `platform` in `stats`, were sent bare, so a YAML reader guessed their types: a key of `12345` came back as an integer, `0123` lost its zero, `yes` and `off` were booleans, and `2026-12-09` was a date, which Ruby's Psych 4 refuses to load. The instance `id` is 16 random hex digits, so about one start in 1,850 gave one that was all decimal digits and read as a number. These fields are now double-quoted, as `version`, the tube in `stats-job` and the names in `stats-tube`, `stats-group` and `stats-schedule` already were. **An empty field is now `""`, where it was bare**, as in `stats-schedule`: a YAML reader gets an empty string where it got null, so a client that tested a job's `group` for null should test for empty. A quoted value holds no escapes, so stripping the quotes gives the value: a character that would need one, or that a YAML reader refuses or reads differently (`"`, `\`, a control character, U+2028, U+2029, U+FEFF, U+FFFE, U+FFFF), is sent as `?`. Keys and tube names can't hold any of them, and **`--name` (`TUBER_NAME`) now refuses them at startup**, where a newline would have broken the line, so only the host fields, which come from the operating system, could ever show a `?`. `list-tubes` stays bare, as beanstalkd sends it. tuber's own client commands, metrics and tuber-tui strip the quotes and read the same values as before.

## v0.18.0

**Upgrading from 0.17.0 needs nothing.** The WAL (v9) and TOAST (v2) formats are unchanged, so 0.17.0 starts on a directory this version has run on, and rolling back is starting the older image. From 0.16.0 or older, follow 0.17.0's upgrade note below: start once with `--migrate-wal`.

**`put-batch` puts up to 1000 jobs with one command** ([#5](https://github.com/tuberq/tuber/issues/5)). A connection runs one command at a time, so a producer waiting for each `put` pays a round trip per job, and with `--sync-interval 0` an fsync per job, pipelined or not: on a Mac, one strict-mode producer managed ~175 puts/s. With batches of 1000 it managed ~105,000. `put-batch <count> <bytes>` is followed by a frame of `<bytes>`: per job, a `put` line without the verb, then its body. The jobs go into the `use` tube in order, as if sent one after another, and the reply is `INSERTED_BATCH <n>` and what `put` would answer for each job tried. The first job refused stops the batch, so what got in is always the batch's first jobs, and an `aft:` job can't get in while a job of its group before it didn't. The frame is read whole before any of it is used, so a malformed one is refused whole, nothing is put, the connection stays open, and no body is ever read as commands. Parked reserves are served once the batch is in, so a waiting `reserve-batch` gets up to its count, not the first job. In strict mode one fsync covers the batch; if it or a WAL write fails, the reply is `INTERNAL_ERROR` and every job is taken back. A frame is at most 16 MiB, or one job of `--max-job-size` if that's larger. Each job tried counts in `cmd-put`. No WAL format change. `docs/protocol.md` has the details.

**`stats` reports the batch limits:** `max-put-batch`, `max-put-batch-bytes`, `max-reserve-batch` and `max-delete-batch`. beanstalkd would answer `put-batch` with `UNKNOWN_COMMAND` and then read the frame as commands, so a client should check for `max-put-batch` before sending one, and size its batches from these rather than from constants of its own.

**`stats` counts the batch commands:** `cmd-put-batch`, `cmd-reserve-batch` and `cmd-delete-batch`, 1 per command however many jobs it carries, and in /metrics as `tuber_cmd_total{cmd="put-batch"}` and so on ([#7](https://github.com/tuberq/tuber/pull/7)). A batch's jobs also count as the single commands they stand in for, so `cmd-put`, `cmd-reserve` and `cmd-delete` count jobs whether a client batches or not. **`reserve-batch` now adds each job it hands over to `cmd-reserve`**, where it added 1 per command: a worker draining 1000 jobs a batch looked like one reserve. Expect `cmd-reserve` to jump where workers use `reserve-batch`. One that comes back empty adds nothing to `cmd-reserve`, and one that waited counts its jobs when they arrive. `docs/statistics.md` has the rules.

**`tuber put` sends stdin's lines in batches.** A batch is the lines already read in when the first arrives, up to the server's limits, so a piped file goes in batches while lines written slowly still go as they come: 20,000 lines into a strict-mode server took 0.18 s. Output is as before, one reply per line, refused lines included. Against beanstalkd or an older tuber it puts one line at a time, as before.

## v0.17.0

**Upgrading with `-b`: start once with `--migrate-wal`.** The WAL is now format v9 (below), and 0.16.0 can't read the segments this version writes. **Back the directory up first, and to roll back, restore the backup. Don't start 0.16.0 on a directory this version has run on: it can come up with no jobs at all.** The upgrade converts nothing, but every start adds a v9 segment, and WAL compaction moves live jobs out of the older segments into it, then deletes them once empty. On a queue whose live jobs take up a few MiB of WAL or less, that's every job, within seconds. 0.16.0 sets a v9 newest segment aside as `.corrupt` and starts without what's in it, so jobs moved there are lost and jobs deleted since can come back; once an older segment is v9 too, it refuses to start. That refusal calls the v9 segment damaged and suggests `--wal-skip-corrupt`, but that would start without the jobs in it: restore the backup instead.

**A damaged TOAST segment no longer loses its bodies when it is the newest one.** 0.16.0's fix for the review's test only covered an older segment. The test itself had one segment, so also the newest, and the scan still took any damage there for a torn write: it truncated the segment at a corrupt length in body 3 of 10, and startup dropped the eight jobs whose bodies went with it, logging one WARN. The newest segment isn't only recent writes either. Compaction moves the live bodies of older segments into it before deleting them, so truncating it could destroy bodies that had been durable for weeks. A crash can only tear what was written after the last fsync, so the WAL now records how far TOAST was fsynced each time it syncs (a TOAST mark, WAL v9), and startup reads it before scanning TOAST. Damage before that point stops the server from starting, as in an older segment; `--wal-skip-corrupt` starts anyway with the bodies before the damage, keeping a `.corrupt` copy of the segment. A newest segment that ends before the point stops it too, though nothing left in it is damaged, since the bodies it lost had been fsynced; `--wal-skip-corrupt` starts without them. Damage after the point is a torn write and is truncated quietly, as before. `docs/toast-recovery-point.md` has the reasoning and the alternatives considered.

**`--wal-skip-corrupt` is needed once for a damaged older TOAST segment, not on every start.** It started the server with the bodies before the damage but left the segment as it was, so the next start found the same damage and refused again until the switch was added back. Now the segment is cut at the damage once its `.corrupt` copy is kept, as the newest TOAST segment and a damaged WAL segment already were. If the copy can't be written, the server refuses to start, saying why, and leaves the segment whole, since the bodies past the damage may still be recoverable from it. Once the copy can be written, the same switch gets past it.

**`--wal-skip-corrupt` makes its `.corrupt` copy durable before it cuts a segment.** The copy wasn't fsynced, nor was a WAL segment's cut, so a crash soon after could keep the cut and lose the copy, and with it the records or bodies past the damage. Now the copy is fsynced first, then the cut. The copy is also written under a temporary name and renamed once whole, so one that fails partway, on a full disk say, no longer leaves an empty or partial `.corrupt` behind that looks like a copy.

**A damaged older WAL segment is no longer cut when `--wal-skip-corrupt` can't keep its copy.** It was cut at the damage whether or not the `.corrupt` copy was written, so on a full disk the records past the damage were destroyed with no copy kept. Now the server refuses to start, saying why the copy failed, and leaves the segment whole; once the copy can be written, the same switch gets past it, as with TOAST. A torn tail in the newest WAL segment is still cut either way, since appends continue past it.

**A crash during TOAST compaction no longer pins the segment it was emptying.** Compaction copies a segment's live bodies into the newest one, then deletes it. If a crash kept the old segment, startup found those bodies twice and counted both copies as live, though only the newer is read. Deleting a body uncounted only that copy, so the old segment never looked sparse enough to compact, and its disk space was never reclaimed. Startup now counts each body once, where it is indexed.

**The WAL checks that TOAST holds the body it wrote.** A TOAST record whose header and body CRCs agree with each other can still hold the wrong bytes, after a misdirected write or with a segment restored from a different backup than the WAL, and it was served. A `FullJob` record now carries its TOAST body's CRC32 beside the body id (WAL v9). Startup compares it with each body's record header, without reading any body, and drops a job whose body doesn't match, logging it and counting it in `recovered-missing-bodies` as it does a missing body. A reserve or peek checks it again before sending the bytes. Jobs from older records take the CRC TOAST holds at startup.

**A put answered `INTERNAL_ERROR` no longer runs.** When the WAL failed, a put whose record couldn't be written, or a strict-mode put whose batch fsync failed, was answered `INTERNAL_ERROR` but stayed queued in memory. A parked worker could be handed it at once, or in strict mode it stayed reserved by a worker that had been told `INTERNAL_ERROR` and went to the next worker when its TTR ran out. A producer retrying after the error got the job run twice. Now the job is taken back before any worker sees it, or from the worker woken in the same batch, as if it had never been put: no `idp:` cooldown, no group left waiting on it. In strict mode the failed WAL's write buffer is also discarded instead of flushed, so the batch's records are less likely to reach disk; in relaxed mode it holds writes already acked and is still flushed. Either way a failed write or fsync may have put a record on disk, and a restart can bring such a job back. **Retry a put answered `INTERNAL_ERROR` with an `idp:` key**, which dedups against the job if it returns.

**Raising a delayed job's priority no longer resets its delay at a restart.** A put that dedups against a delayed job with a more urgent priority raises the job's priority, and the WAL recorded that with the job's full delay, timed from the put. A restart then counted the whole delay again from there: a job delayed an hour and raised at 59 minutes waited another hour. The record now holds what is left of the delay, as WAL compaction's does.

**A retried `idp:` put is answered with its job, whatever would refuse a new one.** A put whose `idp:` key matched a live job or a cooldown was first checked against the memory and storage budgets, drain mode and a failed WAL, as if it would add a job. So at capacity, while draining or after a WAL failure, the retry was answered `OUT_OF_MEMORY`, `OUT_OF_STORAGE`, `DRAINING` or `INTERNAL_ERROR`, each saying the job wasn't queued when it was, and just when a producer is most likely to be retrying. A schedule fire matching a buried job's key was counted as rejected, which reset the buried streak that alerts on it. Now the key is looked up first, and a match is answered `INSERTED <id> <state>`, raising the job's priority as before (after a WAL failure, in memory only, as for other state changes). Only a put that would queue a job meets the checks.

**An idle server holding many `aft:` jobs no longer spends a tenth of a core on them.** Each 100 ms tick walked every group's waiting list, looking up each held job, to keep the tubes holding them from being reaped. With 100,000 held that was 9% of a core while idle, and commands waited behind it. The tube's held count, already kept for `stats-tube`, now keeps it instead, and the same server idles at 0%.

**A put that would make job groups wait on each other is refused, with `BAD_FORMAT CYCLE`.** A job with `grp:x aft:y` keeps x from completing until y does, so once y also waited on x, directly or through other groups, neither ever could, and their `aft:` jobs were held for good with nothing to say why. Only a job naming its own group in both tags was caught. Now the put that would close such a cycle is refused and nothing is stored: it takes no id, joins no group and keeps no `idp:` key. A group waits on another while it has an `aft:` job not yet released, kicked, reserved or deleted; one with a delay counts from its put, since it is held if its group is incomplete when it comes due. A schedule fire refused this way is lost like one refused for memory, and its last fire stays where it was, so a staleness alert sees it. The search runs from both ends and stops at the cheaper side, so building a chain or a fan-in of 10,000 groups costs about what it did. The reply starts with `BAD_FORMAT`, so a client reading only the first word, as the Ruby gem does, raises the error it already raises for a malformed put; the self-waiting put gets `BAD_FORMAT CYCLE` too, where it got `BAD_FORMAT`. The Rust client (tuber-rs) compares the whole reply, so until it knows this one it reports an unexpected reply and closes the connection. A cycle already in a WAL replays and stays held, as before; deleting a group's `aft:` jobs that wait on the next group round it breaks it.

**A schedule tick due while the server is draining is no longer lost.** The fire was stamped as done before its put was refused with `DRAINING`, so neither an `undrain` nor a restart saw the tick as missed: the usual maintenance routine of drain, wait, restart silently skipped any daily job due in between, and the last-fire metric moved on as if it had run. While draining, or after the WAL has failed, nothing fires or is stamped now; due ticks wait, and `catchup:` decides what happens to them once the drain ends or the server restarts, as it does for downtime. A fire refused with `OUT_OF_MEMORY`, `OUT_OF_STORAGE` or `JOB_TOO_BIG` is still lost, but its last fire is put back, so a staleness alert sees it. So is one answered `INTERNAL_ERROR` with nothing written to the WAL: after a failed TOAST write, or after an earlier fire in the same tick failed the WAL. The fire whose put failed the WAL stays recorded, since its record may be on disk and come back at a restart.

**A schedule's time zone no longer depends on the host having it.** Zones came only from the host's tzdata. Debian trixie and Ubuntu 24.04 moved legacy names such as `US/Pacific` to the `tzdata-legacy` package, so there a `schedule-put` naming one was refused with `BAD_SCHEDULE`, and an entry already stored with one was dropped at startup, after a base-image upgrade say, with only an ERROR log. A zone the host lacks now comes from the IANA database built into tuber. The host's copy still comes first, since it's updated more often.

**A job sharing a `con:` key with a different limit gets the strictest.** The key's limit was set by whichever of its jobs was reserved first and could only rise while any was reserved. With `con:k:3` reserved first, two plain `con:k` jobs, which asked for one at a time, ran beside it; with `con:k` first, the `con:k:3` jobs waited. Now the limit is the smallest declared by any of the key's ready or reserved jobs, whatever the order, and after a restart too. A delayed job tightens it once it's due, an `aft:` job once its group completes, and a buried one once it's kicked, so a job due tomorrow doesn't slow the key today. A deploy that raises a key's limit takes effect once the jobs declaring the old one are done; leaving a buried one behind doesn't hold it back.

**`flush-tube` wakes a worker waiting on a `con:` key it frees.** Flushing a reserved `con:` job frees its slot, and flushing a ready one can loosen the key's limit, but a worker waiting for the same key in another tube got the job only at the next tick, up to 100 ms later. `delete` already woke it at once.

**An `aft:` job its group has released stays released.** A running server checks an `aft:` job's group once, when the job is put or when its delay is up, and a job that joins the group later doesn't hold back one already released. That only matters when a group name is reused, but then the rule was broken in four places. A restart held every such job again, even one that was running. A release with a delay held it again once the delay ran out. `kick`, `kick-job` and `reserve-job` passed over it if it was buried, and `reserve-job` if it was ready. 0.16.0 made `kick` match the restart; now the restart matches the running server. A group's release of its waiting jobs is written to the WAL, one record per job, so a restart keeps it.

**A restart after the upgrade no longer needs `--migrate-wal` again.** The check refused to start while any WAL segment was older than v8, and an old segment stays until compaction or GC empties it: on a busy queue, as long as its oldest job lives. Every restart in that time was refused. Only the newest segment counts now; a current one means an earlier start already had the flag. On 0.16.0, leave `--migrate-wal` set until the old segments are gone. It does nothing on a current WAL.

**`aft:` jobs waiting for their group are counted, as `current-jobs-held`.** They are stored as delayed with no deadline, on their group's list rather than the tube's delay queue, and `current-jobs-delayed` counts that queue, so they were in no count at all, and a pipeline waiting on its group looked idle. `stats` and `stats-tube` now report `current-jobs-held`, and the metrics `tuber_jobs_held` and `tuber_tube_held_jobs`. `stats-job` still says `delayed`. `tuber tubes` shows them as `held=`, when the server reports them.

**An `aft:` job whose group has no members no longer leaves the group behind.** A put checked whether its `aft:` group was complete by creating a record for the group, and a record is only removed when a member of the group is deleted. So each `aft:` name that never had a member kept one for the life of the process, uncounted by `--max-jobs-size`: in the review's test, 300,000 `aft:` puts and deletes with unique names grew the server from 5 to 47 MB with no jobs left. A group with no record is complete, so the put no longer makes one.

**A put no longer searches every tube while a worker is parked.** With any reserve waiting, each put looked for a ready job in every tube on the server, whether or not a waiting worker watched them, and again after each worker it served. With one worker parked on 200,000 tubes, a put took 5.6 ms instead of 0.6 µs. Each tube now keeps the reserves parked on it in arrival order. A put serves the earliest of those watching its own tube, since nothing elsewhere changed, and the pass after a delete, release, kick, unpause or tick searches only tubes some reserve is parked on, and none while no job is ready anywhere. Which worker gets a job is unchanged: the earliest-parked one that can take it.

**`watch` and `ignore` no longer slow down as a connection watches more tubes.** Each looked for the tube by walking the connection's whole watch list, so watching N tubes one at a time took O(N²) time: 41 s for 200,000 over one connection. Now each finds the tube directly: 1.4 s, most of it creating the tubes. `list-tubes-watched` keeps the order the tubes were watched in.

**Clearing buried jobs one at a time no longer slows down as more are buried.** `delete`, `kick-job` and `reserve-job` of a buried job walked the tube's whole buried list to take it off, so the usual cleanup loop of `peek-buried` and one of them took O(N²) time: 23 s for 200,000 buried jobs. Now each stops at the job, which that loop finds at the front: 55 ms. A job from the middle of the list still costs a search, and `bury`, `kick` and `peek-buried` are unchanged.

**The tick no longer checks every `idp:` cooldown.** Every 100 ms the tick looked at each cooldown to find the ones that had ended, so with a million of them the server used 6–7% of a core while idle, and a command arriving during a tick waited up to 9 ms behind it. Cooldowns are now also kept in the order they end, and the tick looks only at those that have: 0% and 0.2 ms. That index costs about 105 bytes per cooldown, so `--max-jobs-size` now counts a cooldown as 256 bytes plus its key, up from 128, which was already below the ~160 one took. A budget filled with cooldowns holds about half as many as before.

**A WAL sync of state changes alone no longer fsyncs TOAST too.** Every WAL fsync fsyncs the TOAST body store first, so a crash can't leave the WAL pointing at a body that isn't on disk, and it did so even when nothing had been written to TOAST since the last time. A sync whose batch was only deletes, releases, buries, kicks or touches paid for two fsyncs where one does; in strict mode that was every one of their acknowledgements. TOAST is now fsynced only when a body has been written since.

**`reclaimed-orphan-bodies` counts the bodies startup drops, not the deletes the WAL names.** At startup tuber drops the TOAST bodies of jobs the WAL replay saw deleted, and it counted every such delete, though compaction had often removed the body long before: a WAL segment is kept while any job in it is live, and TOAST compacts its own segments on its own schedule. A queue upgraded to v0.17.0-dev.1 logged "dropped 29333 bodies" with 13,156 in the store, and `stats`, `tuber_reclaimed_orphan_bodies_total` and tuber-tui showed the same. Now it counts only the bodies it finds. The line after it, "reclaimed 0 unreferenced bodies, 4.5 MiB freed on disk", set the disk space both passes freed beside the count of the second alone; the space has its own line now.

**Memory a burst took is given back once it's gone.** The job table, each tube's queues and `idp:` key index, the TOAST body index, and the tables of tubes, groups and `con:` keys kept the room their largest burst needed until a restart. After a million jobs had been put and worked off, the server still held 106 MiB of the 426 MiB they had taken, or 186 MiB of 399 MiB with `-b`. Once a second the tick now shrinks any of them that is less than a quarter full, and both cases drop back under 3 MiB. A connection's command and response buffers no longer stay the size of the longest command it sent or the largest response it got, either: a worker that reserved a 1 MiB job held a 2 MiB buffer until it disconnected. And a reserved or peeked body is now written as it is, not copied in behind its `RESERVED` or `FOUND` line first, so serving one takes half the memory it did.

**Deleting a buried job no longer starts its `idp:` cooldown.** A buried job is one that failed, and deleting it, or clearing it with `flush-buried`, gives up on it. The cooldown it started made a `put` sending the job again a duplicate of one that never succeeded, answered `INSERTED <id> DELETED` with nothing queued. Now that put queues a new job. A buried job that is kicked, runs and is then deleted starts its cooldown as before.

**Schedules are stored in the WAL.** They were two files beside it, `schedules` and `schedules.fired`, so a replica fed from the WAL wouldn't get them, and once promoted it would fire ticks the old primary had already fired. They're two WAL v9 records now: an owner's whole set, written by a commit that changes it and synced before `SYNCED`, and an entry's last fire, written and synced before a tick's jobs are put, so a crash still loses a tick rather than firing it twice. The first start moves the files' entries into the WAL, last fires included, and removes the files, so apps don't need to re-sync; restoring a 0.16.0 backup brings them back. A commit that changes nothing still writes nothing (in 0.16.0 every commit rewrote and fsynced the whole definitions file on the engine task, which every client waits on: 5,000 entries with 100 KB bodies stalled every client for 1.4 s on an unchanged resync), and one that does now writes only its owner's entries, not every owner's. Since that is still the owner's whole set, a set is now capped at 8 MiB as stored (its bodies and `schedule-put` lines), refused with `OUT_OF_MEMORY` as the 10,000-entry cap is, and a commit that grows a set needs disk room for all of it, not just what it adds. A larger set synced on 0.16.0 still moves into the WAL, but its next sync aborts, leaving it as it was, until the app trims it. Firing no longer renames a file and fsyncs the directory. One case changes: after the WAL fails, a fire refused before it queued anything has its last fire put back in memory only, so after the restart its tick counts as fired, lost rather than caught up.

**Jobs put back because their worker's connection closed are counted.** A connection that closed holding reserved jobs, because its worker crashed, was killed or sent `quit`, had them put back as ready without a trace in any stat, so a job whose worker kept dying looked like one never tried. They're counted now, as TTR timeouts are: `disconnects` in `stats-job`, `total-disconnects` in `stats-tube`, `job-disconnects` in `stats`, and `tuber_job_disconnects_total`. /metrics also counts both per tube, as `tuber_tube_timeouts_total{tube}` and `tuber_tube_disconnects_total{tube}`, so a dashboard can tell which tube's workers hang and which crash. Nothing else changes: the job still goes straight back. Disconnects are counted in memory only, so they start again from 0 at a restart.

**The Docker image lists its packages.** Each published image has an SPDX SBOM attestation beside the provenance it already carried, so an advisory can be checked against what runs. For now it lists the base image's packages, not the crates built into tuber.

**`--metrics-listen` sets the address the metrics endpoint listens on.** It listened on the `-l` address, so with the default `-l 0.0.0.0`, or any public address, metrics were public too, with no way to keep them in. `--metrics-listen 127.0.0.1` (env `TUBER_METRICS_LISTEN`) now keeps them local while the queue port stays public. Unset, metrics follow `-l` as before.

**The Docker image's health check follows `TUBER_PORT`.** It ran `tuber stats`, which connects to port 11300 whatever port the server listens on, so a container given another port with `TUBER_PORT` was reported `unhealthy` for as long as it ran. The check now connects to `127.0.0.1:$TUBER_PORT`. A port given with `-p` instead is still out of its sight, so set it with `TUBER_PORT`.

**`pause-tube` needs a space after it, as other commands do.** It was matched by prefix, so `pause-tubefoo 60` paused the tube `foo`. That is now `UNKNOWN_COMMAND`; a bare `pause-tube` is still `BAD_FORMAT`.

**`tuber put` defaults to a TTR of 120 seconds, not 60,** as tuber-gem and tuber-cli do, **and a priority of 65536, not 0,** as tuber-gem does, so a job put by hand queues alongside the gem's jobs rather than ahead of them.

## v0.16.0

**Upgrading from 0.15 with `-b`: start once with `--migrate-wal`.** The WAL is now format v8 and the TOAST body store format 2 (both below), and older tuber versions can't read what this one writes. **Back the directory up first, and to roll back, restore the backup. Don't start 0.15 on a directory this version has run on.** 0.15 refuses to start once a format-2 TOAST segment exists, which the first body over 256 bytes creates. Before that, it sets the v8 WAL segments aside as `.corrupt` and starts without them, which loses more than the jobs put since the upgrade: WAL compaction moves live jobs out of the older segments into v8 ones, then deletes them once empty, so on a small queue it can be every job. Jobs deleted since can come back. Startup also now refuses a damaged older WAL or TOAST segment rather than carrying on without it; `--wal-skip-corrupt` starts anyway.

**Tuber runs recurring schedules itself, so an app no longer needs a scheduler process.** Almost every app ends up with one beside its web and workers — whenever, rufus-scheduler, sidekiq-cron, a `bin/scheduler` container — booting the whole app to put a job on a timer, limited to one replica because two would fire every tick twice. Now each app process sends its schedule at boot:

```text
schedule-begin splat
schedule-put rollup splat.maintenance 1024 0 120 40 idp:rollup con:maintenance 5 * * * *
{"class":"HistogramRollupJob","args":[]}
schedule-put retention splat.maintenance 1024 0 120 38 con:maintenance 0 2 * * * Australia/Melbourne
{"class":"DataRetentionJob","args":[]}
schedule-commit                                       → SYNCED 2 0 0 0
```

and tuber puts each body into its tube at the times the spec names: 5-field cron with an optional IANA zone, `@daily`-style macros, or `every 10m` anchored to the epoch. A fire is an ordinary put, so `idp:`, `con:` and the memory and storage budgets apply as they do to any other.

- **Any number of replicas can sync.** The commit replaces that owner's set as a whole: an identical set from another replica changes nothing, an edited entry is updated in place, and one the app dropped is removed. Owners don't touch each other's entries. A refused line (`BAD_SCHEDULE` for an unknown zone or a cron that never matches) makes the commit reply `ABORTED` and leaves the old schedule running.
- **DST.** An entry at a fixed time fires once per day: a time the clock skips fires late by the skip (`0 2` ran at 03:00 in Melbourne on 4 October), a repeated one on its first pass. `*/15`-style entries follow the clock.
- **Downtime.** Ticks missed while tuber was down fire once on restart, not as a burst; `catchup:<seconds>` limits how stale that run may be and `catchup:0` skips it. A fire is recorded on disk before its put, so a crash at that moment loses the tick rather than repeating it.
- **Visibility.** `stats-schedule <owner> <name>` shows the next three fires in the entry's zone, the last fire's reply and counts by result, and `buried-streak` counts fires in a row that matched a buried job's `idp:` key and queued nothing. `list-schedules`, `tuber schedules`, `current-schedules` in `stats`, and `tuber_schedules`, `tuber_schedule_fires_total{owner,name,result}`, `tuber_schedule_last_fire_timestamp_seconds` and `tuber_schedule_next_fire_timestamp_seconds` in `/metrics`.

With `-b`, schedules persist in two small files beside the WAL (`schedules`, `schedules.fired`) and count toward `--max-storage-bytes`; entries count toward `--max-jobs-size`. `docs/scheduling.md` is the guide to moving an app's cron jobs into tuber, and `docs/scheduler.md` the reasoning behind each choice. Adds the jiff crate for time zones.

**A restart no longer leaves a deleted job's `con:` limit behind.** Restoring jobs registered each one's concurrency limit at once, but a limit is only dropped when its key's last reservation ends. So after a restart, a `con:k:5` job deleted without ever being reserved left `k` at 5, and five `con:k` jobs could run at once where one should. Limits are now registered on reserve after a restart, as they always were after a put.

**A job that waits on its own group is refused.** `put … grp:X aft:X` counted the job as a pending member of X while holding it until X completed, so it waited on itself forever, and so did every other `aft:X` job. Such a put, or schedule entry, now gets `BAD_FORMAT`. Cycles across groups (`grp:A aft:B` with `grp:B aft:A`) still aren't detected.

**`idp:` cooldowns survive restarts, and job ids never go backwards (WAL v8).** A cooldown was rebuilt on restart from the delete record plus the job's own put record. Garbage collection removed both long before the cooldown ended, because neither counted as live. After two restarts the cooldown was gone and the key was free again, hours early, so a recurring put guarded by `idp:` ran twice. Separately, the next job id was one past the highest id left in the WAL. A compaction plus two restarts was enough for ids to go backwards: in a test, with jobs 2–5 deleted, the next put got id 2 again, and a client still holding the old id 2 could delete the new job. WAL v8 adds two record types. A tombstone record carries a cooldown whole, holds its segment until the cooldown ends, and is carried forward by compaction like a live job. An id mark opens every segment with the highest id assigned so far; the newest segment is never collected. `flush-tube` now records the cooldowns it clears, which a restart used to bring back. **Starting on an existing WAL needs `--migrate-wal` once.** Nothing is converted, but older tuber versions can't read the new segments. That one opt-in also covers TOAST format 2 below, which is only written after startup. Cooldowns from the old WAL are rewritten as tombstone records at startup.

**A damaged TOAST body header no longer truncates its segment and drops the jobs after it.** Body headers had no checksum of their own, and the startup scan took any length running past the end of a segment for a torn write and truncated the segment there, whichever segment it was. In the review's test, a corrupt length in body 3 of 10 truncated the other seven bodies away, and startup then dropped all eight jobs as missing their bodies. A corrupt length or id that stayed inside the file was worse: it was misread silently. Body headers now carry a CRC of their own in the 4 bytes that were reserved (TOAST format 2), checked by the startup scan. As with the WAL, only the newest segment can end in a torn write, and only that is truncated. A failed header CRC, an overlong body, a partial header or a bad file header in an older segment stops the server from starting, with the files left alone. The same `--wal-skip-corrupt` switch starts it anyway, with the bodies before the damage and a `.corrupt` copy of the segment, which is never truncated. Format 1 segments are still read, without the header check, and new bodies go to a new format 2 segment. **An older tuber can't read a format 2 segment and refuses to start** (`TOAST bad version: 2`). So once this version has stored a body in TOAST (any body over 256 bytes), downgrading on that binlog directory isn't possible.

**A damaged older WAL segment now stops the server from starting, instead of bringing deleted jobs back.** On a corrupt record in an older segment, replay kept a `.corrupt` copy, truncated the segment at the bad record, and carried on through the newer segments. A bad header or a read error set the segment aside the same way. Every delete recorded after the damage was lost, so those jobs came back and ran again. In the review's test, one flipped byte in `binlog.000002` turned 18,250 live jobs into 30,320 after a restart. A crash can't cause this: rotation fsyncs a segment before creating the next, so only the newest segment can end in a torn write. The server now refuses to start, names the segment and the damage, and leaves the files alone. The same goes for any segment it can't read, newest included, since a read error such as a permissions mistake isn't crash damage either. Restore from a backup, or start with `--wal-skip-corrupt` (env `TUBER_WAL_SKIP_CORRUPT`) to replay what remains, as before. A torn write at the end of the newest segment is still truncated quietly.

**`kick` and `kick-job` no longer release an `aft:` job before its group completes.** An `aft:` job put with a delay sat in the delay heap, and `kick` made it ready with no group check. `kick-job` did the same, and also made a held `aft:` job ready, leaving a stale entry behind in the group's `waiting-jobs`. A worker could then run the job while its group's jobs were still pending. Now both commands pass over an `aft:` job while its group is incomplete, as `reserve-job` already did. `kick` skips it, leaving it where it was and kicking the next job instead, and `kick-job` returns `NOT_FOUND`. A skipped job keeps its delay and its place, and can be kicked once the group completes. This also covers a buried `aft:` job whose group has new members again, which matters only when a group name is reused: replay already held such jobs. If every buried job in the tube is passed over, `kick` moves on to the delayed jobs, as it does when there are no buried jobs.

**A deep `con:` backlog no longer hides the rest of its tube.** To find a job to reserve, the server walked the tube's ready heap one job at a time past those whose `con:` key was at its limit, and gave up after 256. Once 256 or more jobs of a held key sorted ahead of everything else, every reserve stopped there. In a test with 300 `con:A` jobs ahead of 5 untagged ones and A held, three of four workers got `TIMED_OUT` with 304 jobs ready, and a parked worker stayed parked when a job was put behind the backlog. 256 or more different keys, each holding a slot, did the same. A tube's ready jobs are now grouped by `con:` key, and a reserve steps past a blocked key in one move. It passes at most one entry per blocked key, and a key is blocked only while it holds reservations, so the cost follows the work in flight rather than the backlog. With a million blocked `con:A` jobs queued, putting, reserving and deleting another job costs about 0.9 µs in the engine, the same as with ten thousand. Untagged jobs cost what they did before; jobs with a `con:` key cost about 0.3 µs more per put, reserve and delete.

**Client connections get TCP keepalive, on by default.** A peer that vanishes with nothing on the wire (a host crash, a network partition, a NAT or load balancer silently dropping a quiet flow) left its connection looking healthy forever. A worker parked in `reserve` on such a peer kept its slot and `current-waiting` entry indefinitely, since nothing was ever sent to it to fail. A job handed to it sat reserved until its TTR. Now, after 60 s of silence, the kernel sends 6 probes 10 s apart and closes the connection if none is answered. A parked reserve ends, and reserved jobs go straight back to ready. The probes are answered by the client's kernel, so a worker busy on a long job is never taken for dead. They also keep parked workers' flows alive through load balancers that drop idle ones (AWS NLB after 350 s, Azure after 240 s). `--tcp-keepalive <secs>` (env `TUBER_TCP_KEEPALIVE`) sets the idle time; `0` turns it off. It is shown in the startup line, in `stats` as `tcp-keepalive`, and as `tuber_tcp_keepalive_seconds`. Workers should still prefer `reserve-with-timeout`: a server close that can't reach a client during an outage leaves a plain `reserve` waiting forever.

**A worker that dies while parked in `reserve` no longer leaves a ghost behind.** The connection task waited on the engine's reply without reading the socket, so it never saw the client go. Each worker killed or restarted mid-wait kept its connection slot, fd and `current-waiting` entry until a job arrived. Idle pruning exempts parked workers, so nothing else reclaimed them, and a client could fill `--max-connections` on purpose this way. The job that did arrive was handed to each dead waiter in turn: in a test with five, it reached the live worker on its sixth reserve. A parked reserve now also watches the socket, and a hang-up ends the wait. A client that half-closes while parked (`printf 'reserve-with-timeout 30\r\n' | nc -N`) now gets `TIMED_OUT` (or `RESERVED_BATCH 0`) at once, as from beanstalkd, instead of waiting out the timeout.

**A WAL write or fsync error no longer leaves the server acking puts it can't persist.** On a full disk or an I/O error the server dropped the WAL and carried on in memory: strict mode (`-i 0`) quietly became immediate acks, every later put got `INSERTED`, and a restart lost all of them — in a test with the disk full at put 675, the next 20 acked puts were gone after a crash. Only `stats` (`binlog-enabled: false`) and one log line showed it. Now puts get `INTERNAL_ERROR` from the failure until restart, and in strict mode the batch that hit the failure is answered `INTERNAL_ERROR` too, where a write error (rather than an fsync error) used to ack it. Existing jobs can still be reserved, deleted, released and buried; those changes apply in memory only, so a crash redelivers rather than loses. `stats` has a new `binlog-failed` field, true from the failure until restart and always false without `-b`. `binlog-enabled` alone can't tell a failed WAL from an in-memory server. It is exported as `tuber_binlog_failed` (1/0): alert on 1. `binlog-enabled` is also exported now, as `tuber_binlog_enabled` (1/0). Free the space and restart to recover.

**`idp:` dedups are counted, and a dedup against a buried job is no longer silent.** A put whose idempotency key matches a buried job replies `INSERTED <id> BURIED` and queues nothing — and nothing runs until that job is kicked. A recurring put that keeps hitting one drops its work every time: a client that reads `INSERTED` as success and ignores the state sees nothing wrong, and the only sign server-side was `current-jobs-buried: 1`. Splat lost about 70 hourly rollups over three days this way after one buried on lock contention.

`stats-tube` now has `total-idp-dedups-ready`, `-reserved`, `-delayed`, `-buried` and `-deleted` (a hit on a cooldown tombstone), exported as `tuber_tube_idp_dedups_total{tube,state}`. Alert on `state="buried"` going up. `tuber put` also warns on stderr when its dedup hits a buried job, so a crontab line using it gets mailed rather than going quiet; it still exits 0, since the key did its job.

## v0.15.0

**`tuber put` now fails when the server rejects a job.** It printed whatever the server answered and exited 0 regardless, so `tuber put "job" && echo queued` reported success after a `DRAINING`, `JOB_TOO_BIG` or `OUT_OF_MEMORY`. A rejected put still prints its reply in that line's place and the remaining stdin lines are still put, but the run then exits 1 with `error: N of M puts rejected`. An idempotency dedup (`INSERTED <id> <state>`) is not a rejection — that is the key doing its job.

**The client commands no longer crash when their output's reader goes away.** `put`, `stats`, `tubes` and `work` printed with `println!`/`eprintln!`, which panic when the pipe they write to has closed, so anything piped into `head` or `grep -m1` died with exit 101. For two of them that lost work, not just output: `printf 'a\nb\nc\n' | tuber put | head` put one job of the three before panicking on its first reply, and `tuber work 2>&1 | grep -m1 completed` killed the worker mid-job, handing the job back to the queue. Losing the reader now ends the output and nothing else — every put still lands, the worker keeps working, and the exit status is still the command's own.

One thing this does not change: jobs run by `tuber work` inherit its stdout, so under `tuber work | head` a job that prints after `head` has exited fails on the closed pipe and is buried. That is the job's own command failing, correctly; pipe the worker's log lines (stderr), not its stdout.

**The client commands read the server address from `TUBER_URL`.** `put`, `work`, `stats` and `tubes` take `-a`, else the first of `TUBER_URL`, `TUBER_ADDR` and `BEANSTALKD_URL` that is set, else `localhost:11300`, and accept `host` or `:port` as well as `host:port`. `TUBER_URL` is the variable the Ruby gem reads, and tuber-cli and tuber-tui read it first from their next release, so one setting points every client on a box at the same server. Despite the name it holds a bare address, not a URL. `tuber server` is unaffected; it still binds with `-l`/`-p`.

## v0.14.0

**The server no longer aborts when its log output loses its reader.** Started as `tuber server -V … 2>&1 | <reader>`, the server died with SIGABRT the first time it logged after the reader exited — closing the terminal tab the reader ran in, or a `tee` going away, was enough. No jobs were lost (the process simply stopped), but nothing restarted it.

Log lines go to stdout. On a failed write, tracing-subscriber's default reports the failure with `eprintln!`, and `eprintln!` panics when its own write fails — which it does when stderr is the same dead pipe. The panic hook then reports that panic through `tracing`, takes the same path, and panics again inside the hook; std aborts on a nested panic. The hook only decides how it dies: without it, the first panic would still have unwound the server's main task.

The subscriber now sets `log_internal_errors(false)`, so a line that cannot be written is dropped and the server keeps serving. Lines logged while the output is gone are lost; to keep them, send output to a file or the journal rather than through a pipe.

## v0.13.0

**A paused tube no longer loses its pause when it drains.** `pause-tube maint 300` followed by the tube emptying discarded the pause within one 100 ms tick, and work arriving afterwards was reservable immediately — with nothing logged and nothing in `stats-tube` to show it had happened, because the tube itself was gone.

The idle reaper collects any non-`default` tube that is empty and unused, and `Tube::is_idle()` checked ready/delay/buried/waiting/reserved/idempotency/using/watching — everything except the pause, which lives nowhere but the `Tube` struct. So the pause survived exactly as long as the last job did. That breaks the ordinary shape of the feature: pause a tube while you investigate, let in-flight work finish, and the pause silently expires at the moment it starts mattering. A side effect of the same gap: `pause-tube` on an already-drained tube returns `NOT_FOUND`, since the tube was reaped before the command arrived.

`is_idle()` now treats an unexpired pause as non-idle. Nothing grows without bound — `unpause_at` expires on its own and the next tick reaps the tube then — and the check is last in the `&&` chain, so the clock read only happens for a tube that is otherwise idle.

This diverges from beanstalkd, which refcounts tubes and frees them without consulting the pause (`tube_dref` → `tube_free` → `ms_remove`); verified against 1.13, which drops a drained tube so eagerly that `pause-tube` on it fails outright. Reported from tuber-tui, where a paused-but-drained tube kept vanishing from the display.

Not fixed, and worth knowing for client authors: the reaper still means a tube can disappear between a client's `list-tubes` and its follow-up `stats-tube <name>`, which then answers `NOT_FOUND`. That is inherent to reaping — it is a TOCTOU across two commands, present in beanstalkd for the same reason — so any client that iterates tubes must tolerate `NOT_FOUND` per tube rather than failing the whole poll.

**Idle connections can now be pruned**, with `--conn-idle-timeout <secs>` (off by default).

The connection ceiling below bounds the damage from a client that opens connections and never closes them — storage keeps its descriptors and the process survives — but nothing reclaimed, so those slots stayed held until the client disconnected and everyone else stayed locked out.

Pruning needs care rather than a plain timeout, because the connections most worth keeping are the silent ones. **A worker parked in `reserve` sends nothing at all** — that is the normal steady state for a worker pool on a quiet queue — and **a worker running jobs it reserved is silent for as long as the work takes**. A "no traffic for N seconds" sweep would close exactly those, releasing in-flight jobs back to the queue and presenting as random worker deaths whenever the queue went quiet.

So the decision is split. The connection's own task owns the timer and closes only after the engine confirms the connection holds nothing (not parked in `reserve`, no reserved jobs). Putting the timer in the task rather than in the engine tick makes a parked `reserve` safe structurally rather than by predicate — that task is blocked awaiting its reply, not reading, so its timer cannot fire — and it catches the case an engine-side sweep would miss entirely: a connection that has never sent a command has no `ConnState` at all, since registration is lazy, which makes connect-and-send-nothing both the cheapest way to hold a slot and invisible to anything walking the connection table.

Worth recording for anyone who reaches for it later: the predicate that suggests itself, `!ConnState::is_waiting()`, would not have worked. `CONN_TYPE_WAITING` is defined but never set anywhere, so `is_waiting()` is always false. The authoritative source for "parked in reserve" is the engine's waiter list.

The deadline runs from the last *completed command* rather than the last byte, and covers the `put` body read and the two refused-body drain paths as well as the command line. Each of those was otherwise a bypass: a client could stay immortal by dribbling one byte per period, or by sending a single `put` header and then going quiet. Pruning closes with no reply — the client isn't awaiting one, and an unsolicited line would be read as the response to whatever it sends next — so clients see a clean EOF.

New in `stats` and `/metrics`: `connections-pruned` and `conn-idle-timeout` (`tuber_connections_pruned_total`, `tuber_conn_idle_timeout_seconds`).

Off by default because the period is a judgement about your clients, not about tuber. The awkward case is not the worker pool — those are protected — but a long-lived producer that puts a job rarely: a connection held open for an hourly job is indistinguishable from an abandoned socket. Sizing guidance in [Connection & file-descriptor lifecycle](docs/connection-lifecycle.md).

**Connection ceiling derived from the file-descriptor budget**, with `--max-connections` to override.

There was no cap on concurrent connections, so a flood could take every descriptor in the process. That matters beyond connection availability: TOAST holds one open fd per ~64 MiB segment for the life of the process, so connections and job storage draw on the same pool, and connections winning means failed puts and unreadable bodies.

The ceiling is therefore derived rather than configured — `fd_soft_limit − (toast_segments + wal_files) − 64` — and the storage term is republished every engine tick, so it tracks storage growth instead of being a guess frozen at startup. Verified: writing ~260 MiB of 1 MiB bodies grew TOAST from 0 to 5 segments and lowered the ceiling by exactly 5. Connections yield 1:1 to storage, which is the right priority — a refused connection is a client retry.

Over the ceiling, the socket is accepted (the kernel gives no way to decline) and closed immediately with no reply. No reply is deliberate: the client has sent nothing yet, so an unsolicited line would be read as the response to whatever command it sends next. `--max-connections 0` disables the cap, as does an unreadable `getrlimit`.

New in `stats` and `/metrics`: `fd-soft-limit`, `fd-storage-used`, `fd-connections-used`, `max-connections`, `connections-refused` (`tuber_fd_*` and `tuber_connections_refused_total`). Alert on the *ratio* of used to max, not the raw connection count — the ceiling moves as the body store grows, so a comfortable count can reach the limit without the client population changing.

Full details, including `ulimit -n` sizing that accounts for TOAST, in [Connection & file-descriptor lifecycle](docs/connection-lifecycle.md).

**Running out of file descriptors no longer kills the server.** `accept()` errors were propagated out of the accept loop with `?`, so a single `EMFILE` ended `serve()`, returned to `main`, and exited the process. Reproduced with `ulimit -n 64`: 55 connections were enough to take the server down with `server error: Too many open files (os error 24)`, requiring a restart and a WAL replay.

Accept failures are now non-fatal. `EMFILE`/`ENFILE` back off for 50 ms before retrying — the pending connection keeps the listener readable, so an immediate retry would spin at 100% CPU for the duration of the pressure — and the warning is rate-limited to once every 5 s so a sustained outage doesn't flood the log at the retry rate. Other accept errors, which are properties of a single connection attempt, are logged and skipped.

Verified after the change: the server stays up under a sustained flood, sits at 0.3% CPU while fully exhausted, and recovers on its own once descriptors free up.

This is the backstop rather than the first line of defence — with the connection ceiling above, the cap normally refuses connections long before the process reaches EMFILE. It still matters when the ceiling is disabled (`--max-connections 0`), when `getrlimit` is unreadable, or when the soft limit is lowered at runtime.

**A `put` whose declared `<bytes>` is shorter than the body sent now closes the connection** after replying `EXPECTED_CRLF`, instead of resuming the command loop.

A short declared length desynchronises the stream. The server reads exactly `<bytes>` + 2 and finds no trailer; the excess is an unknown length by definition, so there is no way to locate the next command boundary. beanstalkd replies and keeps parsing, which means the remainder of the *body* gets interpreted as commands — verified before the fix, where `put 0 0 60 2\r\nAAAAA\r\ndelete 999\r\n` executed the delete, and the same shape ran `list-tubes`.

That is a command-injection path for any client that miscounts bytes: JavaScript `.length` counts UTF-16 code units, Ruby `String#length` is not `#bytesize`, Python `str` is not `bytes`. Multi-byte UTF-8 in an attacker-supplied payload makes declared < actual, and everything after an embedded `\r\n` becomes the command stream — `delete <id>`, `flush-tube`, `pause-tube`. The excess cannot be drained (its length is exactly what the client got wrong), so closing is the only safe recovery. It matches what the same code path already did for an over-long command line, and HTTP/1.1 practice on framing errors.

Unchanged, and verified: the stored body is always exactly `<bytes>` long, excess data never enters a job body, and a put that fails the trailer check stores nothing. Over-declaring is also unaffected — the server blocks for the remaining bytes and consumes whatever arrives as body, never executing it.

Client authors should treat `EXPECTED_CRLF` as fatal and reconnect rather than retrying on the same connection. Documented under [`put`](docs/protocol.md) in the protocol reference.

**Default `--max-job-size` raised to 1 MiB** (from beanstalkd's 65535), and **`--max-jobs-size` now defaults to 1 GiB** instead of unlimited.

The per-job bump is overdue: since bodies moved into TOAST, a resident job costs ~512 B of metadata regardless of body size, so the 64 KiB ceiling stopped tracking any real resource. 1 MiB matches where the rest of the ecosystem landed — Kafka's `message.max.bytes` and NATS' `max_payload` are both 1 MiB.

It is deliberately not larger, because the body store fixed the *steady-state* cost and not the *peak* one. A body is still materialised in RAM in full twice in its life: on `put` the server allocates the declared length and reads the body off the socket before the engine or any budget sees it, and on `reserve`/`peek` it is read back out of TOAST into a fresh buffer for the wire. Real peak exposure is `max-job-size × concurrent puts and reserves`, and disk-backed bodies don't help with any of that. The README now documents this, with measurements, under [Sizing `--max-job-size`](README.md#sizing---max-job-size).

Worth knowing for capacity planning: the cost tracks bytes genuinely in flight, not connection count or declared size. Measured at 500 connections with `-z 1m`, idle connections cost ~10 KB each (an 8 KiB read buffer, independent of `--max-job-size`) and 500 stalled `put` headers declaring 1 MiB apiece added 0.6 MiB total — the body buffer is allocated zeroed, so it stays reserved address space until bytes actually arrive. Sending those same 500 bodies for real costs the full 509 MiB. Slow clients are cheap; concurrency is what you budget for.

Raising the per-job cap 16× while the total memory budget defaulted to unlimited would have been a straight 16× increase in how far a default-configured server can run before the OOM killer arrives, so the two changes ship together: `--max-jobs-size` now defaults to 1 GiB and gives you `OUT_OF_MEMORY` backpressure out of the box. With persistence on that's roughly 2M resident jobs, since only metadata counts. Pass `--max-jobs-size 0` for the old unlimited behaviour — 0 was already the "unlimited" sentinel `stats` reported for an unset budget.

Operator notes:

- **Upgrading with a large existing binlog and no explicit `--max-jobs-size`:** the budget is enforced after replay, so a WAL whose live set exceeds 1 GiB in memory will now refuse to start with a diagnostic naming the actual figure rather than silently replaying. Raise the flag or pass `0`.
- Payloads between 64 KiB and 1 MiB that used to be rejected with `JOB_TOO_BIG` are now accepted. If you were relying on the old cap as incidental backpressure, set `-z 65535` explicitly.
- The startup log line now always reports `max-jobs-size`, printing `unlimited` when opted out — previously the field was simply absent when unset, which is ambiguous now that a budget is the default.
- Both flags accept the usual suffixes via env var too (`TUBER_MAX_JOB_SIZE=1m`, `TUBER_MAX_JOBS_SIZE=512m`).

**Startup TOAST-reclamation logs no longer read as crash damage.** The stranded-body line was a `WARN` blaming "a partial put that didn't survive crash", which misdescribed the usual cause and put an alarming line in front of operators on ordinary restarts.

TOAST has no on-disk deletion tombstone: a runtime delete drops the index entry and the bytes stay in the segment until compaction rewrites it. Since `BodyStore::open` rebuilds the index by *scanning* the segment files, every deleted-but-uncompacted body reappears as live on the next start and has to be re-reclaimed. Bodies the retained WAL still names go to the orphan pass; bodies whose WAL segment has already been reclaimed have no reference left anywhere and land in the stranded sweep. Both counts therefore track delete volume since the last compaction, not crashes.

They get large when a segment never rotates. `compaction_candidate` skips the current write segment, so a store that has only ever filled one segment accumulates every dead body until the segment fills or a restart forces the issue — a real deployment showed 109,470 stranded bodies against 81 live ones in a single 39 MiB segment. That reclaim also force-rotates and compacts, so the pass usually frees most of the store's disk in one go; the line now reports how much.

The genuine leak — `write_body` succeeded, the WAL write failed — still lands in the same counter and is indistinguishable from delete garbage on disk, so `reclaimed-stranded-bodies` rate>0 was never the alertable signal the metric help and `docs/wal-format.md` claimed. Both now point at the WAL write error the leak always logs, which is the one signal that discriminates.

**Startup TOAST reclamation now covers both passes and skips segments not worth rewriting.** Two fixes to the same step, which pull in opposite directions on I/O and roughly cancel.

The orphan pass deleted its ids straight out of the index, so the stranded scan — which derives its segment list by walking that index — could never see which segments had lost bytes. Unless a stranded body happened to share a segment with an orphan, the orphan bytes stayed on disk. That's more common than it sounds: orphans skew recent (the WAL must still hold both the `FullJob` and the delete record) and therefore cluster in the current write segment, while strandeds skew old and sit in sealed ones. The waste was bounded at roughly one segment, but it counted against `--max-storage-bytes`, so a restart near the cap could bounce puts with `OUT_OF_STORAGE` until compaction caught up. The pass now hands its segments forward via `delete_many_tracking_segments` and both share one compaction step. The counters stay separate.

In the other direction, that compaction was unconditional: one stranded body in a 64 MiB segment that was 99% live triggered a full rewrite of it, at startup, before the listener was up. It now applies `COMPACTION_LIVE_RATIO_THRESHOLD` — the same bar `compaction_candidate` uses on the background tick — and the forced rotation of the current segment happens only when that segment actually qualifies, so a restart loop no longer mints a segment per boot.

One consequence worth knowing: garbage in a segment above the threshold is now re-counted on every restart. The bodies leave the index each time, the bytes stay, the next scan re-finds them. A stable `reclaimed-stranded-bodies` across boots is therefore expected, not a leak signature — which is why the alerting advice above moved to the WAL write error.

## v0.12.1

**`pause-tube <tube> 0` now unpauses immediately.** It is the documented unpause idiom — what `tuber-cli pause <t> --delay 0` and tuber-tui's `u` key both send — but a zero delay was floored to a full second, so the tube stayed genuinely paused for that second and `stats-tube` reported `pause: 1`.

The floor was a porting slip rather than a deliberate guard. beanstalkd does floor zero to 1 ("Always pause for a positive amount of time, to make sure that waiting clients wake up when the deadline arrives"), but at that point its delay is already in *nanoseconds* — the floor is 1 ns, i.e. resume now. tuber applied the same `max(1)` in seconds, 10⁹× too coarse.

That also explains the mismatched pair reported by clients: `pause` is the stored duration (1 s) while `pause-time-left` computes `unpause_at − now` ≈ 999 ms and truncates to 0. One bug, two readings.

Zero now clears the pause outright instead of using a sentinel — tuber doesn't need beanstalkd's nonzero trick, since its 100 ms tick sweeps unpauses unconditionally and the paused check reads the clock live. `pause-tube` also now runs the ready queue on that path, which it never did: without it a blocked `reserve` waited for the next tick, trading 1000 ms for up to 100 ms rather than being served at once.

`put` and `release` with `delay 0` were never affected — both skip the delay heap entirely on zero. The TTR floor (`ttr 0` → 1 s) is real beanstalkd behaviour and is unchanged.

Note for consumers: `pause` still lags a pause *expiring* by up to one tick, since the tick is what clears it. `pause-time-left` is computed live and remains the only field that answers "paused right now".

## v0.12.0

**`touch-all`** — a one-command heartbeat for the jobs a connection holds, and the missing middle of the batch lifecycle. `reserve-batch` and `delete-batch` already existed; keeping a batch alive was still one `touch` per job.

The need is structural rather than cosmetic. `reserve-batch` starts the TTR clock on all N jobs at the same instant, but a worker processes them serially — so the tail of a large batch expires and silently returns to the queue unless the worker heartbeats. That was N round-trips for something the server can answer in one.

```
touch-all
TOUCHED_ALL 600
```

It takes no id list, because it doesn't need one. The engine already tracks the reserved set per connection, and every exit path — `delete`, `release`, `bury`, TTR timeout, `flush-tube`, disconnect — removes the job from it. A job the worker has already returned is simply absent, so there are no stale ids to reject, no ownership check, and no partial-failure reply to design. Each job keeps its own ttr: deadlines are extended individually, never levelled onto a common value.

The count is the useful part. A worker knows how many jobs it thinks it holds; `TOUCHED_ALL <n>` tells it how many it *actually* holds. A drop means jobs hit their TTR and went back to the queue while it was working — possibly already running elsewhere — which is otherwise invisible, since nothing pushes a "you lost job X" notification. A batch worker heartbeating `600 … 600 … 598` has just learned its TTR is too tight, for free.

`TOUCHED_ALL` is a distinct verb rather than an overloaded `TOUCHED <n>`, so a pipelining client can frame the response stream without lookahead — matching `RESERVED_BATCH` and `DELETED_BATCH`.

**TTR bookkeeping is now O(1) per connection.** Two scans that were trivial when a connection held one job became the dominant cost once `reserve-batch` let it hold a thousand:

- `tick` walked every reserved job of every connection, as scattered hash lookups, every 100 ms.
- `conn_deadline_soon` walked every reserved job on *every* reserve.

Both are now a single comparison against a cached per-connection minimum deadline. Unlike the ready and delay queues this needs no heap: the cache is deliberately a *lower bound* rather than an exact minimum, which is what makes it cheap to maintain. The only event that can lower a held job's deadline is reserving a new job, so that is the single site obliged to update it. Removing a job or touching one can only raise the true minimum, leaving the bound merely stale-low — costing an unnecessary scan, never a missed expiry — and it self-heals the next time `tick` rescans.

No WAL or on-disk format change; `touch` is in-memory and journals nothing. Existing clients are unaffected.

## v0.11.1

**Live memory stats.** `stats` gains five fields reporting real allocator memory, so you can watch actual footprint instead of inferring it. The two memory numbers that already existed are both misleading for this: `rusage-maxrss` is a peak high-water mark that never falls, and `current-jobs-size` is a backpressure estimate (`512 B/job + body`) that can't reflect the real struct footprint — deleting a million jobs moves neither in a way that tracks RSS.

The new fields, read live via `tikv-jemalloc-ctl` (the jemalloc epoch is advanced per `stats` call to refresh them):

- **`mem-allocated-bytes`** — live bytes in use; what the job set actually costs, and the number that drops when you delete jobs.
- **`mem-resident-bytes`** — physical pages jemalloc holds (≈ its share of RSS).
- **`mem-retained-bytes`** — address space held back from the OS but unused: freed-then-kept pages plus fragmentation. This is the memory a delete run frees on paper but doesn't return; `resident − allocated` is the slack.
- **`mem-active-bytes`** — bytes in active pages.
- **`current-rss-bytes`** — live process RSS (`/proc/self/statm` on Linux; falls back to jemalloc's resident estimate elsewhere), complementing the peak-only `rusage-maxrss`.

Surfaced in the `stats` protocol response — so `tuber stats`, a raw `stats` command, and the Prometheus endpoint (new `tuber_mem_*` / `tuber_rss_bytes` gauges, since the metrics server parses the same response) all report them. The standalone `tuber-cli` binary has a fixed field schema and needs its own update to display them.

Adds two crates (`tikv-jemalloc-ctl` + `paste`), pairing with the `tikv-jemallocator` allocator already in use. WAL/protocol formats unchanged.

## v0.11.0

**Replay memory and crash-recovery pass** — peak RSS during WAL replay drops 77%, and two replay bugs that could resurrect or reorder jobs are fixed. WAL format is unchanged from v0.10.0: upgrade in place, no migration, no `--migrate-wal`.

Replay was the worst possible place to be memory-hungry — it runs at startup, exactly when a crash-looping server is most likely to be OOM-killed. Observed in production: a 1.68M-job WAL that fit in ~2.5 GB steady-state could not replay inside a 4 GB container.

Peak RSS restoring an identical 500,000-job WAL, across the series:

| Change | Peak RSS |
| --- | --- |
| v0.10.0 baseline | 990 MB |
| Replay stops holding three copies of the job table | 599 MB |
| `Job` slimmed 336 → 216 bytes | 410 MB |
| Tube names interned as `Arc<str>` | 394 MB |
| Job table stores `Box<Job>` | 229 MB |

Memory:

- **Replay no longer holds up to three full copies of the job table at once.** Missing-body jobs are reaped in place rather than rebuilt via `into_iter().collect()` (which kept two full tables alive simultaneously), and `restore_jobs` adopts the replayed map wholesale, building tube indexes from an id list instead of re-inserting every job into a second table.
- **`Job` shrank from 336 to 208 bytes.** The four extension keys (`idp:`/`grp:`/`aft:`/`con:` put tags) inlined 112 bytes of `Option`s that are almost always all `None`; they now live behind an `Option<Box<JobExt>>`, so tagged jobs allocate the box and plain jobs pay only the 8-byte pointer. Access moves to accessors (`job.group()` etc.), and `set_ext()` never stores an all-None box, so untagged jobs allocate nothing on replay. WAL tracking fields (`wal_file_seq`/`wal_used`) shrank 24 → 8 bytes; they are never serialized and are rebuilt on every replay.
- **Tube names are interned.** Every job owned a private `String` copy of its tube's name — 1.68M copies of `"detailer"` in the production backlog, each a separate heap allocation, re-allocated on every `tube_name.clone()` in the put/TTR/restore paths. `Tube.name` is now the canonical `Arc<str>` and jobs share it, so hot-path clones are refcount bumps rather than mallocs. Replay interns through a small cache, so a replayed job set holds one allocation per tube rather than per job.
- **The job table stores `Box<Job>`.** Slots are now a 16-byte `(u64, Box<Job>)` pair, so the 12–50% of slots a hash table keeps empty and the transient double-table spike during a rehash both shrink ~13x — a spike of hundreds of MB at millions of jobs, hit exactly when the queue is growing fastest. Replay moves the deserializer's existing `Box<Job>` straight into the table instead of copying the struct out of it. Cost is one pointer deref per lookup and one alloc per put; measured put throughput is unchanged (25.2k vs 25.5k puts/sec).

Crash recovery:

- **Truncated older WAL segments are quarantined again, not deleted.** Replay had been deleting *any* sub-header segment with an INFO log. Only the newest segment can be a benign creation-crash artifact; an older sub-header segment was once fsynced past its header, so a short read means a filesystem fault truncated records — and a lost delete record resurrects jobs. Older segments now take the quarantine path (`.corrupt` sidecar preserved, ERROR logged), while the newest keeps the quiet removal that fixes the crash-loop artifact below.
- **Buried job order survives a restart.** `restore_jobs` rebuilt each tube's buried FIFO in `HashMap` iteration order, so after a restart `kick` returned arbitrary jobs instead of the oldest buries, breaking beanstalkd FIFO semantics. Replay now returns bury order (last bury event per still-buried job, in WAL order) and `restore_jobs` queues buried jobs in it.
- **No more one `.corrupt` file per restart under a crash loop.** The segment created at the end of replay had an unflushed header, so any kill before the first sync tick left a 0-byte file that the next start quarantined with an ERROR. Headers are now fsynced at creation, and recordless newest segments are removed with an INFO line instead.

Observability:

- **Panics are reported through `tracing`.** A panic inside a per-connection tokio task unwinds that task alone: the server keeps serving, `JoinHandle` swallows the error, and the default hook's unstructured stderr line was the only trace it left — easy for a log pipeline to miss. A global panic hook now emits the payload, location, and thread as a `tracing::error!` before chaining to the default hook, covering connection tasks, the WAL/TOAST background tasks, and the metrics server without any of them opting in. Alerting can key on it like any other server error.

Internal:

- `adopt_jobs()` joins `insert_job`/`take_job` as the documented accounting boundary, so a future `job_memory_cost` change can't silently skip the restore path and drift `total_job_bytes` — which would surface as spurious `OUT_OF_MEMORY` after a restart.
- Sentry was evaluated and rejected: its HTTP transport pulls 86–116 crates (47 → 133/163 built), out of proportion for this tree — the same reasoning that has `metrics.rs` hand-rolling an HTTP server rather than depending on hyper. Rationale recorded in CLAUDE.md.

## v0.10.0

**Durability & protocol correctness pass (WAL v7)** — from a three-part server/protocol/persistence review.

Server & protocol fixes:

- **`con:` concurrency limits no longer leak.** The per-key limit is now registered lazily on first reserve instead of eagerly at `put`, so a key whose jobs are deleted before ever being reserved no longer strands a stale (and, via the `.max` rule, higher) limit that would let later same-key jobs run wider than intended, nor accumulate unique keys in the map forever.
- **`flush-tube` now sweeps `aft:`-held jobs.** After-group jobs held for a group's completion live only in the group's waiting list, not the ready/delay/buried heaps, so a flush missed them and group completion later promoted the survivor back into the "flushed" tube. Sweeping them (plus reserved jobs) covers every job state, which also makes the blanket idempotency-key clear correct — no live job is left behind to lose its key.
- **Strict durability (`--sync-interval 0`) no longer leaks a job before its fsync.** A parked consumer woken by a `put` was answered `RESERVED` immediately, before the group-commit fsync; a crash in that window left the consumer holding a job that didn't survive replay. Woken-waiter acks are now deferred through the same fsync. On an fsync *failure*, deferred acks return `INTERNAL_ERROR` rather than a false success.
- **Unreadable TOAST bodies auto-bury instead of wedging a tube.** A bit-rotted body at the head of the ready heap failed every reserve; the job is now buried (and the bury persisted) so the tube keeps flowing and the job is preserved for inspection.
- `bury` wakes parked waiters when it frees a concurrency slot (matching delete/release); a non-UTF-8 command line is answered with `UNKNOWN_COMMAND` instead of dropping the connection; an idempotent re-put priority upgrade only bumps `current-jobs-urgent` for Ready jobs.

Persistence:

- **WAL v7 — delayed jobs replay with their remaining delay.** State-change records gained a change-time timestamp so a released/kicked-to-delayed job no longer resets to its full delay on every restart (a 1h-delay job restarted at t=59m would previously wait another full hour). Initial delayed puts use `created_at_epoch`. WAL compaction re-asserts delayed jobs with their remaining delay so a compaction rewrite can't make one fire early. Reads v3–v7; pre-v7 records fall back to the full delay.
- **Corrupt WAL segments are quarantined, not destroyed.** An unreadable or bad-header segment is renamed to `<name>.corrupt` instead of being skipped and later GC-unlinked (a transient EIO would otherwise permanently drop its live jobs); a mid-segment corruption is copied aside before the file is truncated (which would otherwise destroy the valid records — including deletes — after the bad one, resurrecting deleted jobs). Both failure modes become operator-recoverable.
- **Storage budget survives a WAL disable.** `--max-storage-bytes` now keys off the body store rather than the WAL, so a transient WAL error that disables the WAL (while TOAST stays attached) no longer silently removes the disk cap.
- Torn TOAST tails are truncated at scan time so stray bytes can't be parsed as a phantom body; a startup/rotation warning fires when the open TOAST segment count nears the process fd limit.

Client & operational:

- The client rejects whitespace/CRLF in tube names and `idp:`/`grp:`/`aft:`/`con:` values before sending (protocol-injection guard), and `reserve-with-timeout` guards a truncated reply instead of panicking.
- The Prometheus metrics HTTP read is bounded by a timeout and per-line size cap; `-z`/`--max-job-size` is rejected above the 1 GiB protocol limit; the deprecated-env-var alias is applied before the async runtime starts (`set_var` soundness); per-tube processing-time percentiles combine the fast and slow sample rings instead of skewing toward the slow tail.

## v0.9.1

**`flush-tube`/`flush-buried`: `FLUSHED 0` for an absent tube**

Both commands previously returned `NOT_FOUND` when the named tube did not exist, copying beanstalkd's named-admin convention (`pause-tube`/`stats-tube`). But they are tuber extensions, not beanstalkd commands, so they aren't bound to that convention. An absent tube now yields `FLUSHED 0` — a bulk delete against a tube holding nothing has correctly deleted nothing. It's the idempotent, more ergonomic answer, and it's stable against the idle-tube reaper, which would otherwise make `NOT_FOUND` appear racily once a drained tube is reclaimed. A tube that exists but has nothing to flush already returned `FLUSHED 0`; only the absent-tube case changes. The beanstalkd-compatible commands are unchanged.

## v0.9.0

**`flush-buried <tube>`: bulk-delete buried jobs**

A new protocol command that deletes every buried job in a tube, leaving ready, delayed, and reserved jobs untouched, and returns `FLUSHED <count>`. It fills the gap between `flush-tube` (deletes everything) and `kick` (only revives buried jobs) — the operator move for clearing a poison-pill backlog without disturbing live work.

`cmd_flush_buried` drains the tube's buried queue and applies the same per-job teardown as `delete`: idempotency tombstone, group pending/buried decrement, after-group waiter removal, and WAL delete. External bodies are released in a single batched `BodyStore` call, mirroring `flush-tube`. Stats counters are derived from the jobs actually removed (not the drained-list length), so a buried/jobs desync can't skew them. Buried jobs hold no concurrency slot — it's released at bury time — so no waiter needs waking. Covered by integration tests and a WAL-replay durability test.

## v0.8.1

**`reserve-batch`: deliver `DEADLINE_SOON` to blocking waiters; surface body-store faults**

Two follow-up fixes to the v0.8.0 long-poll timeout:

- **`DEADLINE_SOON` is no longer swallowed.** A connection holding a near-TTR reserved job while blocked on a positive-timeout `reserve-batch` was being woken with an empty `RESERVED_BATCH` instead of `DEADLINE_SOON`, silently dropping the signal to service its expiring job. `DEADLINE_SOON` is a connection-scoped out-of-band interrupt, not an answer to the reserve, so `deliver_waiter_failure` now checks deadline-soon before the batch short-circuit and returns it for batch and single waiters alike — matching `reserve-with-timeout`. Normal batch timeouts (no reserved jobs held) still return `RESERVED_BATCH 0`.
- **Body-store read failures are surfaced, not masked.** `collect_batch` broke on any non-`Reserved` reserve result and returned the jobs gathered so far, so a TOAST read failure on the head-of-line job looked identical to an empty queue — a batch client would poll forever, never learning of the fault, while a single reserve returns `INTERNAL_ERROR`. `collect_batch` now also returns the terminal `INTERNAL_ERROR`; both call sites surface it when zero jobs were collected. A non-empty partial batch still wins — the unreadable job stays ready and resurfaces on a later reserve — matching the single-reserve path.

## v0.8.0

**`reserve-batch` optional long-poll timeout**

`reserve-batch` was non-blocking: an empty queue returned `RESERVED_BATCH 0` immediately, so clients busy-looped polling for work. The command now accepts an optional timeout — `reserve-batch <count> [timeout]`. With no timeout (or `timeout 0`) it stays non-blocking. With a positive timeout it long-polls on the existing waiter machinery: it blocks only while 0 jobs are available, then drains whatever is ready (up to `<count>`) the instant the first job arrives, or replies `RESERVED_BATCH 0` on timeout. The response shape is uniform — never `TIMED_OUT` — so use the timeout form to stop clients hot-looping on empty polls.

`WaitingReserve` carries the batch count; `cmd_reserve_batch` parks a waiter when empty with a positive timeout, and `process_queue` drains a batch on wakeup. New shared helpers `collect_batch` and `deliver_waiter_failure` are reused across `process_queue` and the maintenance tick. Covered by protocol grammar tests and integration tests for the non-blocking, timeout-0, immediate-when-ready, timeout-empty, blocks-then-wakes, and waiter-accounting cases.

## v0.7.2

**Worker, protocol, and startup bug fixes** (from the 2026-06-11 full-app review)

- **`tuber work` no longer double-executes jobs.** The worker now touches a job every ~ttr/2 while its shell command runs, so a job whose runtime exceeds its TTR is no longer timed out server-side and re-run by another worker. delete/bury responses are checked (a `NOT_FOUND` after a TTR loss is logged loudly instead of as success), `watch`/`ignore` are validated (a failed subscription refuses to run rather than silently draining `default`), and the worker lifecycle is hardened: reconnect with exponential backoff, non-zero exit on total failure, SIGTERM handling, and in-flight jobs are *released* (not buried) on graceful shutdown. Adds client `touch`/`release`/`stats_job`.

- **`put` with a bad extension tag can no longer smuggle commands.** Tag validation (`idp:`/`grp:`/`aft:`/`con:`) fails after the declared `<bytes>` is parsed, but the body wasn't drained on `BAD_FORMAT`, so a client payload like `delete 1\r\n` was parsed and executed as a command. The server now drains the declared body (plus CRLF) on any rejected `put` line, mirroring the existing `JOB_TOO_BIG` path. Covered by a targeted regression test and a deterministic fuzz test.

- **Persistence env vars no longer block in-memory startup.** clap `requires = "binlog_dir"` fired on env-provided values, so `TUBER_SYNC_INTERVAL=… tuber server` (no `-b`) refused to start; the legacy `TUBER_WAL_SYNC_INTERVAL` shim made it worse. `--sync-interval`, `--max-storage-bytes`, and `--migrate-wal` are now validated after parse — ignored (with a warning) in-memory, while the genuine "persistence requires a disk budget" constraint is still enforced. Adds the first CLI-layer tests (`tests/cli.rs`).

## v0.7.1

**Three-tier body storage cleanup**

Follow-up to v0.7.0. Behaviour unchanged; the three-tier path is now expressed more directly. Net 18 fewer lines across `src/`.

- New `job::should_externalize(body_len, body_store_enabled)` is the single source of truth for the placement decision; the put-path WAL-size estimate and the body-ref construction both call it instead of repeating the threshold check.
- `serialize_full_job` and `fetch_body` route `Tiny` and `Heap` through `BodyRef::as_inline_bytes()` so only one inline branch exists in each. The post-shortcut `External` case uses a `let … else` instead of an exhaustive match with `unreachable!()` arms.
- `estimate_full_job_size_raw` takes `Option<&str>` for the four optional-key fields instead of `&Option<String>` / `&Option<(String, u32)>` — drops a `String::clone()` per put on the WAL size-estimate hot path.
- Legacy-WAL migration loop uses `if len > HEAP_INLINE_MAX && let Some(bytes) = body.take_inline()` so the size guard is the only filter — `take_inline` returns `None` for `External` naturally, no separate `matches!()`-then-`expect()`.
- `take_inline` on `Tiny` clears `len` in place instead of re-emitting a zeroed 23-byte placeholder.

## v0.7.0

**Three-tier body storage: small bodies skip TOAST**

Empirical: a 1 M-put flood of 64-byte jobs against `tuber server` produced multi-second pauses lining up exactly with `TOAST segment compacted` log lines. TOAST compaction takes the body-store mutex per migrated body, and `write_body` on the put path needs the same mutex — so puts queue behind the migration. Small bodies also pay a structural tax even when no compaction is running: 20-byte segment-header + ~32-byte in-RAM index entry + a positioned disk read on every reserve, for a 64-byte payload that already fits in the unused half of the `BodyRef` enum slot.

The fix is a three-tier `BodyRef`:

- `Tiny { len: u8, bytes: [u8; 23] }` — bodies ≤ 23 bytes inline directly in the enum slot. Zero heap allocation. Sized so a binary UUID (16 B) or a `u64` decimal (≤ 20 B) fits.
- `Heap(Vec<u8>)` — bodies 24 – 256 bytes still inline in the WAL FullJob record, but on the heap. No body-store traffic.
- `External(BodyId)` — bodies > 256 bytes go through TOAST as before. This is where TOAST's per-body overhead amortises against the body itself.

Result on the reproducer above: zero `TOAST segment compacted` events during the run; put throughput stays flat with no multi-second gaps.

**WAL format v5 → v6.** The FullJob record's trailing `body_id (u64)` becomes a 1-byte `body_kind` discriminant followed by either inline `len + bytes` (kind=0) or a `BodyId` (kind=1). The discriminant is per-record, so the runtime threshold is a constant, not a format commitment — changing `HEAP_INLINE_MAX` later doesn't require another version bump. v5 reads still work (every v5 body is External); v3/v4 reads still work with `--migrate-wal`, but only bodies > 256 B get pushed into TOAST during migration — smaller ones are rewritten as inline v6 records and stay out of the body store.

No configuration change required. The two thresholds (23 B and 256 B) are compile-time constants chosen from structural reality (enum-slot size; TOAST per-body fixed overhead amortisation point) rather than tuning surface — no new flag.

The earlier "always external when persistence is on" rationale (see `docs/wal-body-split.md`) wasn't wrong about reserve-side cost, but missed the put-side cost of TOAST itself for very small bodies under contention.

## v0.6.4

**`stats-group` per-state member counters**

`stats-group <name>` now returns `ready`, `reserved`, `delayed`, `buried`, and `waiting-jobs` in place of the old `pending`/`buried`/`complete` triplet — bringing the response in line with the rest of the stats family and giving operators an immediate view of where a group's members are stuck without crossing to `stats-job`. Counters are computed by scanning live jobs at query time, so state-transition sites don't need new bookkeeping. Field names are intentionally bare (no `current-jobs-` prefix); `stats-group` is a tuber extension with no beanstalkd-client compatibility surface to preserve.

Note: this is a breaking change for any tool that parses the `stats-group` YAML for `pending` or `complete`. The deferred `grp:<name>:<ttl>` cooldown design that would have added `cooldown-remaining` is filed under `docs/future/grp-ttl-cooldown.md` and not implemented in this release.

## v0.6.3

**Startup visibility: WAL/TOAST replay progress logs**

A 20 GB WAL replay used to be a silent multi-minute window between the "WAL: replaying N bytes" line and the post-replay summary. Now both `Wal::replay` and `BodyStore::open` emit segment-boundary progress lines, time-throttled to one every ~5 s, showing bytes processed, percent done, and a live job/body count:

```text
TOAST: scanning body store at "/var/lib/tuber/binlog/toast"
TOAST scan: segment 87/320, 5.43 GiB / 19.84 GiB (27%), 412384 bodies indexed
WAL: replaying 1247 segments / 12.18 GiB from "/var/lib/tuber/binlog" (not yet accepting connections)
WAL replay: segment 412/1247, 4.01 GiB / 12.18 GiB (32%), 891204 jobs so far
…
WAL: replayed 2480915 jobs and 1289 idempotency tombstones from "/var/lib/tuber/binlog"
```

Also documents the v0.4.2 readiness contract in the README: the beanstalk TCP listener is bound only after replay completes, so the existing `Dockerfile` HEALTHCHECK (`tuber stats`) is an honest readiness probe — fails during replay, succeeds after. No new HTTP endpoint; doing so would re-introduce the false-healthy window v0.4.2 closed.

## v0.6.2

**`stats-tube` head-of-queue ages for starvation triage**

Adds `oldest-ready-id`, `oldest-ready-age`, `oldest-delayed-age`, and `oldest-buried-age` to `stats-tube`. The age values come from the heap roots (and `buried.front()`), which match the next-to-serve job — exactly what you want when diagnosing "is this tube draining or starving?" without having to chain `peek-ready` + `stats-job`. All ages are seconds; `oldest-ready-id` is `0` when the bucket is empty.

## v0.6.1

**TOAST compactor throughput, short flags**

- TOAST compactor now drains multiple sealed segments per tick under a single wall-clock budget instead of one per tick, so backlog catches up faster on a busy server.
- Structured `tracing` fields and leaner comments in the compaction loop.
- Short flags: `-s` for `--max-storage-bytes`, `-i` for `--sync-interval`.
- README rewrite that explains the WAL/TOAST split and why it matters.

## v0.6.0

**WAL/TOAST split: external body store with combined disk budget**

The WAL was carrying job bodies inline, which made compaction expensive (whole bodies copied between segments) and made the disk footprint unpredictable for large jobs. v0.6.0 splits storage in two: the WAL holds metadata and references, and bodies live in a separate append-only TOAST store under `<binlog_dir>/toast/`. Compaction now moves bytes only when bodies are actually dead.

- **WAL v5** — `FullJob` records carry a `BodyId` reference instead of inline bytes; `StateChange` records unchanged. Reader still accepts v3/v4; on first replay legacy inline bodies are migrated into TOAST. `--migrate-wal` opt-in for explicit pre-v5 conversion.
- **TOAST format v1** — append-only `body.NNNNNN` segments under `<binlog_dir>/toast/`. Per-body header is `body_id u64 + len u32 + crc32 u32 + reserved u32`; file header is `"TBOD" + version + reserved`. 64 MiB default segment size. Concurrent reads, durable rotation.
- **Sync ordering** — every WAL fsync is preceded by a TOAST fsync. A crash mid-sync leaves orphan bodies, never dangling references; orphans are detected on replay and reclaimed.
- **`--max-storage-bytes` (mandatory with `-b`)** — caps WAL + TOAST combined. Puts return `OUT_OF_STORAGE` once the budget minus a one-segment WAL reserve (proportional, ≤10 MiB) would be exceeded; state changes (delete/release/bury/kick/touch) always succeed. New flag joins `--max-jobs-size` (in-RAM cap, returns `OUT_OF_MEMORY`).
- **`--sync-interval` (renamed from `--wal-sync-interval`)** — drives both stores. Old name kept as a hidden alias.
- **Group commit** — WAL+TOAST fsyncs are amortised across the engine's drained batch instead of fsyncing per write. Strict/relaxed sync modes split out so relaxed mode skips the drain.
- **Crash-recovery hardening at startup**:
  - Reap WAL-references-missing-TOAST jobs (FullJob points to a body that doesn't exist).
  - Reclaim stranded TOAST bodies (TOAST has bytes that no live WAL job points to).
  - Reclaim orphan bodies left by interrupted syncs.
- **Compaction safety** — TOAST drops CRC-failed bodies and continues instead of aborting; migrated bodies are fsynced before the old segment is unlinked.
- **Stats + Prometheus** — TOAST gauges (segment count, total bytes, alive bytes, live ratio) and counters (`reclaimed-orphan-bodies`, `reclaimed-stranded-bodies`, `recovered-missing-bodies`, `toast-bodies-migrated-total`, `toast-bodies-dropped-corrupted`).
- **Tracing on the read path** — `fetch_body` emits structured fields for triage when a body lookup fails.

## v0.5.7

**Concurrency-keyed reserve throughput on large queues**

Three compounding bottlenecks made flood-style workloads (many ready jobs sharing a small set of saturated `con:` keys) crawl at single-digit ops/sec on a 100K-entry tube. Measured: 16-worker `flood_con` on 100K jobs went from ~5 jobs/sec to ~2,860 jobs/sec.

- `cmd_delete` now calls `process_queue` when a concurrency key is released and waiters exist (mirrors `cmd_release`). Previously a parked waiter only woke on the next tick.
- `process_queue` precomputes the per-tube unblocked top once per outer pass and uses it for the cheap waiter-eligibility check. Drops per-delete cost from O(W × N) to O(N + W) when many waiters share the same watched tube.
- `find_best_unblocked_ready` slow-path traversal is now capped at 256 nodes (new `FIND_UNBLOCKED_MAX_VISITS`). With saturated con: keys blocking many top jobs, the cap stops scans walking a 100K-entry heap on every reserve; missed jobs are picked up on the next event-driven re-check.
- Replaced the slow path's `collect+sort+linear-scan` with a lazy in-heap-order traversal via an auxiliary `BinaryHeap`.
- Tests: `test_cmd_delete_wakes_concurrency_waiter` (unit), `test_find_unblocked_returns_smallest_unblocked` (unit), `test_many_waiters_concurrency_keyed_drain` (integration, 32 waiters × 2,500 jobs).

**Body storage abstraction (Phase 2 placeholder)**

- Introduce `BodyRef::Inline(Vec<u8>)` / `BodyRef::External(BodyId)` enum to decouple `Job.body` from inline storage. `External` is reserved for a future external body store (TOAST) and is currently never constructed; access panics with a clear message.
- Replace dead `JobState::Reserved` WAL replay arm with `unreachable!()`.

## v0.5.6

**Container health check**

- Dockerfile `HEALTHCHECK` now invokes `tuber stats` so orchestrators (Docker, Kubernetes, Compose) can detect a hung server.

## v0.5.5

**Fix WAL pre-flight check blocking restarts**

- Remove the WAL on-disk size pre-flight check that compared raw binlog bytes against `--max-jobs-size`. In production, WAL bloat from tombstones, deleted records, and multi-file overhead made the on-disk size ~1.4× larger than the live in-memory set, blocking restarts even at 41% memory capacity. The post-replay check (added in 0.5.4) is the sole enforcement and uses the actual in-memory `total_job_bytes`.

## v0.5.4

**Bug fixes for stats, WAL replay, group state, and shutdown**

- `--max-jobs-size` is now exactly enforced after WAL replay. A post-replay check compares `total_job_bytes` against `--max-jobs-size` and aborts with a distinct diagnostic message naming the in-memory size.
- Fix `reserve-job` bypassing `after_group` dependencies; add tests for `waiting_ct` and WAL priority preservation.
- Await engine task on shutdown to prevent WAL data loss.
- Simplify SIGTERM WAL test; tidy shutdown comments.
- Extract `GroupState::remove_waiting_job` helper.
- Fix deleting held after-job leaking its ID in `GroupState::waiting_jobs`.
- Fix per-tube `waiting_ct` leak on disconnect; extract `job_pri` helper.
- Fix WAL replay resetting job priority to 0 for kicks, timeouts, and reserves.
- Remove `tube.waiting_conns` dead state; unify waiter removal.
- Fix `waiting_ct` stats never being updated.

## v0.5.3

**Configurable WAL durability + buffered writes**

- New `--wal-sync-interval` flag (env `TUBER_WAL_SYNC_INTERVAL`, default `100ms`)
  controls how often the WAL is `fsync`ed. `0` syncs on every write before
  acknowledging the client (strongest durability, slowest). Positive values
  bound how much committed state can be lost on crash. On clean shutdown the
  tail is always flushed and synced regardless of the interval.
- WAL writes now pass through a 64 KiB userland `BufWriter`, cutting syscall
  count under load without changing durability guarantees (every fsync path
  flushes the buffer first).
- When `--wal-sync-interval` is shorter than the engine's 100 ms tick, the
  tick shortens to match so fsync cadence isn't capped by maintenance cadence.

## v0.5.2

**Fix WAL replay losing per-job counters**

After a restart, `stats-job` showed `reserves: 0`, `buries: 0`, `kicks: 0` for every job — even jobs that had been reserved, buried, and kicked multiple times. The counters (`reserve_ct`, `bury_ct`, `timeout_ct`, `release_ct`, `kick_ct`) were only persisted in the FullJob WAL record written at `put` time (when all counters are 0). Subsequent state transitions wrote StateChange records that carried state/priority/delay but no counter data, so replay restored counters to zero.

Additionally, `reserve` and `timeout` transitions never wrote to the WAL at all, so their counters were lost even within a single WAL file's lifetime.

**Fix:** StateChange records now include a 1-byte "reason" field identifying the transition type (reserve, release, bury, kick, timeout). On replay, the appropriate counter is incremented based on this reason. WAL writes are also added for reserve and timeout transitions that previously had none.

- WAL version bumped from 3 to 4. New tuber reads both v3 and v4 files — v3 StateChange records replay with reason=None (counters stay at 0, no worse than before). Old tuber rejects v4 files cleanly via version check.
- StateChange record size grows from 38 to 39 bytes (+1 byte for reason).

## v0.5.1

**Env var support for all server flags**

Every `server` subcommand option can now be set via a `TUBER_*` environment variable.

## v0.5.0

**Memory budget, startup readiness, env var config**

- **`--max-jobs-size` memory budget** — new flag (and `TUBER_MAX_JOBS_SIZE` env var) that caps the total in-memory footprint of all jobs. When the budget is full, `put` returns `OUT_OF_MEMORY` — an explicit backpressure signal instead of a silent OOM kill. Workers can always reserve, release, bury, kick, and delete at capacity. Each job costs `body_len + 512` bytes against the budget; idempotency tombstones cost `key_len + 128`. Accepts human-readable suffixes (`2g`, `500M`, `100k`). Default is unlimited for backward compatibility.
- **Replay pre-check** — if the WAL on disk is larger than `--max-jobs-size`, tuber aborts at startup with a diagnostic error naming both sizes and what to do, instead of OOMing mid-replay.
- **Accounting drift detector** — when the queue drains to empty, tuber verifies the internal byte counter is zero. If not, it logs a warning, bumps an `accounting-drift-events` counter (exposed in stats and Prometheus), and self-heals by resetting. Every increment is a bug worth reporting.
- **Stats and metrics** — new `current-jobs-size`, `max-jobs-size`, and `accounting-drift-events` fields in `stats` output, plus Prometheus gauges `tuber_jobs_size_bytes`, `tuber_jobs_size_limit_bytes`, and counter `tuber_accounting_drift_events_total`.
- **`--max-job-size` suffix support** — the existing per-job body size limit (`-z`) now accepts the same human-readable suffixes (`-z 64k`, `-z 1m`). Backward compatible — raw integers still work.
- **Env var support for all server flags** — every `server` subcommand option can now be set via a `TUBER_*` environment variable (`TUBER_LISTEN`, `TUBER_PORT`, `TUBER_BINLOG_DIR`, `TUBER_MAX_JOB_SIZE`, `TUBER_MAX_JOBS_SIZE`, `TUBER_VERBOSE`, `TUBER_METRICS_PORT`, `TUBER_NAME`). Useful for Docker Compose and Kubernetes deployments where env vars are easier than command arrays.
- **Startup log shows full config** — the startup INFO line now includes `max-job-size`, `max-jobs-size` (if set), `binlog` path (if set), and `metrics` address (if set), so operators can verify the running config from `docker compose logs` without connecting.

## v0.4.2

**Replay WAL before binding listener**

The TCP listener was bound before WAL replay, so the accept port was reachable while the server was still loading the binlog into memory. TCP health checks would pass during replay even though no command could be served — and if replay OOMed, monitors saw a healthy port during the brief window between restart and next OOM. Now `run()` replays the WAL first, then binds. TCP reachability honestly reflects readiness. Also logs the binlog size before replay begins via `Wal::total_disk_bytes()`.

## v0.4.1

**Add floor and min samples to weighted-fair selection**

## v0.4.0

**Weighted-fair reserve mode**

New `reserve-mode weighted-fair` that allocates worker time proportional to tube weights, adjusted for processing time. Prevents slow tubes from starving fast ones.

## v0.3.15

**IDP priority upgrade on duplicate put**

When a duplicate idempotency put arrives with a higher priority (lower number), the existing job's priority is now upgraded instead of being silently ignored. Only upgrades are allowed — never downgrades — to prevent flapping. Works for all job states (ready, reserved, delayed, buried); for non-ready jobs the new priority takes effect on the next state transition. The response includes the new priority when an upgrade occurs: `INSERTED <id> <state> <pri>`.

## v0.3.14

**Percentile fallback, record_timing helper, EWMA_ALPHA cleanup**

Percentiles now fall back to fast-job samples when no slow samples exist, so tubes where all jobs complete in < 100ms get useful p50/p95/p99 instead of zeros. Also extracted `record_timing()` and `push_ring()` helpers to reduce duplication, and hoisted `EWMA_ALPHA` to module level.

## v0.3.13

**Add queue-time (time-in-queue) stats to `stats-tube`**

Tracks how long jobs wait from `put` to `reserve` via EWMA, min, max, and sample count. Growing queue time indicates you need more workers. Exposed in `stats-tube` and Prometheus `/metrics`.

## v0.3.12

**Enhanced processing time stats: dual EWMA, percentiles, and bury rate**

`stats-tube` now exposes bimodal-aware processing time tracking:
- **Dual EWMA** — jobs are split at a 100ms threshold into fast (e.g. idempotent exits) and slow (real work) buckets, each with its own EWMA.
- **Percentiles** — p50/p95/p99 computed from the last 1000 slow-job samples.
- **Bury rate** — `total-buries / total-reserves` for quick failure monitoring.
- All new fields are also exposed via the Prometheus `/metrics` endpoint.

The existing `processing-time-ewma` field is unchanged for backwards compatibility.

## v0.3.11

**Restore concurrency limits from WAL on restart**

`restore_jobs()` was not populating `concurrency_limits` during WAL replay, so after restart `is_concurrency_blocked()` would default to limit 1 instead of the configured limit.

## v0.3.10

**Add `--name` flag and `TUBER_NAME` env for instance naming**

New `--name` flag (and `TUBER_NAME` environment variable) to label server instances. The name appears in stats YAML output, startup log, and Prometheus `tuber_info` gauge with name/version/id labels.

## v0.3.9

**Reap idle tubes during maintenance tick**

Empty non-default tubes are now removed during the periodic maintenance tick when they have no jobs, no watchers, and no active connections — matching beanstalkd's cleanup behavior.

## v0.3.8

**Fix WAL `reserved_bytes` leak causing spurious `OUT_OF_MEMORY`**

Compaction migrations called `write_put()` which unconditionally incremented `reserved_bytes`. Long-lived idle jobs migrated repeatedly inflated the counter until `reserve_put()` rejected new puts. Fixed by only reserving for new jobs. Also simplified `reserve_put()` to match beanstalkd: the WAL creates files on demand, so the only constraint is that a record fits in one file.

## v0.3.7

**Fix WAL state change ref counting causing data loss after GC**

Non-delete state changes (bury/release/kick) incorrectly moved a job's WAL file reference from the FullJob record's file to the StateChange record's file. This allowed GC to delete the file containing the only FullJob, causing silent job loss on WAL replay. A subtle ref-counting bug — the data looked fine at runtime, but jobs vanished after a restart.

## v0.3.6

**Simplify WAL compaction code**

Cleanup pass on the WAL compaction implementation introduced in v0.3.4.

## v0.3.5

**Fix global command counters always showing zero**

Global stats counters (`cmd-put`, `cmd-reserve`, `cmd-delete`, etc.) were never incremented, causing tuber-tui throughput graphs to always show 0. Added `op_ct` increments for all protocol commands and replaced magic number indices with named constants.

## v0.3.4

**Implement WAL compaction**

The WAL grew unboundedly because compaction was never implemented — `maintain()` returned an empty Vec. Ported beanstalkd's self-regulating waste-ratio strategy: compute `waste = (total_space - alive) / alive`, and when ratio >= 2, migrate live jobs from the oldest file to the current file. More waste means more jobs moved per tick. Without this, any long-running server with persistence enabled would eventually exhaust disk.

## v0.3.3

**Include 'tuber' in stats version string**

Allows clients (like tuber-tui) to detect they're connected to tuber rather than vanilla beanstalkd.

## v0.3.2

**Fix per-tube reserved count not decremented on disconnect**

When a connection disconnected, reserved jobs were correctly released back to the ready queue, but the per-tube `reserved_ct` stat was not decremented. This caused `stats-tube` to show ghost reserved jobs that didn't actually exist — misleading for monitoring and debugging.

## v0.3.1

**Add `peek-reserved` command**

New tuber extension to inspect the oldest reserved job in the current tube. Useful for debugging ghost reservations from dead connections.

## v0.3.0

**Add jemalloc allocator, RSS and WAL disk stats**

Switch global allocator to jemalloc for better performance under job alloc/dealloc churn. Added `rusage-maxrss`, `binlog-file-count`, `binlog-total-bytes` to stats output and corresponding Prometheus metrics gauges.

## v0.2.11

**Add extension feature interaction tests and WAL/rusage stats**

Added integration tests for cross-cutting extension interactions: cross-tube concurrency, group + idempotency dedup, delete after-job while group pending, release-with-delay + concurrency. Exposed rusage and WAL disk stats in stats and Prometheus output.

## v0.2.10

**Add `binlog-enabled` field to stats output**

## v0.2.9

**Log version number on startup**

## v0.2.8

**Add `undrain` command**

Complement to `drain` — allows restoring normal operation without a server restart.

## v0.2.7

**Add `drain` command and logging**

Graceful drain mode: reject new `put` commands while allowing workers to finish processing existing jobs. Useful for planned maintenance.

## v0.2.6

**Add `reserve-mode` weighted random strategy**

New `reserve-mode weighted` command allows connections to reserve jobs from watched tubes using a weighted-random strategy instead of strict priority ordering. Tubes can be assigned weights via `watch <tube> <weight>`.

## v0.2.5

**Performance optimizations to close gap with beanstalkd**

- Enable `TCP_NODELAY` on accepted connections (matching beanstalkd)
- Skip `process_queue()` on put when no waiters exist
- Replace O(n) tube name validation with O(1) match expression
- Reduce redundant HashMap lookups in hot paths (put, reserve, delete)
- Use `swap_remove` instead of `retain` for reserved_jobs deletion
- Add `serialize_into()` to reuse write buffer across responses

## v0.2.4

**Add `delete-batch` command**

Bulk delete up to 1000 jobs in a single round-trip. Complementary to `reserve-batch` — clients can now reserve and delete in bulk.

## v0.2.3

**Fix DoS vulnerabilities**

- Cap command line reads at `MAX_LINE_LEN` (891 bytes), preventing unbounded memory growth from clients sending data without newlines
- Check body size against `max_job_size` before allocating the buffer, preventing OOM from malicious `put` commands claiming huge body sizes
- Added 10 fuzz/hardening integration tests

## v0.2.2

**Docker multi-arch builds, CI fixes**

Added multi-arch Docker image builds and updated CI actions for Node.js 24 compatibility.

## v0.2.1

**Add `reserve-batch` command, fix tube name validation**

Bulk reserve up to 100 jobs in a single round-trip. Fixed tube name validation to reject names containing spaces.

## v0.2.0

**Idempotency TTL cooldowns, concurrency limits, WAL tombstones**

Major extension release: idempotency keys with configurable TTL cooldown, concurrency key enforcement for single-job-at-a-time reservations, and WAL tombstone persistence for delete records. Reordered WAL payload fields and added WAL format spec.

## v0.1.x

**Proactive `DEADLINE_SOON`, `stats-group`, graceful shutdown**

Wake waiting clients proactively before their reservation deadline expires. Added `stats-group` command for inspecting job group state. Idempotency state included in responses. Graceful shutdown on SIGTERM.

**Job groups and concurrency keys**

Added `grp:`, `aft:`, and `con:` extension tags on `put` for job orchestration — group tracking with pending/buried counts, after-group dependencies for DAG-style workflows, and concurrency keys for mutual exclusion.

**Fix `process_queue` bug with competing waiters**

Competing waiters on a tube were incorrectly timed out when another waiter received a job. The root cause: the wrong waiter was being removed from the waiting list.

**WAL corruption recovery**

Replaced `unwrap()` calls in WAL deserialization with proper error propagation, allowing the server to recover from partial/corrupt WAL files instead of panicking on startup.

**Core beanstalkd implementation**

Initial Rust implementation of the beanstalkd protocol: TCP server, all standard commands, write-ahead log for persistence, binary min-heap for ready/delay queues, per-connection state management, and integration test suite.
