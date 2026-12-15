# Replication: a standby that mirrors the files

> **Status: design, not built. 2026-12-13.** Dan agreed the direction on
> 2026-12-11, and settled its questions on 2026-12-13 (Decisions, below).
> This replaces the record-streaming design this file held until then
> (`git show 2517dbe:ee/docs/replication.md`). The code in `ee/replication/`
> still implements that design, and goes when the mirror lands.

## Summary

A standby keeps a copy of the primary's WAL and TOAST files. The primary sends
it each segment's bytes, but only as far as they are fsynced, and the standby
writes them in the order that keeps its copy startable. Failing over is an
ordinary `tuber server` start on the copy.

In PostgreSQL's terms this is physical replication. The standby is closer to
`pg_receivewal` than to a hot standby: it stores bytes and replays nothing
until it's promoted. As with a PG physical standby, it doesn't compact; the
primary does, and the standby copies the result.

To begin with:

- one standby per primary (more, and standbys of standbys, can come later:
  below);
- the primary answers clients without waiting for the standby (asynchronous);
- a person decides to fail over and runs one command;
- the standby serves no jobs and no stats, only `/status`.

## Why files, not records

The earlier design streamed WAL records, and the standby was to apply each to
files of its own. The primary's half was built. Tested against 0.26.0, it:

- **stopped on a burst.** Records went through a 4,096-record queue. 20
  `put-batch`es of 1,000 overflowed it, and replication stopped until the
  primary restarted.
- **ran ahead of the primary.** Records went out before they were fsynced.
  After a `kill -9`, the replica had deleted a job the primary still had.
- **missed deletes.** A WAL segment collected while the replica was away took
  its delete records with it, so those jobs would have run again after a
  failover.

Each could be fixed, but each comes from keeping a second history in step
with the WAL: in a queue, ahead of the fsyncs, or rebuilt from segments GC may
have taken. A mirror sends the files themselves, only as far as they're
fsynced, and leaves the standby less to get right:

| Send | What the standby must get right |
|---|---|
| Commands, as clients sent them | Every decision, at the same moment as the primary |
| WAL records (the earlier design) | Applying each decision once, in order |
| Files (this design) | Writing bytes to disk, in order |

The earlier design turned mirroring down because TOAST compaction copies live
bodies into new segments, which a mirror then sends again. The record stream
re-sent bodies too: each WAL compaction rewrites a job's record, and the sender
read the body back and sent it again (three times each in one test). A mirror
re-sends at most about as many TOAST bytes as were put: compaction takes a
segment only when less than half of it is live, so each byte it copies frees
more than a byte that was put once. WAL compaction re-sends about 100 bytes for
each job it moves.

What mirroring costs:

- **Failover takes a start.** 1.7M jobs started in 2.9 s on a Mac with the
  files cached (0.26.0). Since #43 a start reads from the disk, not the cache,
  so this needs measuring on misc01.
- **Nothing proves the copy can be read until it's started.** A replaying
  standby would find bad data as it went. So the standby runs a check start on
  a scratch copy now and then (Running a standby, below).
- **The standby serves nothing**: no stats, no reads.
- **Dead bytes go too.** The standby holds what the primary holds, garbage not
  yet compacted included, so it needs as much disk.

## The rule everything rests on

**At every moment, the standby's directory is one a crash of the primary could
have left.** A start on it is then a crash recovery, which #14's tests check
from every point a crash could leave (`src/server/crash_tests.rs`,
`tests/sigkill.rs`).

Three things follow:

1. **Only fsynced bytes are sent.** Anything else, a crash of the primary
   could lose, and the standby would hold what the primary doesn't.
2. **TOAST before the WAL, removals last.** The standby must never hold a WAL
   record whose body it lacks, nor remove a segment before it holds what made
   removing it safe on the primary.
3. **Segments in order.** A start takes every segment but the newest as whole,
   so the standby finishes and fsyncs a segment before it creates the next.

## What the primary sends

After each WAL sync, the engine publishes a **manifest**: for every WAL and
TOAST segment, its number and how far it's durable. A sealed segment is
durable to its end, since rotation fsyncs it. The current WAL segment is
durable to where its last fsync reached, and the current TOAST segment to its
synced point (`BodyStore::synced_point`). Each manifest is numbered, one more
than the last.

The engine builds the manifest right after the sync: the WAL's part first,
then TOAST's, read under TOAST's lock. That order makes it safe:

- **The WAL's marks name only TOAST bytes the manifest covers.** A `ToastMark`
  names how far TOAST was fsynced before the WAL sync that wrote it, and
  TOAST's part is read after.
- **A TOAST segment the manifest leaves out was safe to remove.** Compaction
  unlinks a segment once its live bodies are copied into the current segment
  and fsynced, so the manifest's TOAST point covers the copies. The bodies it
  didn't copy had been freed, and a body is freed only once its job's delete
  is fsynced (`ServerState::free_body`), so the manifest's WAL covers the
  delete.
- **A WAL segment the manifest leaves out was safe to remove.** GC unlinks a
  segment only once the records superseding it are fsynced (`Wal::gc`).

The sender reads the bytes from the files, not from a queue the engine fills.
A standby that can't keep up falls behind, which `/status` shows, but nothing
overflows and the primary never waits. If several manifests are published
while the sender is busy, it skips to the newest. With nothing new to send,
it repeats the latest manifest's number once a second, so the standby can tell
an idle primary from a dead link.

**A segment is handed to the sender before it's removed.** Just before WAL GC
or TOAST compaction removes a segment, it gives the open file to each
connected sender, which keeps it until its standby has the segment whole, or
lets it go at once if the standby has it already. On Unix an unlinked file can
still be read through a handle opened before, so the sender can always finish
a segment the primary has since removed, or send one whole that was created
and removed between two manifests. So within one connection the standby gets
every segment, in order, never part of one. When the standby disconnects, the
sender lets go of the handles, and the disk space they held. A segment that
can't be handed over (its file wouldn't open) is one the sender can't send:
it drops the standby, which comes back as after an outage.

**A standby can't fill the primary's disk.** A removed segment the sender
still holds keeps its space, and `--max-storage-bytes` doesn't count it: the
stores stop counting a segment when they remove it. A standby that falls far
behind, or hangs without disconnecting, would keep every segment removed
since, until the disk filled and the primary stopped (exit 74). So the sender
drops a standby when either:

- **the removed segments it holds pass a cap**: `--mirror-max-held` (a
  proposed name), 1 GiB by default, sixteen TOAST segments. Leave that much
  disk free beyond `--max-storage-bytes`.
- **it hears nothing from the standby for 30 seconds.** The receiver sends an
  acknowledgement or a keepalive at least once a second, mid-apply too. A
  connection to a standby whose process has hung would otherwise never fail:
  its kernel keeps answering that its buffer is full, and the sender waits.

Dropping a standby lets go of its handles. The primary logs a warning and
counts the drop in `/metrics`. The standby reconnects as after an outage
(below), and until it has caught up, promoting it gets what it last held
whole. PostgreSQL added
`max_slot_wal_keep_size` (version 13) for the same reason: a replication slot
could keep WAL until the primary's disk filled.

## How the standby applies a manifest

The standby holds manifest *a* and gets manifest *b*. It:

1. **Appends TOAST.** For each TOAST segment, oldest first: the bytes from
   where it has them to where *b* says the segment is durable, or to its end
   for a segment *b* no longer lists. It fsyncs each segment before creating
   the next, and the directory after creating one.
2. **Appends the WAL** in the same way.
3. **Writes down that it holds *b***: every segment *b* lists and its length,
   in the `mirror` file (`src/standby.rs`), replaced whole and fsynced.
4. **Removes what *b* doesn't list**: WAL segments first, oldest first, then
   TOAST segments. Each removal is followed by a directory fsync.
5. **Acknowledges *b*.**

At each step the directory is one a crash of the primary could have left:

- **During step 1**, TOAST holds bodies no WAL record names yet, which a start
  reclaims as orphans.
- **During step 2**, the WAL can end partway through a record, which a start
  cuts as a torn tail, or between two of the primary's syncs, as after any
  crash.
- **During step 4**, the standby still holds whole segments the primary has
  removed, as the primary does after a crash between a compaction or GC and
  its unlink. The WAL ones go first, and oldest first, so what's left is never
  an older WAL segment without the newer ones that hold its jobs' deletes.

**Wherever it stops, the directory can be made what the `mirror` file lists**
(`standby::settle`), which is always a manifest's. A receiver that starts does
that first, and so does `--promote`:

- Stopped before step 3, the file still lists *a*. Segments newer than *a*'s
  are removed, and those longer than it says are cut. Nothing of *a* has been
  touched, since segments only grow and removals come after step 3.
- Stopped after, it lists *b*, and the removals are finished.

So one record per manifest is enough, and nothing needs to say that an apply is
in progress. Settling ends with everything fsynced, including what it found
already as listed. A process killed partway may have removed or cut that
without reaching the fsync, and a power cut could still undo it.

**A listed segment that's missing or short is damage:** it was fsynced before it
was listed. `--promote` refuses, and so does a receiver. If the primary is gone
and this copy is all there is, `--promote --wal-skip-corrupt` promotes it
without what it lacks, and logs each such segment as an error. `tuber check`
says beforehand what that loses.

**A failed write or fsync stops the receiver** (exit 74, as the server does,
#42), since Linux may keep bytes in the cache that never reached the disk. The
next start takes the failed apply back, as above, and reads its files from the
disk (`page_cache::drop_cached`, #43). The failed bytes go, and the primary
sends them again.

## Joining, reconnecting and diverging

**A new standby** starts with an empty directory, so its first manifest is
every segment from byte 0. Until it has applied one whole, its `mirror` file
says it's incomplete, and it can't be promoted. No base backup is needed: the
WAL keeps only segments with something live in them, so the current files are
the whole state.

**On every connection**, the standby says what it holds: each segment's number
and length, and a CRC of its last 4 KiB. The primary checks that each is the
start of its own segment of that number, then sends from there.

**After an outage**, the primary may have removed segments the standby holds
part of, or created and removed some it never saw. It can't send them, so
from step 2 of that apply until its removals are done, the standby's directory
isn't a crash image: an old WAL segment missing its end, or followed by a gap,
could be missing deletes. Within one connection this can't happen (handles,
above). It can still be promoted: settling it first takes that apply back, and
what's left is what it held before the outage. So if the primary dies while the
standby is catching up, there's an old copy to promote, not none. `--promote`
logs when the copy last changed.

**A standby that doesn't match** is refused, naming the segment and why. The
operator restarts its receiver with `--resync`, which empties its directory and
copies everything. That covers:

- an old primary rejoining after a failover, whose newest records were never
  sent;
- a standby whose primary started with `--wal-skip-corrupt` and cut fsynced
  data;
- a standby pointed at the wrong primary, if their segment numbers overlap
  (Decisions, below).

**Versions.** The standby writes the bytes as they come, but it has to be able
to start on them. The handshake checks that the standby's tuber reads the
primary's WAL and TOAST versions, and refuses it otherwise. So upgrade the
standby first, as with PG.

**A copy by hand**, such as a backup of a running server, has no manifest to
go by. Copy the WAL before TOAST, as `tuber check` does, so the TOAST copied
after holds the bodies the WAL copy names. This file used to say the opposite,
and a copy made that way didn't start. Even in this order, a copy can miss a
body if its job is deleted and its segment compacted away while the copy runs;
only a stopped server, or a filesystem snapshot, gives an exact copy.

## Running a standby

```
tuber server -b /data --metrics-port 9100 --follow primary:11310
```

`--follow` runs the receiver instead of the server, with the
same image and flags. It:

- holds the directory's `lock` exclusively, so neither a server nor
  `tuber check` runs on it meanwhile;
- keeps the queue port closed, so a client with both addresses only ever
  reaches the primary;
- answers `/status` on the metrics port: 503, state `standby`, how far it has
  applied (a WAL segment and offset), how far behind it is, and the newest
  generation it holds;
- keeps a `mirror` file in the directory: whom it follows, the segments it
  holds and their lengths (above), and when they last changed, or that its
  first copy isn't whole yet. It's text, with a CRC.

A start without `--follow` on a directory with a `mirror` file refuses unless
given `--promote` (Failover, below). A standby restarted with the wrong flags
can't start handing out old jobs. `tuber check` on such a directory says it
takes `--promote`, as it does for `--migrate-wal`, and promotes its own copy to
show the result. It settles that copy before it reads any segment's version,
as the start does, so a segment an unfinished apply left there doesn't count.

**A check start, now and then.** Every hour by default, between manifests,
the receiver copies its directory into `mirror-check/` inside it and runs on
the copy the same start as `tuber check`, then removes it. The result goes in
`/status` and `/metrics`, and Pedant alerts if it fails. This stands in for
the proof a replaying standby gives by running. The copy needs as much free
disk as the data, less where the filesystem can clone. Inside the data
directory it needs no other mount; a receiver that starts, and a promote,
remove one a crash left behind.

The mirror copies only segments, `binlog.*` and `toast/body.*`: not `lock`,
`.corrupt` copies or the `mirror` file.

## On the primary

`--replication-listen <addr>`, the flag the record stream used, stays hidden
while this is experimental. It takes one standby at a time (more later:
below).

**The link starts as an HTTP request.** The standby opens it with

```
GET /mirror HTTP/1.1
Host: primary.example.com
Connection: Upgrade
Upgrade: tuber-mirror
```

and the primary answers `101 Switching Protocols`. From then on both sides
send the mirror's binary frames on the same socket, as a client's upgraded
connection becomes the line protocol (`docs/auth.md`). The frames don't depend
on it. It's there so the link comes in through tuber's HTTP front, as clients
will:

- **TLS** comes from a proxy in front, such as Caddy: `--follow
  https://primary.example.com` speaks TLS to it, as tuber's client will, and
  a bare `primary:11310` doesn't. tuber's server does none itself. Tailscale
  already encrypts a link.
- **Authentication** comes when tuber's HTTP front has it: following becomes a
  permission a group grants, as with clients' commands, and promoting by a
  `POST` can sit beside it (Later). Until then, anything that can reach the
  port can follow, and read every job, so keep it on a trusted network.

A refused upgrade (`401`, `403`) is the standby's configuration, not an
outage: it logs an error, reports it in `/status`, and tries again slowly. A
proxy's reload may close upgraded connections, as Caddy's does by default;
the standby reconnects as after an outage. Each side hands the reader that
read the headers, buffer and all, to the frames: a new one would lose the
bytes that arrived with the headers. Whether the link keeps its own listener
once tuber has an HTTP front, or shares the clients', is for that design.

Every server reports its generation, the highest in its WAL's segment
headers: `generation` in `/status`, `binlog-generation` in `stats`, and
`tuber_binlog_generation` in `/metrics` (Split brain, below).

The primary's `/status` stays 200 `primary`, and gains a `mirror` object:
whether a standby is connected, the last manifest it acknowledged, the bytes
of removed segments its sender holds, and its lag: how long ago the primary
published the oldest manifest the standby hasn't acknowledged, or zero if
none. That is measured on the primary's clock alone. `/metrics` has the same
as gauges, and counts the standbys dropped. The standby's state never changes
the primary's `/status` code.

## Failover

**Restart tuber when tuber is the problem; fail over only when the machine
is.** A restart on the same disk loses less than a failover does.

| What you see | Do |
|---|---|
| `/status` says `stuck`, or doesn't answer while the host is up | Restart |
| The server exited 74 (a disk error) | Restart. If it happens again, the disk is bad: fail over |
| `starting` | Wait: it's loading |
| Crashes on every start | Fix the cause. The standby holds the same jobs and would crash the same way |
| Host or disk gone | Fail over |

The steps:

1. **Fence the old primary**: stop it, and keep it stopped. Its containers use
   `restart: unless-stopped`, so a host that comes back would start handing
   out old jobs. If you can't reach it to stop it, fence it from outside:
   power it off, or cut its network, through the hosting provider. **No
   fence, no failover**: a primary you can't reach may still be serving
   clients that can (Split brain, below).
2. **Promote the standby**: restart it with `--promote` instead of `--follow`.
   The start refuses if the `mirror` file says the first copy was never whole.
   Otherwise it makes the directory what the file lists, as a restarted
   receiver would, and starts on it as after a crash. It bumps the generation
   (`Wal::promote`) before the queue port opens, so nothing is answered under
   the old one, removes the `mirror` file, and serves. On a directory without
   a `mirror` file, `--promote` is an ordinary start, so it can stay in the
   configuration.

   **If that start crashes**, start it with `--promote` again. A start changes
   the directory, so before its first write it rewrites the `mirror` file to
   say that a promotion is under way, and to which generation. The next one
   doesn't go by the old list, and raises the generation only if the last
   didn't get that far. A receiver must refuse such a directory: it's no
   longer the primary's.
3. **Move the clients** to it, by DNS or configuration. A client with both
   addresses finds it unaided, since a fenced primary's port is closed.
4. **Make the old primary a standby** once it's fixed:
   `--follow <new primary> --resync`.

## What a failover loses

**Whatever the primary had fsynced and the standby hadn't applied.** Normally
that's the last sync interval and a round trip. It's more if the standby was
behind, which `/status` shows. Acknowledged puts can be among it, in strict
mode too, since the primary doesn't wait for the standby.

What's lost is the newest, never something in between: the standby's WAL is
a prefix of the primary's. A lost put takes every later put with it, and
a lost delete brings its job back, to run again (at least once, as after a
crash).

As after any restart:

- **Reservations end, except in a session.** A job reserved outside one is
  ready again, since the worker's connection died with the primary. One
  reserved in a session (#53) is still that session's: a worker that reconnects
  to the promoted standby with the same ID has its jobs back. The jobs of a
  worker that died too, as one on the primary's host would, wait out their TTR,
  which starts again.
- **Connection state ends**: `use`, `watch`, `reserve-mode`. Clients send them
  again when they reconnect.
- **Stats start again from zero**, and `con-set` intervals, which live only in
  memory, are lost.
- **Time runs on the standby's clock.** Delays, TTRs, `idp:` cooldowns and
  schedules are stored as times, so keep both hosts' clocks synced.

**Schedules.** A tick's `ScheduleFired` record is fsynced before its jobs are
put, and the standby holds a prefix of the WAL. So it never holds a tick's jobs
without its `ScheduleFired`, and once promoted it doesn't fire again a tick
whose jobs it holds. A tick the old primary fired but hadn't sent fires again.
Its jobs from the old primary were lost with everything else not sent, unless
a worker had already run them, in which case the tick runs twice.

## Split brain

Two primaries at once each hand out jobs the other also has, so both run
them. A delete on one leaves its job on the other, to run again. Puts the old
primary answered during the split are lost when it's fenced and resynced.
Running a job again is within at-least-once, as after a crash; losing an
answered put isn't.

What guards against it:

- **A person fails over, and fences first** (Failover, above). No fence, no
  failover.
- **A standby can't serve by mistake.** Its queue port is closed, and a start
  on its directory refuses without `--promote`.
- **Generations show it.** `--promote` bumps the generation before the new
  primary answers anything, and every server reports its own (On the primary,
  above). A monitor polling both hosts alerts when both answer `primary`.

**The gap is a partition.** If you, Pedant and the standby can't reach the
primary, but some clients can, you can't stop it, and a promotion makes two
primaries. Fence it through the provider, or don't fail over.

**A lease closes the gap** (Later). Three voters, the primary, the standby and
a small third machine: the primary serves only while two of the three have
renewed its lease within the last few seconds, and the standby may be
promoted only once that lease has run out. A cut-off primary then stops by
itself, and a promotion is safe without a fence, by hand or not. It costs a
third machine, and a primary that loses both of the others stops serving.

**Clients could check generations too.** A client given both addresses uses
the one with the higher generation, and refuses any server below the highest
it has seen. That keeps clients from drifting back to an old primary that
returns, but not from using a cut-off one, since a client sees only its side
of a partition. Only tuber's own clients would do it (Later).

## More standbys, and standbys of standbys

Neither is in the first build, and nothing above rules either out.
PostgreSQL has both: several senders per primary, and cascading replication
since 9.2.

**More than one standby.** Each gets its own sender, with its own handles, cap
and timeout. The engine publishes each manifest once and every sender reads
it, so the primary still waits for none of them, and a slow standby is dropped
without touching the others. What changes:

- **`/status`'s `mirror` object** becomes a list, one entry per standby.
- **Failover promotes the standby furthest ahead**, then restarts the others
  with `--follow <new primary>`. Each of them holds the start of the promoted
  one's files, so it joins as after an outage, without `--resync`: a promote
  start on a whole manifest cuts nothing (the WAL ends on a record boundary at
  every fsync, and TOAST reaches past every `ToastMark`), and only adds
  segments after. A standby ahead of the one promoted holds records the new
  primary never had, so it's refused and needs `--resync`.
- **To find the one furthest ahead**, compare the standbys' `/status`: each
  says how far it has applied, as a WAL segment and offset.
- **Point the others at the new primary soon.** One still following the old
  primary would follow it again if it came back.

**Standbys of standbys.** A standby's directory is a crash image each time it
finishes an apply, and the manifest it just applied describes its files
exactly. So, given `--replication-listen`, its receiver can publish that
manifest to a sender of its own, as the engine does on the primary, opening
each segment as it creates it. The sender is the same code. It publishes
nothing while catching up after an outage, until that apply's removals are
done.

With primary → A → B:

- **Losing the primary** means promoting A, and B is already following it.
- **Losing A** means pointing B at the primary, which it joins as after an
  outage.
- **B is a link further behind**, so it's never the one to promote while A is
  there.
- **The primary sends once**, however many hang off A. That's what it's for
  when the standbys are far away; one nearby standby doesn't need it.

## Code

**tuber's side (MIT).**

- The engine publishes each manifest on a watch channel the `ee/` code
  subscribes to through `ServerConfig` (`src/mirror.rs`: `Hub`), after each
  WAL sync and on each tick, so GC's removals reach an idle standby.
- Each store says how far each segment is fsynced (`durable_segments`), and
  hands a segment it removes to each sender's `Tap` first.
- The receiver's fsyncs go through the stores' own helpers
  (`body_store::fsync_file` and `fsync_dir`, made public), so the crash
  simulator records the standby's images too.
- `--promote`, and refusing a `mirror` file without it, are the start's
  (`src/standby.rs`: `Promotion`), so `tuber check` runs them too. The receiver
  uses the same module to write the file (`MirrorFile`, `Held`) and to settle
  its directory, and takes the directory's lock with `wal::DirLock`. `--promote`
  is hidden from `--help` until there's a standby to promote.
- The generation in `/status`, `stats` and `/metrics`, which needs no
  standby, so it can go first.

**`ee/` (BUSL).** The sender, the receiver, the wire format, and the HTTP
upgrade that opens the link.

**What goes.** The record stream: `ee/replication/` as it is (sender, ship,
wire, follower), its tests, and the `WalObserver` tap in `src/wal.rs`. The
generation in the segment header, and `Wal::promote`, stay.

## Tests

- **Every manifest's directory starts** (built: each crash-test run mirrors
  itself). At each manifest, take the directory it describes, from the files
  or the segments handed over, and start on it with the crash tests' checks.
  The start must change nothing on disk.
- **Every image of a standby can be promoted** (built:
  `src/server/promote_tests.rs`). Apply one of a run's manifests over another,
  the next or a much later one, and at each fsync and removal take what a crash
  could leave. `--promote` on it finds exactly what the manifest it lists had,
  raises the generation once, and cuts nothing. So does one after a crash while
  promoting, and one after a kill, a start that answers a put, and then a power
  cut. The apply there is the test's own; the receiver's takes its place.
- **Every image of the standby starts.** Run the crash tests' workload with a
  mirror attached in-process. At each of the standby's fsyncs and removals,
  take every image the crash simulator would and start on it. Check that it
  opens, that its jobs are the primary's as of some sync, and that everything
  the standby acknowledged is there.
- **Link and receiver failures.** Drop the link mid-segment and mid-manifest,
  kill the receiver at each step of an apply, and fail its writes and fsyncs.
  Keep the standby away through WAL GC and TOAST compaction, then reconnect
  it. Stop the receiver (SIGSTOP), and hold it back past the cap: each time
  the primary drops it, its disk use comes back down, and the standby catches
  up once it's let go.
- **Real binaries**, as `tests/sigkill.rs` does: SIGKILL the primary under
  load, promote the standby, and check that its jobs are a prefix of what the
  primary answered, within the lag.
- **Refusals.** A standby of another primary, an old primary rejoining, and a
  primary started with `--wal-skip-corrupt` are each refused, and `--resync`
  recovers each. A start without `--promote` on a standby's directory refuses.

## Later

- **The `replaced` state.** A primary given its peers' addresses asks each at
  startup, through `/status`, for the newest generation it holds. If any
  holds a newer one than its own, it refuses to serve (`/status`: 503
  `replaced`). The promoted standby knows, and so does a standby that follows
  it. If none answers, it starts: otherwise a primary couldn't restart while
  its standbys were down. Asking every few seconds as well would stop a
  cut-off primary once the network heals. A backstop for fencing, not a
  substitute.
- **A rewind** instead of `--resync`, as `pg_rewind` does. A standby ahead of
  the promoted one, or the old primary, cuts each segment back to the new
  primary's length where the bytes before match, and removes the segments the
  new primary doesn't have. One with a number the new primary also has, but
  an older generation, is from the old line, and goes too. It discards only
  what the new primary never had, which the failover lost anyway.
- **`--promote` checks the other standbys**, given their addresses, and
  refuses if one is further ahead, unless forced.
- **Clients check the generation** (Split brain, above).
- **Synchronous mode**: answer a put only once the standby has it. Nothing
  acknowledged is lost, and each put costs a round trip.
- **Authentication on the link**, once tuber's HTTP front has it
  (On the primary, above).
- **The lease** (Split brain, above), as Patroni does, and with it
  **automatic failover**.
- **Promoting by a command**, a `POST` through the same HTTP front, allowed
  to a group, once it has authentication. Until then, anything that could
  reach the port could promote.
- **Replay on the standby**, if a start turns out too slow.

## Decisions

Settled 2026-12-13:

1. **A flag, not a subcommand.** `tuber server --follow` keeps one image, one
   set of flags and `/status` on the same port, and promotion is a change of
   flag. A `tuber mirror` subcommand would have kept the receiver out of the
   server's code.
2. **Promote by restarting with `--promote`.** It adds no new way in. A
   signal or a `POST` would avoid editing the standby's configuration in an
   emergency, but anything that could reach the port could promote it, so
   commands wait for authentication (Later).
3. **The check start runs hourly**, in `mirror-check/` (Running a standby,
   above).
4. **No directory id, for now.** Without one, a standby pointed at the wrong
   primary is refused only where their segment numbers overlap. Otherwise it
   quietly becomes a copy of that primary. A
   random id written once beside `lock`, and checked in the handshake, would
   refuse it. It can wait: the operator names the primary, and nothing is lost
   on the primary's side.
5. **The link is an HTTP upgrade**, so it gets TLS from a proxy now, and
   authentication, with permissions by group, when tuber's HTTP front does
   (On the primary, above). A raw TCP link would have needed its own of each.
