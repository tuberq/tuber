# Replication: a standby that mirrors the files

> **Status: built, experimental. 2026-12-23.** `--replication-listen`, `--peer`,
> `tuber promote` and `tuber resync` work, but are hidden from `--help`, and
> nothing has run in production. What isn't built is under Later. Dan agreed the
> direction on
> 2026-12-11, and settled its questions on 2026-12-13 and 2026-12-22 (Decisions,
> below). It replaced a stream of WAL records, whose design is in
> `git show 2517dbe:ee/docs/replication.md`.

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
- a person decides to fail over and runs one command, `tuber promote`;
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
  standby would find bad data as it went. So the standby starts on a copy of its
  copy once an hour (Checking the copy, below).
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

The standby's files break it only partway from one manifest to a later one,
and promoting it takes that back first (How the standby applies a manifest,
below).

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

**Nothing is kept for the standby.** WAL GC or TOAST compaction may remove a
segment after a manifest names it and before the sender opens it. The next
manifest, which the engine's tick publishes, leaves that segment out, so the
sender goes on with that one and keeps what it has sent. The only space a
standby can hold on the primary's disk is one removed segment's: the one being
read.

So a standby can go from one manifest to a much later one, even within a
connection, and partway there its directory may be one no crash of the primary
could have left. That's safe, because the `mirror` file still lists the earlier
manifest, and settling goes back to it (below). An earlier version of this
design had the stores hand each segment to the sender, open, before removing
it, so that this happened only after an outage. That needed a cap on the space
those files held, and dropping a standby that passed it, to keep a slow one
from filling the primary's disk. The `mirror` file made it unnecessary.

**Each end drops one that has gone silent.** Both say something at least once
a second, the standby while it's writing too. After 30 seconds of nothing, each
takes the other for gone. A connection to a process that hangs would otherwise
never fail: its kernel keeps answering that its buffer is full.

## How the standby applies a manifest

The standby holds manifest *a* and gets manifest *b*. It:

1. **Appends TOAST.** For each TOAST segment *b* lists, oldest first: the bytes
   from where it has them to where *b* says the segment is durable. It fsyncs
   each segment before creating the next, and the directory after creating
   one.
2. **Appends the WAL** in the same way.
3. **Writes down that it holds *b***: every segment *b* lists and its length,
   in the `mirror` file (`src/standby.rs`), replaced whole and fsynced.
4. **Removes what *b* doesn't list**: WAL segments first, oldest first, then
   TOAST segments. Each removal is followed by a directory fsync.
5. **Acknowledges *b*.**

If *b* is the next manifest, the directory is one a crash of the primary could
have left at each step:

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
that first, and so does a start that promotes it:

- Stopped before step 3, the file still lists *a*. Segments newer than *a*'s
  are removed, and those longer than it says are cut. Nothing of *a* has been
  touched, since segments only grow and removals come after step 3.
- Stopped after, it lists *b*, and the removals are finished.

So one record per manifest is enough, and nothing needs to say that an apply is
in progress. Settling ends with everything fsynced, including what it found
already as listed. A process killed partway may have removed or cut that
without reaching the fsync, and a power cut could still undo it.

**A listed segment that's missing or short is damage:** it was fsynced before it
was listed. It isn't promoted, nor followed on with. If the primary is gone and
this copy is all there is, `tuber promote --wal-skip-corrupt` goes on without
what it lacks, and logs each such segment as an error. `tuber check --promote
--wal-skip-corrupt` says beforehand what that loses.

**So is anything in it that can't be read.** A server's newest segments can end
in what a crash tore, or in zeros that strict mode hadn't used, and a start cuts
that and goes on. A standby's can't, as it's sent neither, but the start doesn't
know that, and would cut them at the damage and lose the jobs past it. So a promotion first reads the newest segment of each store to its end,
and refuses as above, before it changes anything (`standby::check_ends`). In an
older segment every start refuses damage.

**A failed write or fsync stops the receiver** (exit 74, as the server does,
#42), since Linux may keep bytes in the cache that never reached the disk. The
next start takes the failed apply back, as above, and reads its files from the
disk (`page_cache::drop_cached`, #43). The failed bytes go, and the primary
sends them again.

## Joining, reconnecting and diverging

**A new standby** starts with an empty directory, so its first manifest is
every segment from byte 0. Until it has applied one whole, its `mirror` file
says it's incomplete, and it can't be promoted. The file lists each segment as
it's finished, so a receiver stopped partway goes on from there. No base backup
is needed: the
WAL keeps only segments with something live in them, so the current files are
the whole state.

**On every connection**, the standby says what it holds: each segment's number
and length, and a CRC of its last 4 KiB. The primary checks that each is the
start of its own segment of that number, then sends from there.

**After an outage**, the primary may have removed segments the standby holds
part of, or created and removed some it never saw. It can't send them, so
from step 2 of that apply until its removals are done, the standby's directory
isn't a crash image: an old WAL segment missing its end, or followed by a gap,
could be missing deletes. It can still be promoted: settling it first takes
that apply back, and what's left is what it held before the outage. So if the
primary dies while the standby is catching up, there's an old copy to promote,
not none. `tuber promote` says when the copy last changed.

**A standby that doesn't match** is refused, naming the segment and why. It
stays as it is until `tuber resync` (below) empties it and everything is copied
again. That covers:

- an old primary rejoining after a failover, whose newest records were never
  sent;
- a standby whose primary started with `--wal-skip-corrupt` and cut fsynced
  data.

Three refusals a resync doesn't get past, since copying again wouldn't help:

- **another queue's primary**, by its directory's id (below): `--peer` names the
  wrong server;
- **a primary of an older generation than what's in the directory.** Another
  server has been promoted in its place, and is the one to follow;
- **a primary whose tuber is newer** (below).

**Versions.** The standby writes the bytes as they come, but it has to be able
to start on them. The handshake checks that the standby's tuber reads the
primary's WAL and TOAST versions, and refuses it otherwise. So upgrade the
standby first, as with PG. If the version changes the link too, as 0.37.0's did,
the two can't connect until both are upgraded, so don't fail over between.

**A copy by hand**, such as a backup of a running server, has no manifest to
go by. Copy the WAL before TOAST, as `tuber check` does, so the TOAST copied
after holds the bodies the WAL copy names. This file used to say the opposite,
and a copy made that way didn't start. Even in this order, a copy can miss a
body if its job is deleted and its segment compacted away while the copy runs;
only a stopped server, or a filesystem snapshot, gives an exact copy.

## Two servers, and which is the primary

```
tuber server -b /data --max-storage-bytes 10g --metrics-port 9100 \
  --replication-listen 10.0.0.5:11310 --peer 10.0.0.6:11310
```

Both servers are given the same two flags, each naming the other, and they never
change:

- **The directory says what a server is** (`src/standby.rs`), so a restart comes
  back in the right role.
- **Promoting and resyncing are commands**, run once.
- **A server asks the other before it serves**, and while it does, so an old
  primary that comes back doesn't stay one.

`--replication-listen` is open whichever the server is. It answers `GET /status`,
which is what the other asks, and `/mirror` while it's the primary. It's
required with `--peer`, or a promoted server couldn't take the old one as its
standby. A server given only `--replication-listen` is a primary that never
asks. `--peer` takes `host:port`, or `http://host[:port][/path]` for one behind
a proxy.

### What a server does

| The directory is | The peer | The server |
|---|---|---|
| A primary's | Has a newer generation | Writes down that it's been replaced, and serves nothing |
| A primary's | Is starting at a newer generation, so is being promoted | Serves nothing, and asks again every second |
| A primary's, with no `id` (below) | Has a newer generation | Serves nothing, logs an error, and asks again every second |
| A primary's | Is serving at the same generation, as after copying a directory by hand | Serves nothing, logs an error, and asks again every second |
| A primary's | Anything else, or no answer in 3 s | Serves |
| A standby's copy | Anything | Follows it, trying again until it's a primary that answers. Never serves |
| Replaced | Anything | Serves nothing, until `tuber resync` or `tuber promote` |
| Empty | Is a primary | Follows it |
| Empty | Anything else | Waits, until the peer is a primary or `tuber promote` makes this one the first |

- **A primary goes on asking**, every 5 seconds. If the peer has a newer
  generation, it stops serving as cleanly as on a SIGTERM, closes its clients'
  connections, and is replaced, all in the same process. If the peer serves at
  the same generation, it logs an error and goes on: neither is the newer.
- **`replaced` is written down**, in the `mirror` file, so a restart while the
  peer is away doesn't bring the old jobs back.
- **An empty directory never serves by itself.** That covers a primary whose
  volume came back empty: it copies its jobs from the standby once that's
  promoted, rather than serve none.
- **`/status` is 503 with state `replaced` or `waiting`** for a server that needs
  somebody to do something, and `tuber status` exits 1. A primary held back is
  `starting`, with the step `asking its peer`.

### `tuber promote`

```
docker exec tuber tuber promote -b /data
kubectl exec tuber-b-0 -- tuber promote -b /data
```

It needs the data directory, not a port, so it could come before there's
authentication. A signal couldn't say why it was refused, and `SIGUSR1` already
means `drain`.

1. **It checks.** It refuses if the first copy isn't whole, or if the peer still
   answers: stop that first. The exception is a peer that's `waiting`, which has
   nothing to serve. Any other answer counts, though it isn't tuber's `/status`:
   a 0.36.0 primary answers 404, and never asks whether it's been replaced. A
   proxy's 502, 503 or 504 doesn't, as that says nothing answers behind it. If
   there's no answer, it says that this doesn't prove the peer has stopped, and
   how old the copy is, and goes on.
2. **It writes a `request` file** in the directory, fsynced. From here a crash
   or a restart finishes the job.
3. **The running server sees it** within a second, asks its peer once more,
   drops its link, and starts serving in the same process. That start makes the
   directory what its list says, as a restarted receiver would, and goes on as
   after a crash. It raises the generation (`Wal::promote_to`), so nothing is
   answered under the old one, and removes the `mirror` file. Then it opens the
   queue's port, and last, once it's `primary`, removes the request.
4. **It waits** until that's done, and says so. If nothing is running on the
   directory, it says the next start will do it. That can be any
   `tuber server`, with `--peer` or not.

**If that start crashes**, the next goes on with it. A start changes the
directory, so before its first write it rewrites the `mirror` file to say that a
promotion is under way, and to which generation. The next one doesn't go by the
old list, isn't asked again, and raises the generation only if the last didn't
get that far.

**If it can't be done**, `tuber promote` says why and exits 1, and the server
stays up as it was, to be asked again. For a damaged copy that's with
`--wal-skip-corrupt`. The request keeps why, so a later start doesn't finish that
promotion by itself, even one that had begun to change the directory: the peer
may have come back since, and taken more jobs. Nor does one finish it if `tuber
resync` was asked for in its place.

On a replaced directory it means "go back to this one", as after promoting the
wrong server. The other must be stopped, and this one's generation is raised
past it, so the other is then the one replaced.

On a primary's directory it does nothing. That includes an old primary that
hasn't heard it was replaced, as when the wrong server was promoted and stopped
before this one was back. It serves, but at the older generation, so the other
takes over again once it's started, and the jobs put here since are no longer
served. `tuber promote` says how to keep this one: empty the other's directory
before it's started, and it copies everything from here.

### `tuber resync`

`tuber resync -b /data` leaves the same kind of request: empty this directory,
and copy everything from the peer. It's for a server that was replaced, and for
a standby the primary has refused, or whose copy is damaged.

- It refuses on a primary's directory that hasn't been replaced, and on a copy
  that can still follow, which only the primary can tell. But one that the last
  check start, or a promotion, found damaged is emptied though the primary would
  have it: the primary compares only the end of each segment.
- Nothing is emptied until the primary has answered and is ready to send. The
  request waits for that, through restarts too.
- What only that directory had is lost. For an old primary that's the jobs of
  its last moment, so it isn't done without being asked for.

There's one request at a time, and a later one replaces it.

### The directory's id

A peer's answer can stop a primary, so a mistyped `--peer` could stop a healthy
one. So a directory has a random id, in the file `id` beside `lock`, made the
first time it's served from with `--replication-listen`. A standby takes its
primary's, and a promotion keeps it. The handshake and `/status` carry it. A
server takes no notice of a peer whose id differs, beyond an error in the log,
and a primary refuses such a standby, asked to resync or not.

A primary's directory from before 0.37.0 has no id until it's served from by a
later tuber. If its standby is promoted before the two have ever connected on
0.37.0, that one makes an id of its own, and the old primary can't tell it from
another queue's server. So with no id, a primary doesn't serve while its peer has
a newer generation, and says what to do: empty its directory if it was replaced,
or correct `--peer`. That needs it to reach its peer at its first start. If it
can't, it serves and makes an id, and from then on both serve. So `tuber
promote` warns of it, on a copy with no id: empty the old primary's directory
before it's started again.

### In Kubernetes

- **Two StatefulSets of one pod each**, alike but for `--peer`. In one of two
  pods, a rolling update would wait for the standby to be ready, which it never
  is. Tools that wait for a rollout, as `helm --wait` does, still will.
- **Clients' Service** selects both pods, with `GET /status` as the readiness
  probe. Only the primary is ready, so it moves to the promoted one by itself.
- **Each pod has a Service for its link**, with `publishNotReadyAddresses`, as
  a primary has to reach a standby that isn't ready.
- **The liveness probe can't be `/status`**: a standby, or a long start, would
  be killed for its 503. `GET /live` answers 200 for anything but `stuck`.
- **When a node is unreachable**, power it off before promoting. That's the
  fence. Force-deleting its pod isn't: it may still be running.
- **With a network volume**, Kubernetes can start the one pod on another node
  with its data, so a standby is mostly for local disks.

## Running a standby

Set one up by starting two servers with the flags above on empty directories,
and `tuber promote` on one of them. To give a tuber that's already running a
standby, restart it with the flags. The other needs nothing but an empty
directory.

A standby runs the receiver instead of the server. It:

- holds the directory's `lock` exclusively, so neither a server nor
  `tuber check` runs on it meanwhile;
- keeps the queue port closed, so a client with both addresses only ever
  reaches the primary;
- answers `/status` on the metrics port, and to its peer: 503, state `standby`,
  its copy's `generation`, and a `mirror` object (below), whose numbers are in
  `/metrics` too. `/live` is 200 and `tuber status` exits 0, so a supervisor
  that goes by them leaves it running, as the image's health check does where
  `TUBER_METRICS_PORT` is set;
- keeps a `mirror` file in the directory: whom it follows, the segments it
  holds and their lengths (above), and when they last changed, or that its
  first copy isn't whole yet. It's text, with a CRC.

A start without `--peer` on a directory with a `mirror` file refuses, unless
`tuber promote` has been asked for (above). A standby restarted with the wrong
flags can't start handing out old jobs. `tuber check` on such a directory says
it needs `tuber promote`, as it does `--migrate-wal`, and promotes its own copy
to show the result; `tuber check --promote` counts it as asked for. It settles
that copy before it reads any segment's version, as the start does, so a segment
an unfinished apply left there doesn't count.

Its `mirror` object:

| Field | What it says |
|---|---|
| `link` | `connected`, `connecting`, or `refused`: the primary answered, and won't have it, or what's in the directory can't follow it |
| `trouble` | Why it isn't connected |
| `whole` | Whether there's a copy to promote: `false` until the first is whole |
| `changed` | When the copy last changed |
| `wal_segment`, `wal_offset` | Where its WAL ends |
| `behind_seconds` | How long since it had everything its primary did, or since it started. With an idle primary that's up to a second, as that's how often it hears |
| `copied_bytes` | How much it has copied since it started |
| `check` | What the last check start found (below), once there's been one |

It tries a lost primary again after 1 second, then less often, up to every 8.
One that refused it, every 30 seconds.

The mirror copies only segments, `binlog.*` and `toast/body.*`, and the `id`:
not `lock`, `.corrupt` copies, or the `mirror` and `request` files.

### Checking the copy

Once an hour the standby copies its directory into `mirror-check/` inside it,
and runs `tuber check` on that, which starts on it as `tuber promote` would.
Then it removes it. The first is a minute after the standby starts, or once its
first copy is whole. `--mirror-check-interval` (`TUBER_MIRROR_CHECK_INTERVAL`)
changes how often, `0` for never.

What it found is in `/status`, as `check` in the `mirror` object, and in the
log:

| `result` | With | What it means |
|---|---|---|
| `passed` | `jobs`, `start_seconds` | The copy starts, with that many jobs. A failover's start would take about that long |
| `failed` | `why` | It doesn't start, or not without losing something |
| `unknown` | `why` | It couldn't be checked, for want of disk, say |

`at` is when it began. `/metrics` has `tuber_mirror_check_passed` (1, or 0 for
either of the others), `tuber_mirror_check_timestamp_seconds` and, if it passed,
`tuber_mirror_check_start_seconds`. Alert on a `result` that isn't `passed`, and
on an `at` that's hours old. A failed check changes nothing else: the standby
goes on following, `tuber status` still exits 0, and `tuber promote` still does
as it's told.

- **The receiver doesn't wait for the copy.** What the `mirror` file lists stays
  as it is: segments are only added to past where it's listed, and one that's
  removed can still be read by whoever has it open. So the check opens each
  listed segment, and copies them while the receiver goes on.
- **The start is a process of its own.** It takes the memory a primary would. If
  there isn't that much, it's killed and the standby isn't, and the check has
  failed, as a promotion would. `tuber promote` doesn't wait for a check: it
  kills it.
- **It leaves 1 GiB of disk free**, or the check is `unknown`: a standby that
  can't write what it's sent exits. So the disk needs room for the data twice
  and 1 GiB. Where the filesystem can clone (btrfs, XFS), the copy takes little
  of that, but the room has to be there.
- **It doesn't read every body.** A start checks each body's header and place,
  and a body's own CRC only when it's read. So a body gone bad on the standby's
  disk isn't found.

A receiver that starts, and a promote, remove a `mirror-check/` that a crash
left.

On a Mac, with 300,000 jobs in 354 MB, a check took 1.4 s and its process
132 MB, beside the standby's 9. A `tuber promote` that came in the middle of one
was done in 0.7 s. In a container limited to 64 MB, with 400,000 jobs, each
check was killed, and the standby went on.

## On the primary

`--replication-listen <addr>` stays hidden while this is experimental. It
takes one standby at a time (more later: below); another is answered `503`, as
one is that comes before the primary has read its WAL, or to a server that isn't
the primary. The sender runs on a thread of its own, so reading files doesn't
hold up the server's.

**A primary that's stopped waits for its standby**, if one is connected: up to
5 seconds, for it to have everything the last sync wrote. So promoting the
standby after a clean stop loses nothing. If it gives up, it logs a warning.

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

- **TLS** comes from a proxy in front, such as Caddy: `--peer
  https://b.example.com` will speak TLS to it once tuber's client does,
  and is refused until then. tuber's server does none itself. Tailscale already
  encrypts a link.
- **Authentication** comes when tuber's HTTP front has it: following becomes a
  permission a group grants, as with clients' commands, and promoting by a
  `POST` can sit beside it (Later). Until then, anything that can reach the
  port can follow, and read every job, so keep it on a trusted network.

A refused upgrade (`401`, `403`) is the standby's configuration, not an
outage: it logs an error, reports it in `/status`, and tries again slowly. A
proxy's reload may close upgraded connections, as Caddy's does by default;
the standby reconnects as after an outage. Each side hands the reader that
read the headers, buffer and all, to the frames: a new one would lose the
bytes that arrived with the headers. The link has its own listener for now,
apart from the clients' HTTP front (`--http-port`), so opening one doesn't open
the other.

Every server reports its generation, the highest in its WAL's segment
headers: `generation` in `/status`, `binlog-generation` in `stats`, and
`tuber_binlog_generation` in `/metrics` (Split brain, below). `/status` says it
of a server that isn't serving too, and has the directory's `id`.

The primary's `/status` stays 200 `primary`, and gains a `mirror` object:

| Field | What it says |
|---|---|
| `connected`, `standby` | Whether a standby is, and its address |
| `up_to_date` | Whether it has everything the primary has fsynced |
| `behind_seconds` | The age of the oldest manifest it hasn't acknowledged, or 0: about how much a failover now would lose. Measured on the primary's clock alone. With no standby it grows |
| `to_send_bytes` | What it still lacks of the manifest being sent |
| `disconnects` | How many connections with a standby have ended |

`/metrics` has its numbers, and the bytes sent. The standby's state never
changes the primary's `/status` code.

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

1. **Fence the old primary**: stop it, and keep it stopped. If it can still
   be stopped cleanly, do: it hands the standby the last of its writes first
   (On the primary, above). Its containers use
   `restart: unless-stopped`, so a host that comes back starts it, and it hands
   out old jobs if it can't reach the new primary to hear that there is one. If
   you can't reach it to stop it, fence it from outside:
   power it off, or cut its network, through the hosting provider. **No
   fence, no failover**: a primary you can't reach may still be serving
   clients that can (Split brain, below).
2. **Promote the standby**: `tuber promote -b /data` on its host. It refuses if
   the old primary still answers it, but no answer proves nothing: step 1 is
   yours.
3. **Move the clients** to it, by DNS or configuration. A client with both
   addresses finds it unaided, since a fenced primary's port is closed.
4. **Make the old primary a standby** once it's fixed: start it as it always is.
   It finds that it's been replaced, and serves nothing. Then
   `tuber resync -b /data` there.

To swap them back, do the same the other way round: stop, promote, start,
resync.

## What a failover loses

**Whatever the primary had fsynced and the standby hadn't applied.** Normally
that's the last sync interval and a round trip. It's more if the standby was
behind, which `/status` shows. Acknowledged puts can be among it, in strict
mode too, since the primary doesn't wait for the standby. Only a primary that
stopped cleanly with a standby connected loses nothing (On the primary, above).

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
  on its directory refuses until somebody promotes it.
- **An old primary stops itself** once it can reach the one that replaced it
  (What a server does, above).
- **Generations show it.** Promoting raises the generation before the new
  primary answers anything, and every server reports its own (On the primary,
  above). A monitor polling both hosts alerts when both answer `primary`.

**The gap is a partition.** If you, Pedant and the standby can't reach the
primary, but some clients can, you can't stop it, and a promotion makes two
primaries. Fence it through the provider, or don't fail over. An old primary
that stops itself shortens the time there are two, from until somebody notices
to a few seconds after they can reach each other again. Puts it answered
meanwhile are still lost when it's resynced.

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

**More than one standby.** Each gets its own sender and timeout. The engine
publishes each manifest once and every sender reads it, so the primary still
waits for none of them, and a slow standby is dropped without touching the
others. What changes:

- **`/status`'s `mirror` object** becomes a list, one entry per standby.
- **`--peer` names each of the others**, and a standby follows whichever is the
  primary.
- **Failover promotes the standby furthest ahead**. Each of the others holds the
  start of the promoted one's files, so it joins as after an outage, without a
  resync: a promoting start on a whole manifest cuts nothing (the WAL ends on a
  record boundary at every fsync, and TOAST reaches past every `ToastMark`), and
  only adds segments after. A standby ahead of the one promoted holds records
  the new primary never had, so it's refused and needs `tuber resync`.
- **To find the one furthest ahead**, compare the standbys' `/status`: each
  says how far it has applied, as a WAL segment and offset.

**Standbys of standbys.** A standby's directory is a crash image each time it
finishes an apply, and the manifest it just applied describes its files
exactly. So its receiver can publish that manifest to a sender of its own, as the engine does on the primary. The sender
is the same code.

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
  WAL sync and on each tick, so GC's removals reach an idle standby. The hub
  also carries back which manifest the standby holds, for a clean stop to wait
  for, and what each end reports in `/status` and `/metrics` (`Reports`).
- Each store says how far each segment is fsynced (`durable_segments`).
- The receiver's fsyncs go through the stores' own helpers
  (`body_store::fsync_file` and `fsync_dir`, made public), so the crash
  simulator records the standby's images too.
- **What a directory says of its server** (`src/standby.rs`): the `mirror` file
  (`MirrorFile`, `Held`), the `request` (`Request`) and the `id` (`DirId`).
  Promoting, and refusing to serve without it, are the start's (`Promotion`), so
  `tuber check` runs them too. The receiver settles its directory with the same
  module, and takes the directory's lock with `wal::DirLock`.
- `tuber promote` and `tuber resync` (`src/cmd_promote.rs`), and reading another
  server's `/status` (`cmd_status::ask`).
- A server that can be stopped without a signal (`ServerConfig::stop`), and
  whose `/status` outlives it (`ServerConfig::status`), for a process that
  changes roles.
- The HTTP upgrade, for any protocol (`src/http.rs`), and a command line whose
  hook can run something other than the server (`cli::Start`).
- The generation in `/status`, `stats` and `/metrics`.

**`ee/` (BUSL).** In `ee/replication/`:

- `mod.rs`: the flags, and what they start.
- `node.rs`: one of two servers. It runs what the directory calls for, looks for
  requests, and asks the peer. What an answer means is `Own::hears`.
- `primary.rs`: the listener (`Door`), the handshake's checks and the sender.
- `follower.rs`: a standby's connecting, reading the link, and its part of
  `/status`. The disk is written on a thread of its own, so a slow fsync doesn't
  stop the standby saying it's alive.
- `copy.rs`: the standby's directory, and every write to it.
- `check.rs`: the check start. The start itself is `tuber check --on-copy`, a
  hidden flag that takes only a `mirror-check` folder.
- `wire.rs`: the frames. Each has a CRC, since nothing reads the copy until
  it's promoted.

## Tests

- **Every manifest's directory starts** (each crash-test run mirrors itself).
  At each manifest, take the directory it describes and start on it with the
  crash tests' checks. The start must change nothing on disk.
- **Every image of a standby can be promoted**
  (`src/server/promote_tests.rs`). Apply one of a run's manifests over another,
  the next or a much later one, and at each fsync and removal take what a crash
  could leave. Until it's asked, a start refuses; then it finds exactly what the
  manifest it lists had, raises the generation once, and cuts nothing. So does
  one after a crash anywhere from the request to its removal, and one after a
  kill, a start that answers a put, and then a power cut. A replaced server that
  is gone back to is put through the same. The apply there is the least that
  keeps to this design, and `ee/tests/crash.rs` runs the same with the
  receiver's.
- **A receiver goes on from wherever the last one stopped**
  (`ee/tests/crash.rs`). From every image a crash of it could leave, one
  started again ends with the primary's files, byte for byte, and no others.
  So does one asked to resync, which empties nothing until it's asked, and is
  never served from.
- **What a primary makes of its peer's answers** (`ee/replication/node.rs`),
  each row of the table.
- **The link** (`ee/tests/link_test.rs`), both ends in one process. Cut off
  partway through a first copy; away while segments are removed; a segment
  removed before it was sent; either end silent; a server that stops being the
  primary; and each refusal, with what a resync then does.
- **Real binaries** (`ee/tests/binary_test.rs`), whose flags never change.
  SIGKILL the primary under load, promote the standby, and check its jobs are
  what the primary had after some number of its steps, within the lag. Swap the
  two cleanly three times, and check nothing is lost. Bring an old primary back
  while its peer is out of reach, and check it stops once it isn't. Empty
  directories, a damaged copy, one directory copied by hand, and another queue's
  server. Restart either end. Fail the standby's disk. The kill and the swaps
  run with a check nearly always under way.
- **A check's copy is some manifest's** (`ee/tests/link_test.rs`), byte for byte,
  though the standby is added to and has segments removed while it's made. It
  finds damage in the newest segment, as a promotion does, and a resync then puts
  that right (`ee/tests/binary_test.rs`, `tests/standby.rs`).

## Later

- **A rewind** instead of a resync, as `pg_rewind` does. A standby ahead of
  the promoted one, or the old primary, cuts each segment back to the new
  primary's length where the bytes before match, and removes the segments the
  new primary doesn't have. One with a number the new primary also has, but
  an older generation, is from the old line, and goes too. It discards only
  what the new primary never had, which the failover lost anyway.
- **`tuber promote` checks the other standbys**, once there can be some, and
  refuses if one is further ahead, unless forced.
- **Clients check the generation** (Split brain, above).
- **Synchronous mode**: answer a put only once the standby has it. Nothing
  acknowledged is lost, and each put costs a round trip.
- **Authentication on the link**, once tuber's HTTP front has it
  (On the primary, above).
- **The lease** (Split brain, above), as Patroni does, and with it
  **automatic failover**.
- **Promoting by a `POST`** through the same HTTP front, allowed to a group,
  once it has authentication. Until then, anything that could reach the port
  could promote.
- **Replay on the standby**, if a start turns out too slow.

## Decisions

Settled 2026-12-13, but for 1, 2 and 4, which changed on 2026-12-22 when Dan
settled how two servers change roles:

1. **Two flags that never change, on `tuber server`.** At first a standby was a
   server given `--follow`, and failing over meant changing its flags. Where
   those live in git or a Kubernetes manifest, that's a deploy in an emergency,
   and one changed by hand may be put back by the next deploy. An old primary
   that came back with the flags it had served, so there were two. PostgreSQL
   keeps the role on disk too (`standby.signal`). `--follow`, `--promote` and
   `--resync` went at once: they were hidden and experimental, and nothing ran
   with them.
2. **Promote and resync by commands that need the directory**, not a port, as
   anything that could reach a port could promote. A `POST` waits for
   authentication (Later).
3. **The check start runs hourly**, in `mirror-check/` (Checking the copy,
   above).
4. **A directory has an id**, since a peer's answer can stop a primary. **A
   running primary stops itself** when its peer has a newer generation, rather
   than only refuse at a start. It's the only case where tuber stops serving on
   another server's word, and the id is what makes that safe.
5. **The link is an HTTP upgrade**, so it gets TLS from a proxy now, and
   authentication, with permissions by group, when tuber's HTTP front does
   (On the primary, above). A raw TCP link would have needed its own of each.
