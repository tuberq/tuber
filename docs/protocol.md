# Protocol Reference

beanstalkd uses a text-based protocol over TCP. Commands and responses are
terminated by `\r\n`. Job bodies are raw bytes of the declared length.

A tuber started with `--http-port` also takes it over HTTP. The client sends
`GET /tuber HTTP/1.1` with `Connection: Upgrade` and `Upgrade: tuber`, and
after the server's `101 Switching Protocols` the connection carries the same
commands and replies, from the byte after the response's blank line. Anything
the client sends hard behind its request, such as a first command, is read as
the protocol. See the README's [HTTP](../README.md#http).

`UNKNOWN_COMMAND\r\n` answers a command the server doesn't have, so a client can
tell from it that a server is beanstalkd, or too old a tuber. One of tuber's own
commands sent without its argument is `BAD_FORMAT\r\n`, as with a bad one; up to
0.30.0, most answered `UNKNOWN_COMMAND` to that too. Beanstalkd's commands still
do, `pause-tube` aside.

An HTTP request sent as commands is answered `UNKNOWN_COMMAND\r\n`, and the
connection closes, before any of its body is read: at its request line, or at its
`Host:` if the method isn't one of HTTP's own. A web page can have a browser POST
to any address it can reach. Up to 0.35.0, and in beanstalkd, each line of the
body runs as a command.

## Producer Commands

### put \<pri\> \<delay\> \<ttr\> \<bytes\> [tags...]\r\n\<body\>\r\n

Insert a job. Body must be exactly `<bytes>` bytes followed by `\r\n`.

Optional extension tags (space-separated, after `<bytes>`), at most one of
each: a second is refused with `BAD_FORMAT`. Before 0.23.0 the last one won.

| Tag | Description |
|---|---|
| `idp:<key>`, `idp:<key>:<ttl>` or `idp:<key>:until-reserved` | Idempotency key. Deduplicates within the tube — if a live job with the same key exists, returns the original ID and state. Optional TTL (seconds) keeps deduplicating after the job is deleted, unless it was buried when deleted (by `delete` or `flush-buried`). `until-reserved` stops deduplicating when the job is reserved ([below](#how-long-an-idp-key-is-held)). If that job is buried, the put kicks it (below). A duplicate's `grp:` is added to the job it matched ([below](#a-duplicates-group)), and its other tags are ignored. |
| `grp:<name>` | Assign the job to a named group for fan-out/fan-in. Puts of the same `idp:` key can each add the job to a group of their own. |
| `aft:<name>` | Hold the job until all jobs in the named group are deleted. The group is checked when the job is put, or when its delay is up; once released, the job isn't held again. A put that would make groups wait on each other is refused (`BAD_FORMAT CYCLE`, below). |
| `con:<key>` or `con:<key>:<N>` | Concurrency key. Limits parallel reservations sharing this key, in any tube. Default limit is 1. Jobs with different limits for one key get the smallest declared by any of them that is ready or reserved. A limit set with [`con-set`](#concurrency-key-commands) overrides `:N`. `:N` is deprecated: set the limit on the key instead. |
| `rate:<key>` | Rate key. Once [`rate-set`](#rate-key-commands) gives the key an interval, its jobs, in any tube, start at least that far apart. Until then it holds nothing back. Separate from any `con:` key of the same name, and a job can have both. After 0.23.0: an older tuber refuses the put with `BAD_FORMAT`. |
| `tube:<name>` | Put this job into that tube, whatever the connection uses, and leave what it uses alone ([below](#naming-the-tube-on-the-put)). After 0.31.0: an older tuber refuses the put with `BAD_FORMAT`. |

Responses:
- `INSERTED <id>\r\n` — new job created
- `INSERTED <id> <STATE>\r\n` — idempotency dedup hit (STATE is `READY`, `RESERVED`, `DELAYED`, `KICKED` or `DELETED`, or from older tubers `BURIED`)
- `INSERTED <id> <STATE> <pri>\r\n` — a dedup hit that raised the existing job's priority to `<pri>` (a put can raise it, never lower it)
- `OUT_OF_MEMORY\r\n` — the in-memory job budget (`--max-jobs-size`) is full. Nothing is stored.
- `OUT_OF_STORAGE\r\n` — the disk budget (`--max-storage-bytes`, with `-b`) is full. Nothing is stored.
- `EXPECTED_CRLF\r\n` (body not terminated correctly — **closes the connection**, see below)
- `JOB_TOO_BIG\r\n`
- `BAD_FORMAT CYCLE\r\n` — the job's `aft:` group already waits on its
  `grp:` group, directly or through other groups, or is the same group, so
  neither could ever complete. Nothing is stored. A group waits on another
  while it has an `aft:` job its group may still hold: from the job's put
  until it is released, kicked, reserved or deleted. With a delay that is
  from the put, whatever the group holds then, since the job is held if its
  group is incomplete when the delay is up. The reply starts with
  `BAD_FORMAT`, so a client that reads only the first word raises that.
- `DRAINING\r\n`
- `NOT_DRAINING\r\n`
- `INTERNAL_ERROR\r\n` — the job's body couldn't be written (`-b`), and it
  won't run. If the WAL can't be written or synced, the server exits instead
  (status 74), closing the connection with no reply. Then the job's record
  may have reached disk, and the restart may bring it back. Either way, retry
  with an `idp:` key, which dedups against it if it does.

#### A duplicate's group

Two groups can want the same work. The first put queues it, and a later one
with the same `idp:` key adds no job, but its `grp:` is added to the job that's
there, so an `aft:` job on either group waits for it:

```
put 0 0 60 1 idp:cover-9 grp:batch-1\r\n     INSERTED 50
put 0 0 60 1 idp:cover-9 grp:batch-2\r\n     INSERTED 50 READY
put 0 0 60 1 aft:batch-2\r\n                 waits for job 50 to be deleted
```

A job that's ready, delayed, reserved or buried is added to the group. One
that's been deleted, with its key in its cooldown, isn't: the work is done, so
there's nothing to wait for. Only the group is added. The duplicate's `aft:`,
`con:` and `rate:` are ignored, as the first put decides how the job runs.

A put that can't add its group is refused, and then changes nothing: it doesn't
kick the job or raise its priority either. One whose group the job is already
in is never refused, so a plain retry is safe.

- `BAD_FORMAT CYCLE` if the job may still be held by its own `aft:` group, and
  that group waits on the new one (or is the new one), so neither could ever
  complete.
- `OUT_OF_MEMORY` if the job is in 1,000 groups, or the memory budget is full.
  Each group counts towards `--max-jobs-size`.
- `OUT_OF_STORAGE` if the disk budget is full.
- `JOB_TOO_BIG` if the job's record, with all its groups' names, would no
  longer fit in a WAL segment. That takes segments far smaller than the
  default.

`stats-job` lists a job's groups. Up to 0.32.0 a duplicate's group was dropped,
with the same reply, and an `aft:` job on it could run too early.

#### Naming the tube on the put

A put goes into the connection's `use` tube, so a client that puts into more
than one sends `use` first, and threads that share a connection must keep the
two together: a `use` from another thread in between sends the job to the wrong
tube, and the reply doesn't say so. With `tube:` the put says it itself:

```
put 0 0 60 5 tube:emails\r\n
hello\r\n
```

It's for that job only, and `list-tube-used` still answers what it did. The
tube is created if there isn't one, as `use` does. An `idp:` key dedups in the
tube named, not the used one.

Tuber 0.7.2 to 0.31.0 answers `BAD_FORMAT`, with nothing put and the body thrown
away, so the connection can go on to send `use` and the put without the tag. A
`put-batch` with it is refused whole there. Don't send it to beanstalkd, which
refuses a put with any tag and then reads the body as commands.

#### How long an `idp:` key is held

What follows the key says until when a put with it is a duplicate:

| Tag | The job holds the key until |
|---|---|
| `idp:report` | it's deleted |
| `idp:report:300` | 300 seconds after it's deleted |
| `idp:report:until-reserved` | a worker reserves it |

With `until-reserved`, a put while the job runs queues another, which starts
after whatever the put is about. Any reserve ends the hold: `reserve`,
`reserve-batch` or `reserve-job`. A job that goes back to its queue or is
buried, by its worker or because it was lost, holds the key again.

By then a put may have queued a second job with the key. Both stay, and while
either waits a put is a duplicate: of the newer, if both do. It kicks a buried
one ([below](#a-put-whose-idp-key-names-a-buried-job)) only if neither is ready
or delayed. Deleting one doesn't end the other's hold.

It's the job's own tag that counts, not the put's, so a job put with
`idp:report` holds the key while it runs, whatever a later put says.

After 0.32.0: an older tuber refuses the put with `BAD_FORMAT`.

#### A put whose `idp:` key names a buried job

The put kicks the job, as `kick-job` does, and is answered `INSERTED <id>
KICKED`, with `<pri>` after it if the put raised the job's priority. The job
runs with its own body, TTR and tags, not the put's, as for any duplicate. The
put's `<delay>` does count, here only: the job is ready once it's up.

If tuber buried the job because it can't read its body, and still can't, the
job takes the put's body, and is kicked as any other is: the same reply, and the
same job, with its ID, TTR, groups and other tags. Such a put can be refused as
a new job's is for its body: `OUT_OF_STORAGE`, `JOB_TOO_BIG`, or
`INTERNAL_ERROR` if it can't be written. The job then stays buried.

Older tubers answer `INSERTED <id> BURIED` and leave the job buried: up to
0.31.0 any buried job, and up to 0.33.0 one whose body can't be read. A client
that wants the work tried again there can send `kick-job` when it sees `BURIED`,
which helps only if the body can be read. If it can't, delete the job and put
again.

#### Getting `<bytes>` wrong

`<bytes>` is the byte length of the body, not its character count. The server
reads exactly that many bytes plus a trailing `\r\n`, and the two failure modes
differ:

- **Declared longer than sent** — the server blocks waiting for the rest of the
  body. Anything the client sends next is consumed *as body bytes*, not
  executed. No reply arrives until the declared count is satisfied or the
  connection drops.
- **Declared shorter than sent** — the trailer check fails, the server replies
  `EXPECTED_CRLF\r\n` and **closes the connection**. Nothing is stored.

The close is a deliberate divergence from beanstalkd, which replies and keeps
parsing. A short declared length desynchronises the stream: the excess is an
unknown length by definition, so there is no way to locate the next command
boundary, and resuming the parse loop interprets the remainder of the *body* as
commands. Given a client that miscounts bytes — JavaScript `.length` counts
UTF-16 code units, Ruby `String#length` is not `#bytesize`, Python `str` is not
`bytes` — that hands whoever controls the job payload a way to run arbitrary
queue commands (`delete`, `flush-tube`, `pause-tube`) by embedding them after a
`\r\n`. Multi-byte UTF-8 in an attacker-supplied payload is enough to trigger
it. Closing is the only safe recovery, since the excess cannot be drained.

In both cases the stored body is exactly `<bytes>` long; excess data never
enters a job body, and a put that fails the trailer check stores nothing.

Client authors: use the byte length of the encoded payload, and treat
`EXPECTED_CRLF` as a fatal, reconnect-required error rather than something to
retry on the same connection.

### put-batch \<count\> \<bytes\>\r\n\<frame\>

Insert up to 1000 jobs with one command, applied in order, into the `use` tube
or the one a job's line names (`tube:<name>`). The frame is `<count>` jobs,
each a job line, what `put` takes after its verb, then its body:

```
put-batch <count> <bytes>\r\n
<pri> <delay> <ttr> <bytes> [tags...]\r\n
<body>\r\n
...
```

`<bytes>` on the first line is the length of the whole frame: every job
line, body and CRLF. Tags work as they do for `put`, so one batch can go into
several tubes, and the jobs are put as
if sent one after another, with no other command between them: an `idp:`
key a later job repeats dedups against the earlier one.

A connection runs one command at a time, so a producer sending one `put` at
a time pays a round trip per job, and under `--sync-interval 0` an fsync per
job, pipelined or not. A batch pays each once.

Responses:
- `INSERTED_BATCH <n>\r\n`, then `<n>` lines, one per job tried, each what
  `put` would answer for it: `INSERTED <id>`, `INSERTED <id> <STATE>` for a
  dedup, or a refusal (`OUT_OF_MEMORY`, `OUT_OF_STORAGE`, `DRAINING`,
  `BAD_FORMAT CYCLE`, `JOB_TOO_BIG`, `INTERNAL_ERROR`).
- `BAD_FORMAT\r\n`, `BAD_FORMAT CYCLE\r\n`, `JOB_TOO_BIG\r\n` or
  `EXPECTED_CRLF\r\n`, alone: the frame was refused whole, below.
- No reply, if the WAL can't be written or synced: the server exits, as for
  `put`, and some of the batch's jobs may be on disk. Retry with `idp:`
  keys.

**The first refusal stops the batch.** When a job is refused, the jobs after
it aren't tried: `<n>` is less than `<count>`, the last line is the refusal,
and the untried jobs get no line. So what got in is always the batch's first
jobs, and resending the rest keeps them in order. A dedup isn't a refusal.

```
put-batch 5 ...   →   INSERTED_BATCH 3
                      INSERTED 41
                      INSERTED 42
                      OUT_OF_STORAGE     ← job 3 refused; jobs 4 and 5 not tried
```

Carrying on instead could admit an `aft:` job while a job of its group
before it was refused, and the `aft:` job would run before that one is
resent.

**A frame is read whole before any of it is used,** so one that's wrong is
refused whole: nothing is put, and the connection stays open, since the
frame length says where the next command starts. That covers a `<count>`
outside 1–1000 (`BAD_FORMAT`), a frame over the limit (`JOB_TOO_BIG`, and
the frame is discarded unread), and anything wrong inside it: a job line
`put` would refuse (`BAD_FORMAT`, `BAD_FORMAT CYCLE`), a body over
`--max-job-size` (`JOB_TOO_BIG`), a body whose CRLF isn't where its length
puts it (`EXPECTED_CRLF`), or jobs that don't fill the frame exactly
(`BAD_FORMAT`). A body is never read as commands. A `put-batch` line that
doesn't give a frame length is answered `BAD_FORMAT` and **closes the
connection**, as `EXPECTED_CRLF` does for a `put`: the frame is coming, and
there's no telling where it ends. Only a space may follow the verb. A line
with a tab there is refused (`UNKNOWN_COMMAND`, as a `put` line with one is)
and its frame drained; one with anything else there, a NUL say, closes the
connection.

**Parked reserves are served once the batch is in**, not after each job, so
a waiting `reserve-batch` gets up to its count rather than the first job,
and a waiting `reserve` gets the batch's most urgent job. When the batch went
into several tubes, the reserve that has waited longest is still served first.

**Durability.** With `--sync-interval 0`, one fsync covers the batch before
the reply goes out. A batch isn't atomic across a crash: the WAL replays in
order up to the first torn record, so what survives is the batch's first
jobs, as with a refusal. `idp:` keys make resending the whole batch safe.

**Limits.** At most 1000 jobs, and a frame of at most 16 MiB, or one job of
`--max-job-size` and its line if that's larger. `stats` reports both
(`max-put-batch`, `max-put-batch-bytes`). beanstalkd doesn't have this
command, and would answer `UNKNOWN_COMMAND` and then read the frame as
commands, so a client should check `stats` for `max-put-batch` before using
it, and put one job at a time where it's missing. Each job tried counts as a
put in `cmd-put`, and the command once in `cmd-put-batch` (see
[Command counters](statistics.md#command-counters)).

### use \<tube\>\r\n

Switch the connection's use tube: where its puts go, unless they name another
(`tube:`), and where `kick` and the `peek-*` commands look.

Response: `USING <tube>\r\n`

## Worker Commands

### reserve\r\n / reserve-with-timeout \<seconds\>\r\n

Reserve a job from watched tubes. Blocks until a job is available or timeout.

Responses:
- `RESERVED <id> <bytes>\r\n<body>\r\n`, with the job's stats after
  `<bytes>` once the connection has sent `reserve-meta on` (below).
- `TIMED_OUT\r\n`
- `DEADLINE_SOON\r\n` — the connection has a reserved job whose TTR is about to expire (see below).
- `INTERNAL_ERROR\r\n` (`-b`): the job's body couldn't be read from the body
  store, or isn't the body the WAL wrote. The job is buried, so the next
  reserve moves on to another; `peek-buried` and `kick` reach it. (A server
  whose WAL fails exits instead of answering, closing the connection; its
  restart puts the job back to ready, or keeps it for the worker's session.)

### reserve-job \<id\>\r\n

Reserve a specific job by ID (regardless of tube).

Responses:
- `RESERVED <id> <bytes>\r\n<body>\r\n`, with the job's stats as for
  `reserve`.
- `NOT_FOUND\r\n`
- `INTERNAL_ERROR\r\n` — as for `reserve`, except that a job whose body
  can't be read stays where it was.

### reserve-batch \<count\> [timeout]\r\n

Reserve up to `<count>` ready jobs (1–1000) from watched tubes at once.
Without `timeout`, or with `0`, it replies at once with whatever is ready,
possibly nothing. With a positive `timeout` (seconds) it waits while nothing
is ready, then replies with whatever is ready, up to `<count>`, as soon as a
job arrives, or with nothing once the timeout runs out. Use the timeout form
rather than polling in a loop.

**A batch with fewer than `<count>` jobs doesn't mean the queue is empty.** A
batch stops before its bodies come to more than 16 MiB, or one job of
`--max-job-size` and its line if that's larger, and leaves the rest ready for
the next reserve. It always has at least one job if one could be reserved, so
only `RESERVED_BATCH 0` means that nothing was ready. `stats` reports both
limits (`max-reserve-batch`, `max-reserve-batch-bytes`). The one on bytes came
after 0.39.0: an older tuber builds a reply of any size in memory. With
[`reserve-meta on`](#reserve-meta-onoffrn), a batch that stopped for its size
says so: `RESERVED_BATCH <n> more=1`.

Responses:
- `RESERVED_BATCH <n>\r\n`, then `<n>` blocks of
  `RESERVED <id> <bytes>\r\n<body>\r\n`, each with its job's stats as for
  `reserve`. `<n>` can be 0.
- `DEADLINE_SOON\r\n` — only while waiting with a positive timeout, as for
  `reserve-with-timeout` (see below). It interrupts the wait to service a job
  already reserved; it isn't an answer to this command.
- `INTERNAL_ERROR\r\n` — as for `reserve`, when no job was reserved. A job
  whose body can't be read is buried; if jobs were already collected, the
  batch stops there and returns them.
- `BAD_FORMAT\r\n` — `<count>` outside 1–1000.

Each job's TTR starts when the batch is reserved, so a worker that handles
them one after another should send `touch-all` as it goes. Jobs at the end of
the batch that keep timing out are [buried](../README.md#lost-jobs).

### delete \<id\>\r\n

Delete a job.

Response: `DELETED\r\n` or `NOT_FOUND\r\n`

### delete-batch \<id\> ...\r\n

Delete up to 1000 jobs by ID, space-separated.

Response: `DELETED_BATCH <deleted> <not_found>\r\n`, or `BAD_FORMAT\r\n`
for no IDs, more than 1000, or one that isn't a number.

### cancel \<id\>\r\n

Delete a job in any state, whoever has it reserved. It's for a job that's stuck:
its worker hangs but still touches it, or has gone and left it in a
[session](#session-idrn). `delete` from another connection is `NOT_FOUND`, so
that a worker whose TTR ran out can't delete the job another has by then.

**The work isn't stopped.** The worker isn't told, and finds out when it next
asks: `touch`, `delete`, `release` and `bury` answer `NOT_FOUND`, `touch-all`
counts one fewer, and `list-reserved` leaves the job out. The job's `con:` key
is free at once, so another job with that key can start while the worker is
still running this one. To stop it, stop the worker.

Otherwise it's what deleting a buried job does. The work wasn't finished, so its
`idp:` key starts no cooldown, and a put with that key queues a new job. The job
leaves its `grp:` groups, and if it was the last in one, the `aft:` jobs waiting
on that group run. If they shouldn't, cancel them first.

Anyone who can connect can send it, as with `flush-tube`.

After 0.33.0: an older tuber, and beanstalkd, answer `UNKNOWN_COMMAND`.

Response: `CANCELLED\r\n`, `NOT_FOUND\r\n`, or `BAD_FORMAT\r\n`

### release \<id\> \<pri\> \<delay\>\r\n

Release a reserved job back to ready (or delayed).

Response: `RELEASED\r\n`, `BURIED\r\n`, or `NOT_FOUND\r\n`

`BURIED` is beanstalkd's, and tuber never sends it: the server couldn't queue the
job, for want of memory above all, and buried it instead. It runs again only once
it's kicked, so a client should report it as a failure to release the job.

### bury \<id\> \<pri\> [reason=\<name\>]\r\n

Bury a reserved job.

`reason` says why, as one word: an exception's class, say. `stats-job` and
`list-jobs` show it as `bury-reason`, and `list-jobs` and `kick-buried` can
pick jobs by it. It goes when the job is kicked or reserved. It's up to 200 characters, of those a
tube name can have and `:`, so `Net::ReadTimeout` fits. It can't start with
`-` or end in `:`. For a message or a backtrace, use an error tracker.

Tuber gives a reason for the jobs it buries itself: `timeout` or `disconnect`
for one [lost](../README.md#lost-jobs) too many times in a row, by how it was
lost last, and `unreadable-body` for one whose body it can't read.

With `-b` a reason is kept over a restart.

Response: `BURIED\r\n`, `NOT_FOUND\r\n`, or `BAD_FORMAT\r\n`, which leaves the
job reserved. Beanstalkd, and tuber up to 0.30.0, answer any `reason` with
`BAD_FORMAT`, so a client that gets it can send the `bury` again without one.

### touch \<id\>\r\n

Reset the TTR timer on a reserved job.

Response: `TOUCHED\r\n` or `NOT_FOUND\r\n`

### touch-all\r\n

Reset the TTR timer on every job this connection has reserved, each by its
own TTR. The heartbeat for `reserve-batch` workers.

Response: `TOUCHED_ALL <n>\r\n`, the number of jobs still reserved. Fewer
than expected means some ran out their TTR and went back to the queue.
`list-reserved` says which are left.

### list-reserved\r\n

Every job this connection has reserved, whatever its tube, by id. Always all of
them, so a job that isn't listed is no longer this connection's.

```
list-reserved
OK <bytes>
---
- 42 tube=emails pri=100 delay=0 ttr=120 age=31 time-reserved=2 time-left=118 reserves=1 timeouts=0 disconnects=0 loss-streak=0 releases=0 buries=0 kicks=0 releases-since-kick=0
```

Each line is the job's id, then fields as for [`list-jobs`](#list-jobs-tube-buried-limitn-aftertime-reasonnamern),
with `time-reserved` and `time-left` in place of `buried-at` and
`bury-reason`.

Response: `OK <bytes>\r\n<yaml>\r\n`

### watch \<tube\> [weight]\r\n

Add a tube to the watch set. Optional weight for weighted reserve mode.

Response: `WATCHING <count>\r\n`

### ignore \<tube\>\r\n

Remove a tube from the watch set.

Response: `WATCHING <count>\r\n` or `NOT_IGNORED\r\n`

### reserve-mode \<mode\>\r\n

Set reserve mode to `fifo` (the default), `weighted` or `weighted-fair`.

Response: `RESERVE_MODE <mode>\r\n` (`USING <mode>\r\n` up to 0.30.0) or
`BAD_FORMAT\r\n`

### session \<id\>\r\n

Keep this connection's reservations if it drops. They stay reserved until their
TTR runs out, for the next connection that sends the same ID, rather than going
back to the queue at once. With `-b` they outlast a restart of tuber too.

The client makes the ID and sends the same command to start a session and to
resume it, so it needn't know which it's doing. It's 1 to 36 characters of those
a tube name can have: a UUID fits, with its dashes or without. Make it random,
and a new one for each connection a worker holds (and in each forked child):
**two workers with one ID take each other's jobs**. Keep it secret, as whoever
has it can take the worker's jobs. tuber never shows one, in `stats` or its log.

Send it before the connection's first reserve, and once.

Responses:
- `SESSION new\r\n` — tuber didn't know the ID.
- `SESSION resumed\r\n` — it did, and what that session held is this
  connection's now, to `delete`, `release`, `bury` or `touch`. Send
  [`list-reserved`](#list-reservedrn) to see which jobs those are. One that
  isn't listed has gone back to the queue, or was deleted.
  **There can be some the worker never saw**, if the old connection dropped as
  tuber handed it a job, or a batch. `release` those, with the `pri` listed, or
  `touch-all` would keep them from everyone else for as long as the worker runs.
  The jobs' TTRs carry on from where they were: resuming doesn't start them
  again, so then `touch-all` if the work needs longer.
- `BAD_FORMAT\r\n` — a bad ID, a second `session`, or one after a reserve.
- `UNKNOWN_COMMAND\r\n` — from beanstalkd or a tuber without the command. Carry
  on without a session.

What happens to a session:

- **Its connection drops.** Its jobs stay reserved, and keep their `con:` keys,
  while their TTR runs on. A job whose time runs out with nobody connected was
  [lost](../README.md#lost-jobs) to a disconnect, not a timeout.
- **`quit`** ends it, and any jobs go back at once, as without a session. Send
  it when the worker stops.
- **Another connection sends its ID** while the old one is still open. The new
  one gets the jobs, since tuber may not have noticed yet that the old one is
  dead. The old one is answered `SESSION_TAKEN\r\n` and closed: at once if it's
  waiting in a reserve, otherwise when it next sends a command, which isn't run.
  A client that gets that should start again with a new ID, as two sharing one
  by mistake would otherwise go on taking it from each other.
- **tuber restarts, with `-b`.** Its jobs are still reserved and hold their
  `con:` keys, and their time starts again once tuber is serving: the TTR, or
  30 seconds if that's longer, since the worker couldn't `touch` them while
  tuber was down. A worker that finished its job meanwhile can delete it. A
  crash can lose reservations of the last `--sync-interval`, and those jobs go
  back.
- **It has no connection and no jobs left.** tuber forgets it.

Only reservations are kept. `use`, `watch`, `reserve-mode`, `reserve-meta` and an
unfinished schedule sync end with the connection, so a client that reconnects
sends those again.

A worker that's killed looks the same as one whose connection dropped, so in a
session its jobs wait out their TTR rather than going back at once. A short TTR,
with a `touch` every half of it, keeps that wait short.

With a fixed ID, a worker started again under it finds them, and can `quit` and
reconnect to give them back. Don't `release` them instead: that starts the job's
count of losses again, so a job that kills its worker every time would never be
buried. A fixed ID is only safe where two workers never run under it at once, as
they can during a deploy.

### reserve-meta \<on|off\>\r\n

Put the job's stats on this connection's `RESERVED` lines, so a worker needn't
ask `stats-job` which tube a job came from or how often it has been tried.
Off until the connection sends `reserve-meta on`, so a beanstalkd client never
sees them.

Response: `RESERVE_META on\r\n` or `RESERVE_META off\r\n`, or `BAD_FORMAT\r\n`
for anything else. A tuber without the command answers `UNKNOWN_COMMAND`.
beanstalkd answers `BAD_FORMAT`: it matches commands by prefix, so it reads
the line as a `reserve` with extra text after it, and refuses it before
reserving anything. **Treat any reply but `RESERVE_META on` as "no fields"**,
rather than looking for a particular error.

Once it's on, every job handed over, by `reserve`, `reserve-with-timeout`,
`reserve-job` or in a `RESERVED_BATCH`, carries `key=value` fields after the
byte count:

```
RESERVED 42 5 tube=fetch pri=100 delay=0 ttr=120 age=31 time-ready=4 reserves=3 timeouts=0 disconnects=0 loss-streak=0 releases=2 buries=0 kicks=0 releases-since-kick=2 group=import
hello
```

- **The byte count is still the body's alone**, so the body is read as before.
- **The keys and values are `stats-job`'s**, taken as the job is reserved, so
  `reserves` includes this reserve. Every line has `tube`, `pri`, `delay`,
  `ttr`, `age`, `time-ready`, `reserves`, `timeouts`, `disconnects`, `loss-streak`,
  `releases`, `buries`, `kicks` and `releases-since-kick` (after 0.33.0), and
  each tag the job was put with: `idempotency-key` with
  `idempotency-ttl` and `idempotency-until`, `group` (with `group-count` if
  [duplicates](#a-duplicates-group) have put the job in more than one;
  `stats-job` lists them), `after-group`, `concurrency-key` with
  `concurrency-limit` and `concurrency-interval`, and `rate-key` with
  `rate-interval`. A tag the job doesn't have is left out. The limit and the
  intervals (ms, 0 for none) are the keys' values in force (`con-set`,
  `rate-set`), not the job's own `:N`, so a worker whose job makes several
  requests can pace them from the reply.
- **Split the line on spaces, then each field at its first `=`.** No key holds
  a space or `=`, and no value holds a space. Today's values are numbers, tube
  names and tag keys, which can't, and a field added later will keep to that:
  a time, say, is sent as epoch seconds or `2026-12-09T05:02:12Z`.
- **Find fields by key, not by position.** They come in no fixed order, and
  more may be added. Ignore keys you don't know.
- **`RESERVED_BATCH` lines can have fields too**, after the count, and are read
  the same way. The only one so far is `more=1` (after 0.39.0): the batch
  [stopped for its size](#reserve-batch-count-timeoutrn), with another job
  ready. It's left out otherwise, from a full batch too, so a batch without it
  doesn't mean the queue is empty.
- With `-b`, the counts and `age` survive a restart.
- `delay` is the job's latest delay: the put's, the last `release`'s, or its
  wait after being [lost](../README.md#lost-jobs) several times.
- `time-ready` is how long the job waited for a worker: the seconds it was
  ready before this reserve. It's the one field that isn't what `stats-job`
  would say now, which is 0, as the job is no longer ready. A job that
  `reserve-job` took while it was delayed or buried has 0. `age - delay` isn't
  the same: it counts time spent reserved, buried or held by a group.

#### Giving up on a job

A worker that releases a job when it fails, and buries it after so many tries,
should count them with `releases-since-kick`, not `releases`:

```
releases-since-kick >= 5    bury it
otherwise                   release it, with a delay
```

`releases` is never reset. Once it's reached the limit, a job that's kicked is
buried again the first time it fails. `releases-since-kick` goes back to 0 when
the job is kicked, by any of `kick`, `kick-job`, `kick-buried` or a put of its
`idp:` key, so a kick gives the job all its tries again. Kicking a delayed job
does too, so one hurried along gets more tries than one left to wait.

Tuber only counts them. A release can also mean "not now", as when the worker is
shutting down or a host is rate limiting, and it can't tell which. What it does
act on is a job that's [lost](../README.md#lost-jobs), which `loss-streak`
counts.

A beanstalkd or an older tuber has no such field: go by `releases` there. With
`-b` the count is kept over a restart. A job that was released again after a
kick before the upgrade may start from 0.

#### DEADLINE_SOON

When a connection has a reserved job whose TTR (time-to-run) is within 1 second of expiring, the server returns `DEADLINE_SOON` instead of reserving a new job. This happens in two ways:

1. **On reserve**: If you send `reserve` or `reserve-with-timeout` while holding a nearly-expired reservation, the server responds immediately with `DEADLINE_SOON` (unless a ready job is available, in which case it's returned normally).

2. **Proactive wake**: If you're already blocked waiting on a `reserve-with-timeout` and one of your reserved jobs enters the 1-second safety margin, the server interrupts the wait and sends `DEADLINE_SOON` — you don't have to wait for your reserve timeout to expire.

When you receive `DEADLINE_SOON`, you should `touch`, `delete`, or `release` the expiring job before trying to reserve again. If you don't act, the job's TTR will expire and the server will return it to the ready queue for another worker to pick up.

The safety margin is 1 second. The minimum TTR is also 1 second, so a job with TTR=1 may trigger `DEADLINE_SOON` almost immediately after being reserved.

## Schedule Commands

Recurring schedules: entries tuber puts into a tube at the times a cron
spec names, so an app needs no scheduler process of its own. An app
registers its whole schedule at boot in one sync. How to adopt it from an
app, and what a client library should do, is in
[scheduling.md](scheduling.md); the design and its decisions are in
[scheduler.md](scheduler.md).

```
schedule-begin splat
SYNCING splat
schedule-put rollup splat.maintenance 1024 0 120 40 idp:rollup con:maintenance 5 * * * *
{"class":"HistogramRollupJob","args":[]}
STAGED
schedule-put retention splat.maintenance 1024 0 120 38 con:maintenance 0 2 * * * Australia/Melbourne
{"class":"DataRetentionJob","args":[]}
STAGED
schedule-commit
SYNCED 2 0 0 0
```

### schedule-begin \<owner\>\r\n

Start staging a replacement set of entries for `<owner>`, a name the app
chooses (tube-name rules). Owners are namespaces: one owner's sync never
touches another's entries. A second `schedule-begin` inside a sync is
`BAD_FORMAT` and makes the sync abort.

Response: `SYNCING <owner>\r\n`

### schedule-put \<name\> \<tube\> \<pri\> \<delay\> \<ttr\> \<bytes\> [tags] \<spec\>\r\n\<body\>\r\n

Stage one entry. Framed like `put`: `<body>` is what every fire puts into
`<tube>`. After `<bytes>` come tags — every one has a `prefix:` — then the
spec, which runs to the end of the line:

- Tags: `idp:`, `grp:`, `aft:`, `con:`, `rate:` as on `put`, carried by every fire,
  plus `catchup:<seconds>`, at most one of each: fire a missed tick only if it is at most that
  old (`catchup:0`: never). Without it, a run of missed ticks fires once. Not
  `tube:`, as the line names the tube already.
- Spec: 5-field cron with an optional trailing IANA zone, or a `CRON_TZ=`
  prefix; `@hourly`, `@daily`/`@midnight`, `@weekly`, `@monthly`,
  `@yearly`/`@annually`, with an optional zone; or `every <n>(s|m|h|d)
  [offset <n>(s|m|h|d)]`, anchored to the Unix epoch. Zones default to
  UTC.

```
5 * * * *                                  hourly at :05, UTC
0 2 * * * Australia/Melbourne              02:00 Melbourne time
CRON_TZ=Australia/Melbourne 0 2 * * *      the same
@daily Australia/Melbourne                 00:00 Melbourne time
every 60s                                  :00 of every minute
every 1h offset 5m                         :05 of every hour
```

Response: `STAGED\r\n`, or `BAD_FORMAT\r\n` (malformed line, or a name
staged twice), `BAD_SCHEDULE\r\n` (a spec or zone tuber can't use, or a
cron that never matches), `JOB_TOO_BIG\r\n`, `OUT_OF_MEMORY\r\n` (the
`--max-jobs-size` budget, more than 10,000 entries, or an owner's set over
8 MiB), `NOT_SYNCING\r\n`.
Any refusal makes the sync abort. The body is consumed either way.

### schedule-commit\r\n

Replace the owner's entries with the staged set, in one step, durable
before the reply. An entry with a new name is added; one whose definition
changed is updated in place, keeping its last fire; one missing from the
set is removed; one unchanged keeps everything, including its next fire.
A commit never fires anything: new and changed entries start at their
first tick after it. An empty set removes all the owner's entries.

Response: `SYNCED <added> <changed> <removed> <unchanged>\r\n`, or
`ABORTED\r\n` if any `schedule-put` in the sync was refused (nothing
changes), `OUT_OF_MEMORY\r\n`, `OUT_OF_STORAGE\r\n`, `NOT_SYNCING\r\n`. A
server whose WAL fails to persist the set exits instead of answering.

### schedule-abort\r\n

Discard the staged set. Closing the connection does the same.

Response: `ABORTED\r\n` or `NOT_SYNCING\r\n`

### list-schedules [\<owner\>]\r\n

Response: `OK <bytes>\r\n<yaml>\r\n`, one `- <owner> <name>` line per entry.

### stats-schedule \<owner\> \<name\>\r\n

Response: `OK <bytes>\r\n<yaml>\r\n` or `NOT_FOUND\r\n`. Fields are in
[statistics.md](statistics.md#schedule-stats-stats-schedule-owner-name).

## Concurrency Key Commands

A `con:` key's settings live in the server, set at runtime, not on its jobs:
a **limit** on how many of its jobs are reserved at once, and an
**interval**, the least time between reserves of its jobs, across every tube
and worker.

**The interval is deprecated: use a [`rate:` key](#rate-key-commands).** It
does the same, and as a key of its own it doesn't take up the job's one
`con:` key. `con-set`'s `interval` and `if-interval` go by 1.0.

**With `-b`, a limit is kept over a restart. An interval isn't**, and
without `-b` neither is: the limit goes back to the jobs' `:N`, and there's
no interval until something sets one again. Have apps send theirs on every
connect with `if-limit=-` / `if-interval=-` (below), which puts back what a
restart cleared without undoing anything tuned by hand. A limit sent that way
does nothing once the key has one, so an app whose limit changes has to send
the new one without the check.

What applies to a key:

- **Limit:** the key's `limit` setting if it has one, overriding every job's
  `:N`, up or down. Otherwise the strictest `:N` among its ready and reserved
  jobs, 1 if none declares one. `limit=0` pauses the key: running jobs carry
  on, and none of its jobs start.
- **Interval:** the key's `interval` setting if it has one, measured from its
  last reserve; otherwise none. Nothing saves up while a key is idle, so
  there are no bursts. A reserve counts when it's made, whatever then
  happens to the job: a re-reserve after a release or timeout counts again.
- **Both hold.** With `limit=2 interval=1000`, the second job starts 1 s
  after the first; the next waits until one finishes *and* 1 s has passed
  since the last start. A key's rate is whichever is slower: `1000 /
  interval` starts a second, or `limit` divided by how long its jobs take.
  Setting only an interval leaves the limit rule in place, so on jobs with no
  `:N` a long job still runs one at a time.

A key waiting out its interval is blocked the way a full one is: `reserve`
steps past it to other jobs, `reserve-batch` takes at most one of its jobs
per interval, and `reserve-job` on one of its jobs answers `NOT_FOUND`. A
parked reserve starts the moment the interval ends. Each key waiting out an
interval, or paused, adds about 90 ns to every reserve that has to step past
it, and a start costs a few such passes: 300 keys at `interval=1000` take
about 2% of a core, and 1,000 keys at `interval=500` about half of one.

### con-set \<key\> [limit=\<n\>] [interval=\<ms\>] [if-limit=\<n\>] [if-interval=\<ms\>]\r\n

Set or clear a key's settings. Each field may appear once, in any order, and
at least one of `limit` and `interval` must. A setting not named is left as
it is; `-` clears it. `interval` runs from 1 to 86,400,000 ms (a day), and
`interval=0` means the same as `interval=-`. A change applies to the next
reserve, and a raised limit or a shorter interval starts a parked reserve
at once.

`if-limit` and `if-interval` make it a compare-and-set: change nothing
unless the value in force, as `reserve-meta` and `stats-con` report it, is
the one given. `-` expects no setting. The checks are all or nothing. That
way ten workers throttled at once don't each double the interval: each sends
the value it saw, and all but the first get `CON_CHANGED` with the value to
retry from.

```
con-set shopify limit=4 interval=500
CON_SET limit=4 interval=500
con-set shopify interval=1000 if-interval=500
CON_SET limit=4 interval=1000
con-set shopify interval=1000 if-interval=500
CON_CHANGED limit=4 interval=1000
con-set shopify interval=500 if-interval=-
CON_CHANGED limit=4 interval=1000
```

Responses:
- `CON_SET limit=<n> interval=<ms>\r\n` — applied; the key's limit and
  interval in force now (`interval=0` for none)
- `CON_CHANGED limit=<n> interval=<ms>\r\n` — an `if-` check failed;
  nothing changed, and these are the current values
- `OUT_OF_MEMORY\r\n` — 10,000 keys already have settings. Clearing one
  always works.
- `BAD_FORMAT\r\n` — a bad key, field or value, a field twice, or no
  setting

### stats-con \<key\>\r\n

Response: `OK <bytes>\r\n<yaml>\r\n`, or `NOT_FOUND\r\n` for a key with no
settings and no ready or reserved jobs. Fields are in
[statistics.md](statistics.md#con-key-stats-stats-con-key).

### list-cons\r\n

The keys with settings, one `- <key>` line each, as `list-tubes` lists tubes.

Response: `OK <bytes>\r\n<yaml>\r\n`

## Rate Key Commands

After 0.23.0. A `rate:` key's **interval** is the least time between starts
of its jobs, across every tube and worker. It's set on the server, and the
job says only which key it has: scraping a site at 2 requests a second is
`rate:shopify` on each job, and `rate-set shopify interval=500`. How many run
at once is a [`con:` key's](#concurrency-key-commands) business, and a job
can have one of each:

```
put 0 0 60 5 con:order-9 rate:shopify
```

That job runs alone among `order-9`'s, and starts in its turn among all of
`shopify`'s. Reserving it takes its slot and starts the interval in one step,
and a job that's waiting holds neither, so two jobs can't deadlock.

- **No interval, no limit.** Until `rate-set` gives the key one, its jobs
  start at once. So jobs can carry a key from day one and be slowed later,
  those already queued too.
- **The interval runs from the key's last reserve.** Nothing saves up while a
  key is idle, so there are no bursts. A reserve counts when it's made,
  whatever then happens to the job: a re-reserve after a release or timeout
  counts again.
- **Over a restart:** with `-b` the interval is kept, but not when the last
  job started, so the first one after can start at once. Without `-b` have
  apps send theirs on every connect with `if-interval=-`, which puts it back
  without undoing anything tuned by hand.

While a key waits out its interval, `reserve` steps past its jobs to others,
`reserve-batch` takes at most one of them per interval, and `reserve-job` on
one answers `NOT_FOUND`. A parked reserve starts the moment the interval
ends. Each key waiting one out adds about 70 ns to every reserve that has to
step past it.

### rate-set \<key\> interval=\<ms\> [if-interval=\<ms\>]\r\n

Set the key's interval, from 1 to 86,400,000 ms (a day), or clear it with
`interval=-`. `interval=0` is refused: it might be meant as a pause, and would
be the opposite. (To pause, use `pause-tube`, or `con-set limit=0`.) A key can
be set before any job uses it. A change applies to the next reserve, counting
from the last start, and a shorter interval starts a parked reserve at once.

`if-interval` makes it a compare-and-set: change nothing unless the interval
in force, as `reserve-meta` and `stats-rate` report it, is the one given. `-`
or `0` expects none. That way ten workers throttled at once don't each double
the interval: each sends the value it saw, and all but the first get
`RATE_CHANGED` with the value to retry from.

```
rate-set shopify interval=500
RATE_SET interval=500
rate-set shopify interval=1000 if-interval=500
RATE_SET interval=1000
rate-set shopify interval=1000 if-interval=500
RATE_CHANGED interval=1000
```

Responses:
- `RATE_SET interval=<ms>\r\n` — applied; the interval in force now (0 for
  none)
- `RATE_CHANGED interval=<ms>\r\n` — the `if-interval` check failed; nothing
  changed, and this is the current value
- `OUT_OF_MEMORY\r\n` — 10,000 keys already have an interval. Clearing one
  always works.
- `BAD_FORMAT\r\n` — a bad key, field or value, a field twice, or no
  `interval`

### stats-rate \<key\>\r\n

Response: `OK <bytes>\r\n<yaml>\r\n`, or `NOT_FOUND\r\n` for a key with no
interval and no ready jobs. Fields are in
[statistics.md](statistics.md#rate-key-stats-stats-rate-key).

### list-rates\r\n

The keys with an interval, one `- <key>` line each.

Response: `OK <bytes>\r\n<yaml>\r\n`

## Other Commands

### peek \<id\>\r\n / peek-ready\r\n / peek-delayed\r\n / peek-buried\r\n / peek-reserved\r\n

The `peek-*` forms look in the `use` tube. `peek-reserved` finds its oldest
reserved job.

Response: `FOUND <id> <bytes>\r\n<body>\r\n` or `NOT_FOUND\r\n`, or
`INTERNAL_ERROR\r\n` (`-b`) when the job's body can't be read.

### list-jobs \<tube\> buried [limit=\<n\>] [after=\<time\>] [reason=\<name\>]\r\n

A tube's buried jobs, oldest bury first, which is the order `kick` takes them
in. `buried` is the only state it lists so far, and has to be given.

```
list-jobs emails buried limit=2
OK <bytes>
---
- 42 tube=emails pri=100 delay=0 ttr=120 age=9120 buried-at=2026-12-15T14:03:11.482019553Z bury-reason=Net::ReadTimeout reserves=3 timeouts=0 disconnects=0 loss-streak=0 releases=2 buries=1 kicks=0 releases-since-kick=2
- 57 tube=emails pri=100 delay=0 ttr=120 age=8800 buried-at=2026-12-15T14:05:40.007113Z reserves=1 timeouts=0 disconnects=0 loss-streak=0 releases=0 buries=1 kicks=0 releases-since-kick=0 group=import
```

Each line is the job's id, then the `key=value` fields
[`reserve-meta`](#reserve-meta-onoffrn) puts on a `RESERVED` line, under the
same rules: split on spaces, then at the first `=`; find fields by key, as they
come in no fixed order; ignore keys you don't know. In place of `time-ready` is
`buried-at`, when the job was buried, and `bury-reason` if it has one. The body
isn't there: `peek <id>` gives it.

- `limit`: the most jobs to list, 1 to 1000, and 1000 without one. `stats` has
  it as `max-list-jobs`.
- `after`: only jobs buried after this time, in RFC 3339 with a zone, so
  `after=2026-12-15T14:00:00Z` lists what was buried since a deploy at 14:00.
- `reason`: only jobs buried for exactly this (`bury`).

**To page through them, send the last line's `buried-at` as the next `after`**,
just as it came, until a page is empty. No two jobs share a time, and it holds
the place whether or not that job is still buried, so jobs can be kicked or
deleted between pages. A job buried again goes to the end, with a new time.

A tube that doesn't exist has no buried jobs, so its list is empty.

Response: `OK <bytes>\r\n<yaml>\r\n` or `BAD_FORMAT\r\n`

### kick \<bound\>\r\n

Kick up to `<bound>` buried/delayed jobs in the use tube. Buried jobs are kicked if any can be, otherwise delayed ones. An `aft:` job its group still holds is passed over.

Response: `KICKED <count>\r\n`

### kick-buried \<tube\> \<count\> [before=\<time\>] [reason=\<name\>]\r\n

Kick up to `<count>` of a tube's buried jobs, oldest bury first. The rest stay
buried, in their places.

- `reason`: only jobs buried for exactly this (`bury`). Once a `KeyError` is
  fixed, `kick-buried emails 1000 reason=KeyError` tries those jobs again.
- `before`: only jobs buried before this time, in RFC 3339 with a zone, as
  `after` is for `list-jobs`. A job buried at that very time isn't kicked.

**To kick a lot of jobs a few at a time, give each kick the same `before`**, the
time you started, until one answers `KICKED 0`. A job that fails again is
buried again behind the rest, so without it the kicks come round to the same
jobs and never run out.

Unlike `kick`, it names its tube, and never kicks delayed jobs. `kick` takes no
`reason`: tuber refuses one, but beanstalkd ignores it and kicks whatever jobs
come first.

A tube that doesn't exist has none to kick: `KICKED 0`.

Response: `KICKED <count>\r\n` or `BAD_FORMAT\r\n`

### kick-job \<id\>\r\n

Kick a specific job. `NOT_FOUND` also covers a job that isn't buried or delayed, and an `aft:` job its group still holds.

Response: `KICKED\r\n` or `NOT_FOUND\r\n`

### stats\r\n / stats-job \<id\>\r\n / stats-tube \<tube\>\r\n

Response: `OK <bytes>\r\n<yaml>\r\n` or `NOT_FOUND\r\n`

### stats-group \<name\>\r\n

Statistics for a job group (used with `grp:`/`aft:` features).

Response: `OK <bytes>\r\n<yaml>\r\n` or `NOT_FOUND\r\n`

YAML fields: `name`, `ready`, `reserved`, `delayed`, `buried`, `buried-jobs`,
`waiting-jobs`. `buried-jobs` is a list of ids, `[42, 57]`: the buried members,
whatever tube each is in, which hold the group's `aft:` jobs until they're
kicked or deleted.

### list-groups\r\n

The unfinished groups, one `- <name>` line each, as `list-tubes` lists tubes:
those with jobs not yet deleted, buried ones included, or `aft:` jobs waiting.
To find why an `aft:` job isn't running, look for a group with
`waiting-jobs` in `stats-group`. One with `buried-jobs` too is stuck, and
`stats` counts those in `current-groups-stuck`.

Response: `OK <bytes>\r\n<yaml>\r\n`

### stats-idp \<tube\> \<key\>\r\n

What an `idp:` key names in a tube, without putting a job: the job a put with
the key would be answered with, and its state. A put would also kick a `buried`
one.

Response: `OK <bytes>\r\n<yaml>\r\n`, or `NOT_FOUND\r\n` for a key that names
no job there, live or in cooldown. Fields are in
[statistics.md](statistics.md#idempotency-key-stats-stats-idp-tube-key).

### list-tubes\r\n / list-tube-used\r\n / list-tubes-watched\r\n

Response: `OK <bytes>\r\n<yaml>\r\n` or `USING <tube>\r\n`

### pause-tube \<tube> \<delay\>\r\n

Pause a tube for `<delay>` seconds. A `<delay>` of `0` unpauses the tube
immediately: `stats-tube` reports `pause: 0` / `pause-time-left: 0` and any
client blocked in `reserve` is served at once.

With `-b` a pause is kept over a restart, and ends when it would have: the
time the server is down counts.

Response: `PAUSED\r\n` or `NOT_FOUND\r\n`

### flush-tube \<tube\>\r\n

Delete all of a tube's jobs, in any state. That includes:

- **Reserved jobs.** The worker holding one isn't told, and gets `NOT_FOUND` for
  its `delete`.
- **`aft:` jobs** still waiting for their group.

It also ends the tube's `idp:` cooldowns, so a put with any key inserts a new
job. `<count>` is the jobs deleted, without the cooldowns.

An absent tube is treated as already-empty: the response is `FLUSHED 0`, not
`NOT_FOUND`.

Response: `FLUSHED <count>\r\n`

### flush-buried \<tube\>\r\n

Delete all buried jobs from a tube. Ready, delayed, and reserved jobs are left
untouched. Like `flush-tube`, an absent tube yields `FLUSHED 0`. Like `delete`
of a buried job, it starts no `idp:` cooldown.

Response: `FLUSHED <count>\r\n`

### drain\r\n

Enter drain mode — rejects new `put` commands with `DRAINING`, allows in-flight work to complete. Also triggered by `SIGUSR1`.

Response: `DRAINING\r\n`

### undrain\r\n

Exit drain mode — resumes accepting `put` commands. Idempotent.

Response: `NOT_DRAINING\r\n`

### quit\r\n

Close the connection. Any jobs it has reserved go back, in a
[session](#session-idrn) or not.

## Constants

| Constant | Value |
|---|---|
| Default port | 11300 |
| Max tube name length | 200 chars |
| Tube name chars | `A-Za-z0-9` `-+/;.$_()` |
| Max session ID length | 36 chars, of a tube name's |
| Default max job size | 1 MiB (1048576 bytes) — beanstalkd's default is 65535 |
| Max possible job size | 1GB |
| Max jobs in `put-batch`, `reserve-batch`, `delete-batch` | 1000 each |
| Max jobs in a `list-jobs` page | 1000 |
| Max `bury` reason length | 200 chars |
| Max `con:` keys with settings | 10,000 |
| Max `rate:` keys with an interval | 10,000 |
| `rate-set` and `con-set` interval | 1 ms to 1 day (86,400,000 ms) |
| Max `put-batch` frame | 16 MiB, or one max-size job and its line if larger |
| Max bodies in a `reserve-batch` reply | The same. The batch stops there, and the rest stay ready |
| Urgent priority threshold | < 1024 |
| Default TTR | 1 second |
| Priority range | 0 (most urgent) to 4294967295 |
