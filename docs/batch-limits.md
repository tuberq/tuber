# Batch command limits

`put-batch`, `reserve-batch` and `delete-batch` are bounded by
`MAX_PUT_BATCH`, `MAX_RESERVE_BATCH` and `MAX_DELETE_BATCH`, and the first two
by `MAX_PUT_BATCH_BYTES` as well, in `src/protocol.rs` — the constants there are
authoritative; the numbers below assume their value at the time of writing,
1000 (and 16 MiB). The limits guard different failure modes and don't have to
move together.

`stats` reports each limit in force (`max-put-batch`, `max-put-batch-bytes`,
`max-reserve-batch`, `max-reserve-batch-bytes`, `max-delete-batch`), so a
client can size its batches from the server rather than from a constant of its
own, and keeps working if one changes.

## Why limits exist

The engine is single-threaded: `handle_command` (src/server.rs) runs to
completion before any other client's command is processed. Both batch
operations are tight loops with no yield points, so a large batch is a
head-of-line stall for every other connection.

## `reserve-batch` — bounded by response size

The handler builds `Response::ReservedBatch` with every body in memory before
sending (`ServerState::collect_batch`), and the connection
task then serialises it into its write buffer, a second copy of every body
(a single `reserve` is written without that copy: `Response::split_body`).
So the bodies in one reply are limited to what a `put-batch` frame is, 16 MiB,
or one job of `--max-job-size` if that's larger (`put_batch_bytes_limit`): a
batch in flight takes about 32 MiB, both copies, and somewhat more while the
second grows. With 300 ready jobs of 1 MiB, a `reserve-batch 1000` took tuber's
peak from 17 MiB to 57 MiB. Before the limit it took it to 895 MiB, and 1 000
such jobs would have needed 2 GiB or more.

`collect_batch` stops before the job that would go over, and leaves it ready.
It takes that job's length from the TOAST index, so it doesn't read a body
only to put it back, and it doesn't look for a smaller job behind it, which
would hand jobs out of order. The first job always goes, whatever its size: one
put before `--max-job-size` was lowered can be over the limit by itself.

So a short batch doesn't mean the queue is empty: only `RESERVED_BATCH 0`
means nothing was ready. A connection that sent `reserve-meta on` is told when
a batch stopped for its size (`RESERVED_BATCH <n> more=1`). Others aren't, as a
client may read all that follows `RESERVED_BATCH ` as the count.

The limit is per batch in flight, so many workers reserving large bodies at
once still add up, and `--max-jobs-size` doesn't count it: the budget covers
what jobs hold, not what a reply materialises.

With persistence on, every body over `HEAP_INLINE_MAX` (256 bytes) lives in
TOAST and is read back synchronously in the engine (`fetch_body`), so a
batch of large bodies also stalls every other connection while it reads
them, up to 16 MiB of them. The engine isn't blocked on the socket write
(reply goes via channel).

## `delete-batch` — bounded by engine-loop time

Per-op work is cheap: state mutation, idempotency/group bookkeeping, one WAL
append, no body. The dominant cost is WAL fsync policy:

- **Interval-based fsync** (default): 10 000 deletes appends 10 000 records
  to a buffered writer, fsynced on the configured cadence. Sub-second.
- **Strict fsync (`--sync-interval 0`)**: group commit. The engine fsyncs
  once after each batch of commands it drains, before acking any of them,
  so a `delete-batch` costs one fsync however many ids it names — not one
  per delete.

There's also a side effect on the read path: `MAX_LINE_LEN` — the per-line
read ceiling — is derived from `MAX_DELETE_BATCH` (see the comment on the
constant in `src/server.rs` for the exact formula). Raising the cap 10×
raises that ceiling from ~21 KB to ~210 KB. The line buffer grows on
demand, so ordinary clients pay nothing — this is the worst case a single
connection *can* force, not a per-connection cost.

## `put-batch` — bounded by frame size and engine-loop time

The connection task reads the whole frame into memory before parsing it, then
copies each body out into its job, so a batch in flight holds up to twice its
frame: 32 MiB at the default 16 MiB limit, per connection sending one. Bodies
are copied once more than for a `put`, but that happens in the connection
task, off the engine. The frame limit rises to fit one job of
`--max-job-size` if that's larger, so a batch can always carry any job a
`put` could.

The engine applies the batch in one step, each job as a `put` — budget checks,
`idp:`/group bookkeeping, a TOAST write for a body over `HEAP_INLINE_MAX`, one
WAL append — with no other connection's command between them. That's the
same work as 1000 single puts, minus the 1000 engine round trips, but it is
one head-of-line stall rather than 1000 small ones. In strict mode
(`--sync-interval 0`) a batch counts as its jobs toward the group-commit cap
(`MAX_BATCH`, 512), so one drain doesn't apply hundreds of full batches before
its fsync.

Raising `MAX_PUT_BATCH` lengthens the stall; raising `MAX_PUT_BATCH_BYTES`
raises the memory a connection can make the server hold. A producer gets
most of the benefit well below either: in strict mode on a Mac, one
producer went from ~175 puts/s with single puts to ~1,600 with batches of 10,
~15,000 with 100 and ~105,000 with 1000.

## `list-jobs` — bounded by engine-loop time

A page is written in one step, with no body read: a table lookup and a line of
text a job. Finding where it starts is a binary search. A page of 1000 took
0.5 ms on an Apple laptop. With `reason=`, though, it looks at every buried job
from there until the page is full, so a reason that few jobs have costs a pass
over all of them: 8 ms with 200,000 buried. `kick-buried` with a reason makes
the same pass.

`list-reserved` has no limit, since a client takes a job it doesn't list as
gone. It's as long as what the connection has reserved.

## Recommended split: keep `reserve-batch` at 1 000, raise `delete-batch`

A worker that reserves in 1 K chunks and acks the whole accumulated window
in one `delete-batch` is a good fit for the protocol — it amortizes the
round-trip without forcing the server to hold a giant response in memory.
The costs of raising `delete-batch` are the two above: a larger worst-case
line a client can force, and a longer engine-loop stall per command.

## Before raising either limit

1. Confirm your max job size. `reserve-batch` stops at 16 MiB of bodies
   however many jobs it may take, so a higher count only helps small ones.
2. Benchmark on the target disk with persistence on: TOAST reads for
   `reserve-batch` and WAL appends for `delete-batch` both run in the
   engine.
