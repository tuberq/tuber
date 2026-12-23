# Performance

What a job costs tuber, what changes it, and how to measure it without fooling
yourself. The numbers are from December 2026, on one 4-vCPU AMD EPYC (Genoa)
KVM VM running Debian 12, with clients on the same machine over loopback,
64-byte bodies, `-b` and the default `--sync-interval` of 100 ms. Another
machine will give other numbers; what's bigger than what should hold.

## Where a job's time goes

A job here is a put, a reserve and a delete, each a command with its reply.
With one thread, below full load, the server used about 57 µs of CPU for one:

- **Most of it is the kernel's**, reading and writing sockets: about 46,000
  instructions a job, against 37,000 in tuber and tokio. On loopback, the
  server's writes also do the client's side of receiving, 10 to 20% of the
  server's CPU, which over a network is the other machine's.
- **The system calls are as few as they can be** for clients that wait for
  each reply: a read and a write for each command, and about one `epoll_wait`
  a job.
- **The engine is about 15% of the work.** It handles every command, one at a
  time, and holds the queue. The rest is the connections' reads, writes and
  parsing.

## Threads

`--threads` (default 1) is how many threads serve connections and run the
queue. Below full load one is best: with more, a job wakes a second thread to
take a share of the work, and the wake costs more than the share. With a
thread per core there was about one futex call and one context switch a job
more, and the same work took longer: one thread ran 12% fewer instructions a
job, but in 43% less CPU time. On a VM a wake goes through the hypervisor, so
this machine may show the cost at its worst.

| Load (Ruby clients) | CPU a job, thread per core → one | Jobs a second |
|---|---|---|
| 1 producer, 1 worker | 198 → 114 µs | 4,500 → 5,900 |
| 4 producers, 4 workers, server on 2 cores | 100 → 57 µs | 12,500 → 13,700 |
| The same, all sharing the 4 cores | 131 → 66 µs | 8,600 → 11,000 |
| 8 connections putting | 29 → 17 µs | the same |

Latency was the same or better too: with 1 producer and 1 worker, half the
puts were answered within 0.04 ms, against 0.10.

At full load, more threads take more. With the server on 2 cores and a Rust
client that can outrun it:

| Client | 1 thread | 2 threads |
|---|---|---|
| Waits for each reply: puts a second | 59,000–62,000 | 75,000–81,000 |
| Waits for each reply: reserves and deletes a second | 31,000–33,000 | 38,000–41,000 |
| Pipelines 16 commands: puts a second | 97,000–103,000 | 160,000–186,000 |
| Pipelines 16 commands: reserves and deletes a second | 46,000–49,000 | 86,000–95,000 |

So one thread takes about 20,000 jobs a second here, each put, reserved and
deleted, and a second adds a quarter to that for clients that wait for each
reply. `stats` says when it's time: [When to add a thread](statistics.md#threads).
The engine can't use more than one thread, so once it's busy most of the time,
another thread doesn't help.

## Taking more

- **Batches.** `put-batch`, `reserve-batch` and `delete-batch` carry many jobs
  in one command and one reply, so the socket work, most of the cost, is
  shared among them. [Batch limits](batch-limits.md).
- **Pipelining.** A client that sends its next command before the reply comes
  saves the wait, and the server reads several commands at once. Tuber still
  answers each one with its own write.
- **Threads**, as above, once one is busy most of the time.
- **Bodies.** With `-b`, one over 256 bytes is kept in TOAST, on disk: at
  1 KB, tuber's own work for a job was 7% more than at 64 bytes.

## Measuring

`benches/compare/run.sh` measures what's in the README's tables, beside
beanstalkd if you have one: [how to run it](../benches/compare/README.md).
`./bench.sh` runs `benches/throughput.rs`, which puts the server and its
clients in one process. To compare two versions of the server:

- **Count the server's instructions**, with `perf stat -e
  instructions:u,instructions:k` around the server for its whole life, and
  divide by the jobs. Run to run, they vary by about 1%; time varies more. A
  change that does more work has more of them. The same instructions in more
  cycles is about where things are in memory, and may be luck.
- **Interleave the runs**, the old version against the new in shuffled order,
  and the old against itself too: that difference is all noise.
- **Check the clients aren't the limit.** The Ruby scripts in
  tuber-pressure-testing are good for driving the protocol, but Ruby runs one
  thread at a time and waits for each reply, so they top out near 50,000 puts
  and 14,000 reserves and deletes a second. Below that, their jobs a second
  and latency are Ruby's. The server's CPU a job is still the server's.
- **Use the same `--threads`** for both versions: two threads cost about 75%
  more CPU a job than one below full load, which would swamp most changes.
- **Pin the server and the clients to different cores** (`taskset`), so they
  don't take each other's time.

## History

Tuber's own instructions for a job, put, reserved and deleted, measured as
above with a thread per core (2 here):

| Version | Instructions | |
|---|---|---|
| 0.16.0 | 46,300 | |
| 0.17.0 | 43,000 | |
| 0.25.0 | 46,200 | `longest-time-*` and the `time-*` histograms in `stats-tube` |
| 0.34.1 | 47,400 | |
| 0.35.0 | 38,500 | Ids hashed without SipHash, and the ready heap writes each move once |

Clients saw no difference from 0.17.0 to 0.34.1: the kernel's share is the
larger, and it didn't change.
