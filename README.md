# tuber

A simple, fast job queue server. One binary, zero dependencies. Running in production at [Booko.au](https://booko.au), where one server has processed more than 830 million jobs. Also used in [Splat](https://github.com/dkam/splat), a self-hosted exception and performance monitor.

Tuber is a re-write of Beanstalkd in Rust. It brings along priority queues, delayed jobs, job reservations, and named tubes — and adds unique jobs, concurrency control, job group pipelines, recurring schedules, batch operations, weighted queues, and offloaded job bodies.

[![tuber-tui](screenshots/tuber-tui-server.png)](https://github.com/tuberq/tuber-rs)
*[tuber-tui](https://github.com/tuberq/tuber-rs) — a terminal dashboard compatible with both Tuber and Beanstalkd.*

## Why Tuber?

Job queues today fall into two camps, and both make compromises.

**RAM-based queues** — Redis-backed Sidekiq (Ruby), BullMQ (Node), RQ (Python), Faktory, and Beanstalkd (which Tuber rewrites) — are fast, but every job lives in memory. Your queue depth is capped by host RAM, and a backlog of jobs with large payloads can push you into swap or OOM. (Celery is broker-agnostic but is most commonly deployed against Redis or RabbitMQ. BullMQ can also run on PostgreSQL since v6, which puts it in the second camp.) Redis adds a second problem: it's a general-purpose data store, not a queue, so priorities, delays, reservations, and timeouts are bolted on with complexity growing at every edge case.

**Disk-based queues** — Solid Queue and GoodJob (Ruby), pg-boss (Node), Procrastinate (Python), River (Go) — solve the capacity problem by piggybacking on your relational database, but the queue workload is a bad fit for MVCC storage engines. High-churn job tables generate dead tuples faster than autovacuum can reclaim them, indexes bloat, and dequeue queries (`FOR UPDATE SKIP LOCKED`) get slower as the backlog grows. You also inherit the operational weight of the database — connection pooling, tuning, vacuuming, backups — and either share capacity with your application or run a second instance.

**Tuber takes both.** Metadata stays in RAM for fast reserve/release/delete, backed by an optional write-ahead log for durability. **Larger job bodies live on disk, not in RAM** — they're offloaded using a TOAST-style scheme (inspired by PostgreSQL), so memory usage stays bounded regardless of payload size or queue depth. Small bodies (≤ 256 B, typical for UUIDs, IDs, short envelopes) ride along inside their WAL record — they're never copied to the body store, so they avoid TOAST overhead entirely. You get RAM-speed coordination with disk-scale capacity, in a single binary with no database to tune. Unlike beanstalkd — which keeps every job body resident in memory — tuber's RAM footprint is a function of job *count*, not job *size*.

Tuber is wire-compatible with [beanstalkd](https://github.com/beanstalkd/beanstalkd), so [dozens of client libraries](https://github.com/beanstalkd/beanstalkd/wiki/Client-Libraries) work out of the box across every major language. For Tuber's extended features (idempotency, job groups, concurrency keys, batches) from Ruby, use the [`tuber` gem](https://github.com/tuberq/tuber-ruby).

### Feature Comparison

| Feature | Tuber | Beanstalkd | Sidekiq + Redis | BullMQ | GoodJob | Solid Queue | RabbitMQ |
| --- | --- | --- | --- | --- | --- | --- | --- |
| **Unique / idempotent jobs** | Yes | — | Enterprise ¹ | Yes | Via concurrency limits | — ² | — ³ |
| **Concurrency control** | Yes (per-key) | — | Enterprise ¹ | Per-queue; per-key in Pro | Yes | Yes | — |
| **Fan-in batches** | Yes | — | Pro ¹ | Yes (flows) | Yes ⁴ | Yes (v1.7+) | — |
| **Multi-stage DAG pipelines** | Yes | — | Via batch callbacks (Pro) ¹ | Trees only (flows) ⁴ | Via batch callbacks ⁴ | Via batch callbacks (v1.7+) ⁴ | — |
| **Weighted queues** | Yes | — | Yes | — | — | — | — |
| **Per-job priority** | Yes (numeric) | Yes (numeric) | Queue-level ⁵ | Yes | Yes | Yes | Yes |
| **Delayed jobs** | Yes | Yes | Yes | Yes | Yes | Yes | TTL + dead-letter ¹³ |
| **Recurring (cron) jobs** | Yes (in the server) | — | Enterprise ¹ | Yes | Yes | Yes | — |
| **Bulk enqueue** | Yes (`put-batch`) | — | Yes (`push_bulk`) | Yes (`addBulk`) | Yes (`perform_all_later`) | Yes (`perform_all_later`) | Async publishes ¹⁸ |
| **Batch reserve / delete** | Yes | — | — | Pro (batches) | — | — | Prefetch |
| **Memory backpressure** | Yes ¹⁰ | — | Redis `maxmemory` ¹¹ | Redis `maxmemory` ¹¹; DB limits on PostgreSQL | DB limits | DB limits | Memory and disk alarms ¹² |
| **Processing time stats** | Histogram + p50/p95/p99 | — | Histogram ⁷ | Via OpenTelemetry ¹⁷ | Avg/min/max on the dashboard ⁸ | — | — |
| **Queue latency stats** | Histogram + p50/p95/p99 | — | Oldest only ⁹ | — | On the dashboard (v4.21+) ⁸ | Oldest only (v1.1+) ⁹ | — |
| **Persistence** | WAL; fsync every 100 ms, or before each reply | Optional binlog (`-b`), 50 ms fsync | Redis RDB/AOF | Redis RDB/AOF, or PostgreSQL | PostgreSQL | DB ⁶ | Durable queues |
| **Infrastructure** | None (single binary) | None (single binary) | Redis 7+, Valkey or Dragonfly | Redis, Valkey or Dragonfly; PostgreSQL since v6 | PostgreSQL | DB ⁶ | Erlang runtime |
| **High availability** | — (single node) | — (single node) | Via Redis Sentinel | Via Redis or PostgreSQL | Via PostgreSQL | Via the DB | Quorum queues (Raft) |
| **Automatic retries** | Lost jobs in the server; failed ones in the gem ¹⁴ | Client-side (Backburner) | Yes (25 over ~20 days) | Yes (opt-in `attempts`) | Via ActiveJob `retry_on` | Via ActiveJob `retry_on` | Delivery limit; delayed retry since 4.3 ¹⁵ |
| **Web dashboard** | — (tuber-tui is a terminal UI) | Third-party | Yes (built in) | Third-party: bull-board (free), or Taskforce.sh (paid) | Yes (built in) | Mission Control — Jobs | Management plugin |
| **Framework integration** | — | Rails `:backburner` ¹⁶ | ActiveJob (in the gem) | NestJS (`@nestjs/bullmq`) | ActiveJob | ActiveJob (Rails 8 default) | Spring AMQP, Celery; Rails `:sneakers` ¹⁶ |

<sub>¹ Sidekiq OSS has queue weights and basic job processing. Batches require [Pro](https://sidekiq.org/products/pro.html); a batch's success callback can start the next stage, so multi-stage workflows are built from nested batches. Unique jobs, concurrency controls and periodic jobs require [Enterprise](https://sidekiq.org/products/enterprise.html) (the third-party sidekiq-cron gem covers periodic jobs).</sub>
<sub>² Solid Queue has no unique jobs. Since v1.2, `limits_concurrency` with `on_conflict: :discard` drops a job while another with the same key is queued or running, but not once it has finished.</sub>
<sub>³ RabbitMQ has a community deduplication plugin, but no built-in uniqueness.</sub>
<sub>⁴ GoodJob batches fire a callback when all their jobs finish; a multi-stage pipeline re-opens the batch from that callback to enqueue the next stage. Solid Queue's batches (v1.7+) work the same way: a callback is a job, which can enqueue the next stage's batch. BullMQ flows are trees: a parent waits for all its children, but a job has at most one parent, so two stages can't share a dependency.</sub>
<sub>⁵ Sidekiq uses queue-level ordering (strict or weighted), not per-job numeric priority.</sub>
<sub>⁶ Solid Queue supports SQLite, PostgreSQL, or MySQL.</sub>
<sub>⁷ Sidekiq 7+ tracks execution time per job class in exponential histogram buckets. No percentiles without external APM.</sub>
<sub>⁸ GoodJob's Performance dashboard shows average, minimum and maximum execution time, and since v4.21 queue latency too. For percentiles, query its PostgreSQL tables with SQL.</sub>
<sub>⁹ Sidekiq's and Solid Queue's `Queue#latency` return the age of the oldest job only, not a distribution. SQS has a similar `ApproximateAgeOfOldestMessage`.</sub>
<sub>¹⁰ Tuber's `--max-jobs-size` rejects new `put` commands with `OUT_OF_MEMORY` when the budget is full, but workers can always reserve, release, bury, kick, and delete — the queue keeps draining even at capacity.</sub>
<sub>¹¹ Redis `maxmemory` with an eviction policy can drop data silently. With `noeviction`, writes fail but workers have no built-in handling — they stall on Redis errors.</sub>
<sub>¹² RabbitMQ's memory and disk alarms block every connection that publishes, across the cluster. A worker that publishes and acks on the same connection is blocked too and can't ack, so producers and consumers need separate connections. Tuber only refuses `put`, so a worker can always finish its jobs on the connection it has.</sub>
<sub>¹³ RabbitMQ's delayed-message plugin was deprecated and archived in 2026. The open-source route is a message TTL with a dead-letter exchange; native delays for quorum queues are due in RabbitMQ 4.4, not yet released.</sub>
<sub>¹⁴ Tuber's server puts back a job whose worker dies or takes too long, with a growing delay, and buries it the fifth time in a row ([Lost Jobs](#lost-jobs)). It doesn't see a job fail: the `tuber` gem's `process!` loop releases a job that raised one of its `retry_on` errors, up to `max_retries` times (default 3), after a fixed `release_delay` (default 1 s).</sub>
<sub>¹⁵ Quorum queues requeue a rejected message up to a delivery limit (20 by default since RabbitMQ 4.0). 4.3 added opt-in delayed retry, with a linear backoff.</sub>
<sub>¹⁶ Rails 8.1 still ships the `:backburner` and `:sneakers` adapters; both are deprecated on Rails main. Backburner 1.7 and Kicks (Sneakers' successor) ship their own.</sub>
<sub>¹⁷ BullMQ's own metrics are per-minute counts of completed and failed jobs. Since v5.69 its OpenTelemetry integration (`bullmq-otel`) also emits a job-duration histogram, which goes to your OpenTelemetry backend rather than anywhere BullMQ can query.</sub>
<sub>¹⁸ RabbitMQ has no bulk publish, but a publish gets no reply, so a client sends many without waiting. With publisher confirms on, the broker can confirm many messages at once, and the client can wait once per batch.</sub>

## Features

### Storage architecture

Tuber's defining design choice is splitting job storage between RAM and disk. Job *metadata* (state, priority, timing, tags) lives in RAM for fast reserve/release/delete. Large job *bodies* live on disk in an append-only body store, addressed by an opaque `BodyId` in the WAL. Small bodies (≤ 256 B) stay inline inside their WAL record — they're never written to the body store, so they skip the TOAST overhead and per-body fsync coordination entirely.

- **Per-job RAM cost is ~500 bytes for externalised bodies regardless of body size**, and more [with tags](#sizing---max-jobs-size). A 1 MB job uses the same RAM as a 10 KB job. In practice, 1058 active jobs with 1 MB bodies cost ~1 GiB on disk and ~520 KB in RAM — roughly 2000× more capacity at the same RAM budget vs. an in-memory queue. The queue scales by job *count*, not job *size*.
- **Cheap fsyncs for large-body workloads.** WAL records for externalised bodies carry metadata plus an 8-byte body reference, so the latency-critical WAL fsync flushes a constant ~100 bytes per record. fsync overhead stays flat as body size grows.
- **Optional persistence.** Pass `-b <dir>` to enable the WAL + body store. Without it, tuber runs fully in-memory and loses state on restart — fine for ephemeral workloads.
- **Replay-aware readiness.** When persistence is on, tuber binds the listener *only after* WAL replay completes. Connect-refused during replay, accepting once ready. Docker's `HEALTHCHECK` and external TCP probes get an accurate signal even on a multi-minute replay. See [Readiness & Health Checks](#readiness--health-checks).

### Job semantics

The beanstalkd primitives, intact:

- **Priority queues** — lower priority number = more urgent. Priority < 1024 is "urgent."
- **Delayed jobs** — submit now, become available after a delay.
- **Time-to-run (TTR)** — if a worker doesn't finish within TTR seconds, the job goes back to the queue. See [Lost Jobs](#lost-jobs).
- **Named tubes** — separate queues, default is `default`.
- **Bury & kick** — set aside problem jobs, kick them back to ready when fixed.
- **Peek** — inspect jobs without reserving them.
- **Pause** — temporarily stop a tube from serving jobs. With `-b`, a restart doesn't unpause it.

Plus tuber's extensions — see [Unique Jobs](#unique-jobs-idempotency), [Job Dependencies](#job-dependencies-fan-out--fan-in), [Concurrency Keys](#concurrency-keys), [Rate Keys](#rate-keys), [Recurring Schedules](#recurring-schedules), [Weighted Reserve](#weighted-reserve), [Sessions](#sessions), and [Batch Operations](#batch-operations).

### Lost Jobs

A job is **lost** when its TTR runs out, or its worker's connection closes (unless it's in a [session](#sessions)), before the worker deletes, releases or buries it. Tuber puts it back, as beanstalkd does. But a job that's lost every time is probably what hangs or crashes its workers, so it waits longer each time, and is then buried:

| Lost in a row | What happens to the job |
| --- | --- |
| Once | Ready at once |
| Twice | Delayed 30 s |
| 3 times | Delayed 1 min |
| 4 times | Delayed 2 min |
| 5 times | Buried |

Each delay varies by up to 20%, so jobs lost together come back apart. Kicking a job starts its count again, as does a worker releasing or burying it. With `-b` the count survives a restart, and the restart itself isn't a loss.

`--max-losses` sets when a job is buried and `--loss-delay` the first delay. Setting both to `0` does what beanstalkd does. Some jobs and workers need care:

- **Workers often killed during long jobs**, as on spot instances, can lose a good job five times. Raise `--max-losses`.
- **`reserve-batch` workers** start every job's TTR at once, so the last jobs in a batch time out if it takes too long. Send `touch-all` as you go.
- **Workers shutting down** lose any job they still hold. Release them first.
- **Jobs with an `idp:` tag** are [kicked by the next put of the key](#a-put-kicks-a-buried-job), a recurring schedule's fires too, and their count starts again. So one that crashes its workers goes on doing it, five at a time with the waits above in between, for as long as it's put. Delete it, or stop putting it, to end that.
- **Jobs with a `grp:` tag** hold others up while they're buried: jobs waiting on the group don't start. Kick or delete the buried one.
- **Workers that vanish while waiting for a job** are still sent one, which counts as a loss. Within about 2 minutes `--tcp-keepalive` closes their connections, sooner than a job can be lost five times. With it off or much longer, or with `--loss-delay 0`, five of them can bury a job.

To know when it happens, alert on the `tuber_job_loss_buries_total` metric. `stats-tube` has the count for each tube (`total-loss-buries`), and `stats-job` how many times in a row a job has been lost (`loss-streak`).

### Sessions

A worker's connection can close while the worker is still running: the network drops, a proxy in front restarts, or tuber itself does. Its jobs go back to the queue, and another worker can start one the first is still doing.

A worker that sends `session <id>` first, with a random ID of its own, keeps them. They stay reserved, with their [`con:` keys](#concurrency-keys), until their TTR runs out, and the worker reconnects with the same ID and carries on. With `-b` that works over a restart of tuber too, so upgrading it doesn't run jobs twice: a worker that finished its job while tuber was down reconnects and deletes it.

The cost is that tuber can't tell a killed worker from one that's reconnecting, so a killed one's jobs wait out their TTR rather than going back at once. A worker that stops by itself sends `quit`, and they go back then. A worker that sends no `session` gets what beanstalkd does, as `tuber work` and the Ruby gem up to 0.18.0 do. [The details](docs/protocol.md#session-idrn).

### Operations

Tuber has two independent budgets — RAM and disk — and both gate **only `put`**. Workers can always reserve, release, bury, kick, touch, and delete, even at capacity. The queue keeps draining when it's full; producers get an explicit `OUT_OF_*` rather than a silent crash, and there's no consumer-blocking deadlock of the kind RabbitMQ's memory alarm can produce.

- **Memory budget** — `--max-jobs-size` caps in-memory job footprint (metadata + idempotency tombstones with persistence on; full job bytes without). Defaults to 1 GiB, so backpressure is on out of the box; pass `0` to opt out. PUT returns `OUT_OF_MEMORY` when exhausted — explicit backpressure instead of a silent OOM kill. Workers can always reserve, release, bury, kick, and delete; state transitions never fail due to the budget. A start that finds more than the cap on disk serves it, and refuses puts until there's room. In a container with a memory limit, puts are refused near that too, [whatever has taken the memory](#in-a-container).
- **Storage budget** — `--max-storage-bytes` (mandatory with `-b`) caps WAL + body-store disk usage. PUT returns `OUT_OF_STORAGE` once exceeded; state changes always succeed because tuber reserves one WAL segment's headroom for delete/release/bury/kick records. No silent disk-fill outages.
- **Per-tube statistics** — histograms and percentiles of waits, run times and put-to-done times, bury rate. See [Statistics](#statistics) below.
- **Prometheus metrics** — `/metrics` endpoint with gauges for queue depth, memory/storage budgets, and per-tube counters.
- **Drain mode** — `drain` (or `SIGUSR1`) rejects new puts with `DRAINING` while letting workers finish in-flight jobs. `undrain` resumes.
- **Check before switching versions** — `tuber check` runs a binary's startup on a copy of a WAL directory and reports whether it opens, what it would cut or set aside, and the jobs that come back, so an upgrade, or a rollback, is tried before production starts on it. See [Check](#check).
- **Read a WAL segment** — `tuber wal dump` prints each record of a segment, going on past damage, so the jobs and deletes a start lost when it cut a segment can be found in the `.corrupt` copy it kept, with the bodies of the lost jobs. See [WAL dump](#wal-dump).

### Readiness & Health Checks

When persistence is on (`-b`), tuber binds the beanstalk TCP listener **only after WAL replay completes**. The port being reachable is the readiness signal — connect-refused during replay, accepting once ready. This makes false-healthy windows during a slow restart impossible, which matters when a 20 GB+ WAL can take minutes to replay.

With `--metrics-port`, `GET /status` on that port says more. It answers from the moment tuber starts:

| Code | `state` | What to do |
|---|---|---|
| **200** | `primary` | Send clients here |
| **503**: not serving, but nothing's wrong | `starting` | Wait. Restarting would begin the load again |
| | `draining` | Nothing, if you asked for it (`drain`, or `SIGUSR1`). `undrain` ends it |
| | `stopping` | Wait for it to exit |
| **500**: broken | `stuck` | Restart, if it stays stuck. The process is up, but its engine hasn't answered for a second |

A load balancer needs only the code. A monitor can match the state, as the body is JSON:

```json
{"state":"primary","generation":0,"percent_full":21.1,"memory_percent":21.1,"storage_percent":8.5,"refused_15m":0}
{"state":"starting","step":"reading WAL","percent":42}
```

A queue that's full (`OUT_OF_MEMORY`, `OUT_OF_STORAGE`) is still `primary`: its workers are what will empty it, and a restart wouldn't help. So have a monitor watch these fields too. Every state but `starting`, `stopping` and `stuck` has them:

| Field | What it is | Alert when |
|---|---|---|
| `percent_full` | How full tuber is. At 100, it refuses jobs | It's over 80, say, or at this rate will soon be 100 |
| `memory_percent`, `storage_percent` | The same, for `--max-jobs-size` and `--max-storage-bytes`. `percent_full` is the higher. One with no limit is left out. [In a container](#in-a-container) with a memory limit, `memory_percent` goes by that if it's closer | |
| `refused_15m` | Jobs refused in the last 15 minutes for being full. Clients that didn't try again have lost them | It's over 0 |
| `generation` | The WAL's generation, which promoting a standby raises ([replication](ee/docs/replication.md), experimental). Left out without `-b`. Also `binlog-generation` in `stats`, `tuber_binlog_generation` in `/metrics` | Two servers both answer `primary` |

`percent_full` is about tuber's own limits, so a disk that fills with other things can still fail the WAL first. Watch the disk too.

`GET /live` answers the question a supervisor asks, whether to restart it: 500 if it's `stuck`, and 200 otherwise. Its body is `/status`'s. [`tuber status`](#status) prints the same from a shell, and exits 0 if all's well.

- **Docker:** the published image has a `HEALTHCHECK`. With `TUBER_METRICS_PORT` set, it runs `tuber status`, and `docker inspect` shows what that said. Without, it runs `tuber stats` against `127.0.0.1:$TUBER_PORT` (default `11300`). It can't see flags, so set these with the variables, not `--metrics-port` and `-p`, and likewise a Unix socket with `TUBER_LISTEN`, not `-l`. The check fails during replay and passes once tuber serves. Docker reports `starting` → `unhealthy` → `healthy` across a slow restart.
- **Kubernetes:** `/status` for readiness, so clients aren't sent to a tuber that can't serve them, and `/live` for liveness. With `/status` for both, a long replay would be killed and begun again.

  ```yaml
  readinessProbe:
    httpGet: { path: /status, port: 9100 }
    timeoutSeconds: 3
  livenessProbe:
    httpGet: { path: /live, port: 9100 }
    timeoutSeconds: 3
  ```
- **External monitors and load balancers (Uptime Kuma, HAProxy, etc.):** check `/status` for a `200`, with `GET` or `HEAD`. Without `--metrics-port`, probe the beanstalk port (default `11300`) with a TCP connect, which can't tell a loading tuber from a dead one, or a working one from a stuck one. Don't probe the metrics port with only a TCP connect: it's open while tuber loads.
- **What you'll see in the logs during replay:**

  ```text
  TOAST: scanning body store at "/var/lib/tuber/binlog/toast"
  TOAST scan: segment 87/320, 5.43 GiB / 19.84 GiB (27%), 412384 bodies indexed
  …
  WAL: replaying 1247 segments / 12.18 GiB from "/var/lib/tuber/binlog" (not yet accepting connections)
  WAL replay: segment 412/1247, 4.01 GiB / 12.18 GiB (32%), 891204 jobs so far
  …
  WAL: replayed 2480915 jobs and 1289 idempotency tombstones from "/var/lib/tuber/binlog"
  tuber vX.Y.Z [splat-booko] listening on 0.0.0.0:11300 …
  ```

  Progress lines are time-throttled to one every ~5 s, so they don't drown the log on small WALs.

### Statistics

Most job queue systems treat performance monitoring as the application's problem. Tuber tracks it at the broker, per tube, with no external tooling required:

- **Wait to start** (`time-ready`) — mean, p50, p95, p99, and how many jobs started within 1 s, 5 s, 30 s and so on.
- **Would more workers help?** (`time-short-of-workers`) — how long there's been a job that could start and no worker free to take it. If jobs are waiting and this is growing, you need more workers. If it isn't, a `con:` or `rate:` key or a pause is holding them back, and more workers would change nothing.
- **Run time** (`time-reserved`) — the same, for how long workers hold jobs, failures included. If a tube's jobs are of two or three kinds, such as quick ones with nothing to do and slow ones with real work, `time-reserved-groups` in `stats-tube` finds them: `{0.035: 0.689, 5.82: 0.311}`.
- **Put to done** (`time-total`) — the same, for the whole of a job's life, delays and retries included.
- **Right now** — `longest-time-ready`, how long the longest-waiting job has been waiting, and `longest-time-reserved`, how long the longest-running one has been running.
- **Bury rate** — fraction of reserves that ended in a bury, for quick failure monitoring.

They're all in `stats-tube`, and most are in the Prometheus `/metrics` endpoint too. The [Statistics Reference](docs/statistics.md) starts with the few to watch and has every field. [Performance](docs/performance.md) has what a job costs the server, and what changes it. [Connection & file-descriptor lifecycle](docs/connection-lifecycle.md) covers the `fd-*` ones and what to alert on.

### Weighted Reserve

By default, `reserve` picks the highest-priority job across all watched tubes. Two weighted modes let you distribute work across tubes:

**`weighted`** — a tube is chosen randomly in proportion to its weight, then the highest-priority job from that tube is returned:

```text
watch email
watch notifications 2
watch another-tube 6
reserve-mode weighted
reserve
```

Tubes default to weight 1. Here, `another-tube` is selected 3x as often as `notifications` and 6x as often as `email`.

**`weighted-fair`** — like `weighted`, but adjusts for processing time so that **worker-time** (not job count) is allocated proportional to weights. Each tube's effective weight is `weight / time-reserved-ewma`, a moving average of how long workers hold its jobs, whether those succeed or not:

```text
reserve-mode weighted-fair
```

This prevents slow tubes from starving fast ones. For example, if `alerter` jobs take 0.1s and `fetcher` jobs take 10s, standard `weighted` with equal weights would lock workers on `fetcher` 99% of the time. With `weighted-fair`, selection compensates for the processing time difference so both tubes get an equal share of worker capacity. Tubes with no processing history yet fall back to raw weights.

### Unique Jobs (Idempotency)

Prevent duplicate jobs with an `idp:` key on `put`. If a job with the same key already exists in the tube, the original job ID is returned along with the existing job's state:

```text
put 100 0 30 5 idp:my-key
<body>
→ INSERTED 1

put 100 0 30 5 idp:my-key
<body>
→ INSERTED 1 READY       (dedup hit — job is ready)
```

#### Priority Ratchet

If a duplicate `put` arrives with a more urgent priority (lower number) than the existing job, the job's priority ratchets down and the new value is included in the response:

```text
put 100 0 30 5 idp:my-key
<body>
→ INSERTED 1

put 50 0 30 5 idp:my-key
<body>
→ INSERTED 1 READY 50    (dedup hit — priority ratcheted to 50)

put 200 0 30 5 idp:my-key
<body>
→ INSERTED 1 READY       (dedup hit — ratchet holds, no change)
```

The priority ratchets down (more urgent), never up — this prevents flapping when multiple producers disagree. The ratchet applies regardless of job state (ready, reserved, delayed, or buried); for a reserved or delayed job, the new priority takes effect on the next state transition.

The response state tells you exactly what happened to the original job:

| Response | Meaning |
|---|---|
| `INSERTED <id>` | Fresh insert, new job created |
| `INSERTED <id> READY` | Dedup hit — original job is waiting to be reserved |
| `INSERTED <id> READY <pri>` | Dedup hit — priority ratcheted to `<pri>` |
| `INSERTED <id> RESERVED` | Dedup hit — original job is being processed |
| `INSERTED <id> RESERVED <pri>` | Dedup hit — priority ratcheted (applies on release) |
| `INSERTED <id> DELAYED` | Dedup hit — original job is delayed |
| `INSERTED <id> DELAYED <pri>` | Dedup hit — priority ratcheted (applies when ready) |
| `INSERTED <id> KICKED` | Dedup hit — original job was buried, and this put kicked it (see below) |
| `INSERTED <id> KICKED <pri>` | Dedup hit — kicked, and priority ratcheted to `<pri>` |
| `INSERTED <id> DELETED` | Dedup hit during TTL cooldown (see below) |

The state suffix only appears on dedup hits — a `put` without `idp:` always returns plain `INSERTED <id>`, keeping the response fully backwards-compatible with standard beanstalkd clients.

The key is scoped to the tube and cleared when the job is deleted, so the same key can be reused afterwards.

#### A Put Kicks a Buried Job

A buried job keeps its key. If a duplicate only said so, one failure would stop that work for good: every later `put` would be dropped until someone kicked the job. So asking for the work again tries it again:

```text
put 0 0 30 5 idp:poll
<body>
→ INSERTED 1

(reserve → job 1 fails → bury)

put 0 0 30 5 idp:poll
<body>
→ INSERTED 1 KICKED      (job 1 is ready again)
```

It's what `kick-job` does, and there is still only the one job, so work that fails every time doesn't pile up. It's tried once for each `put` that finds it buried.

- **The job's own body runs, not the new put's**, as for any duplicate, and its own TTR and tags apply (the put's `grp:` is [added to them](#a-duplicate-joins-its-group)). If the body was what was wrong, delete the job before putting the fixed one.
- **The put's delay counts**, as nothing else says when to run the job: `put 0 60 ...` kicks it to run in 60 seconds. (Any other duplicate's delay is ignored.)
- **A job whose body tuber can't read** (`bury-reason` is `unreadable-body`) takes the new put's, since there's nothing else to run it with. It's the same job otherwise, with its ID, groups, TTR and tags. This is the one put of a buried job's key that can be refused for its body, with `OUT_OF_STORAGE` for one: then the job is as it was.

Older tubers answer `INSERTED <id> BURIED`, leave the job buried and queue nothing: up to 0.31.0 for any buried job, and up to 0.33.0 for one whose body can't be read.

#### A Duplicate Joins Its Group

Two groups of jobs can need the same work. Say two lists share a book, and each wants its total worked out once its books' prices are in ([job groups](#job-groups-fan-out--fan-in)):

```text
put 0 0 30 5 idp:book-9 grp:list-a
<body>
→ INSERTED 1

put 0 0 30 5 idp:book-9 grp:list-b
<body>
→ INSERTED 1 READY       (one job, now in both groups)

put 0 0 30 5 aft:list-b
<body>
→ INSERTED 2             (held until job 1 is deleted)
```

There is still only one job for the book, and both lists wait for it. The same goes for a job that's delayed, reserved or buried. During a cooldown (below) the work is done, so there's nothing to join.

If the job can't be added to the group, the put is refused and changes nothing. That's `BAD_FORMAT CYCLE` if the groups would wait on each other, and `OUT_OF_MEMORY` once a job is in 1,000 groups. [All the cases](docs/protocol.md#a-duplicates-group).

Up to 0.32.0 the duplicate's group was dropped, with the same reply, and list-b's job could run before the price was in.

#### Cooldown TTL

By default, the idempotency key is removed as soon as the job is deleted. Add a TTL with `idp:key:N` to keep deduplicating for N seconds after deletion:

```text
put 0 0 30 5 idp:report:300
<body>
→ INSERTED 1

(reserve → delete job 1)

put 0 0 30 5 idp:report:300
<body>
→ INSERTED 1 DELETED     (still deduped — within 300s cooldown)
```

After the cooldown expires, the key is freed and a new job will be created. `idp:key` (no TTL) keeps the original behaviour — key removed immediately on delete.

Deleting a buried job, or clearing it with `flush-buried`, starts no cooldown. A buried job failed, and deleting it gives up on it rather than finishing it, so a `put` that sends it again queues a new job. A buried job that is kicked and then deleted after running starts one as usual.

#### Until a Worker Reserves the Job

A key is held while its job runs, so a `put` then adds nothing. That's right for "don't do this twice", but not for "make sure this runs after the latest change", as the running job may have read its data before the change. With `idp:key:until-reserved` the key is held only while the job waits for a worker:

```text
put 0 0 30 5 idp:product-7:until-reserved
<body>
→ INSERTED 1

(reserve → job 1 starts)

put 0 0 30 5 idp:product-7:until-reserved
<body>
→ INSERTED 2             (product 7 changed while job 1 ran)

put 0 0 30 5 idp:product-7:until-reserved
<body>
→ INSERTED 2 READY       (dedup hit — job 2 hasn't started, so it will see this change too)
```

However many changes come while job 1 runs, there's one job 2.

- **The two can run at once,** and job 1 could finish last and save the older answer. If that matters, run them one at a time with a `con:` key: `idp:product-7:until-reserved con:product-7`.
- **A job that comes back takes its key back,** whether it was released, lost or buried, so a `put` finds it as before. If job 2 was queued meanwhile, both run. The key is then held until neither is waiting, so jobs that are released again and again don't pile up.
- **There's no cooldown,** which would drop the late changes this is for.
- **Each job's own tag says how long it holds the key.** While a job put with plain `idp:key` runs, a `put` with `until-reserved` is still a duplicate of it.

Tuber 0.32.0 and older answer `BAD_FORMAT` and put nothing.

### Job Groups (Fan-out / Fan-in)

Group related jobs together with `grp:` and chain dependent work with `aft:`. After-jobs are held until every job in the group they depend on has been deleted:

```text
put 0 0 30 11 grp:import
import-row-1
put 0 0 30 11 grp:import
import-row-2
put 0 0 60 14 aft:import
send-summary
```

The `send-summary` job stays held until both `import` group jobs are deleted. Buried jobs block group completion — kick them to let the group finish. Kicking can't hurry an `aft:` job itself: while its group holds it, `kick` passes over it and `kick-job` returns `NOT_FOUND`, as `reserve-job` does. If an `aft:` job isn't running and you're not sure why, use `stats-group <name>` to check whether the group still has pending or buried members.

An `aft:` job looks at its group once: when it's put, or when its delay is up if it has one. If the group has no pending or buried jobs then, the job is released straight away, so put the group's jobs first (or give the `aft:` job a delay long enough to put them). Otherwise it's held until the group completes. Once released, it stays released: jobs that join the group later, say when the name is reused for the next batch, don't hold it again, and neither does a restart.

Chain stages together by combining `aft:` and `grp:` on the same job — the job waits on one group while belonging to another:

```text
put 0 0 30 5 grp:extract
row-1
put 0 0 30 5 grp:extract
row-2
put 0 0 30 5 aft:extract grp:transform
transform
put 0 0 30 5 aft:transform
load
```

Here `transform` waits for the `extract` group to finish and is itself a member of the `transform` group. `load` waits for `transform` to complete — giving you a simple DAG pipeline.

Use `stats-group <name>` to inspect group state — useful for debugging why `aft:` jobs aren't running:

```text
stats-group import
→ OK <bytes>
---
name: "import"
ready: 1
reserved: 0
delayed: 0
buried: 1
buried-jobs: [42]
waiting-jobs: 1
```

A buried job blocks group completion, and `buried-jobs` names it, whichever tube it's in. `stats-job 42` says why it was buried, and `kick-job 42` lets the group finish. If you don't know which group to look at, `list-groups` lists the unfinished ones, and `current-groups-stuck` in `stats` counts those a buried job holds up, so alert on that.

- **Group names are global** — jobs in the same group can span multiple tubes.
- **A job can be in several groups** if puts with its `idp:` key name them ([above](#a-duplicate-joins-its-group)). One put can name only one.
- **Cycles are refused** — a job with `grp:x aft:y` keeps x from completing until y does, so if y already waits on x, directly or through other groups, neither ever could. The put that would close such a cycle gets `BAD_FORMAT CYCLE`, and nothing is stored. The check follows the waits through any number of groups, so a cycle is found however long it is. It searches from both ends at once, forward from y and back from x, taking the side with less to look at each step, so building a chain or a fan-in costs a step or two however large the graph. A job naming the same group in both tags gets it too. An `aft:` job counts from its put until it's released, kicked, reserved or deleted; one with a delay counts from the start, since it's held if its group is incomplete when it comes due.

### Concurrency Keys

Limit parallel processing of related jobs. When a job with a `con:` key is reserved, other ready jobs sharing the same key are hidden from `reserve` until the reservation ends (via delete, release, bury, TTR timeout, or disconnect):

```text
put 0 0 30 7 con:user-42
payload1
put 0 0 30 7 con:user-42
payload2
```

Only one `con:user-42` job can be reserved at a time, ensuring serial processing per key.

Set a higher limit with `con:key:N` to allow N concurrent reservations:

```text
put 0 0 30 7 con:api:3
payload1
put 0 0 30 7 con:api:3
payload2
```

Up to 3 `con:api` jobs can be reserved simultaneously. `con:key` (no `:N`) defaults to a limit of 1.

If jobs sharing a key declare different limits, the strictest wins: the key's limit is the smallest declared by any of its ready or reserved jobs. So a job that asked for one at a time never runs beside another, and after a deploy raises a key's limit, it takes effect once the jobs declaring the old one are done. A delayed job tightens the limit once it's due, an `aft:` job once its group completes, and a buried one once it's kicked.

#### Settings on the key

`con-set` gives a key a limit, overriding every job's `:N` at once, up or down:

```text
con-set shopify limit=4
CON_SET limit=4 interval=0
```

The jobs then name only the key (`con:shopify`). `limit=0` pauses the key. `stats-con <key>` and `list-cons` show the settings, and `reserve-meta` reports them on each job. With `-b` a limit is kept over a restart. `con-set` can also give the key an interval, but that's deprecated: use a [`rate:` key](#rate-keys). See [`docs/protocol.md`](docs/protocol.md#concurrency-key-commands).

**A key is shared across tubes, so give it one limit everywhere.** A single plain `con:k` job, put from any tube or app, holds every `con:k` job to one at a time for as long as it's ready or reserved, including while its tube is paused.

Burying or releasing-with-delay a job frees its concurrency slot immediately — the slot is only held while the job is reserved. Delayed jobs don't occupy a slot until they become ready and are reserved. Use `stats-job <id>` to check a job's current state if reserves are unexpectedly blocked.

### Rate Keys

`con:` is how many run at once; `rate:` is how often they start. Once `rate-set` gives a key an interval, its jobs start at least that many milliseconds apart, across every tube and worker. For a site that allows 2 requests a second:

```text
rate-set shopify interval=500
RATE_SET interval=500
put 0 0 30 7 rate:shopify
payload
```

A job can have both, so two kinds of job that each work on an order can be kept from running on one order at once, `con:order-9`, and all of them paced by `rate:shopify`.

While the key waits out its interval, `reserve` hands out other jobs, and a parked reserve starts the moment the interval ends. Until it has an interval, a key holds nothing back. `if-interval=<ms>` makes `rate-set` a compare-and-set, so a worker that sees a 429 can back off without ten workers each doubling the interval. `stats-rate <key>` and `list-rates` show the intervals, and `reserve-meta` reports them on each job. With `-b` an interval is kept over a restart. See [`docs/protocol.md`](docs/protocol.md#rate-key-commands).

### Recurring Schedules

Tuber can put jobs on a timer itself, so an app doesn't need a scheduler process (whenever, rufus-scheduler, sidekiq-cron, a `bin/scheduler` container) beside its web and worker processes. At boot, each app process sends its whole schedule under a name of its choosing — the *owner* — and tuber replaces that owner's entries with it:

```text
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

`schedule-put` is framed like `put`: the body is what every fire puts into the tube, with the same tags. The spec at the end is 5-field cron with an optional IANA zone, `@daily`-style macros, or `every 10m` (anchored to the epoch, so it fires at :00, :10, :20).

- **Every replica can sync.** Entries are identified by owner and name, so a second process sending the same set changes nothing (`SYNCED 0 0 0 2`) and tuber fires each tick once. No single-replica rule, no leader election.
- **The schedule follows the app's releases.** An edited entry is updated in place, and one missing from the set is removed. A bad entry (`BAD_SCHEDULE` for an unknown zone, say) aborts the whole sync and leaves the old schedule running.
- **A fire is a put.** It goes through the same path as a client's `put`, so `idp:` skips a fire while the last one's job is still live, and `con:` serialises them.
- **DST is handled.** An entry at a fixed time fires once a day: on spring-forward day a time the clock skips runs late by the skip, and on fall-back day a repeated time runs on its first pass. `*/15`-style entries follow the clock.
- **Downtime costs at most one run.** A run of ticks missed while tuber was down fires once on restart, not as a burst; `catchup:<seconds>` bounds how stale that can be, and `catchup:0` skips it. A crash just as an entry fires loses that tick rather than firing it twice. A tick whose put was refused (`OUT_OF_MEMORY`, say) counts as missed too, so a restart before the next tick can fire it late.
- **It's visible.** `stats-schedule <owner> <name>` shows the next three fires in the entry's own zone and the last fire's reply. `buried-streak` and `tuber_schedule_fires_total{result="deduped_buried"}` catch an entry whose job keeps failing: each fire finds the last one's job buried, and [kicks it](#a-put-kicks-a-buried-job).

With `-b`, schedules persist in the WAL. To move an app's cron jobs into tuber, start with [docs/scheduling.md](docs/scheduling.md); the commands are in [docs/protocol.md](docs/protocol.md#schedule-commands), and the design and its reasoning in [docs/scheduler.md](docs/scheduler.md).

### Batch Operations

Reduce round trips when working with many jobs at once.

#### put-batch

Put up to 1000 jobs with one command. After the
`put-batch <count> <bytes>` line comes a frame of `<bytes>`: each job's `put`
line without the verb, then its body.

```text
put-batch 3 53
0 0 60 5
hello
0 0 60 5
world
0 0 60 7
goodbye
→ INSERTED_BATCH 3
→ INSERTED 1
→ INSERTED 2
→ INSERTED 3
```

Job lines take the same tags as `put` (`idp:`, `grp:`, `aft:`, `con:`, `rate:`,
`tube:`), and the jobs go in as if sent one after another: an `idp:` key a later
job repeats dedups against the earlier one. Each goes into the `use` tube, or the
one its `tube:` names, so one batch can go into several.

`INSERTED_BATCH <n>` is followed by one line per job tried, each the reply
`put` would give that job. The first job refused (`OUT_OF_MEMORY`, say) stops
the batch and is the last line: `INSERTED_BATCH 2` for three jobs means the
second was refused and the third wasn't tried. So what got in is always the
batch's first jobs, and resending the rest keeps them in order. A malformed
frame is refused whole and nothing is put.

A batch is one round trip, and with `--sync-interval 0` one fsync, which is
where it helps most: a producer that waits for each `put` is limited to one
fsync per job. On a Mac that was ~175 puts/s; batches of 1000 did ~105,000
(see [Performance](#performance)).

beanstalkd doesn't have this command, and would read the frame as commands,
so check `stats` for `max-put-batch` before using it. `max-put-batch-bytes`
is the frame limit: 16 MiB, or one job of `--max-job-size` if that's larger.
Two clients check for you:

- `tuber put` sends the lines it reads from stdin in batches.
- The Ruby [`tuber` gem](https://github.com/tuberq/tuber-ruby) (0.11+) has
  `Tube#put_batch`, which takes `[body, options]` pairs, splits a long list to
  fit the server's limits, and falls back to one `put` per job on a server
  without `put-batch`.

See [docs/protocol.md](docs/protocol.md#put-batch-count-bytesrnframe) for the
rest.

#### reserve-batch

Reserve up to N jobs in a single call (1–1000). Returns immediately with whatever is available — if fewer jobs are ready than requested, you get fewer:

```text
reserve-batch 5
→ RESERVED_BATCH 3
→ RESERVED 1 5
→ hello
→ RESERVED 2 5
→ world
→ RESERVED 3 7
→ goodbye
```

The response starts with `RESERVED_BATCH <count>`, followed by standard `RESERVED <id> <bytes>\r\n<body>\r\n` entries for each job. If no jobs are available, `RESERVED_BATCH 0` is returned.

To wait rather than poll, add a timeout in seconds: `reserve-batch 5 30` waits while nothing is ready, replies as soon as a job arrives with whatever is ready by then, and replies `RESERVED_BATCH 0` after 30 seconds. While it waits it can be answered `DEADLINE_SOON`, as `reserve-with-timeout` can. Every job's TTR starts when the batch is reserved, so send `touch-all` while working through one.

#### delete-batch

Delete multiple jobs in a single call (1–1000 IDs, space-separated):

```text
delete-batch 1 2 3 99
→ DELETED_BATCH 3 1
```

Returns `DELETED_BATCH <deleted_count> <not_found_count>` — here 3 jobs were deleted and 1 was not found.

## Installation

### Cargo

```bash
cargo install --git https://github.com/tuberq/tuber
```

Pre-built binaries for Linux and macOS are available on the [releases page](https://github.com/tuberq/tuber/releases).

### Docker

```bash
docker run ghcr.io/tuberq/tuber server -l 0.0.0.0 -p 11300
```

### Building from source

```bash
cargo build --release
```

The binary will be at `target/release/tuber`.

## Using Tuber from the Shell

`tuber put` and `tuber work` make tuber usable as a distributed shell task runner — no client library required. Queue commands as strings, workers execute them as shell commands. Handy for cron-like workloads, batch jobs, ad-hoc pipelines, and driving tuber during development or debugging.

For application integration, use a [beanstalkd client library](https://github.com/beanstalkd/beanstalkd/wiki/Client-Libraries) in your language of choice — tuber speaks the beanstalkd wire protocol.

> Flags used below (`-t`, `-g`, `-i`, `-c`, `--aft`, `-j`, etc.) are summarised in the [CLI Reference](#cli-reference).

### Basics

```bash
# Start the server
tuber server

# Put a job
tuber put "echo hello world"

# Put jobs from stdin (one per line)
echo -e "job1\njob2\njob3" | tuber put

# Process jobs (reserves and runs each job body as a shell command)
tuber work

# List tubes
tuber tubes

# Check stats
tuber stats
```

### Background jobs across tubes

Organise different kinds of work into separate tubes and run workers per tube.

```bash
tuber put -t emails "send-welcome user@example.com"
tuber put -t thumbnails "resize /uploads/photo.jpg 200x200"

# Workers process jobs in the background
tuber work -t emails -j 4 &
tuber work -t thumbnails -j 2 &
```

### Task pipelines

Chain stages together with job groups. Import rows in parallel, then fire a follow-up when they're all done.

```bash
tuber put -g import "./import.sh row1"
tuber put -g import "./import.sh row2"
tuber put -g import "./import.sh row3"
tuber put --aft import "./send-summary.sh"
```

### Distributed cron

Running the same cron on multiple hosts? Idempotency keys prevent duplicate work — whichever host enqueues first wins, the rest dedup.

```bash
# Safe to call from multiple cron hosts — only one job created
# Cooldown is 24h, so duplicates stay deduped across clock skew between hosts.
tuber put -i "nightly-report:86400" "./generate-report.sh"
```

If the original job is buried, the next put [kicks it](#a-put-kicks-a-buried-job). `tuber put` warns on stderr when that happens (so cron mails it), and `tuber_tube_deduped_total{state="buried"}` counts it.

If the crontab only exists to put jobs, tuber can run the schedule itself — see [Recurring Schedules](#recurring-schedules).

### Rate-limited processing

Use concurrency keys to ensure only one job per key is processed at a time. Different keys run in parallel.

```bash
# One deploy per host at a time, but different hosts in parallel
tuber put -c "web1" "./deploy.sh web1"
tuber put -c "web1" "./deploy.sh web1"   # queued until first finishes
tuber put -c "web2" "./deploy.sh web2"   # runs in parallel — different key
```

### One-off mixed work

```bash
tuber server &
tuber work -j 4 &

tuber put "curl -s https://example.com/api/webhook -d '{\"event\": \"done\"}'"
tuber put -i "transcode-42" "ffmpeg -i /data/video-42.raw -c:v libx264 /data/video-42.mp4"
```

## CLI Reference

### Server

```bash
tuber server [OPTIONS]
```

| Option | Env var | Default | Description |
|---|---|---|---|
| `-l`, `--listen` | `TUBER_LISTEN` | `0.0.0.0` | Listen address, or `unix:<path>` to listen on a [Unix socket](#unix-sockets) instead of a TCP port |
| `-p`, `--port` | `TUBER_PORT` | `11300` | Listen port (unused with a Unix socket) |
| `-b`, `--binlog-dir` | `TUBER_BINLOG_DIR` | — | WAL + body-store directory (enables persistence) |
| `-s`, `--max-storage-bytes` | `TUBER_MAX_STORAGE_BYTES` | — | Combined cap on WAL + body-store disk usage. **Mandatory** when `-b` is set. PUT returns `OUT_OF_STORAGE` when the projected footprint would exceed this; state changes (reserve/release/bury/kick/delete) always succeed. Accepts suffixes: `k`, `m`, `g`, `t` (e.g. `100g`). |
| `-i`, `--sync-interval` | `TUBER_SYNC_INTERVAL` | `100ms` | How often the WAL and body store fsync to disk. Lower = less data loss on crash, more I/O. `0` is strict mode: no reply goes out until what it reports is on disk. Accepts `ms`, `s`, `m`, `h`. See [Durability & fsync](#durability--fsync). |
| `--wal-skip-corrupt` | `TUBER_WAL_SKIP_CORRUPT` | off | Start even when an older WAL or TOAST segment is damaged or a WAL segment can't be read, using what remains and keeping the segment as `<segment>.corrupt`, and the TOAST bodies of the jobs past the damage as `<segment>.corrupt.bodies`. Once those are written the damage is cut away, so a later start doesn't need this again; if they can't be written (a full disk, say), the server still refuses, leaving the segment whole. Without this the server refuses to start, since replaying past a lost delete brings its job back. See [WAL format: corruption handling](docs/wal-format.md#corruption-handling). |
| `--migrate-wal` | `TUBER_MIGRATE_WAL` | off | Opt in to upgrading a WAL written by an older tuber on startup. Without it the server refuses to start on one, since older versions can't read the files this one writes. Needed once: later starts find a current segment and don't ask again. |
| `-z`, `--max-job-size` | `TUBER_MAX_JOB_SIZE` | `1m` | Max size of a single job body. **Bodies pass through RAM in full on both `put` and `reserve`** — see [Sizing `--max-job-size`](#sizing---max-job-size) before raising it. Accepts suffixes: `k`, `m`, `g`, `t` (e.g. `64k`). |
| `--max-jobs-size` | `TUBER_MAX_JOBS_SIZE` | `1g` | Max total in-memory footprint of jobs. With persistence enabled, bodies over 256 bytes live on disk and don't count — this caps smaller bodies, job *metadata* (~400 bytes a job, [more with tags](#sizing---max-jobs-size)) and `idp:` cooldowns, so 1 GiB is 0.8 to 2.7 million jobs. Without persistence, all bodies are in RAM and counted. PUT returns `OUT_OF_MEMORY` when exceeded; reserve/release/bury/kick/delete always succeed. A start that finds more than this on disk serves it, and refuses puts until there's room. Pass `0` for unlimited; a container's memory limit [still counts](#in-a-container). Accepts suffixes: `k`, `m`, `g`, `t` (e.g. `2g`, `500M`). |
| `--threads` | `TUBER_THREADS` | `1` | Threads that serve connections and run the queue. One costs the least CPU a job; more let a busy server use more cores. [When to add one](docs/statistics.md#threads) |
| `-V` | `TUBER_VERBOSE` | warn | Verbosity (`-V` info, `-VV` debug) |
| `--max-connections` | `TUBER_MAX_CONNECTIONS` | derived | Max concurrent client connections. Defaults to the fd soft limit (`ulimit -n`) minus the descriptors TOAST and the WAL currently hold, minus slack — so storage always keeps the descriptors it needs and the ceiling shrinks as the body store grows. Pass `0` for unlimited. See [Connection & file-descriptor lifecycle](docs/connection-lifecycle.md). |
| `--conn-idle-timeout` | `TUBER_CONN_IDLE_TIMEOUT` | `0` (off) | Close connections idle this many seconds, so a client that opens connections and leaves them open can't hold slots against the ceiling. A worker parked in `reserve` or still running jobs it reserved is never closed, however long it stays silent. Pick a period longer than your slowest legitimate client gap. See [Connection & file-descriptor lifecycle](docs/connection-lifecycle.md). |
| `--tcp-keepalive` | `TUBER_TCP_KEEPALIVE` | `60` | Seconds of silence before TCP keepalive probes start on a client connection; `0` turns it off. A peer that vanished without closing (host crash, partition, a NAT or load balancer dropping the flow) is noticed within about twice this, and its reserved jobs go back to the queue. Probes are answered by the client's kernel, so a worker busy on a long job is never mistaken for a dead one. Max 32767. See [Connection & file-descriptor lifecycle](docs/connection-lifecycle.md#tcp-keepalive). |
| `--max-losses` | `TUBER_MAX_LOSSES` | `5` | Bury a job once its TTR has run out, or its worker's connection has closed, this many times in a row. `0` never does. See [Lost Jobs](#lost-jobs). |
| `--loss-delay` | `TUBER_LOSS_DELAY` | `30` | Seconds a job waits after being lost twice in a row, doubling with each loss after that up to 5 minutes. `0` is no wait. Max 300. |
| `--metrics-port` | `TUBER_METRICS_PORT` | — | Port to serve [`/metrics`](#prometheus-metrics), and [`/status` and `/live`](#readiness--health-checks), on over HTTP |
| `--metrics-listen` | `TUBER_METRICS_LISTEN` | the `-l` address, or `127.0.0.1` if that's a Unix socket | Address `--metrics-port` listens on. Set it to keep metrics private while the queue port is public, e.g. `-l 0.0.0.0 --metrics-listen 127.0.0.1`. |
| `--http-port` | `TUBER_HTTP_PORT` | — | Port where clients can also connect [over HTTP](#http), upgrading to the protocol |
| `--http-listen` | `TUBER_HTTP_LISTEN` | `127.0.0.1`, whatever `-l` is | Address `--http-port` listens on, or `unix:<path>`, which needs no `--http-port`. [Where](#http) has why. |
| `--name` | `TUBER_NAME` | — | Instance name (shown in stats and metrics) |

```bash
# Listen on a custom port with persistence
tuber server -p 11301 -b /var/lib/tuber

# Verbose mode with metrics
tuber server -VV --metrics-port 9100

# Memory-bounded + disk-bounded server (Docker-friendly)
tuber server --max-jobs-size 2g -b /var/lib/tuber -s 100g --metrics-port 9100

# Listen on a Unix socket instead of a port
tuber server -l unix:/run/tuber/tuber.sock

# Let clients connect over HTTP too
tuber server --http-port 8080
```

#### Unix sockets

`-l unix:<path>` listens on a Unix socket instead of a TCP port, so running
several tubers on one machine doesn't mean finding each a port. Clients dial
the same address. A relative path is relative to the directory the command runs
in, so every project can have the same two lines in its `.env`:

```bash
TUBER_LISTEN=unix:tmp/tuber.sock   # tuber server
TUBER_URL=unix:tmp/tuber.sock      # tuber put, work, stats, tubes, schedules
```

- **The file.** A clean shutdown removes the socket. If a server was killed and
  left it there, the next start replaces it. A start refuses if a server is
  still listening there, or if the file isn't a socket. The directory has to
  exist, and the path has to fit the system's limit (about 100 bytes).
- **Permissions.** Connecting takes write permission on the socket, which the
  server's umask decides. With the usual `022`, only its own user (and root)
  can connect, where a port on loopback is open to every user on the machine.
- **TCP only.** `-p` and `--tcp-keepalive` do nothing on a socket. `--metrics-port`
  is still a TCP port, on `127.0.0.1` unless `--metrics-listen` says otherwise.
- **Clients.** The `tuber` commands connect to one, as do tuber-cli and
  tuber-tui from 0.28.1, the Ruby gem from 0.17.0, and any beanstalkd client
  that supports Unix sockets.

#### HTTP

`--http-port <port>` lets clients connect over HTTP as well. A client asks
for the protocol on a new connection:

```
GET /tuber HTTP/1.1
Host: queue.example.com
Connection: Upgrade
Upgrade: tuber
```

Once tuber answers `101 Switching Protocols`, the connection carries the
ordinary protocol, as on the queue's port, and it's the same server: a job put
over one is reserved over the other. A request for `/tuber` that doesn't ask to
upgrade to `tuber`, a websocket say, gets `426`, naming `tuber`.

It also answers [`/status`, `/live`](#readiness--health-checks) and
[`/metrics`](#prometheus-metrics), as `--metrics-port` does, and `404` for any
other path. A proxy in front decides who reaches each: say `/tuber` and
`/metrics` behind authentication, and `/status` open for a load balancer.

It opens before the WAL is read, as `--metrics-port` does, so during a start
`/status` says `starting` and how far it's got, while `/tuber` gets `503
Service Unavailable` until tuber can serve, as it does again while tuber
stops. The queue's port still opens only once tuber can serve. Both serve the
same queue, so clients can move to HTTP one at a time.

It's there so a proxy can stand in front, for TLS and, later, authentication.
tuber's client doesn't speak TLS yet, so for now it's plain HTTP: through a
proxy on a private network, or straight to tuber with `--http-listen` set to an
address clients can reach (below). The proxy has to pass the
upgrade through. Caddy's `reverse_proxy` does; check any other, as some pass
only websockets.

One name can serve several tubers, each under a path of its own. tuber only
knows `/tuber`, `/status`, `/live` and `/metrics`, so the proxy has to take the
prefix off, as Caddy's `handle_path` does (`handle` doesn't):

```
http://queue.example.com {
	handle_path /client1/* {
		reverse_proxy 127.0.0.1:8081 {   # tuber server --http-port 8081 ...
			stream_close_delay 30d   # see "Caddy reloads", below
		}
	}
	handle_path /client2/* {
		reverse_proxy 127.0.0.1:8082 {
			stream_close_delay 30d
		}
	}
	respond 404
}
```

A client gives the whole path, `/tuber` included, as the path in an address
replaces `/tuber` rather than going before it:

```bash
tuber stats -a http://queue.example.com/client1/tuber
curl http://queue.example.com/client1/status
```

- **Clients.** The `tuber` commands take `-a http://host[:port][/path]`: port
  80 and path `/tuber` unless given, the path for a proxy that puts tuber
  elsewhere. A refused upgrade is an error naming the status, as `answered 401
  Unauthorized`; `tuber work` tries again after a `503`, as after any failed
  connection, but not after a `401` or `403`, or when it's given one port
  for the other: an `http://` address at the queue's port, or a plain one at
  the HTTP port. tuber-cli and tuber-tui take the same addresses from 0.28.1,
  and the Ruby gem from 0.19.0, and `https://` ones too. Beanstalkd clients
  never will: they keep the queue's port.
- **Give those clients the queue's port, not this one.** One that doesn't check
  its replies can lose jobs here: the Ruby gem, up to 0.18.0, takes the `400`
  for success, so a `put` returns as if it worked and the job is gone.
- **Caddy reloads.** Reloading Caddy's config, even for another site, closes
  every upgraded connection at once, so the jobs being worked on go back to the
  queue and run twice. `stream_close_delay` keeps the connections open that long
  after a reload, and then closes them just the same, so make it longer than
  your workers stay connected: the time between deploys, say. Restarting Caddy
  closes them whatever it's set to. A worker in a [session](#sessions) keeps
  its jobs through either.
- **Where.** It listens on `127.0.0.1`, whatever `-l` is, because it's for a
  proxy in front. Once tuber takes who a client is from that proxy's headers,
  anything that reached the port without going through the proxy could write
  its own. `--http-listen` sets the address, which can be a `unix:<path>` of
  its own; that needs no `--http-port`. With the proxy in another container,
  share a socket, or use `--http-listen 0.0.0.0` on a network only the two of
  them are on. Wherever it listens, it answers `/metrics` whatever
  `--metrics-listen` says.
- **Limits.** Its connections count toward `--max-connections` with the queue
  port's. A request has 10 seconds to arrive, in lines of up to 8 KiB and at
  most 100 headers.

#### Sizing `--max-jobs-size`

A job is charged for what it takes in memory, its tags included. With keys of
about 13 characters, and before its body:

| Job | Charged |
|---|---|
| No tags | 400 bytes |
| `idp:` | 650 bytes |
| `idp:`, and a `con:` and a `rate:` key that many jobs share | 860 bytes |
| `idp:`, and a `con:` key of its own | 1,390 bytes |
| An `idp:` cooldown, once its job is deleted | 340 bytes |

A body is charged as itself if it's kept in memory (nothing up to 23 bytes, and
rounded up past that), and as about 90 bytes if it's on disk. `current-jobs-size`
in `stats` has the total, and `mem-allocated-bytes` what tuber's whole process
has allocated.

A `con:` or `rate:` key is charged for while any job has it, a delayed or buried
one too, though it takes most of its room only once the job is ready: a server
that's full can't refuse that.

The charge is what a job takes at worst, so tuber's jobs take no more than the
limit, and up to a quarter less. It doesn't cover connections, the replies
being written to them, or tubes (about 2.6 KB each).

##### In a container

Tuber reads its container's memory limit as it starts (the cgroup's, v1 or v2,
so systemd's `MemoryMax=` too), and refuses puts with `OUT_OF_MEMORY` once 85%
of it is full, whatever `--max-jobs-size` is. At least ten times a second it looks
at what its whole process has allocated, connections and replies included, and it
counts jobs at no less than they're charged. `mem-limit-bytes` in `stats` is the
limit it found, or 0 if there's none, and then nothing changes. A limit changed
while tuber runs counts from its next start.

The other 15% is for what tuber doesn't refuse: reserves, their replies and
state changes. Large bodies reserved in batches can take more than that, and the
kernel then kills tuber. So still set `--max-jobs-size`, to no more than about
80% of the container's memory, and less if workers reserve large bodies in
batches. Tuber warns as it starts if it's more than the container has, as the
default of 1 GiB may be.

#### Sizing `--max-job-size`

With persistence on, a stored body costs almost nothing in RAM: anything over
256 bytes goes to the body store, and the resident job shrinks to ~500 B of
metadata. That's what makes a 1 MiB default reasonable where beanstalkd's
64 KiB once was.

What the body store does **not** change is that a body is fully materialised
in memory every time it crosses the wire:

- **On `put`** — the server allocates the declared body length and reads the
  body off the socket into it, *before* the engine sees the job or any budget
  is consulted.
- **On `reserve` / `peek`** — the body is read back out of the body store into
  a fresh buffer to be written to the socket. Disk-resident does not mean
  zero-copy.

So `--max-job-size` bounds *transient* memory per in-flight command, and your
real peak is roughly `max-job-size × concurrent puts and reserves`. Raising it
to 16 MiB doesn't cost 16 MiB — it costs 16 MiB per connection that decides to
use it. A thousand workers reserving 16 MiB jobs is 16 GiB of transient
allocation, and no amount of disk-backed body storage helps.

The cost is driven by bytes actually in flight, not by connection count or by
what a client *claims* it will send. Measured on a default server (500
connections, `-z 1m`):

| | RSS delta | per connection |
|---|---|---|
| 500 idle connections | 4.8 MiB | ~10 KB — an 8 KiB read buffer plus task overhead, independent of `--max-job-size` |
| 500 stalled `put` headers declaring 1 MiB each | 0.6 MiB | ~1 KB — the buffer is allocated zeroed, so it is reserved address space until bytes arrive |
| the same 500 bodies actually sent | 509 MiB | ~1 MiB — the full cost, once real |

So an idle or slow-loris client is cheap, and a client only consumes what it
pays bandwidth to send. The number to plan against is your genuine concurrency:
`max-job-size × simultaneous in-flight puts and reserves`.

Size it as a sanity ceiling on individual messages, and lean on
`--max-jobs-size` and `--max-storage-bytes` for capacity. If you genuinely
need multi-megabyte payloads, the usual advice applies: put the blob in object
storage and queue the key.

#### Prometheus metrics

Pass `--metrics-port <port>` to expose a `/metrics` endpoint in Prometheus text format. It listens on the same address as the queue port (or on `127.0.0.1`, for a Unix socket), so with the default `-l 0.0.0.0` it's on every interface too; `--metrics-listen 127.0.0.1` keeps it local. Scrape it with Prometheus, or just `curl` it:

```bash
curl localhost:9100/metrics
```

Gauges cover queue depth, memory/storage budgets, WAL and TOAST footprints, and per-tube job counts and latency stats. `/metrics` is for scraping: for health checks there's `/status` on the same port. See [Readiness & Health Checks](#readiness--health-checks).

#### Durability & fsync

When persistence is enabled (`-b`), tuber writes job mutations to two append-only stores:

- **WAL** — small metadata records (`FullJob`, `StateChange`) carrying a `BodyId` reference, not the body bytes themselves.
- **Body store** — separate segment files holding the raw job payloads, addressed by `BodyId`.

The body store always fsyncs *first*, then the WAL, so a crash mid-sync can leave orphan bodies (no WAL reference) but never dangling references; orphans are reclaimed automatically on the next replay. Large bodies don't slow down the WAL fsync: its records carry only a `BodyId`, so it flushes a constant ~100 bytes per record regardless of body size.

`--sync-interval` decides whether a reply waits for the fsync:

| `--sync-interval` | Replies are sent | A hard crash loses |
|---|---|---|
| `100ms` (default), or any value above `0` | at once; both stores fsync on that interval | up to one interval of acknowledged work |
| `0` (strict) | after the fsync that covers what they report | nothing that was acknowledged |

**Interval mode (the default).** Both stores are fsynced every `--sync-interval` as part of the server's internal tick, not on every write. `INSERTED` means the job is buffered but not necessarily on disk, as with PostgreSQL's `synchronous_commit = off`, and jobs written since the last sync can be lost on a hard crash. In exchange, fsync overhead is constant regardless of throughput: whether you're doing 10 jobs/sec or 100,000 jobs/sec, tuber calls fsync at the configured rate. On NVMe/SSD storage this adds negligible latency; on spinning disks it costs ~50–150ms/sec of I/O time. For most queue workloads, losing a fraction of a second of jobs on a hard crash is acceptable, and the throughput benefit is significant.

**Strict mode (`--sync-interval 0`).** No reply goes out until what it reports is on disk: `INSERTED`, `DELETED`, `RELEASED` and the rest wait for the fsync that covers them, as with PostgreSQL's default `synchronous_commit = on`, and a worker is never handed a job whose put isn't on disk yet. Commands that arrive together from different connections share one fsync (group commit), so throughput grows with the number of connections sending at once. A single connection doesn't benefit: it handles one command at a time, so even pipelined puts wait for an fsync each. In strict mode, spread puts across connections rather than pipelining them down one. See [Durability and sync modes](docs/architecture.md#durability-and-sync-modes) for how the batching works.

Without `-b`, all state is in-memory only and lost on restart.

#### When the disk fails

If a write or fsync to the WAL fails, or an fsync to the body store does, tuber logs it and **exits with status 74**, so run it under something that restarts it (Docker's `--restart`, systemd's `Restart=`). The restart recovers from what's on disk, as after a crash: what was acknowledged is kept, in strict mode everything, in interval mode everything synced.

It doesn't try again. After a failed fsync, Linux may drop the data it couldn't write and report the next fsync of the file done, so nothing written since the last good one can be trusted. PostgreSQL exits for the same reason ([`data_sync_retry`](https://www.postgresql.org/docs/current/runtime-config-error-handling.html)). If the disk is broken, the restart fails, or exits again.

The restart reads the WAL from the disk, not from Linux's page cache. After a failed write, Linux can keep the data it couldn't write in the cache, marked as written, until a reboot. A restart that read it would trust data that isn't on disk.

### Put

```bash
tuber put [OPTIONS] [BODY]
```

| Option | Default | Description |
|---|---|---|
| `-t`, `--tube` | `default` | Tube name |
| `-p`, `--pri` | `65536` | Priority (0 is most urgent) |
| `-d`, `--delay` | `0` | Delay in seconds before job becomes ready |
| `--ttr` | `120` | Time-to-run in seconds |
| `-i`, `--idp` | — | Idempotency key — `key` or `key:ttl` (TTL seconds keeps deduping after delete) |
| `-g`, `--grp` | — | Group name (for job grouping) |
| `--aft` | — | After-group dependency (wait for this group to complete) |
| `-c`, `--con` | — | Concurrency key — `key` or `key:N` (N = max concurrent reservations, default 1) |
| `-a`, `--addr` | `$TUBER_URL`, `$TUBER_ADDR`, `$BEANSTALKD_URL`, or `localhost:11300` | Server address: `host:port`, `host`, `:port`, `unix:<path>`, or `http://host[:port][/path]` ([HTTP](#http)) |

```bash
# Put a job on a specific tube with priority
tuber put -t emails --pri 100 "send welcome email"

# Pipe jobs from a file
cat jobs.txt | tuber put -t batch

# Put a job with a concurrency key
tuber put -c deploy "deploy-service-a"

# Put grouped jobs with a dependent follow-up
tuber put -g import "import-row-1"
tuber put -g import "import-row-2"
tuber put --aft import "send-summary"
```

Lines read from stdin go with `put-batch` when the server has it (tuber
0.18+), up to 1000 to a batch: a piped file goes in batches, and lines typed
or written slowly go as they come. Against beanstalkd or an older tuber they go
one `put` at a time.

Each put prints the server's reply. If any is rejected (`JOB_TOO_BIG`,
`DRAINING`, `OUT_OF_MEMORY`, …), the remaining stdin lines are still put and
the command then exits 1. An idempotency dedup (`INSERTED <id> <state>`) is not
a rejection.

All client commands (`put`, `work`, `stats`, `tubes`) take the server address
from `-a`, else the first of `TUBER_URL`, `TUBER_ADDR` and `BEANSTALKD_URL`
that is set. `TUBER_URL` is the variable the Ruby gem reads and tuber-cli and
tuber-tui read first, so one setting points every client at the same server.
Despite the name it takes a bare address (`host:port` or `unix:<path>`), or an
`http://` URL for [HTTP](#http).

### Work

Reserve and execute jobs as shell commands.

```bash
tuber work [OPTIONS]
```

| Option | Default | Description |
|---|---|---|
| `-t`, `--tube` | `default` | Tube to watch |
| `-j`, `--parallel` | `1` | Number of parallel workers |
| `-a`, `--addr` | `$TUBER_URL`, `$TUBER_ADDR`, `$BEANSTALKD_URL`, or `localhost:11300` | Server address: `host:port`, `host`, `:port`, `unix:<path>`, or `http://host[:port][/path]` ([HTTP](#http)) |

```bash
# Process jobs from the "emails" tube with 4 workers
tuber work -t emails -j 4
```

A command that exits 0 deletes its job; any other exit buries it. A job whose
body no shell can be given is buried too: one with a NUL byte, or longer than
the system allows an argument (128 KiB on Linux). The job's `bury-reason` says
which: `exit-1` and the like, `signal-9` if a signal killed the shell (a shell
whose own child was killed exits 137, so that's `exit-137`), or `cannot-run`.

The command is told which job it's running, in its environment:

| Variable | |
|---|---|
| `TUBER_JOB_ID` | The job's id |
| `TUBER_TUBE` | Its tube |
| `TUBER_TTR` | Its TTR, in seconds. The worker touches the job every half of it while the command runs |
| `TUBER_RESERVES` | How many times it has been reserved, this one included: 1 on its first try |

They come on the job's `RESERVED` line ([`reserve-meta`](docs/protocol.md#reserve-meta-onoffrn)).
From beanstalkd, or a tuber older than 0.20.0, the worker asks `stats-job` for
each job instead. If that fails, only `TUBER_JOB_ID` is set.
Jobs inherit the worker's stdout, so don't pipe it into something that exits early (`| head`):
once the reader is gone, a job that prints fails on the closed pipe and is
buried. The worker's own log lines go to stderr and are safe to pipe.

### Tubes

List all tubes with a summary of job counts.

```bash
tuber tubes [OPTIONS]
```

| Option | Default | Description |
|---|---|---|
| `-a`, `--addr` | `$TUBER_URL`, `$TUBER_ADDR`, `$BEANSTALKD_URL`, or `localhost:11300` | Server address: `host:port`, `host`, `:port`, `unix:<path>`, or `http://host[:port][/path]` ([HTTP](#http)) |

```bash
$ tuber tubes
default: ready=4 reserved=0 delayed=0 held=0 buried=0
my-tube: ready=16 reserved=0 delayed=0 held=0 buried=0
```

### Schedules

List recurring schedule entries with their next fire and the last fire's reply.

```bash
tuber schedules [OPTIONS]
```

| Option | Default | Description |
|---|---|---|
| `-o`, `--owner` | — | Only this owner's entries |
| `-a`, `--addr` | `$TUBER_URL`, `$TUBER_ADDR`, `$BEANSTALKD_URL`, or `localhost:11300` | Server address: `host:port`, `host`, `:port`, `unix:<path>`, or `http://host[:port][/path]` ([HTTP](#http)) |

```bash
$ tuber schedules
splat retention: 0 2 * * * Australia/Melbourne -> splat.maintenance next=2026-10-12T02:00:00+11:00 last=INSERTED 48213
splat rollup: 5 * * * * -> splat.maintenance next=2026-10-11T05:05:00+00:00 last=INSERTED 47101 KICKED (found its job buried 3 times running)
```

### Stats

Show global server statistics or per-tube statistics. See [Statistics Reference](docs/statistics.md) for all available fields.

```bash
tuber stats [OPTIONS]
```

| Option | Default | Description |
|---|---|---|
| `-t`, `--tube` | — | Tube name (omit for global stats) |
| `-a`, `--addr` | `$TUBER_URL`, `$TUBER_ADDR`, `$BEANSTALKD_URL`, or `localhost:11300` | Server address: `host:port`, `host`, `:port`, `unix:<path>`, or `http://host[:port][/path]` ([HTTP](#http)) |

```bash
# Global stats
tuber stats

# Per-tube stats
tuber stats -t emails
```

### Status

Print what a server's [`/status`](#readiness--health-checks) says. It asks the metrics port, so the server needs `--metrics-port`, and it works where `stats` can't: while the server starts, and on a standby.

```bash
tuber status [OPTIONS]
```

| Option | Default | Description |
|---|---|---|
| `-a`, `--addr` | where `$TUBER_METRICS_PORT`, `$TUBER_METRICS_LISTEN` and `$TUBER_LISTEN` put the metrics port | Where to ask: `host:port`, `:port`, or `http://host[:port][/path]` |

It exits 0 for a `primary`, one that's `draining`, or a `standby`, and 1 for any other state, or if there's no answer in 3 seconds.

```bash
$ tuber status -a :9100
{"state":"primary","generation":0,"percent_full":21.1,"memory_percent":21.1,"storage_percent":8.5,"refused_15m":0}

# In a container with TUBER_METRICS_PORT set
$ docker exec tuber tuber status
{"state":"starting","step":"reading WAL","percent":42}
```

### Check

Find out what a start on a WAL directory would do before one runs on it: run the binary you mean to switch to, upgrading or rolling back, on the directory. It copies the directory into `--scratch`, runs the server's own startup on the copy, reports, and removes the copy. The directory itself is only read, so it can be mounted read-only. A directory whose server is running is refused, since a copy made while it writes can show damage that isn't there: stop the server, or check a filesystem snapshot or a copy made while it was stopped.

```bash
tuber check -b <dir> --scratch <dir> [OPTIONS]
```

| Option | Default | Description |
|---|---|---|
| `-b`, `--binlog-dir` | `$TUBER_BINLOG_DIR` | The WAL directory to check |
| `--scratch` | — | Folder for the copy, outside the directory. On the same filesystem, where files can be cloned (APFS, btrfs, XFS), the copy costs little; elsewhere it takes the directory's size |
| `-z`, `--max-job-size`, `--max-jobs-size`, `--migrate-wal`, `--wal-skip-corrupt` | as for `tuber server`, env vars included | The server's settings that change what a start does, so a check run with the server's environment checks the start it would make |
| `--compare` | — | A running server's address, whose `stats` counts go beside the report's |

It exits 0 if the start opens cleanly, 1 if it refuses and nothing is lost (a newer tuber's directory, or one that needs `--migrate-wal`), 2 if it would lose data (damage that stops it, or that `--wal-skip-corrupt` would drop, or jobs whose bodies are gone), and 3 if the check couldn't run: a usage error (clap's usual 2 would read as lost data), or a start on the copy that failed for any other reason, a full scratch filesystem say. A refusal for `--migrate-wal` still migrates the copy, so the counts show the result.

```bash
$ docker run --rm -v tuber-data:/data:ro -v /scratch:/scratch \
    ghcr.io/tuberq/tuber:0.21.0 check -b /data --scratch /scratch
Binary     tuber 0.21.0, writes WAL v9 (reads v3-v9) and TOAST v2 (reads v1-v2)
Directory  /data, copied to /scratch/tuber-check-1 in 0.0 s (446 B)
WAL        1 segment, 446 B, v9
Startup    opens cleanly
Took       0.0 s to start
Changes    none
Jobs       4 (ready 3, reserved 0, delayed 1, held 0, buried 0)
Cooldowns  0
Schedules  0 entries of 0 owners
Tubes      3
Bodies     0 missing (their jobs dropped), 0 of deleted jobs and 0 of no job reclaimed
```

`WAL` gives the format version of the segments, or how many are in each when they differ, as `v10 (33), v11 (2)`. A tuber that can't read one of those versions refuses the directory.

`Changes` lists each segment the start cuts, sets aside or removes, and marks what a crash leaves (a torn tail, an empty newest segment) as such. For a WAL segment cut at damage it says how many bytes went, not how many jobs: those records can't be read. [WAL dump](#wal-dump) reads them from the copy the start keeps.

`Memory` is what the jobs, cooldowns and schedules are charged against `--max-jobs-size`. A start over it still opens, and `Startup` says that it refuses puts until there's room.

### WAL dump

Print what WAL segments hold, a record a line: a WAL directory's segments, or the `.corrupt` copy a start keeps when it cuts a segment at damage (`.corrupt.1` and so on if it's damaged again), with the bodies it kept beside it. It only reads, so it can run on a running server's WAL.

```bash
tuber wal dump <segment>... [--json] [--wal-version <n>]
```

| Option | Default | Description |
|---|---|---|
| `--json` | off | A JSON object a line, in place of text. Its keys are the text's with `_` for `-`; times are RFC 3339, durations are seconds, and a body CRC is a number |
| `--wal-version` | the header's | Read the records in this WAL version. Without it, a segment whose header is bad is read in the newest version its first readable record reads in |

At a record it can't read, it says where and why, then looks for the next record that reads, a byte at a time, and goes on from there. Every record after the damage is marked `recovered`. The start cut the segment at the damage, so none of them are in the WAL now:

```
$ tuber wal dump /data/binlog.000001.corrupt
# /data/binlog.000001.corrupt: 2540 bytes, WAL v9, generation 0
12 id-mark high-water=0
...
1356 state-change id=8 state=ready reason=timeout pri=72 changed=2026-12-10T08:38:27Z
1403 damaged bytes=103 error=bad-crc
1506 tombstone id=9 tube=gone idempotency-key=paid-9 expires=2153-09-11T15:45:08Z recovered
1545 state-change id=9 state=deleted pri=0 changed=2026-12-10T08:38:28Z recovered
1592 full-job id=10 tube=gone state=ready pri=0 ttr=60s created=2026-12-10T08:38:28Z body-id=1 body-crc=09d8de99 recovered
1693 state-change id=10 state=deleted pri=0 changed=2026-12-10T08:38:28Z recovered
1740 full-job id=11 tube=gone state=ready pri=0 ttr=60s created=2026-12-10T08:38:28Z body=doomed recovered
...
# /data/binlog.000001.corrupt: 35 records, 14 of them recovered past 1 damaged span (103 bytes in all)
```

What to do about a recovered record:

- **A delete** (`state=deleted`): its job came back, and may run again. The ids of jobs a start cut aren't given out again, so `stats-job <id>` says whether it's back, and `cancel <id>` deletes it.
- **A job** (`full-job`): it was lost, unless a later record deletes it, which a dump of the newer segments shows. To run it, `tuber put` it again. A body of 256 bytes or less is in the record (`body`). A larger one is in TOAST (`body-id`), which drops it once no record names it, so the start that cut the segment keeps the bodies of the jobs it cut beside the copy, as `<copy>.bodies`. The dump shows each of those as the job's `body`, after its `body-id` (or `kept-body-error=bad-crc` if its bytes aren't the record's). A body TOAST had already lost, or one a tuber before this release dropped, has only its `body-id`.

A session's ID is left out, as it is from `stats` and the log, since whoever has it can take the session's jobs: a record in one says `in-session`. The newest segment can end in a record the server is still writing, which is shown as `unfinished`, not as damage, or with `--sync-interval 0` in up to 1 MiB of zeros it hasn't used yet, shown as `unused`. To compare two dumps, of the same records written in two WAL versions say, leave out the offsets: `cut -d' ' -f2-`.

It exits 0 if every record reads, 1 if it found damage (a bad header, or records that don't read), and 2 if a segment couldn't be read at all: a file that won't open, one a newer tuber wrote, or one with a bad header and no record in its first 1 MiB that any version reads.

## Protocol Reference

Tuber speaks the [beanstalkd protocol](https://github.com/beanstalkd/beanstalkd/blob/master/doc/protocol.txt) — any beanstalkd client library works out of the box. Commands marked with **+** are tuber extensions.

All commands are `\r\n`-terminated. `<id>` is a 64-bit job ID, `<pri>` is a 32-bit priority (0 = most urgent), `<delay>` and `<ttr>` are seconds, `<bytes>` is body length.

### Producer commands

| Command | Description |
|---|---|
| `put <pri> <delay> <ttr> <bytes> [tags]\r\n<body>\r\n` | Submit a job. Returns `INSERTED <id>` or `BURIED <id>`. |
| **+** `put-batch <count> <bytes>\r\n<frame>` | Submit up to 1000 jobs in one command, to the `use` tube or the one each names (`tube:`). Returns `INSERTED_BATCH <n>` and one `put` reply per job tried. See [Batch Operations](#batch-operations). |
| `use <tube>\r\n` | Set the tube for subsequent `put` commands that don't name one (`tube:`). Returns `USING <tube>`. |

**+ Put extension tags** — append space-separated tags after `<bytes>`, at most one of each:

| Tag | Effect |
|---|---|
| `idp:<key>`, `idp:<key>:<ttl>` or `idp:<key>:until-reserved` | Idempotency — deduplicates jobs by key within the tube. Optional TTL (seconds) keeps deduplicating after deletion; `until-reserved` stops when a worker reserves the job. See [Unique Jobs](#unique-jobs-idempotency). |
| `grp:<name>` | Assigns the job to a group for fan-out/fan-in. See [Job Groups](#job-groups-fan-out--fan-in). |
| `aft:<name>` | Holds the job until all jobs in the named group are deleted. See [Job Groups](#job-groups-fan-out--fan-in). |
| `con:<key>` or `con:<key>:<limit>` | Concurrency key — limits how many jobs per key can be reserved at once (default 1). See [Concurrency Keys](#concurrency-keys). |
| `tube:<name>` | Puts this job into that tube, without changing the one in `use`, so threads sharing a connection can't send each other's jobs to the wrong tube. Tuber after 0.31.0. See [the protocol](docs/protocol.md#naming-the-tube-on-the-put). |

### Worker commands

| Command | Description |
|---|---|
| `reserve\r\n` | Block until a job is available. Returns `RESERVED <id> <bytes>\r\n<body>`. |
| `reserve-with-timeout <seconds>\r\n` | Like `reserve` but times out. Returns `RESERVED …` or `TIMED_OUT`. |
| `reserve-job <id>\r\n` | Reserve a specific job by ID. Returns `RESERVED …` or `NOT_FOUND`. |
| **+** `reserve-batch <count> [timeout]\r\n` | Reserve up to `<count>` jobs at once (1–1000). Without a timeout, returns whatever is available at once; with one, waits for the first job. See [Batch Operations](#batch-operations). |
| **+** `reserve-mode <mode>\r\n` | Set reserve strategy: `fifo` (priority-first, the default), `weighted` (random by tube weight), or `weighted-fair` (adjusted for processing time). See [Weighted Reserve](#weighted-reserve). |
| **+** `session <id>\r\n` | Keep the connection's reservations if it drops, or tuber restarts, for the next one to send the same ID. Returns `SESSION new` or `SESSION resumed`. See [Sessions](#sessions). |
| `delete <id>\r\n` | Delete a job. Returns `DELETED` or `NOT_FOUND`. |
| **+** `delete-batch <id> …\r\n` | Delete multiple jobs by ID (1–1000, space-separated). Returns `DELETED_BATCH <deleted> <not_found>`. See [Batch Operations](#batch-operations). |
| `release <id> <pri> <delay>\r\n` | Release a reserved job back to ready (or delayed). Returns `RELEASED`. |
| `bury <id> <pri> [reason=<name>]\r\n` | Bury a reserved job. **+** `reason` says why, in one word such as `Net::ReadTimeout`. Returns `BURIED`. |
| `touch <id>\r\n` | Reset the TTR timer on a reserved job. Returns `TOUCHED`. |
| **+** `touch-all\r\n` | Reset the TTR timer on every job the connection has reserved. Returns `TOUCHED_ALL <n>`, the number still held. |
| **+** `list-reserved\r\n` | List the jobs the connection has reserved, with their stats, in YAML. |
| `watch <tube> [weight]\r\n` | Add a tube to the watch list. Optional **+** weight for weighted mode. Returns `WATCHING <count>`. |
| `ignore <tube>\r\n` | Remove a tube from the watch list. Returns `WATCHING <count>` or `NOT_IGNORED`. |

### Schedule commands

| Command | Description |
|---|---|
| **+** `schedule-begin <owner>\r\n` | Start staging a replacement set of entries for `<owner>`. Returns `SYNCING <owner>`. |
| **+** `schedule-put <name> <tube> <pri> <delay> <ttr> <bytes> [tags] <spec>\r\n<body>\r\n` | Stage one entry. Returns `STAGED`, or `BAD_SCHEDULE`/`BAD_FORMAT`/…, which aborts the sync. |
| **+** `schedule-commit\r\n` | Replace the owner's entries with the staged set. Returns `SYNCED <added> <changed> <removed> <unchanged>` or `ABORTED`. |
| **+** `schedule-abort\r\n` | Discard the staged set. Returns `ABORTED`. |
| **+** `list-schedules [<owner>]\r\n` | List entries in YAML, one `- <owner> <name>` per line. |
| **+** `stats-schedule <owner> <name>\r\n` | Statistics for one entry in YAML. See [Statistics Reference](docs/statistics.md#schedule-stats-stats-schedule-owner-name). |

See [Recurring Schedules](#recurring-schedules) and [docs/protocol.md](docs/protocol.md#schedule-commands).

### Peek / inspect commands

| Command | Description |
|---|---|
| `peek <id>\r\n` | Peek at a job by ID. Returns `FOUND <id> <bytes>\r\n<body>` or `NOT_FOUND`. |
| `peek-ready\r\n` | Peek at the next ready job in the used tube. |
| `peek-delayed\r\n` | Peek at the next delayed job in the used tube. |
| `peek-buried\r\n` | Peek at the next buried job in the used tube. |
| **+** `peek-reserved\r\n` | Peek at the oldest reserved job in the used tube. |
| **+** `list-jobs <tube> buried [limit=<n>] [after=<time>] [reason=<name>]\r\n` | List a tube's buried jobs, oldest first, with when and why each was buried and its stats, in YAML. See [docs/protocol.md](docs/protocol.md#list-jobs-tube-buried-limitn-aftertime-reasonnamern). |

### Admin commands

| Command | Description |
|---|---|
| `kick <bound>\r\n` | Kick up to `<bound>` buried/delayed jobs in the used tube. Returns `KICKED <count>`. |
| **+** `kick-buried <tube> <count> [before=<time>] [reason=<name>]\r\n` | Kick a tube's oldest buried jobs, with `before` only those buried before that time, with `reason` only those buried for it, and never delayed ones. Returns `KICKED <count>`. |
| `kick-job <id>\r\n` | Kick a specific buried or delayed job. Returns `KICKED` or `NOT_FOUND`. |
| `pause-tube <tube> <delay>\r\n` | Pause a tube for `<delay>` seconds. Returns `PAUSED`. |
| **+** `cancel <id>\r\n` | Delete a job in any state, whoever has it reserved, such as one whose worker hangs. It doesn't stop the worker. Returns `CANCELLED` or `NOT_FOUND`. See [the details](docs/protocol.md#cancel-idrn). |
| **+** `flush-tube <tube>\r\n` | Delete all of a tube's jobs, reserved ones too, and end its `idp:` cooldowns. Returns `FLUSHED <count>`. |
| **+** `flush-buried <tube>\r\n` | Delete all buried jobs from a tube; leaves ready/delayed/reserved jobs. Returns `FLUSHED <count>`. |
| `stats\r\n` | Server-wide statistics in YAML. See [Statistics Reference](docs/statistics.md). |
| `stats-job <id>\r\n` | Statistics for a single job in YAML. See [Statistics Reference](docs/statistics.md#job-stats-stats-job-id). |
| `stats-tube <tube>\r\n` | Statistics for a tube in YAML. See [Statistics Reference](docs/statistics.md#tube-stats-stats-tube-tube). |
| **+** `stats-group <name>\r\n` | Statistics for a job group in YAML. See [Statistics Reference](docs/statistics.md#group-stats-stats-group-name). |
| **+** `list-groups\r\n` | List the unfinished job groups in YAML. |
| **+** `stats-idp <tube> <key>\r\n` | The job an `idp:` key names in a tube, live or in cooldown, in YAML, or `NOT_FOUND`. See [Statistics Reference](docs/statistics.md#idempotency-key-stats-stats-idp-tube-key). |
| `list-tubes\r\n` | List all existing tubes in YAML. |
| `list-tube-used\r\n` | Show the currently used tube. Returns `USING <tube>`. |
| `list-tubes-watched\r\n` | List watched tubes in YAML. |
| `drain\r\n` | Enter drain mode: rejects new `put` commands with `DRAINING` while allowing workers to finish existing jobs. Also triggered by `SIGUSR1`. |
| **+** `undrain\r\n` | Exit drain mode: resumes accepting `put` commands. Returns `NOT_DRAINING`. |
| `quit\r\n` | Close the connection. |

## Performance

These are jobs a second on a 4-vCPU AMD EPYC (Genoa) cloud VM running Debian 12, with tuber 0.38.0 built there. The server had its default one thread, pinned to two of the cores, `-b` with the default 100 ms sync, and 64-byte bodies. The clients ran on the other two cores, over loopback, and each waited for its reply before sending its next command. Medians of ten rounds, all in one run with the beanstalkd numbers below, every case shuffled in each round:

| | 1 connection | 4 connections |
|---|---|---|
| `put` | ~24,000 | ~65,000 |
| `put-batch`, 1,000 jobs each | ~750,000 | ~830,000 |
| `reserve` and `delete` | ~12,000 | ~33,000 |
| `reserve-batch` and `delete-batch`, 1,000 jobs each | ~400,000 | ~460,000 |

A client that waits for each reply sends one command a round trip, so more connections take more, until the server's thread is busy. The batch commands carry up to 1,000 jobs in one command and one reply, so the socket work, most of the cost, is shared among them. [Performance](docs/performance.md) has where a job's time goes, and when to give the server another thread with `--threads`.

Here it is against beanstalkd 1.13 in the same run, pinned the same way. beanstalkd was built from its release tag with `-O2`, and its binlog synced at most every 100 ms (`-f 100`) to match. beanstalkd has no batch commands, so these are one command at a time:

| | tuber | beanstalkd |
|---|---|---|
| `put`, 4 connections, WAL on | ~65,000 | ~45,000 |
| `reserve` and `delete`, 4 connections, WAL on | ~33,000 | ~26,000 |
| `put`, 4 connections, in memory | ~67,000 | ~66,000 |
| `reserve` and `delete`, 4 connections, in memory | ~33,000 | ~31,000 |
| `put` with an fsync before every reply, 1 producer | ~2,200 | ~2,000 |
| `put` with an fsync before every reply, 8 producers | ~12,000 | ~2,400 |
| `put` with an fsync before every reply, 64 producers | ~45,000 | ~2,500 |

With one connection, tuber's puts with the WAL on were ~24,000 to beanstalkd's ~21,000, and the rest were level, as each mostly waits on the round trip.

With an fsync before every reply (`--sync-interval 0`, beanstalkd's `-f 0`), the puts of producers waiting together share one fsync in tuber, so more producers put more: 64 of them put about eighteen times as many as on beanstalkd, whose rate barely changes with more producers. One producer has nobody to share with, so it waits for the disk each time, and there the two are about level. Both write their log over zeros written ahead, so a sync doesn't also record the file growing. tuber does that from 0.38.0, and on this VM's disk it [halved what each sync costs](docs/future/preallocated-segments.md#what-it-gained).

`put-batch` matters most with `--sync-interval 0`, where a producer waiting for each `put` waits for an fsync each time, so one producer can't go faster than the disk syncs. On the VM above, one producer put ~2,200 jobs a second one at a time, and ~460,000 in batches of 1,000. On an Apple M-series Mac, whose fsync is slower (one producer, 64-byte bodies, WAL on):

| Scenario | PUT/s, `--sync-interval 0` | PUT/s, default 100 ms sync |
|---|---|---|
| Individual put | ~175 | ~28,500 |
| Batches of 10 | ~1,600 | ~215,000 |
| Batches of 100 | ~15,000 | ~690,000 |
| Batches of 1000 | ~105,000 | ~930,000 |

`tuber put` reading stdin sends lines in batches.

Results will vary by hardware, network, and workload. To measure your own machine, `benches/compare/run.sh` runs the cases in the tables from the VM, with beanstalkd if you have it: [how to run it](benches/compare/README.md).

## Limitations

Tuber is a deliberately small, focused queue server. It is **not** for you if you need any of the following:

- **Single-node only.** No clustering, sharding, or replication. Capacity is bounded by one host's RAM and disk.
- **No high availability.** A crashed server is down until it restarts. Replay can take minutes on a large WAL — the [readiness signal](#readiness--health-checks) lets orchestrators wait, but there's no automatic failover.
- **No authentication or TLS.** Like beanstalkd, the protocol is plaintext and unauthenticated. Run it on a trusted network, or front it with a TLS-terminating tunnel (e.g. WireGuard, stunnel). Both have been designed but not built: authentication through a forward-auth proxy, with tuber itself doing no cryptography ([`docs/auth.md`](docs/auth.md)), and built-in TLS, evaluated and deferred because a VPN covers it ([`docs/future/tls-key-pinning.md`](docs/future/tls-key-pinning.md)).
- **Ephemeral without `-b`.** Without the binlog directory, all jobs are lost on restart. Fine for transient workloads; not fine for anything you'd be sad to lose.
- **No multi-tenancy.** Tubes are namespaces, not security boundaries — any connection can `use`/`watch` any tube.

If you need any of these, tuber is the wrong choice. If you don't, that's the whole pitch: one binary, no database, no co-ordinator.

## Claude Code Skill

The `skill/` directory contains a [Claude Code skill](https://support.claude.com/en/articles/12512198-how-to-create-custom-skills) that teaches AI coding agents how to interact with Tuber (and beanstalkd) using `echo` and `nc`. It covers the full protocol with copy-paste examples.

To install it globally in Claude Code:

```bash
ln -s "$(pwd)/skill" ~/.claude/skills/tuber
```

## How was this built?

Every line of Rust in this project was written by Claude Code. The architecture, testing strategy, and design decisions were human-driven.  I program in Ruby, I have programmed in C, Java and PHP - I have never programmed in Rust.

I used Beanstalkd's C source code and tests as the foundation, first building a minimal working version, duplicating the tests, then incrementally adding the new extensions.

The docs/ directory contains the working files we used to plan and describe the implementation.

I use Beanstalkd in production at [Booko](https://booko.au) in several places requiring queues.  It's working very well.  Claude Code can use the tuber-cli to interact with the queue, finding buried (failed) jobs, which helps with debugging. 

Read more about it [on my blog](https://da.nmilne.com/shipping-a-job-queue-system-without-reading-the-source-code/).


## License

MIT, except `ee/`, which is BUSL-1.1 — see [LICENSE](LICENSE) and
[ee/LICENSE](ee/LICENSE).

Tuber is provided as is, with no warranty of any kind: it may lose or corrupt
your jobs, and you're responsible for your own backups.

Originally created by Keith Rarick and contributors. The original beanstalkd is licensed under the [MIT License](https://github.com/beanstalkd/beanstalkd/blob/master/LICENSE).
