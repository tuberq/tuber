# Statistics Reference

Tuber provides detailed statistics at the server, tube, job, and group level
via protocol commands, plus Prometheus metrics for monitoring.

## Start here

There are a lot of these, and most are for looking into something. To keep an
eye on a tube, these will do:

| To know | `stats-tube` | `/metrics`, after `tuber_tube_` |
|---|---|---|
| Whether it's keeping up: **alert on this one** | `longest-time-ready` | `longest_time_ready_seconds` |
| [Whether more workers would help](#short-of-workers) | `time-short-of-workers` | `short_of_workers_seconds_total` |
| How soon jobs start | `time-ready-p95` | `time_ready_seconds` |
| How long they take | `time-reserved-p50`, `time-reserved-p95` | `time_reserved_seconds` |
| Whether a worker is stuck | `longest-time-reserved` | `longest_time_reserved_seconds` |
| Whether jobs are failing | `current-jobs-buried`, `total-timeouts` | `buried_jobs`, `timeouts_total` |

## Format

Every reply is flat YAML: a `---` line, then one `key: value` line per field.
Numbers, booleans and a job's `state` are bare. Text fields, such as names,
keys, `id` in `stats` and the host fields, are double-quoted strings, so a YAML
reader keeps a key of `12345` or `yes` as text. So are dates and times, in RFC
3339 (`"2026-12-09T09:00:00+11:00"`): Ruby's `YAML.load` refuses a reply with a
bare one. An empty field is `""`. They hold no
escapes, so stripping the quotes gives the value: a character that would need
one, or that a YAML reader refuses (a control character, `"`, `\`, U+2028,
U+2029, U+FEFF, U+FFFE, U+FFFF), is sent as `?`. Names and keys can't hold
them, and `--name` refuses them, so only the host fields could show one.
`list-tubes` and `list-tubes-watched` send their `- name` lines bare, as
beanstalkd does.

## Global Stats (`stats`)

Returns server-wide statistics in YAML format.

### Job counts

| Field | Description |
|---|---|
| `current-jobs-urgent` | Jobs with priority < 1024 |
| `current-jobs-ready` | Jobs waiting to be reserved |
| `current-jobs-reserved` | Jobs currently reserved by workers |
| `current-jobs-delayed` | Jobs waiting for their delay to expire |
| `current-jobs-held` | `aft:` jobs waiting for their group to complete. `stats-job` shows them as `delayed`, but they are in no delay queue, so `peek-delayed` and `kick` don't reach them; `stats-group` says what they wait on |
| `current-groups-stuck` | Groups with a buried job and `aft:` jobs waiting on them. Those jobs wait until the buried job is kicked or deleted, by someone or by a put of its `idp:` key, which kicks it. Alert on this above 0. `list-groups` lists the groups, and each one's `buried-jobs` in `stats-group` names the jobs. After 0.34.0 |
| `current-jobs-buried` | Buried jobs |
| `current-jobs-detached` | Reserved jobs held for a [session](protocol.md#session-idrn) with no connection, until its worker is back or their TTR runs out. Also in `current-jobs-reserved`. It jumps when a proxy or tuber restarts and falls as workers reconnect; jobs that stay in it are those of workers that died |
| `current-jobs-size` | Memory that jobs, their keys and groups, and `idp:` cooldowns are charged against `--max-jobs-size`: [what each costs](../README.md#sizing---max-jobs-size) |
| `max-jobs-size` | `--max-jobs-size`, or 0 for no limit |
| `mem-limit-bytes` | The memory limit of tuber's container, or 0 if there's none. Puts are refused once 85% of it is full: [in a container](../README.md#in-a-container). Also `tuber_mem_limit_bytes`. After 0.39.0 |
| `total-jobs` | Jobs put since the server started, and the jobs it replayed from the WAL at the start |
| `total-jobs-created` | Jobs ever created: the newest job's id, as ids go up by one and aren't reused. With `-b` the WAL keeps it, so a restart doesn't reset it, and a crash that loses the last puts forgets them too (a start that cuts a damaged WAL segment can count a few that weren't, [why](wal-format.md#corruption-handling)); without `-b` it counts from the start. A duplicate `idp:` put, and a put refused before its job got an id (`DRAINING`, `OUT_OF_MEMORY`, `OUT_OF_STORAGE`, `BAD_FORMAT CYCLE`), adds none. A put whose body couldn't be stored, answered `INTERNAL_ERROR`, still uses one up. After 0.34.0 |

### Connections

| Field | Description |
|---|---|
| `current-connections` | Open connections |
| `current-producers` | Connections that have issued `put` |
| `current-workers` | Connections that have issued `reserve` |
| `current-waiting` | Connections blocked waiting for a job |
| `total-connections` | Cumulative connections since server start |
| `current-sessions` | [Sessions](protocol.md#session-idrn), with a connection or without |
| `current-tubes` | Number of tubes |

### Command counters

Every command but `quit` has one, the cumulative count since server start.
`kick-job` counts as `cmd-kick`, and `reserve-job` as `cmd-reserve`:

`cmd-put`, `cmd-put-batch`, `cmd-reserve`, `cmd-reserve-with-timeout`,
`cmd-reserve-batch`, `cmd-reserve-mode`, `cmd-reserve-meta`, `cmd-session`,
`cmd-delete`,
`cmd-delete-batch`, `cmd-cancel`, `cmd-release`, `cmd-bury`, `cmd-kick`, `cmd-touch`,
`cmd-touch-all`, `cmd-use`, `cmd-watch`, `cmd-ignore`,
`cmd-stats`, `cmd-stats-job`, `cmd-stats-tube`, `cmd-stats-group`,
`cmd-stats-idp`, `cmd-stats-con`, `cmd-stats-rate`, `cmd-stats-schedule`,
`cmd-peek`, `cmd-peek-ready`, `cmd-peek-delayed`, `cmd-peek-buried`,
`cmd-peek-reserved`, `cmd-list-tubes`, `cmd-list-tube-used`,
`cmd-list-tubes-watched`, `cmd-list-jobs`, `cmd-list-reserved`,
`cmd-list-groups`, `cmd-list-cons`, `cmd-list-rates`, `cmd-list-schedules`,
`cmd-kick-buried`, `cmd-flush-tube`, `cmd-flush-buried`, `cmd-pause-tube`,
`cmd-con-set`, `cmd-rate-set`, `cmd-schedule-begin`, `cmd-schedule-put`,
`cmd-schedule-commit`, `cmd-schedule-abort`, `cmd-drain`, `cmd-undrain`.

Each counts commands received, not jobs affected: one `touch-all` heartbeat
adds 1 to `cmd-touch-all` whether it extended 1000 jobs or none, and never
touches `cmd-touch`.

The three batch commands count twice. The command adds 1 to its own counter
(`cmd-put-batch`, `cmd-reserve-batch`, `cmd-delete-batch`), however many jobs
it carries. Its jobs count as the single commands they stand in for, so
`cmd-put`, `cmd-reserve` and `cmd-delete` keep counting jobs whether a client
batches or not:

- `put-batch` adds each job it tried to `cmd-put`: a refused job counts, and
  the jobs after it, never tried, don't.
- `reserve-batch` adds each job it hands over to `cmd-reserve`, when it hands
  them over (for one that waited, when the jobs arrive). One that comes back
  empty adds nothing to `cmd-reserve`.
- `delete-batch` adds each id it names to `cmd-delete`, found or not, as a
  `delete` of each would.

So `cmd-put-batch` going up says producers are batching. The counters don't
give the size of a batch: `cmd-put` counts single puts as well as batched ones.

### Server info

| Field | Description |
|---|---|
| `pid` | Server process ID |
| `version` | Tuber version |
| `uptime` | Seconds since server start |
| `max-job-size` | Maximum job body size in bytes |
| `max-put-batch` | Most jobs one `put-batch` can carry. A client can check for this field before sending one: beanstalkd and older tubers don't have it, or the command |
| `max-put-batch-bytes` | Largest `put-batch` frame in bytes: 16 MiB, or one job of `max-job-size` and its line if that's larger |
| `max-reserve-batch` | Most jobs one `reserve-batch` can ask for |
| `max-delete-batch` | Most ids one `delete-batch` can name |
| `max-list-jobs` | Most jobs one `list-jobs` can list |
| `puts-refused-memory` | Cumulative jobs refused with `OUT_OF_MEMORY` for being over `--max-jobs-size`, or [near the container's memory limit](../README.md#in-a-container), schedules' included. A `put-batch` stops at its first. Alert on this and the next: clients that didn't try again have lost them |
| `puts-refused-storage` | The same, with `OUT_OF_STORAGE`, for `--max-storage-bytes` |
| `job-timeouts` | Cumulative TTR expirations |
| `job-disconnects` | Cumulative jobs put back because the connection holding them closed (including `quit`), or, in a [session](protocol.md#session-idrn), because it closed and no other came back for them in time |
| `job-loss-buries` | Cumulative jobs buried for being [lost](../README.md#lost-jobs) `--max-losses` times in a row. Alert on this: such a job is probably hanging or crashing its workers |
| `current-concurrency-keys` | Active concurrency keys |
| `current-schedules` | Recurring schedule entries held, across all owners |
| `current-schedules-size` | Memory those entries are charged against `--max-jobs-size`, beside `current-jobs-size` |
| `draining` | Whether server is draining |
| `hostname` | Server hostname |
| `id` | Server instance ID (random hex) |
| `name` | Instance name from `--name` (empty if none) |
| `os` | Operating system |
| `platform` | Platform identifier |
| `rusage-utime` | User CPU time (seconds.microseconds) |
| `rusage-stime` | System CPU time (seconds.microseconds) |
| `threads` | Threads that serve connections and run the queue (`--threads`). After 0.34.1 |
| `threads-busy-percent` | How much of the last minute those threads spent running, averaged over them. [When to add a thread](#threads). After 0.34.1 |
| `engine-busy-percent` | How much of the last minute the queue's engine spent on commands and ticks. It runs on one thread at a time. After 0.34.1 |
| `threads-busy-seconds`, `engine-busy-seconds` | The same, as seconds since the server started, the threads' summed over them. After 0.34.1 |

### Threads

`--threads` is how many threads serve connections and run the queue. One, the
default, costs the least CPU a job: below full load, 40 to 50% less than a
thread per core, with the same or better throughput and latency. At full load
more threads take more. [The numbers](performance.md#threads).

Every command goes through the queue's engine, which runs on one thread at a
time however many there are. The rest of the work, most of it, is reading and
writing the connections: the engine was about 15% of it in tests. So:

| `threads-busy-percent`, for a while | `engine-busy-percent` | So |
|---|---|---|
| under 70 | | Enough threads |
| over 70 | well under 100 | Another thread would help |
| over 70 | near 100 | The engine is the limit, and another thread won't help. Batches will: `put-batch`, `reserve-batch`, `delete-batch` |

A thread waiting for a WAL fsync counts as busy, since it can't do anything
else. Changing `--threads` takes a restart. In Prometheus:

```promql
rate(tuber_threads_busy_seconds_total[10m]) / tuber_threads > 0.7
  and rate(tuber_engine_busy_seconds_total[10m]) < 0.8
```

### Write-ahead log

Only meaningful when persistence is enabled with `-b`:

| Field | Description |
|---|---|
| `binlog-enabled` | `true` while the WAL is persisting jobs, `false` without `-b`. Exported as `tuber_binlog_enabled` (1/0). |
| `binlog-oldest-index` | Oldest WAL segment number |
| `binlog-current-index` | Current WAL segment number |
| `binlog-max-size` | Maximum WAL file size |

## Tube Stats (`stats-tube <tube>`)

Returns per-tube statistics in YAML format.

### Job counts and connections

| Field | Description |
|---|---|
| `name` | Tube name |
| `current-jobs-urgent` | Urgent jobs in this tube |
| `current-jobs-ready` | Ready jobs |
| `current-jobs-reserved` | Reserved jobs |
| `current-jobs-delayed` | Delayed jobs |
| `current-jobs-held` | `aft:` jobs waiting for their group |
| `current-jobs-buried` | Buried jobs |
| `total-jobs` | Cumulative jobs created in this tube |
| `current-using` | Connections using this tube for `put` |
| `current-watching` | Connections watching this tube |
| `current-waiting` | Connections waiting for jobs on this tube |
| `cmd-delete` | Cumulative deletes on this tube, those by `cancel` and the flush commands too |
| `cmd-pause-tube` | Cumulative pause commands on this tube |
| `pause` | Current pause duration in seconds |
| `pause-time-left` | Seconds remaining in current pause |
| `longest-time-ready` | Seconds the longest-ready job has been ready, whatever its priority, give or take one (0 if none is ready). The one to alert on for a tube that's fallen behind |
| `longest-time-reserved` | Seconds the longest-reserved job has been reserved, give or take one (0 if none is). A worker that's stuck but still touching its job shows here |
| `time-short-of-workers` | Seconds the tube has had a job that could start and no worker free to take it. [Whether more workers would help](#short-of-workers) |
| `oldest-ready-id`, `oldest-ready-age` | The id of the ready job next out, and its age: seconds since its put. A more urgent job put since hides an older one |
| `oldest-delayed-age`, `oldest-buried-age` | The same for the delayed job due next, and the buried job kicked next |

### Throughput and failure rates

| Field | Description |
|---|---|
| `total-reserves` | Cumulative reserve operations |
| `total-timeouts` | Cumulative TTR timeouts |
| `total-disconnects` | Cumulative jobs put back because the connection holding them closed |
| `total-loss-buries` | Cumulative jobs buried for being [lost](../README.md#lost-jobs) `--max-losses` times in a row. Also counted in `total-buries` |
| `total-buries` | Cumulative bury operations |
| `bury-rate` | Fraction of reserves that ended in a bury (`total-buries / total-reserves`, 0 if no reserves) |

### Idempotency dedups

A `put` whose `idp:` key matches a job already in the tube creates nothing and replies `INSERTED <id> <STATE>`. These count those hits by the state of the job matched. A hit on a **buried** job is the one to watch: the job had failed. The put [kicks it](../README.md#a-put-kicks-a-buried-job), so a count that keeps rising is work that fails each time it's tried.

| Field | Description |
|---|---|
| `total-deduped-ready` | Dedups against a ready job |
| `total-deduped-reserved` | Dedups against a reserved job. None for a job put with `idp:<key>:until-reserved`, as it doesn't hold its key then |
| `total-deduped-delayed` | Dedups against a delayed job |
| `total-deduped-buried` | Dedups against a buried job, which the put kicked |
| `total-deduped-deleted` | Dedups against a cooldown tombstone (`idp:<key>:<ttl>`, job already deleted) |

### Times

How long jobs spend in each state. All are in seconds, and each has the same
seven fields, such as `time-ready-p95`. `time-reserved` has three more:
`time-reserved-ewma`, the moving average that `weighted-fair` goes by, in which
the newest job counts for 10%, and [two more](#groups-of-run-times).

| Name | Times | Recorded when |
|---|---|---|
| `time-ready` | How long the job was ready: its wait for a worker. Starts again each time it becomes ready, so delays and earlier tries aren't in it. Time behind a `con:` or `rate:` key, or in a paused tube, is | It's reserved |
| `time-reserved` | How long a worker held it, whether it deleted, released or buried it, ran out of TTR or disconnected | Its worker lets go |
| `time-total` | How long it took from put to delete, delays and retries too. Not in `/metrics` | Its worker deletes it |

| Field | Description |
|---|---|
| `*-mean` | Mean of the recent ones. For `time-reserved`, times the jobs a second you expect, it's the workers you need, if each takes one job at a time |
| `*-p50`, `*-p95`, `*-p99` | Percentiles of the recent ones, to within an eighth |
| `*-sum` | Total since the tube was created |
| `*-samples` | How many since the tube was created |
| `*-within` | How many since the tube was created took up to each of these seconds, as `{0.001: 2, 0.005: 9, ..., 86400: 40}`. Its `30` over `*-samples` is the share that started within 30 seconds |

"Recent" is at least the last 5 minutes and at least the last 1000 times, and up
to twice that or more: a quiet tube keeps its last times until it has new ones.

A tube other than `default` goes once it has no jobs and no connection is using
or watching it, and all its stats go with it. So they start again from 0 when
the server restarts, and may when a deploy restarts every worker. Prometheus's
`rate` allows for that.

These are recorded as things happen, so they stop moving if the workers stop.
`longest-time-ready` doesn't: alert on that.

To alert on a promise, such as 99% of jobs started within 30 seconds:

```promql
sum by (tube) (rate(tuber_tube_time_ready_seconds_bucket{le="30"}[10m]))
  / sum by (tube) (rate(tuber_tube_time_ready_seconds_count[10m])) < 0.99
```

A worker that takes several jobs at once, with `reserve-batch`, holds them all
from then. If it runs them one at a time, the last one's `time-reserved` has
the wait for all the others in it, and if it deletes them all at the end, they
all have the time the whole batch took. So it's how long workers held the jobs,
but not how long the work took, and `time-ready` leaves out their wait in the
worker.

### Short of workers

Jobs wait for one of two reasons. Either there's no worker free, or something is
holding the jobs back: a `con:` key that's full, a `rate:` key waiting out its
interval, or a paused tube. More workers only help with the first.

`time-short-of-workers` is how many seconds the tube has had a job that could
start, with no worker free to take it:

| Jobs are waiting, and it's | So |
|---|---|
| growing | More workers would start them sooner |
| not growing | They're being held back |

It never falls, except to start again as any tube's stats can, so what counts is
how fast it grows. Another 30 seconds over 10 minutes is a few bursts; another
600 is short of workers all the time. It's looked at once a second, so shorter
bursts may be missed or rounded up, which evens out over minutes.

It doesn't say how long jobs wait: a busy tube that always has one waiting 50 ms
is always short. So alert on it along with `longest-time-ready`:

```promql
tuber_tube_longest_time_ready_seconds > 300
  and rate(tuber_tube_short_of_workers_seconds_total[10m]) > 0.5
```

And for jobs held back too long, such as by a pause that someone forgot:

```promql
tuber_tube_longest_time_ready_seconds > 3600
  and rate(tuber_tube_short_of_workers_seconds_total[10m]) == 0
```

Nor does it say if there are too many workers. For that, see how many are idle
at the busiest time, with `min_over_time(tuber_tube_waiting[1d])`. A worker that
watches several tubes is in the count for each.

### Groups of run times

One tube's jobs can be of two or three kinds, such as those with nothing to do
and those with real work, and then the mean and the median may be a time that
hardly any job takes. `time-reserved` has two more fields for that:

| Field | Description |
|---|---|
| `time-reserved-groups` | The groups the recent times fall into, as the median of each and its share of the jobs. `{0.035: 0.689, 5.82: 0.311}` is 68.9% that take around 35 ms and 31.1% that take around 5.8 seconds. With one group there's one, and with no times, `{}` |
| `time-reserved-recent` | The recent times themselves, to chart: how many took up to each of these seconds and longer than the one before it. `{0.024576: 0, 0.028672: 137, 0.032768: 164, ...}` has 164 that took between 28.672 and 32.768 ms. They're from just before the shortest to the longest, each up to a quarter longer than the last |

- Groups have to be well apart to be told apart: 5 to 8 or more times, by how
  widely each is spread. A group is at least 10 jobs and 1 in 200 of them, and
  a small one can take 1000 jobs or more to show.
- They don't say when the jobs ran. If a tube's jobs all slow down from 3
  seconds to 30, it looks like two kinds of job until the old times age out.
- Jobs that run out of TTR are in there too, and may be a group of their own.

Both are to look at and to chart, not to rely on: how groups are found and the
seconds they're counted at may change in any release. Take them from the output.
Neither is in `/metrics`.

### Processing time

Deprecated: use `time-reserved-*`, which times failures too. These and
`queue-time-*` go at 1.0.

These fields track how long workers take to complete jobs on this tube,
measured from `reserve` to `delete`.

| Field | Description |
|---|---|
| `processing-time-ewma` | Exponentially weighted moving average of processing time (seconds, alpha=0.1) |
| `processing-time-min` | Minimum observed processing time (seconds) |
| `processing-time-max` | Maximum observed processing time (seconds) |
| `processing-time-samples` | Number of completed jobs included in timing stats |

### Dual EWMA (fast/slow)

Job processing times often have a bimodal distribution — for example, idempotent
jobs that exit immediately vs jobs that do real work. A single EWMA blends these
into a misleading middle value. Tuber splits samples at a 100ms threshold:

| Field | Description |
|---|---|
| `processing-time-fast-threshold` | Threshold separating fast from slow jobs (seconds, currently 0.1) |
| `processing-time-ewma-fast` | EWMA for jobs completing below the threshold (alpha=0.1) |
| `processing-time-samples-fast` | Number of fast samples |
| `processing-time-ewma-slow` | EWMA for jobs completing in >= 100ms (alpha=0.1) |
| `processing-time-samples-slow` | Number of slow samples |

### Percentiles

Percentiles of the last 1000 processing times.

| Field | Description |
|---|---|
| `processing-time-p50` | Median processing time (seconds) |
| `processing-time-p95` | 95th percentile processing time (seconds) |
| `processing-time-p99` | 99th percentile processing time (seconds) |

All percentile fields return 0 when no samples have been recorded.

### Queue time (time-in-queue)

Deprecated: use `time-ready-*`. Queue time is a job's whole age each time it's
reserved, so delays, and the time spent on earlier tries, read as a wait for a
worker.

| Field | Description |
|---|---|
| `queue-time-ewma` | EWMA of queue time (seconds, alpha=0.1) |
| `queue-time-min` | Minimum observed queue time (seconds) |
| `queue-time-max` | Maximum observed queue time (seconds) |
| `queue-time-samples` | Number of reserves included in queue-time stats |

## Job Stats (`stats-job <id>`)

Returns per-job statistics in YAML format.

| Field | Description |
|---|---|
| `id` | Job ID |
| `tube` | Tube name |
| `state` | Current state: `ready`, `reserved`, `delayed`, or `buried` |
| `pri` | Priority |
| `age` | Seconds since job was created |
| `delay` | Latest delay in seconds: the put's, the last release's, or its wait after being lost |
| `ttr` | Time-to-run in seconds |
| `time-left` | Seconds until deadline (reserved: TTR expiry, delayed: becomes ready) |
| `time-ready` | Seconds this job has been ready (0 if not ready). Starts again each time it becomes ready: after a delay, a release, a timeout, a kick. Time in a paused tube, or behind a full `con:` key or a `rate:` interval, counts. Across a restart with `-b`, it counts from before only if the WAL says when that was: not for a job a worker held, one whose delay has ended, or one compaction has rewritten since it was first delayed or reserved |
| `time-reserved` | Seconds this job has been reserved (0 if not reserved) |
| `buried-at` | When this job was buried, in RFC 3339 and UTC (empty if not buried). For one buried before tuber 0.24.0 it can be 1970, as the WAL may not say |
| `bury-reason` | Why: the name its worker gave `bury`, or `timeout`, `disconnect` or `unreadable-body` if tuber buried it (empty if none, or not buried) |
| `reserves` | Times this job has been reserved |
| `timeouts` | Times this job has timed out (TTR expired) |
| `disconnects` | Times this job was put back because the connection holding it closed (including `quit`), as `job-disconnects` counts |
| `loss-streak` | Times in a row this job has been [lost](../README.md#lost-jobs): its timeouts and disconnects since it was last released, buried by a worker, or kicked |
| `releases` | Times this job has been released |
| `buries` | Times this job has been buried |
| `kicks` | Times this job has been kicked |
| `releases-since-kick` | Times this job has been released since its last kick, or ever if it hasn't been kicked. [The one to give up on a job by](protocol.md#giving-up-on-a-job). After 0.33.0 |
| `idempotency-key` | Idempotency key (empty if none) |
| `idempotency-ttl` | Cooldown TTL in seconds after deletion (0 if none) |
| `idempotency-until` | What ends the job's [hold on its key](protocol.md#how-long-an-idp-key-is-held): `deleted`, or `reserved` for `idp:<key>:until-reserved` (empty if it has no key). After 0.32.0 |
| `group` | Group name (empty if none): the first, if the job is in several |
| `groups` | Every [group](protocol.md#a-duplicates-group) the job is in, the first included, with commas between them: `"batch-1,batch-2"` (empty if none). After 0.32.0 |
| `group-count` | How many groups the job is in. After 0.32.0 |
| `after-group` | After-group dependency (empty if none) |
| `concurrency-key` | Concurrency key (empty if none) |
| `concurrency-limit` | The key's limit in force: its `con-set` limit, or else the smallest `:N` declared by its ready and reserved jobs and this one (0 if no key) |
| `concurrency-interval` | The key's `con-set` interval in ms (0 if none, or no key) |
| `rate-key` | Rate key (empty if none) |
| `rate-interval` | The rate key's `rate-set` interval in ms (0 if none, or no key) |
| `file` | WAL file sequence number (0 if no WAL) |

## Group Stats (`stats-group <name>`)

Returns group state in YAML format. Returns `NOT_FOUND` if no member or
dependent has ever referenced the group, or if every member has been
deleted and there are no `aft:` waiters left (groups are reaped the
moment they go idle).

| Field | Description |
|---|---|
| `name` | Group name |
| `ready` | Members currently in the ready queue |
| `reserved` | Members currently reserved by a worker |
| `delayed` | Members currently delayed |
| `buried` | Members currently buried (block group completion) |
| `buried-jobs` | The ids of the buried members, oldest bury first, as a YAML list: `[42, 57]`, `[]` if none. At most 50: `buried` counts them all. `stats-job` gives each one's tube and bury reason, and `kick-job` frees the group. After 0.34.0 |
| `waiting-jobs` | `aft:` jobs held until this group completes |

A job in several groups counts in each. `ready/reserved/delayed/buried` are computed by scanning live jobs at
query time, so they always reflect current state without depending on
counter bookkeeping at every transition. Field names are intentionally
bare (no `current-jobs-` prefix) since `stats-group` is a tuber
extension and has no beanstalkd-client compatibility surface.

## Idempotency Key Stats (`stats-idp <tube> <key>`)

The job an `idp:` key names in a tube, in YAML. `NOT_FOUND` if it names none,
live or in cooldown, so a put with the key would queue a new job. That's so
while a job put with `idp:<key>:until-reserved` is reserved.

| Field | Description |
|---|---|
| `tube`, `key` | As asked for |
| `id` | The job's id |
| `state` | `ready`, `reserved`, `delayed` or `buried`; `deleted` for a key in cooldown, whose job is gone |
| `idempotency-until` | As in `stats-job`: `deleted` or `reserved`. After 0.32.0 |
| `cooldown-left` | Seconds until the cooldown ends, rounded up (0 unless `deleted`) |

## Con Key Stats (`stats-con <key>`)

One `con:` key, in YAML. `NOT_FOUND` for a key with no settings and no ready
or reserved jobs. Times are in milliseconds, as `con-set` takes them.

| Field | Description |
|---|---|
| `key` | The key |
| `limit` | The limit in force: the `con-set` limit, or else the smallest `:N` its ready and reserved jobs declare, 1 if none |
| `limit-set` | `true` if the limit comes from `con-set`, `false` if from the jobs |
| `interval` | The `con-set` interval (0 if none) |
| `interval-left` | Until the interval lets another job start (0 if it can now) |
| `reserved` | The key's reserved jobs |
| `ready` | The key's ready jobs, in any tube |

## Rate Key Stats (`stats-rate <key>`)

One `rate:` key, in YAML. `NOT_FOUND` for a key with no interval and no ready
jobs. Times are in milliseconds, as `rate-set` takes them.

| Field | Description |
|---|---|
| `key` | The key |
| `interval` | The `rate-set` interval (0 if none) |
| `interval-left` | Until the interval lets another job start (0 if it can now) |
| `ready` | The key's ready jobs, in any tube |

## Schedule Stats (`stats-schedule <owner> <name>`)

One recurring schedule entry, in YAML. `NOT_FOUND` if the owner has no
entry of that name. Times are RFC 3339 in the entry's own zone (UTC for
`every` specs), so a DST change shows in the offset; `""` when there is
none yet. Counters live in memory and restart from 0 with the server;
`last-fire` is persisted with the entry.

| Field | Description |
|---|---|
| `owner`, `name` | The entry's identity |
| `spec` | The schedule as the app wrote it |
| `tube`, `pri`, `delay`, `ttr` | What each fire puts |
| `tags` | `idp:`/`grp:`/`aft:`/`con:`/`rate:` tags each fire carries |
| `catchup` | What a missed tick does: `once`, `once within <n>s` (`catchup:<n>`), or `never` (`catchup:0`) |
| `synced-at` | When this definition took effect: added, or last changed |
| `next-fire`, `next-fire-2`, `next-fire-3` | The next three fires. The quickest way to check tuber read a zone the way it was meant |
| `last-fire` | When the entry last fired |
| `last-result` | The reply a client would have got from the latest fire: `INSERTED <id>`, `INSERTED <id> <STATE>` for a dedup (`KICKED` if it found the job buried), or the refusal |
| `total-fires` | Fires since server start: the sum of the next seven |
| `total-inserted` | Fires that queued a job |
| `total-deduped-ready`, `-reserved`, `-delayed`, `-buried`, `-deleted` | Fires whose `idp:` key matched a job in that state (`deleted`: a cooldown tombstone) and added none. One that matched a `buried` job kicked it |
| `total-rejected` | Fires the put path refused: `DRAINING`, `OUT_OF_MEMORY`, `OUT_OF_STORAGE`, `INTERNAL_ERROR` |
| `buried-streak` | Fires in a row that found the entry's job buried, and kicked it; reset by any other result, such as a fire that finds the job still running. Above 1 means it failed again after a kick |

## Prometheus Metrics

When `--metrics-port` is set, an HTTP endpoint at `/metrics` serves
Prometheus-format metrics. It listens on the `-l` address (`127.0.0.1` if that's
a Unix socket) unless `--metrics-listen` gives it another, e.g. `127.0.0.1` to
keep it local while the queue port is public. It answers `503` until the server
is serving. [`/status`](../README.md#readiness--health-checks), beside it, says
how the server is, and `/live` whether to restart it.

### Gauges (instantaneous values)

| Metric | Description |
|---|---|
| `tuber_jobs_urgent` | Current urgent jobs |
| `tuber_jobs_ready` | Current ready jobs |
| `tuber_jobs_reserved` | Current reserved jobs |
| `tuber_jobs_delayed` | Current delayed jobs |
| `tuber_jobs_held` | Current `aft:` jobs waiting for their group |
| `tuber_groups_stuck` | Groups with a buried job and `aft:` jobs waiting on them (`current-groups-stuck`) |
| `tuber_jobs_buried` | Current buried jobs |
| `tuber_jobs_detached` | Current reserved jobs held for a session with no connection |
| `tuber_connections_current` | Current connections |
| `tuber_sessions_current` | Current sessions |
| `tuber_producers_current` | Current producers |
| `tuber_workers_current` | Current workers |
| `tuber_waiting_current` | Current waiting connections |
| `tuber_tubes_current` | Current number of tubes |
| `tuber_uptime_seconds` | Server uptime |
| `tuber_threads` | Threads that serve connections and run the queue (`--threads`) |

### Counters (cumulative)

| Metric | Description |
|---|---|
| `tuber_jobs_total` | Jobs put since the server started, and those it replayed (`total-jobs`) |
| `tuber_jobs_created_total` | Jobs ever created (`total-jobs-created`); with `-b` a restart keeps the count |
| `tuber_puts_refused_total{limit="..."}` | Jobs refused for being out of `memory` (`--max-jobs-size`, or the container's) or `storage` (`--max-storage-bytes`). Alert when it rises |
| `tuber_job_timeouts_total` | Total TTR timeouts |
| `tuber_job_disconnects_total` | Total jobs put back because the connection holding them closed |
| `tuber_job_loss_buries_total` | Total jobs buried for being lost `--max-losses` times in a row |
| `tuber_connections_total` | Total connections |
| `tuber_cmd_total{cmd="<name>"}` | Per-command counters |
| `tuber_threads_busy_seconds_total` | Time the threads spent running, summed over them: `rate()` divided by `tuber_threads` is how busy they are. [When to add a thread](#threads) |
| `tuber_engine_busy_seconds_total` | Time the queue's engine spent on commands and ticks: `rate()` is how busy it is, of one thread |

### Per-tube metrics

Each has a `tube` label:

| Metric | Description |
|---|---|
| `tuber_tube_ready_jobs{tube="..."}` | Ready jobs |
| `tuber_tube_delayed_jobs{tube="..."}` | Delayed jobs |
| `tuber_tube_held_jobs{tube="..."}` | `aft:` jobs waiting for their group |
| `tuber_tube_buried_jobs{tube="..."}` | Buried jobs |
| `tuber_tube_reserved_jobs{tube="..."}` | Reserved jobs |
| `tuber_tube_waiting{tube="..."}` | Waiting connections |
| `tuber_tube_jobs_total{tube="..."}` | Total jobs created |
| `tuber_tube_deletes_total{tube="..."}` | Total deletes |
| `tuber_tube_timeouts_total{tube="..."}` | Total TTR timeouts |
| `tuber_tube_disconnects_total{tube="..."}` | Total jobs put back because the connection holding them closed |
| `tuber_tube_loss_buries_total{tube="..."}` | Total jobs buried for being lost `--max-losses` times in a row |
| `tuber_tube_bury_rate{tube="..."}` | Bury rate |
| `tuber_tube_processing_time_ewma{tube="..."}` | Processing time EWMA |
| `tuber_tube_processing_time_ewma_fast{tube="..."}` | Processing time EWMA (fast jobs) |
| `tuber_tube_processing_time_ewma_slow{tube="..."}` | Processing time EWMA (slow jobs) |
| `tuber_tube_processing_time_p50{tube="..."}` | Processing time p50 |
| `tuber_tube_processing_time_p95{tube="..."}` | Processing time p95 |
| `tuber_tube_processing_time_p99{tube="..."}` | Processing time p99 |
| `tuber_tube_longest_time_ready_seconds{tube="..."}` | How long the longest-ready job has been ready. The one to alert on for a tube that's fallen behind |
| `tuber_tube_longest_time_reserved_seconds{tube="..."}` | How long the longest-reserved job has been reserved |
| `tuber_tube_short_of_workers_seconds_total{tube="..."}` | How long the tube has had a job that could start and no worker free to take it: [whether more workers would help](#short-of-workers) |
| `tuber_tube_time_ready_seconds{tube="..."}` | Histogram: how long jobs were ready before a worker reserved them |
| `tuber_tube_time_reserved_seconds{tube="..."}` | Histogram: how long workers held jobs, however it ended |
| `tuber_tube_queue_time_ewma{tube="..."}` | Queue time EWMA |
| `tuber_tube_deduped_total{tube="...",state="..."}` | `idp:` dedups by state of the job matched (`ready`, `reserved`, `delayed`, `buried`, `deleted`). Alert on `state="buried"` rising |

### Per-key metrics

For each `con:` key with settings (`list-cons`), with a `key` label. Keys
named only by jobs are left out, since there may be one per user:

| Metric | Description |
|---|---|
| `tuber_con_limit{key="..."}` | The limit in force |
| `tuber_con_interval_seconds{key="..."}` | The interval between starts (0 for none) |
| `tuber_con_reserved_jobs{key="..."}` | Reserved jobs |
| `tuber_con_ready_jobs{key="..."}` | Ready jobs |

For each `rate:` key with an interval (`list-rates`), likewise:

| Metric | Description |
|---|---|
| `tuber_rate_interval_seconds{key="..."}` | The interval between starts |
| `tuber_rate_ready_jobs{key="..."}` | Ready jobs |

### Per-schedule metrics

`tuber_schedules` (gauge) counts entries. Each of these has `owner` and
`name` labels:

| Metric | Description |
|---|---|
| `tuber_schedule_fires_total{…,result="..."}` | Fires by result: `inserted`, `deduped_ready`, `deduped_reserved`, `deduped_delayed`, `deduped_buried`, `deduped_deleted`, `rejected` |
| `tuber_schedule_last_fire_timestamp_seconds` | Unix time of the last fire; absent until the first |
| `tuber_schedule_next_fire_timestamp_seconds` | Unix time of the next fire |

An entry that has stopped queueing work because its `idp:` key matches a
buried job:

```
increase(tuber_schedule_fires_total{result="deduped_buried"}[2h]) > 0
```

An entry that has stopped firing at all, for one that fires at least hourly:

```
time() - tuber_schedule_last_fire_timestamp_seconds > 2 * 3600
```
