# Future Features & Improvements

Ideas sourced from open issues and pain points in the original [beanstalkd](https://github.com/beanstalkd/beanstalkd).

## Done

### `flush-tube <tube>`

([#25](https://github.com/beanstalkd/beanstalkd/issues/25)) — Atomically drain all jobs (ready, delayed, buried) from a tube.

```
flush-tube <tube>\r\n
```

Response: `FLUSHED <count>\r\n`

### `put` Parameter Extensions

Optional trailing parameters on `put`, using a `prefix:value` convention. All are order-independent and backwards compatible — existing clients simply omit them.

```
put <pri> <delay> <ttr> <bytes> [idp:<key>] [grp:<id>] [aft:<id>] [con:<key>]\r\n
```

**Key constraints:** All key values follow the same rules as tube names: 1–200 characters, same valid character set.

**Immutability:** All prefix keys are set at creation and cannot be changed on `release`. Priority and delay remain the only mutable operational knobs.

| Tag | Phase | Purpose |
|---------|-------|-------------------|
| `idp:` | put time | "Does this job already exist?" |
| `grp:` | delete time | "Decrement group counter" |
| `aft:` | state transition | "Is my group done yet?" |
| `con:` | reserve time | "Is this resource available?" |

They compose freely. For example, `grp:batch-1 con:grumpy-api` means three jobs in a group will process sequentially through the grumpy API — the `aft:` job fires when all three are deleted. Each feature just does its own bookkeeping at its own phase.

### `idp:` — Idempotency Keys

Prevent duplicate jobs on retry. Scoped per-tube.

```
put 100 0 60 11 idp:my-key\r\n
```

- Key lives as long as the job; removed on delete. `idp:<key>:until-reserved` lets go of it when a worker reserves the job, so a change while the job runs queues another
- Second put with same key returns `INSERTED <original-id>` (not an error — truly idempotent)

### `grp:` and `aft:` — Job Groups (Fan-out/Fan-in)

Lightweight server-assisted orchestration: one job spawns many children, then a final cleanup job runs after all children complete.

```
# Tag child jobs with a group
put 100 0 60 11 grp:batch-42\r\n

# Final job — held until all jobs in batch-42 are deleted
put 100 0 60 14 aft:batch-42\r\n

# Chaining — after job for group A, member of group B
put 100 0 60 14 aft:batch-a grp:batch-b\r\n
```

**Server state:** `HashMap<String, GroupState>` tracking pending count and waiting jobs.

**Design decisions:**

- Group is implicitly created on first tagged `put`
- If `aft:<id>` is used with no existing children (pending == 0), the job fires immediately. To build DAG structure before adding children, use `delay` on the `aft:` job to hold it while children are added
- Multiple `after` jobs per group are allowed
- Buried jobs block group completion (buried = something went wrong, don't run cleanup)
- Adding more jobs to a group after an `after` job is allowed — counter just increments
- **Chaining:** combine `aft:` and `grp:` on the same job to build DAG-style orchestration with no extra mechanism
- **Cycles** are refused: the put that would close one gets `BAD_FORMAT CYCLE` (see `docs/protocol.md`). The check searches the waits between groups from both ends and stops at the cheaper side, so building a long chain or a wide fan-in stays cheap

### `con:` — Concurrency Keys

Limit concurrent reserved jobs sharing a key (e.g. one-at-a-time per API endpoint). Jobs with a `con:` key are skipped during reserve if another job with the same key is already reserved.

### `reserve-mode <default|weighted>`

Switch between priority-first and weighted-random reserve strategies. Used with optional weight parameter on `watch`.

### Job Processing Duration Tracking

`reserved_at: Option<Instant>` on `Job`. Set on reserve, cleared on release/bury. On `delete`, computes processing time and total latency. Feeds into per-tube aggregate stats.

### Per-Tube Throughput Counters

`TubeStats` tracks `total_reserve_ct`, `total_timeout_ct`, and `total_bury_ct`, incremented at state transition points.

### Per-Tube Processing Time Stats (EWMA)

Tracks min/max/average processing time per tube using an exponentially weighted moving average. Updated on each successful delete. Extended with dual EWMA (fast/slow split at 100ms), percentiles (p50/p95/p99 from last 1000 slow samples), and bury rate.

### Enhanced `stats-tube` Output

([#37](https://github.com/beanstalkd/beanstalkd/issues/37)) — Includes processing time stats (EWMA, min, max, samples), dual EWMA (fast/slow), percentiles, bury rate, and throughput counters.

### Prometheus Metrics Endpoint

`/metrics` HTTP endpoint in Prometheus text format. Enabled via `--metrics-port <port>`. Exposes job gauges, tube stats, connection count, and uptime.

### Idempotency Tombstones

Post-completion idempotency via tombstone with TTL (`idp:key:N`) — prevents re-insertion of a recently completed job for N seconds after deletion. Tombstones are persisted in the WAL and restored on replay.

### `list-groups` and `stats-idp <tube> <key>`

The unfinished groups, and one `idp:` key's job or cooldown. There's no `list-aft`, since `aft:` names a group and `stats-group` has its `waiting-jobs`, and no `list-idp`: with a key per job the list could run to millions.

### `list-jobs <tube> buried`, and a reason on `bury`

([#45](https://github.com/beanstalkd/beanstalkd/issues/45)) — A tube's buried jobs with their stats, a page at a time, and why each was buried (`bury <id> <pri> reason=Net::ReadTimeout`), to pick them by. `kick-buried <tube> <count> reason=Net::ReadTimeout` tries those again.

## Partially Done

### Command Counters

Structure exists (`op_ct` array in `GlobalStats`) and is wired into `stats` output, but counters are not yet incremented in command handlers.

### WAL Fsync Mode

Done: `--wal-sync-interval` (env `TUBER_WAL_SYNC_INTERVAL`) exposes the fsync cadence. `0` means per-write (strongest durability); a positive duration bounds how much committed state can be lost on crash. Writes are buffered through a 64 KiB `BufWriter` so the syscall count stays low in all modes.

## Future

### `list-jobs` for other states

`ready`, `reserved`, `delayed`, and `held` for `aft:` jobs their group holds, which nothing lists today. Buried jobs page by `buried-at`; no other state has a time that's unique and kept over a restart, so these would page by id (`after=<id>`), which is the order they were put in. That needs a pass over the tube's jobs for each page, as no queue is in id order.

### Bulk Retrieval

([#427](https://github.com/beanstalkd/beanstalkd/issues/427)) — Reserve/peek multiple jobs at once. Needs a concrete command design (e.g. `reserve-batch <count>`, `peek-batch <tube> <state> <count>`).

### zstd Body Compression (Server-Side)

Compress job bodies in memory and in the WAL using zstd. Decompress transparently on `reserve`/`peek`. Invisible to clients — the protocol stays plain text.

- zstd is fast enough (>1 GB/s compress, >3 GB/s decompress) to add negligible latency
- JSON/text bodies (the common case) typically compress 3–5x
- Reduces both memory footprint and WAL disk usage
- Skip compression for small bodies (e.g. <64 bytes) where overhead exceeds savings
- Could be a server flag: `--compress` or `--compress-min-size <bytes>`

### OIDC / Bearer Token Authentication

Add optional authentication to the text protocol via an `AUTH` command:

```
AUTH bearer <token>\r\n
```

Response: `OK\r\n` or `UNAUTHORIZED\r\n`

**Design:**

- Per-connection auth — validate once at connect, all commands return `UNAUTHORIZED` until `AUTH` succeeds
- Server validates JWTs locally using the OIDC provider's JWKS (fetched at startup, refreshed periodically)
- No per-command round-trip to the IdP — just signature + claims checks (`exp`, `iss`, `aud`)
- Rust crates: `jsonwebtoken` for validation, `reqwest` for JWKS fetching
- Server flags: `--oidc-issuer <url>` and `--oidc-audience <aud>`

**Optional authorization via JWT scopes/claims:**

| Scope | Capabilities |
|---|---|
| `tuber:producer` | `use`, `put` |
| `tuber:worker` | `watch`, `reserve`, `delete`, `release`, `bury`, `touch` |
| `tuber:admin` | `stats`, `flush-tube`, `kick`, `pause-tube` |

Maps naturally onto the existing connection type bitmask (`CONN_TYPE_PRODUCER`, `CONN_TYPE_WORKER`).

**Open questions:**

- Token revocation mid-session: re-validate on a timer, or just let tokens expire naturally?
- Should unauthenticated mode remain the default (auth only when `--oidc-issuer` is set)?

### `job-history <id>`

Shows what happened to one job, in order: when each reserve, timeout, disconnect, release, bury and kick happened, and which connection held the job. `stats-job` already gives the counts, and issue #1 would put them on `RESERVED`. This adds when each event happened and who held the job, which is how a bad worker host shows up.

```
$ tuber job-history 48213
2026-12-09T05:02:12Z  reserve    worker 10.0.4.7:51234
2026-12-09T05:02:42Z  timeout    ttr 30s
2026-12-09T05:02:43Z  reserve    worker 10.0.4.9:51240
2026-12-09T05:02:44Z  bury
```

- **Record history only once a job leaves the normal path.** Put → reserve → delete records nothing. The first timeout, disconnect, release, bury or kick gives the job a small ring in `JobExt`: the last ~8 events, each a time, the event and the connection address. The reserve that led to it is filled in from the job's current reservation. Memory grows with the number of troubled jobs, not with all jobs, and counts against `--max-jobs-size`. A ring per tube of recent events wouldn't work: on a busy tube it holds seconds of history, and the job you look up has usually been failing for an hour.
- **In memory only**: no WAL change, and the history is gone after a restart.
- **A cheaper first step** is an INFO line for each such event, giving job id, tube, event and connection address. Today a TTR timeout is only counted (`src/server/tick.rs`). These events are rare enough to log, the lines survive restarts in the log pipeline, and they can be grepped.
- **The reply** is a YAML list like `list-tubes`. tuber-tui could show it beside a buried job.

### `tuber cron-preview`

Prints a schedule spec's next fires without a server (#15, closed when this was parked). Today you sync the spec to a server and read `stats-schedule`, which shows the next three. The cases worth seeing, such as a daylight-saving gap or repeat, an `every` with an offset, or day-of-month with day-of-week, are months away or need a clock set to a date. `Spec::parse` and `Spec::next_after` (`src/schedule/spec.rs`) are already pure functions of the spec and a time, so the work is the CLI and the output.

```
$ tuber cron-preview "0 2 * * * Australia/Melbourne" --from 2026-10-03T00:00:00Z --count 3
2026-10-04T03:00:00+11:00
2026-10-05T02:00:00+11:00
2026-10-06T02:00:00+11:00
```

- **`--from`** is an RFC 3339 time, now by default. **`--count`** is how many fires, 5 by default.
- **One fire per line**, in the spec's zone with its offset, so a gap or repeat shows. Perhaps UTC beside it.
- **A bad spec** prints `schedule-put`'s `BAD_SCHEDULE` reason and exits non-zero.
- **`docs/scheduler.md`**'s DST section (decision 2) would gain the command for each case.
- **To decide:** a top-level command or `tuber schedules preview <spec>`, and whether to take a whole `schedule-put` line, to check its tags too.

Parked, 2026-12-17, because nothing needs it yet: the schedules in use are `every` intervals and daily times well clear of 2 am, `tuber schedules` and `stats-schedule` show the next fires of a synced one, and a test tuber refuses a bad spec. The unit tests in `spec.rs` cover the daylight-saving rules. Worth building when someone writes a schedule near a daylight-saving change, or when more apps than our own use schedules.

### `rate:` keys

Done, for the WAL v10 release. `con:` did two jobs in 0.22.0: how many run at once, and how often they start. This splits them, so a job can have a lock of its own and a shared pace: `con:order-9 rate:shopify`, with `rate-set shopify interval=500` on the server. Left to do by 1.0: take `interval` out of `con-set`. The design, and why not several `con:` keys or one general `tag:`, are in [`docs/future/rate-keys.md`](future/rate-keys.md).

### Several `grp:` groups on one job

Done, after 0.32.0 (#68). A duplicate `idp:` put dropped its `grp:`, so a batch's `aft:` job could run before work the batch had asked for, if another batch had asked first. Now the duplicate adds its group to the job it matched. Left out: several `grp:` tags on one put. The design is in [`docs/future/several-groups.md`](future/several-groups.md).

## Known Pain Points (C version) That Rust Helps With

- **Monotonic time** ([#166](https://github.com/beanstalkd/beanstalkd/issues/166)) — `tokio::time::Instant` avoids DST/clock-skew issues
- **Memory safety** — Rust's ownership model eliminates the crash and leak bugs reported in multiple issues
- **Structured logging** ([#378](https://github.com/beanstalkd/beanstalkd/issues/378)) — already covered by `tracing`

## Known Bugs to Avoid

- **File descriptor exhaustion** ([#361](https://github.com/beanstalkd/beanstalkd/issues/361)) — connections hang when server runs out of FDs
- **Binlog growth** ([#622](https://github.com/beanstalkd/beanstalkd/issues/622)) — binlogs grow unbounded when delaying jobs
- **fsync audit** ([#477](https://github.com/beanstalkd/beanstalkd/issues/477)) — ensure correct fsync usage in write-ahead log

## Rejected Ideas

- ~~**Reserve by ID / put with ID** ([#379](https://github.com/beanstalkd/beanstalkd/issues/379))~~ — superseded by `idp:` keys
- ~~**Wait command** ([#560](https://github.com/beanstalkd/beanstalkd/issues/560))~~ — superseded by `aft:` groups
- ~~**Tube size limits** ([#56](https://github.com/beanstalkd/beanstalkd/issues/56))~~ — conflicts with ephemeral tube design
