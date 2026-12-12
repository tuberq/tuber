# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

This is a Rust rewrite of [beanstalkd](https://github.com/beanstalkd/beanstalkd), a simple and fast work queue. The original C source is in `tmp/` for reference. We use tokio for async I/O.

## Build & Test Commands

```bash
cargo build                        # Build
cargo test                         # Run all tests
cargo test test_name               # Run a single test
cargo clippy                       # Lint
cargo fmt -- --check               # Check formatting
cargo run -- -l 0.0.0.0 -p 11300  # Run server
```

## Benchmarking

`./bench.sh` runs `benches/throughput.rs`. Before believing a difference of a few percent:

- **Run the old version against itself too**, shuffled in with the new one's runs: that difference is all noise. On a laptop in use it has reached 25%, so use an idle machine.
- **Count the server's instructions, not only its time** (`perf stat -e instructions:u,cycles:u`). A change that does more work has more of them. The same instructions in more cycles is about where things are in memory, the code included, and may be luck.

That luck can be large. A change that touched neither made deletes 36% slower on a Ryzen 5600, when one connection held 100,000 jobs: nearly all of such a delete is the scan in `ServerState::unreserve`, whose 15-byte loop had moved to straddle two 64-byte cache lines, which costs a cycle each time round. Any change can move it, either way, so it's not one to undo. To tell, find the loop in `objdump -d` in both builds. Building both with `RUSTFLAGS="-C llvm-args=-align-all-blocks=6"` made them equal, but slow, so it's a test and not for releases; `-align-loops=64` didn't reach that loop.

## Architecture

The codebase mirrors the original C beanstalkd structure:

- **`src/main.rs`** - The `tuber` binary: the jemalloc `#[global_allocator]`, and `cli::run` with `ee/`'s replication flags and hook. The one place MIT code and `ee/` meet.
- **`src/cli.rs`** - The command line, using clap subcommands (`server`, `put`, `stats`, `tubes`, `schedules`, `work`, `check`). Parses args and dispatches. `cli::run(customize, configure)` builds the command and lets `customize` add `ee/`'s `server` flags; `configure` is a hook that gets the `server` matches and can change the `server::ServerConfig` before the server starts. Never names `ee/`, so it builds without it. `run` builds the command and creates the tokio runtime itself, both after the `TUBER_WAL_SYNC_INTERVAL` alias: clap reads an arg's env var when the arg is built.
- **`ee/`** - Paid features, BUSL-1.1 (`ee/LICENSE`); everything else is MIT. A module of the tuber crate (`lib.rs` mounts it with `#[path]`), written as an outside crate would be: it reaches tuber only through `tuber::` paths to `pub` items, which `ee/tests/boundary.rs` enforces. Holds WAL streaming replication (`ee/replication/`, design in `ee/docs/replication.md`): experimental, `--replication-listen` hidden from `--help`, warns at startup and on each replica connection. Its tests are the `ee_*` targets in `Cargo.toml`.
- **`src/lib.rs`** - Library root, exports all modules.
- **`src/server.rs`** - Tokio server, accepts connections and dispatches to protocol handler.
- **`src/net.rs`** - What the server listens on (`Listener`) and the client dials: TCP, or a Unix socket given as `unix:<path>` (`unix_path`) to `-l`, `-a` or their env vars. `UnixSocket::bind` replaces a socket file nothing is listening on and refuses a live one; dropping it removes the file, if it's still the one it made. `handle_connection` and its readers are generic over the stream.
- **`src/protocol.rs`** - Beanstalkd text protocol parser and command dispatch. The protocol is line-based (`\r\n` terminated). See `tmp/prot.c` for the full C implementation. Includes tuber extensions: `idp:`, `grp:`, `aft:`, `con:`, `rate:` tags on `put`, `put-batch`, `reserve-mode`, `reserve-meta`, `flush-tube`, `flush-buried`, and `touch-all`.
- **`src/job.rs`** - Job struct and job storage (hash table). Jobs have states: Ready, Reserved, Buried, Delayed. Jobs are ordered by priority then ID. Includes fields for idempotency key, group, after-group, and concurrency key.
- **`src/tube.rs`** - Named queues ("tubes"). Each tube has a ready queue (`ReadyQueue`: a priority heap, with jobs that have a key grouped by `rate:` and then `con:` key, so a reserve steps past a blocked key in one move), delay heap, buried list, and waiting connections list. Default tube is "default".
- **`src/con.rs`** - `con:` keys (`ConKeys`): one entry per key holding its reservations, the limits its ready and reserved jobs declare, and its `con-set` settings (limit, interval, last start), so a reserve asks one table whether a key is blocked. Also the heap of interval ends the engine's timer waits on (`next_wake`). **`src/server/cons.rs`** has `con-set`, `stats-con`, `list-cons` and the timer's hooks, for `rate:` keys too (`next_key_wake`, armed only while a reserve is parked, and `key_wake`). With `-b` a limit is in the WAL (`wal::StoredSetting`, `ServerState::record_setting`); the interval is in memory only, deprecated for `rate:` keys, and goes by 1.0.
- **`src/rate.rs`** - `rate:` keys (`RateKeys`): one entry per key with its interval (`rate-set`), last start and count of ready jobs, and a heap of interval ends as `con.rs` has. Separate from `con:` keys; a job can have one of each (`docs/future/rate-keys.md` has why). **`src/server/rates.rs`** has `rate-set`, `stats-rate` and `list-rates`. With `-b` the interval is in the WAL (`StoredSetting`, `record_setting`), and a job's key is a `FullJob` extension field.
- **`src/server/losses.rs`** - Lost jobs (#2): `lose_job` puts back a job whose TTR ran out (tick) or whose connection closed (`unregister_conn`), and `LossPolicy` (`--max-losses`, `--loss-delay`) decides from `Job::loss_streak` whether it's ready, delayed or buried. Release, bury and kick reset the streak. Burying goes through `ServerState::bury_job`, as a worker's `bury` does.
- **`src/conn.rs`** - Per-connection state: current tube (`use`), watched tubes (`watch`), reserved jobs list, reserve mode (FIFO or weighted), whether `RESERVED` carries the job's stats (`reserve-meta`), and read/write buffers.
- **`src/heap.rs`** - Binary min-heap used for ready queue (priority ordering), delay queue (deadline ordering), and connection timeouts.
- **`src/histogram.rs`** - How long things took (`Histogram`, three in each tube's stats: `time-ready`, `time-reserved`, `time-total`): cumulative counts up to fixed bounds for Prometheus, and fine log-scale buckets over two rotating windows behind the recent mean, the percentiles and the groups (`groups` finds the separate humps, for `time-reserved-groups`). `weighted-fair` divides by a moving average kept beside it (`TubeStats::record_held`), not by its recent mean, which is too slow to follow an outage.
- **`src/state_times.rs`** - Each tube's ready and reserved jobs by the second they became so (`StateTimes`), for `longest-time-ready` and `longest-time-reserved`. Kept by `ServerState::set_job_state`, which every change of a job's state goes through, and `count_job`, for a job that joins or leaves the map. Beside them, `time-short-of-workers` is the tick's: once a second, `count_short_of_workers` finds the tubes with a job that nothing but the lack of a worker is holding back.
- **`src/shrink.rs`** - Gives back what a burst grew: once a second the tick shrinks the job, tube and group tables, the `con:` and `rate:` key tables, the set of tubes reserves are parked on, each tube's queues and `idp:` indexes, and the TOAST index, whichever is less than a quarter full (`ServerState::shrink_sparse_collections`).
- **`src/wal.rs`** - Write-ahead log for persistence (optional, enabled with `-b`).
- **`src/client.rs`** - Client for connecting to a tuber server, over TCP or a Unix socket. Used by CLI subcommands.
- **`src/cmd_put.rs`** - CLI `put` command: submits jobs to a tube, or one per stdin line, sent with `put-batch` when the server's `stats` has `max-put-batch` (a batch is the lines already read in, so typed lines go one at a time).
- **`src/cmd_stats.rs`** - CLI `stats` command: displays global or per-tube statistics.
- **`src/cmd_tubes.rs`** - CLI `tubes` command: lists all tubes with job count summaries.
- **`src/cmd_work.rs`** - CLI `work` command: reserves and executes jobs as shell commands with parallel workers.
- **`src/cmd_schedules.rs`** - CLI `schedules` command: lists recurring schedule entries with next fire and last result.
- **`src/cmd_check.rs`** - CLI `check` command: copies a WAL directory into `--scratch` (WAL before TOAST, `fs::copy` so it clones where it can), holding the source's `lock` shared so a running server is refused, and runs `server::check_startup` (the real `build_state`) on the copy. Reports what the start did (`wal::StartupChange`, kept by `Wal::startup_changes` and `BodyStore::startup_changes`) and the counts, and exits 0 opens cleanly, 1 refuses (`wal::NewerFormat`, or `ErrorKind::OutOfMemory` for the memory budget), 2 would lose data (`wal::Damaged`, a lost change, or reaped jobs), 3 couldn't check (any other error from the start on the copy too). The source's lock is dropped once it's copied; a SIGINT or SIGTERM removes the copy (`remove_copy`) before dying of the signal.
- **`src/schedule/`** - Recurring schedules (design: `docs/scheduler.md`). `spec.rs` parses cron/`@macro`/`every` specs and computes next fires with the DST rules (jiff for zones); `mod.rs` holds entries keyed by (owner, name) and the sync diff; `store.rs` persists them. **`src/server/schedules.rs`** has the sync/inspection commands and `fire_due_schedules`, called from the tick with the wall clock. A fire goes through `ServerState::put_job`, the same path as a client `put`.
- **`src/body_store.rs`** - External body store ("TOAST"). Append-only segment files (`body.NNNNNN`) under `<binlog_dir>/toast/` hold raw job payloads addressed by `BodyId`. Used when persistence is enabled so the WAL only references bodies by id rather than carrying their bytes. Background tokio task compacts sealed segments whose live ratio drops below `COMPACTION_LIVE_RATIO_THRESHOLD` (0.5).
- **`src/metrics.rs`** - HTTP server for `/metrics` (Prometheus) and `/status` (optional, enabled with `--metrics-port`; listens on the `-l` address, or 127.0.0.1 if that's a Unix socket, unless `--metrics-listen` is set). `/metrics` exposes WAL, TOAST, jobs, and per-tube gauges/counters, and is a client of the queue. `server::run` binds it before replay; `/metrics` is a 503 until the queue listens.
- **`src/server/status.rs`** - What `/status` answers (`Status::report`), a code and JSON with a `state`: 200 `primary` while serving, 503 if it isn't but nothing's wrong (`starting`, `draining`, `stopping`), 500 if it's broken (`stuck`; `binlog-failed` no longer, since a failed WAL exits the server). It asks the engine (`EnginePayload::Health`, 1 s timeout), so a stuck engine shows. An engine that answers also says how full it is (`percent_full`: the higher of `memory_percent` and `storage_percent`, where 100 is a put being refused) and how many jobs it refused for that in the last 15 minutes (`refused_15m`, `RecentCount`); neither changes the state or the code. It holds only a weak sender to the engine, whose state holds it. **`src/progress.rs`** is how far a start has got, which the TOAST scan and `Wal::replay` set and `starting` reports.
- **`src/telemetry.rs`** - Installs the tracing subscriber (level from `-V`) and a global panic hook that reports panics via `tracing::error!` before chaining to the default hook. Without it, a panic in a per-connection tokio task unwinds that task alone and leaves only an unstructured stderr line.

## Persistence model (when `-b` is set)

Two on-disk stores side by side:

- **WAL** (`binlog.NNNNNN` files): metadata records — `FullJob` carrying a `BodyId` reference, `StateChange` for delete/release/bury/kick/timeout/disconnect, `Tombstone` for an `idp:` cooldown (tube, key, job id, expiry; holds a segment reference until it expires, and compaction carries it forward like a live job), `IdMark`, the first record of every segment, holding the job-id high-water mark, `ScheduleSet` and `ScheduleFired` for recurring schedules (below), `ToastMark`, the TOAST recovery point (how far TOAST was fsynced; written at each sync and repeated after every segment's `IdMark`), and `Setting` (v10), a `con:` key's limit, a `rate:` key's interval or a tube's pause (`StoredSetting`; one in force pins its segment, through `Wal::settings`, as a cooldown does). A `FullJob` for a TOAST body also carries the body's CRC32 (body kind 2), checked against the TOAST record at startup and on read. v10 is current: a `FullJob` or `StateChange` can end in extension fields (id, length, bytes), and a reader skips ids it doesn't know, so a new field needs no bump (`docs/wal-format.md`, "Extension fields"). v3 and v4 inline-body records are still readable and migrated into TOAST on first replay. Starting on a WAL whose newest segment is older needs `--migrate-wal` (older segments an upgraded start left behind don't count); pre-v8 cooldowns are rewritten as `Tombstone` records at startup (`persist_legacy_cooldowns`).
- **TOAST** (`toast/body.NNNNNN`): append-only body segments. Per-body record header is `body_id u64 + len u32 + crc32 u32 + header_crc32 u32` followed by the bytes; `crc32` covers the body and is checked on read, `header_crc32` covers the 16 header bytes and is checked by the startup scan (v2; v1 segments have zero there and are read unchecked). File header is `"TBOD" + version + reserved`.

**Sync ordering:** every WAL fsync is preceded by a TOAST fsync (`Wal::pre_sync_body_store`), which `BodyStore::fsync` skips when nothing has been appended to TOAST since the last one completed (`BodyStore::open` fsyncs the newest segment, so that holds from startup). A crash mid-sync leaves orphan bodies — detected on replay and reclaimed via `BodyStore::delete_many`. It orders fsyncs, not writes: the WAL's buffer reaches the file between syncs (the tick's flush in `Wal::maintain`, a full buffer), so a crash can keep a record whose body it lost, but only past the newest segment's last `ToastMark`, which no sync covered. Replay cuts the segment at the first such job (`Wal::job_without_its_body`), as a torn tail.

**Disk budget:** `--max-storage-bytes` caps WAL + TOAST combined. Puts return `OUT_OF_STORAGE` once the budget minus a one-WAL-segment reserve (≤10 MiB) would be exceeded; state changes (delete/release/bury/kick/touch) always succeed.

**Corruption at startup:** a torn tail is truncated quietly (what a crash leaves): in the newest WAL segment (and from its first job past its last `ToastMark` whose body is missing), and in the newest TOAST segment past the WAL's recovery point (`Wal::read_toast_mark`, read before `BodyStore::open_with_recovery_point`; all of it without a mark, none of it when the mark names a later segment since deleted). Anything else stops startup before touching the disk: a corrupt record or bad header in an older WAL segment, any unreadable WAL segment (`Wal::replay`), and a failed header CRC, overlong body, partial header or bad file header in an older TOAST segment or before the recovery point in the newest, or a newest segment that ends before the point (`BodyStore::open`). See `docs/toast-recovery-point.md`. One switch, `--wal-skip-corrupt` (`WalConfig::skip_corrupt`, `BodyStore::open_with_skip_corrupt`), carries on past both, keeping the segment as `.corrupt` and cutting it at the damage, so a later start doesn't need the switch again; a copy it can't write stops startup instead, leaving the segment whole (except the newest WAL segment, which is cut regardless). Damage that stops startup is a `wal::Damaged` inside the `io::Error`; each cut, set-aside and removal is also kept as a `wal::StartupChange` for `tuber check`. A segment a newer tuber wrote (a whole header, version 1 to 16 above this binary's, `wal::NEWER_FORMAT_SPAN`) isn't damage: startup refuses it, naming it and both versions, before touching any segment (only `lock` is created, if missing), `--wal-skip-corrupt` or not (`wal::NewerFormat`, from `Wal::open`'s `scan_headers` for the WAL, and a header pass in `BodyStore::open_with_recovery_point` for TOAST); a version further up is damage, a bad header like any other.

**WAL I/O failure:** a WAL write or fsync error ends a server, as PostgreSQL's panic does (`ServerState::fail_wal`, then `exit_on_wal_failure`, set only by `server::run`: `std::process::exit(EXIT_WAL_FAILED)`, 74). Nothing is retried: after a failed fsync Linux may drop the pages and report the next fsync done, so nothing since the last good sync is trusted, and the restart recovers from what's on disk as after a crash. Before exiting, a strict-mode WAL's write buffer is discarded, not flushed (`Wal::abandon`: nothing in it was answered), and a relaxed one's is flushed (it holds acked writes, deletes among them). A TOAST fsync error ends it too: it stops TOAST for good (`BodyStore::has_failed`: every write, fsync and compaction refused), and the WAL's next sync fails on it, an idle WAL's included (`Wal::note_toast_progress`). A start whose own WAL write fails refuses to serve. Where nothing serves (`tuber check`, tests: `exit_on_wal_failure` is `None`) the state goes on without the WAL instead: puts get `INTERNAL_ERROR`, as do strict-mode acks for the batch that failed, and a put answered so is taken back (`ServerState::unput`: in `put_job`, `commit_batch`, `cmd_put_batch`); its id isn't reused. State changes on existing jobs still apply in memory. `binlog-enabled` / `tuber_binlog_enabled` go false/0, and `binlog-failed` / `tuber_binlog_failed` true/1, which a server never reports now (always false/0 without `-b`).

**Schedules:** WAL records (v9), tracked in `schedule::store::ScheduleRefs`. `ScheduleSet` holds one owner's entries (written on a `schedule-commit` that changes them, synced before `SYNCED`; capped at 8 MiB, `schedule::MAX_SET_BYTES`, since every change rewrites it whole); `ScheduleFired` holds one entry's last fire (written and synced *before* a tick's fires are put — at-most-once: a crash loses a tick, never repeats it; if it can't be written nothing fires). Each pins its segment like a live job; compaction rewrites the owner's set, which carries its last fires. Pre-v9 tubers kept them in `schedules` and `schedules.fired` beside the WAL: a start on a WAL with no schedule records moves those in and removes them (a damaged `schedules` is moved to `schedules.corrupt[.N]` and the server starts without schedules).

**Sync interval:** `--sync-interval` (env `TUBER_SYNC_INTERVAL`, default 100 ms) drives both stores. `--wal-sync-interval` is accepted as a hidden alias for backwards compatibility.

## Error reporting

No external error-reporting SDK, deliberately. Sentry was evaluated and rejected:
its HTTP transport pulls ~90-120 crates (47 → 133/163 built), which is out of
proportion for this tree — the same reasoning that has `metrics.rs` hand-rolling
an HTTP server instead of depending on hyper. Errors and panics go out as
structured `tracing` events on stderr; alerting belongs in the log pipeline.

## Key Constants from Original C (dat.h)

- `MAX_TUBE_NAME_LEN`: 201 (tube name max is 200 chars)
- `URGENT_THRESHOLD`: 1024 (jobs with pri < 1024 are "urgent")
- `JOB_DATA_SIZE_LIMIT_DEFAULT`: 1 MiB (1048576) — diverges from beanstalkd's 65535. Bodies live in TOAST, so the steady-state RAM cost of a large body is ~512 B of metadata; the default is instead sized by the *transient* cost, since a body is materialised in RAM in full on both put and reserve (`ServerState::fetch_body`).
- `JOBS_SIZE_LIMIT_DEFAULT`: 1 GiB — default `--max-jobs-size`. `0` on the CLI means unlimited, matching the `max-jobs-size: 0` sentinel `stats` reports.
- `JOB_DATA_SIZE_LIMIT_MAX`: 1GB (1073741824)
- `MAX_TUBE_WEIGHT`: 9999 (for weighted reserve mode)
- Default port: 11300
- WAL version: 10 (reads v3–v10; writes v10)
- TOAST version: 2 (reads v1–v2; writes v2)
- TOAST default segment size: 64 MiB
- TOAST compaction threshold: live ratio < 0.5

## Beanstalkd Protocol Commands

Standard beanstalkd commands: `put`, `reserve`, `reserve-with-timeout`, `reserve-job`, `delete`, `release`, `bury`, `kick`, `kick-job`, `touch`, `peek`, `peek-ready`, `peek-delayed`, `peek-buried`, `use`, `watch`, `ignore`, `stats`, `stats-job`, `stats-tube`, `list-tubes`, `list-tube-used`, `list-tubes-watched`, `pause-tube`, `quit`.

Tuber extensions beyond standard beanstalkd:
- `reserve-mode <fifo|weighted|weighted-fair>` - switch between priority-first (`fifo`, the default), weighted-random, and weighted-random adjusted for each tube's processing time.
- `reserve-meta <on|off>` - per connection, off by default: `RESERVED` lines (every reserve, and each job of a `RESERVED_BATCH`) carry the job's stats after `<bytes>` as `key=value` fields under `stats-job`'s names (`Job::reserve_meta`, built in `do_reserve_inner`), so a worker needn't ask `stats-job`. `docs/protocol.md` promises clients that no value holds a space and that fields come in no fixed order; a new field must keep both. Replies `RESERVE_META on|off`. Tags only when set. No WAL change: every field is already on the job.
- `peek-reserved` - peek at the oldest reserved job in the current `use` tube. Returns `FOUND <id> <bytes>` or `NOT_FOUND`.
- `flush-tube <tube>` - delete all jobs from a tube. Returns `FLUSHED <count>`.
- `flush-buried <tube>` - delete all buried jobs from a tube, leaving ready/delayed/reserved jobs untouched. Returns `FLUSHED <count>`.
- `reserve-batch <count> [timeout]` - reserve up to `<count>` ready jobs at once (1..=1000). Returns `RESERVED_BATCH <n>` followed by `<n>` `RESERVED <id> <bytes>` blocks. Without `timeout` (or with `timeout 0`) it is non-blocking and may return `RESERVED_BATCH 0`. With a positive `timeout` (seconds) it long-polls: it blocks while 0 jobs are available, then drains whatever is ready (up to `<count>`) the moment the first job arrives, or replies `RESERVED_BATCH 0` on timeout. Use the timeout form to avoid clients hot-looping on empty polls. While blocked, a positive-timeout `reserve-batch` may also return `DEADLINE_SOON` (same as `reserve-with-timeout`) if one of the connection's already-reserved jobs is within the TTR safety margin — an out-of-band interrupt to service that job, not an answer to the reserve.
- `put-batch <count> <bytes>` - up to 1000 puts into the `use` tube in one command (`Command::PutBatch`, `ServerState::cmd_put_batch`). `<bytes>` is the frame after the line: per job, a `put` line minus the verb, then its body. The connection reads the whole frame and parses it (`protocol::parse_put_batch_frame`) before the engine sees it, so a bad frame is refused whole (`BAD_FORMAT`, `JOB_TOO_BIG`, `EXPECTED_CRLF`, ...) and the connection stays in step; a line with no readable frame length closes it (`protocol::refused_line_trailer`). Jobs go through `ServerState::add_job` in order and stop at the first refusal; the reply is `INSERTED_BATCH <n>` and one `put` reply per job tried. Parked reserves are served once after the batch. In strict mode a batch counts as its jobs toward `MAX_BATCH`, and a failed fsync takes back every job (`commit_batch`). Frame limit 16 MiB (`MAX_PUT_BATCH_BYTES`), raised to fit one `--max-job-size` job. `stats` reports `max-put-batch`, `max-put-batch-bytes`, `max-reserve-batch` and `max-delete-batch`; clients check for `max-put-batch`, since beanstalkd would read the frame as commands. Counting: each batch command adds 1 to its `cmd-*-batch` counter, and its jobs count in the single command's (`cmd-put` per job tried, `cmd-reserve` per job handed over, in `collect_batch`, `cmd-delete` per id named).
- `touch-all` - extend the TTR deadline of every job the connection currently holds. Takes no arguments: the engine already tracks the reserved set per connection (`ConnState.reserved_jobs`), and jobs the worker has already deleted/released/buried or lost to TTR are simply not in it, so there are no stale ids to reject. Returns `TOUCHED_ALL <n>`, the number still held. Each job keeps its own ttr — deadlines are extended individually, not levelled onto a common value. The count doubles as a drift detector: fewer than expected means jobs silently timed out and went back to the queue. Intended as the heartbeat for `reserve-batch` workers, where TTR starts on all N jobs at once but they're processed serially.
- `put` extension tags (appended after `<bytes>`): `idp:<key>` (idempotency), `grp:<name>` (job group), `aft:<name>` (after-group dependency), `con:<key>` (concurrency key), `rate:<key>` (rate key). At most one of each: a second is `BAD_FORMAT` (`protocol::once`).
- `list-groups` - the unfinished groups (`GroupState::is_idle` false), bare `- name` lines. `stats-idp <tube> <key>` - the job an `idp:` key names, live (`state` as in `stats-job`) or in cooldown (`deleted`, with `cooldown-left` seconds): what a put with the key would be answered with, without putting one.
- Recurring schedules: `schedule-begin <owner>` → `SYNCING <owner>`; `schedule-put <name> <tube> <pri> <delay> <ttr> <bytes> [tags] <spec>` + body → `STAGED` (tags as on `put`, plus `catchup:<secs>`; any refusal poisons the sync); `schedule-commit` → `SYNCED <added> <changed> <removed> <unchanged>` or `ABORTED`; `schedule-abort` → `ABORTED`; `list-schedules [<owner>]`; `stats-schedule <owner> <name>`. A refused `schedule-put` line is still sent to the engine (as `Err`) so the sync knows. See `docs/protocol.md#schedule-commands`.
- `con-set <key> [limit=<n>|-] [interval=<ms>|-] [if-limit=<n>|-] [if-interval=<ms>|-]` - a `con:` key's settings (#12): with `-b` the limit outlasts a restart, the interval doesn't and is deprecated. `limit` overrides every job's `:N` both ways (`0` pauses the key); `interval` (1 ms to 1 day, `0` = unset) is the least time between reserves of the key's jobs, from the last one, and blocks the key like a full limit. `if-` checks compare against the values in force, all or nothing, `-` = not set. Replies `CON_SET limit=<n> interval=<ms>` (in force), `CON_CHANGED ...` (a check failed, nothing changed), or `OUT_OF_MEMORY` past 10,000 keys with settings (`con::MAX_SETTINGS`). `stats-con <key>` and `list-cons` (bare `- key` lines) show them; `reserve-meta`'s and `stats-job`'s `concurrency-limit` is the limit in force, and `concurrency-interval` the interval. A put skips the pass over parked reserves when its job can't be taken (`ServerState::reservable_now`).
- `rate-set <key> interval=<ms>|- [if-interval=<ms>|-]` - a `rate:` key's interval (#13): the least time (1 ms to 1 day) between reserves of its jobs, from the last one. A key without one holds nothing back. `interval=0` is refused. Replies `RATE_SET interval=<ms>` (in force, 0 for none), `RATE_CHANGED interval=<ms>` (the check failed), or `OUT_OF_MEMORY` past 10,000 keys with one. `stats-rate <key>` and `list-rates` show them; `reserve-meta` and `stats-job` report `rate-key` and `rate-interval`.
- `watch <tube> [weight]` - optional weight parameter for weighted reserve mode.

Responses are text, e.g. `INSERTED <id>\r\n`, `RESERVED <id> <bytes>\r\n`, `DELETED\r\n`, `NOT_FOUND\r\n`, `BAD_FORMAT\r\n`. Two budget-exhausted responses: `OUT_OF_MEMORY\r\n` (in-RAM cap from `--max-jobs-size`) and `OUT_OF_STORAGE\r\n` (combined disk cap from `--max-storage-bytes`). A `put` that would close a cycle of groups waiting on each other gets `BAD_FORMAT CYCLE\r\n` (`Response::Cycle`; `ServerState::closes_cycle`, which searches `GroupState::waits_on` and its inverse `group_waiters` from both ends).

Stats replies (`stats`, `stats-job`, `stats-tube`, `stats-group`, `stats-idp`, `stats-schedule`) are flat YAML, `key: value` lines after `---`. Every text field (a key, a name, `id` in `stats`, the uname fields, a schedule's spec and tags) goes out through `server::Quoted`: double-quoted, so every YAML reader keeps it a string (a `12345` key, a `yes` group), with anything that would need an escape, or that a YAML reader refuses or folds, sent as `?` (`server::unquotable`), so a reply holds no escapes and stripping the quotes gives the value; empty is `""`. Numbers, booleans, a job's `state` and `stats-schedule`'s RFC 3339 times stay bare, and so do the `- name` lines of `list-tubes`, which tuber's own `parse_yaml_list` and tuber-tui read without stripping quotes. `--name` refuses the same characters (`cli::parse_name`), rather than have them changed to `?`.

## Testing Strategy

Port tests from `tmp/test*.c`:
- **`testjobs.c`** - Unit tests for job creation, priority comparison, hash table operations
- **`testheap.c`** - Unit tests for binary heap insert/remove/ordering
- **`testms.c`** - Unit tests for the resizable multiset (Ms)
- **`testserv.c`** - Integration tests that fork a server process, connect via TCP, and send protocol commands. These should become tokio-based integration tests.

Crash tests (#14): `src/crash_sim.rs` (test-only) records, at every fsync, remove, rename and cut of a WAL or TOAST file, what a crash there could leave: each file cut anywhere past its last fsync, and a name its directory hasn't fsynced missing or back. So every WAL and TOAST fsync goes through `body_store::fsync_file` or `fsync_dir`, and a new removal, rename or cut of one needs a `crash_sim::before` (and a rename `crash_sim::renamed`). `src/server/crash_tests.rs` runs a seeded workload in strict and relaxed mode, starts on the images, and checks what was acknowledged is there, a crash loses the last steps and not ones between, no job is missing its body, nothing was lost, and a tick never fires twice. Four more runs fail TOAST writes or fsyncs now and then (`BodyStore::inject_faults`, test-only, as the WAL has `inject_io_failure_after`), and check the same. `TUBER_CRASH_SEED`, `TUBER_CRASH_STEPS`, `TUBER_CRASH_IMAGES` and `TUBER_CRASH_AGAIN` make a longer run; `TUBER_CRASH_KEEP=<dir>` keeps the first failing image of each kind.

## Connection Types (bitmask)

- `CONN_TYPE_PRODUCER` (1) - set on first `put`
- `CONN_TYPE_WORKER` (2) - set on first `reserve`
- `CONN_TYPE_WAITING` (4) - set when connection is waiting for a job

## Job States

`Ready` -> `Reserved` -> `Deleted`
              \-> `Buried` -> `Kicked` -> `Ready`
              \-> `Delayed` -> `Ready` (after deadline)
`Reserved` -> `Released` -> `Ready`
`Reserved` -> lost (TTR expiry, disconnect) -> `Ready`, then `Delayed`, then `Buried` on the fifth in a row

## Skill

The `skill/SKILL.md` file is mirrored from `tuber-tui` (tuberq/tuber-rs). When updating it, keep both copies in sync.
