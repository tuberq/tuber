---
name: tuber
description: Interact with a Tuber or beanstalkd work queue server using tuber-cli (preferred), the tuber binary's put/work/tubes/schedules subcommands, or raw protocol over nc (netcat). Use when tasks involve job queues, background workers, running queued shell commands, recurring (cron) jobs scheduled inside tuber, or beanstalkd protocol commands.
---

# Tuber / Beanstalkd Work Queue Client

Two command-line tools talk to a tuber server:

| Tool | Use it for |
| --- | --- |
| `tuber-cli` | One-shot protocol commands with JSON output: inspect, put (one job, or many with put-batch), delete, kick, flush, pause, drain, recurring schedules. The default choice. |
| `tuber` (the server binary) | `tuber work` to *run* jobs as shell commands, `tuber put` to enqueue one job per stdin line (batched with put-batch), `tuber tubes` for a per-tube count table, `tuber schedules` for [recurring schedules](#recurring-schedules-tuber-only). |

Drop to raw protocol over `nc` only for the connection-scoped commands listed
under [Raw protocol](#raw-protocol-fallback), or when neither tool is installed.

```bash
command -v tuber-cli tuber
```

## Server address

`tuber-cli`, `tuber put/work/stats/tubes` and `tuber-tui` all find the server
the same way: the `-a`/`--addr` flag, else the first non-empty of `TUBER_URL`,
`TUBER_ADDR`, `BEANSTALKD_URL`, else `localhost:11300`. The Ruby gem reads
`TUBER_URL` too, so setting it once points every client on the box at the same
server. An address is `host:port`, `host` (port defaults to 11300), `:port` (host
defaults to localhost) or `unix:<path>`. tuber-cli and tuber-tui also take
`http://host[:port][/path]` for a tuber with `--http-port`, and `https://` for
one behind a TLS proxy; the path is `/tuber` unless given. The Ruby gem takes
neither URL, and `tuber`'s own subcommands take only `http://`.

## tuber-cli basics

```
-a, --addr <ADDR>      Server address (see above)
-f, --format <FORMAT>  Output format: json (default) or text
```

Output is pretty-printed JSON on stdout. Stats keys are snake_case
(`current_jobs_ready`), not the protocol's hyphenated names — use those with
`jq`. A job body that isn't UTF-8 comes out base64-encoded as `body_base64`
instead of `body`.

A failure prints one JSON object on stderr, `{"error": "NOT_FOUND", "message":
"NOT_FOUND"}` (with `--format text`, a line: `Error: NOT_FOUND`), and its exit
code says what kind of failure it was:

| Exit | `error` | Meaning |
| --- | --- | --- |
| 1 | `ERROR` | Anything else |
| 2 | `INVALID_INPUT` | Bad arguments, refused before anything was sent |
| 3 | `NOT_FOUND` | No such job/tube/entry; `delete-batch` with any id not found |
| 4 | `TIMED_OUT`, `DEADLINE_SOON` | A reserve that got no job |
| 5 | `DRAINING`, `OUT_OF_MEMORY`, `INTERNAL_ERROR`, `BAD_SCHEDULE`, … | Tuber refused it; `put-batch` with a job refused (on stdout, with where) |
| 6 | `UNREACHABLE`, `NO_REPLY`, `PROTOCOL_ERROR` | No server, or no answer within 30s |
| 6 | `NOT_UPGRADED` | An `http(s)://` address answered with an HTTP error; `message` has it. A 503 is worth retrying, a 401 or 403 isn't |
| 6 | `WRONG_PORT` | tuber's queue port given as `http://`, or its HTTP port without; `message` says how to give it |

---

## Inspecting state

```bash
# Server-wide statistics
tuber-cli stats

# List all tubes (names only)
tuber-cli list-tubes

# One line per tube with its counts -- the quickest overview
tuber tubes
#   default: ready=4 reserved=0 delayed=0 held=0 buried=0
#   emails: ready=16 reserved=2 delayed=0 held=0 buried=1

# Tube statistics
tuber-cli stats-tube default

# Peek at a specific job by ID
tuber-cli peek 42

# Peek at next ready/buried/delayed job in a tube
tuber-cli peek-ready --tube series
tuber-cli peek-buried --tube series
tuber-cli peek-delayed --tube series

# All of a tube's buried jobs: id, buried_at, bury_reason, counts, oldest first
# (tuber 0.31.0). Start here when jobs have failed. Up to 1000 at once: for the
# next page, pass the last buried_at as --after, until a page is empty.
tuber-cli list-jobs series buried
tuber-cli list-jobs series buried --reason Net::ReadTimeout --limit 20
tuber-cli list-jobs series buried | jq -r '.[].bury_reason' | sort | uniq -c   # count by reason

# Job statistics (state, pri, age, TTR, reserves, timeouts, etc.)
tuber-cli stats-job 42

# Group statistics (debug why aft: jobs aren't running)
tuber-cli stats-group batch-1

# Which groups are unfinished (tuber 0.23.0)
tuber-cli list-groups

# The job an idp: key names, without putting one (tuber 0.23.0). state "deleted"
# = in cooldown, for cooldown_left seconds; exit 3, NOT_FOUND = not queued
tuber-cli stats-idp emails welcome-user-42

# con: and rate: keys: what each is set to, and its ready jobs
tuber-cli list-cons               # those with settings (tuber 0.22.0)
tuber-cli stats-con shopify       # limit, limit_set, interval, interval_left, reserved, ready
tuber-cli list-rates              # those with an interval (tuber 0.24.0)
tuber-cli stats-rate shopify      # interval, interval_left, ready
```

To see what a worker would get next, use `peek-ready`, not `reserve` — a
reserve really takes the job (bumping its `reserves` count) and hands it back
when the process exits.

## Producing jobs

```bash
# Put a job into the default tube
tuber-cli put "hello world"

# Put into a specific tube with options (defaults: priority 65536, delay 0, ttr 120)
tuber-cli put --tube emails --priority 65536 --delay 0 --ttr 120 "send user@example.com"

# Put from stdin -- ALL of stdin becomes ONE job body
echo '{"user": "alice"}' | tuber-cli put --tube notifications

# Bulk put, tuber 0.18+: ONE JOB PER LINE of stdin (blank lines skipped), or
# per argument, up to 1000 a put-batch command. JSON out, ids in order
tuber-cli put-batch --tube thumbs < jobs.txt
tuber-cli put-batch --tube work --group batch-1 "shard 1" "shard 2" "shard 3"
# {"jobs": [{"id": 41}, {"id": 42}, {"id": 43}], "put": 3}

# Bulk put against any server: `tuber put`, also one job per line
printf 'resize 1.jpg\nresize 2.jpg\n' | tuber put -t thumbs
cat jobs.txt | tuber put -t batch
```

`tuber-cli put-batch` takes `put`'s `--tube`, `--priority`, `--delay`,
`--ttr`, `--group`, `--after` and `--concurrency`, the same for every job, but
not `--idempotent`: one key would put the first job and dedup the rest. It
sends lines as they're read, in batches cut to the limits the server's `stats`
reports. Like the server it **stops at the first job refused**: the output
lists the jobs that went in, always the first ones, and adds `refused` (tuber's
reply) and `refused_at` (the line or argument, counting from 1, that nothing
from was put), and it exits 5. `tail -n +<refused_at> jobs.txt | tuber-cli
put-batch` resumes. A line over the server's `max-job-size` stops it there as
`JOB_TOO_BIG`, unsent. If the connection drops, the jobs confirmed so far are
still printed before the error. Against beanstalkd or a tuber before 0.18 it
sends nothing and exits 5 with `UNKNOWN_COMMAND`, since beanstalkd would read
the jobs as commands: use `tuber put` there. An older `tuber-cli` doesn't have
the subcommand at all (check with `tuber-cli put-batch --help`).

`tuber put` takes `-t` tube, `-p`/`--pri` (default 65536), `-d`/`--delay`,
`--ttr` (default 120), the tag flags below, and `-a`. It prints the raw protocol
reply per job (`INSERTED 7`, or `INSERTED 4 READY` for a dedup). A rejected
put prints its error reply (`JOB_TOO_BIG`, `DRAINING`, `OUT_OF_MEMORY`, …) in
that line's place; the rest of stdin is still put, and the run then exits 1
with `error: N of M puts rejected` on stderr. A dedup is not a rejection.

Against a tuber whose `stats` has `max-put-batch` (0.18+), `tuber put` sends
the lines it has already read as one `put-batch`, within the server's limits,
so a piped file goes in batches (thousands of lines in well under a second)
while lines typed slowly still go one at a time. Against beanstalkd or an
older tuber it puts one line at a time. The output is the same either way.

For bulk producing from a shell, pick by what should happen when a job is
refused: `tuber-cli put-batch` stops there and says where, so the rest can be
resent in order; `tuber put` carries on with the rest and works against any
server.

### Tuber extensions

Tuber adds six optional tags to `put`, at most one of each:

| Tag | `tuber-cli put` | `tuber put` | Effect |
| --- | --- | --- | --- |
| `idp:<key>[:<ttl>]` | `--idempotent <key>` `[--idempotent-ttl <n>]` | `-i <key>[:<ttl>]` | Drop the put if a job with this key is already in the tube |
| `idp:<key>:until-reserved` | (none yet) | `-i <key>:until-reserved` | The same, but only until a worker reserves that job, see below |
| `grp:<name>` | `--group <name>` | `-g <name>` | Add the job to a group (fan-out). A duplicate put adds its group to the job already there |
| `aft:<name>` | `--after <name>` | `--aft <name>` | Hold the job until every job in the group is deleted (fan-in); checked once, see below |
| `con:<key>[:<n>]` | `--concurrency <key>[:<n>]` | `-c <key>[:<n>]` | At most `n` (default 1) jobs with this key reserved at once; mixed limits take the smallest, and a limit set on the key (`con-set`) overrides them all, see below |
| `rate:<key>` | (none yet) | `--rate <key>` | Start this key's jobs at least its `rate-set` interval apart, see below |
| `tube:<name>` | (use `--tube`) | (use `-t`) | Put this one job in that tube, whatever the connection's `use` tube is, see below |

```bash
# Idempotent put -- drops the put if a job with this key exists in the tube
tuber-cli put --tube emails --idempotent welcome-user-42 "send welcome"

# Keep deduping for 24h AFTER the job is deleted -- e.g. the same cron firing
# on several hosts: whichever enqueues first wins
tuber-cli put --tube reports --idempotent nightly-report --idempotent-ttl 86400 "./report.sh"

# Job groups + after-group dependencies (fan-out/fan-in)
tuber-cli put --tube work --group batch-1 "shard 1"
tuber-cli put --tube work --group batch-1 "shard 2"
tuber-cli put --tube work --after batch-1 "cleanup"

# Concurrency key -- one user-42 job at a time; or up to 3 with user-42:3
tuber-cli put --tube work --concurrency user-42 "resize avatar"
tuber-cli put --tube work --concurrency user-42:3 "resize avatar"
```

Without a TTL the idempotency key is freed the moment its job is deleted.

**`until-reserved` is for "run this after the latest change"** (tuber 0.33.0; an
older one answers the put `BAD_FORMAT`). With a plain `idp:` key, a put while
the job runs adds nothing, though that run may have read its data before the
change. With `idp:product-7:until-reserved` it queues one more job, and puts
after that are duplicates of the waiting one. The two can run at once: add
`con:product-7` if they mustn't. A job that goes back to the queue or is buried
holds its key again. It's the waiting job's own tag that counts, not the new
put's.

**A duplicate put joins its `grp:`** (tuber 0.33.0). The job it matched is added
to that group as well as its own, so an `aft:` job on either waits for it. Its
other tags are dropped, as the first put decides how the job runs. Before
0.33.0 the group was dropped too, with the same reply, so an `aft:` job on it
could run too early. A put that can't join is refused (`BAD_FORMAT CYCLE`,
`OUT_OF_MEMORY`) and changes nothing. A key in its cooldown joins nothing: that
work is done.

A `con:` key's other jobs stay ready but are hidden from `reserve` until a
reservation ends (delete, release, bury, TTR timeout, or disconnect). When jobs
sharing a key declare different limits, the key's limit is the smallest among
its ready and reserved jobs; a delayed or buried job doesn't tighten it until
it can run.

**A key can also have settings in the server** (tuber 0.22.0), set with
`con-set` over [raw protocol](#concurrency-key-settings), since tuber-cli can
show them but not set them: a `limit` that overrides every job's `:n`, up or
down (`limit=0` pauses the key). Jobs then name only the key (`con:shopify`).
With `-b` it's kept over a restart (tuber 0.24.0). It takes an `interval` too,
but that's deprecated: use `rate:`.

**`con:` is how many run at once, `rate:` how often they start** (tuber 0.24.0;
an older one answers the put `BAD_FORMAT`). `rate-set`, over
[raw protocol](#rate-key-settings), gives a `rate:` key an interval in ms, the
least time between starts of its jobs across every tube and worker, so
`interval=500` is 2 a second. Until it has one, the key holds nothing back. A
job can have both: `con:order-9 rate:shopify`. With `-b` the interval is kept
over a restart.

**`tube:` is for clients that put into several tubes on one connection** (tuber
0.32.0), above all one that threads share: if another thread's `use` gets in
before a put, the job goes to the wrong tube without an error. With the tag the
put names its own tube, as can each job of a `put-batch`, and the `use` tube
stays as it was. Check `stats` first: `version` must be `tuber 0.32.0` or later.
An older tuber answers `BAD_FORMAT` and puts nothing, but beanstalkd (a bare
`1.13`) refuses the put and then runs the body as commands.

**An `aft:` job checks its group once**, when it is put (or when its delay is
up). If the group has no pending jobs then, the job is released, and it stays
released even if the group gets new jobs later or the server restarts. So put
a group's jobs *before* the `aft:` job that waits on them.

**A put that would make groups wait on each other is refused** with
`BAD_FORMAT CYCLE`, and nothing is stored. A job with `grp:x aft:y` keeps x
from completing until y does, so if y already waits on x, directly or through
other groups, neither could ever complete. An `aft:` job counts until it is
released, kicked, reserved or deleted, and one with a delay counts from its
put. Retrying won't help: change which groups wait on which.

A put answered **`INTERNAL_ERROR`** (tuber run with `-b`, when its write-ahead
log fails) was not queued, but its record may already be on disk, so a tuber
restart can bring the job back. Retry such a put with an `idp:` key, so the
retry and the revived job can't both run.

A deduplicated put is **not an error**. It reports the job already there:

```json
{ "id": 1, "duplicate": true, "state": "READY" }
```

`id` is the *existing* job's id and no job was added. `state` is where that
job sits — `READY`, `RESERVED`, `DELAYED`, `KICKED`, `BURIED`, or `DELETED`
during an `--idempotent-ttl` cooldown. A fresh insert returns just
`{ "id": 7 }`, so branch on the `duplicate` key.

`KICKED` (tuber 0.32.0) means the job was buried, and this put kicked it:
it runs again, with its own body and not the one just put. To run a fixed body,
delete the buried job first, then put. The exception is a job tuber buried
because it can't read its body (`bury_reason` `unreadable-body`): from tuber
0.34.0 it takes the body just put, and keeps its id, groups and tags. `BURIED`
means nothing was queued, and nothing runs until that job is kicked or deleted:
tuber before 0.32.0 leaves any buried job so, and 0.32.0 and 0.33.0 a job whose
body they can't read (delete it).
`tuber-cli put` and `tuber put` warn on stderr for both (tuber-cli up to 0.30.0
only for `BURIED`), still exiting 0. `stats-tube` counts both as
`total_deduped_buried`; if it keeps rising, the work fails each time it's tried.

A duplicate with a more urgent (lower) priority ratchets the existing job's
priority down — never up; `stats-job` shows the result, and `tuber-cli put`
reports the new priority as `"raised_pri"`.

> **Colons in keys are a trap.** Keys and group names allow letters, digits
> and `- + / ; . $ _ ( )` — no colon. In `idp:` and `con:` the **last** colon
> separates the key from its number (or `until-reserved`), so `idp:series:123`
> means key `series` with TTL 123, *not* key `series:123`. `tuber-cli` refuses
> a colon in `--idempotent` (exit 2; give a TTL with `--idempotent-ttl`) and
> reads `--concurrency key:N` as key and limit, but `tuber put -i series:123`
> and raw `put` lines still misread it. Prefer dashes or dots: `series-123`.

## Managing jobs

```bash
# Delete a job by ID (NOT_FOUND if another connection has it reserved; for a
# job a hung or vanished worker holds, use the raw `cancel` below)
tuber-cli delete 42

# Delete multiple jobs by ID -- exits 3 if any were not found
tuber-cli delete-batch 1 2 3 4 5
# {"deleted": 3, "not_found": 2}

# Kick buried/delayed jobs back to ready (bound defaults to 1)
tuber-cli kick 10 --tube emails

# Kick one specific job
tuber-cli kick-job 42

# Kick only buried jobs, never delayed ones, oldest first (tuber 0.31.0; count
# defaults to 1). With --reason, only those buried for exactly that. Never put
# reason= on a raw `kick`: beanstalkd ignores it and kicks any jobs.
tuber-cli kick-buried emails 1000 --reason Net::ReadTimeout
# To kick a lot of jobs a few at a time, use the raw command with before=, below.

# Reserve -- see the trap below: these hand the job straight back on exit
tuber-cli reserve --tube emails --timeout 5      # exits 4 with TIMED_OUT if empty
tuber-cli reserve-batch 10 --tube emails --timeout 5   # {"jobs": [], "reserved": 0} if empty
tuber-cli reserve-job 42                         # one specific job, ignoring tube and watch list
```

There is no `tuber-cli bury`: a bury has to come from the connection holding
the reservation (see the trap below). To bury a job, use the `nc` recipe under
[Raw protocol](#raw-protocol-fallback).

## Server and tube control

```bash
# Pause a tube for 60 seconds (0 = unpause)
tuber-cli pause emails --delay 60

# Flush all jobs from a tube
tuber-cli flush-tube mytube

# Flush only the buried jobs from a tube (ready/delayed/reserved untouched)
tuber-cli flush-buried mytube

# Drain mode: reject new puts with DRAINING, let in-flight work finish.
# Server-wide and persistent -- survives until undrain. Also sent by SIGUSR1.
tuber-cli drain
tuber-cli undrain

# Need a throwaway server to test against? In-memory, nothing persisted.
tuber server -l 127.0.0.1 -p 11301 &
```

---

## Recurring schedules (tuber only)

Tuber can put jobs on a timer itself. An app registers its schedule at boot
under a name of its choosing, the **owner** (`splat`, `booko`), and tuber puts
each entry's body into its tube at the times its spec names. A fire is an
ordinary put: the job lands in the tube like any other, with the entry's
priority, ttr and tags. Beanstalkd has none of this.

```bash
# One line per entry: spec, tube, next fire, last fire's reply
tuber schedules
#   splat retention: 0 2 * * * Australia/Melbourne -> splat.maintenance next=2026-10-12T02:00:00+11:00 last=INSERTED 48213
#   splat rollup: 5 * * * * -> splat.maintenance next=2026-10-11T05:05:00+00:00 last=INSERTED 47101 KICKED (found its job buried 3 times running)
tuber schedules -o splat          # one owner

# The same as JSON
tuber-cli list-schedules                  # [{"name": "rollup", "owner": "splat"}, ...]
tuber-cli list-schedules --owner splat
# Everything about one entry, including its next three fires in its own zone.
# Times are RFC 3339 in the entry's zone, "" when there is none yet.
tuber-cli stats-schedule splat rollup     # spec, tags, next_fire..next_fire_3, last_result, buried_streak, ...
```

**An entry whose job keeps failing** shows `last=INSERTED <id> KICKED` and a
non-zero `buried-streak` (`buried_streak` in `tuber-cli stats-schedule`): it
has an `idp:` key, and each fire finds the job from an earlier one buried, and
kicks it. `stats-job <id>` has its `bury_reason` while it's buried. Fix the
cause and the next fire runs it. If the job's body is the cause, delete it, and
the next fire puts the entry's.

`last=INSERTED <id> BURIED` means the fires queue nothing until the job is
kicked or deleted: tuber up to 0.31.0 does that for any buried job. Find it with
`tuber-cli list-jobs <tube> buried` (tuber 0.31.0; before that, `peek-buried
--tube <tube>`, which shows only the oldest), fix the cause, and `tuber-cli
kick-job <id>` or delete it.

### Syncing: a sync replaces the owner's whole set

A sync sends an owner's **complete** schedule; on commit, tuber replaces that
owner's entries with exactly the set sent. Sending one entry under `splat`
deletes every other `splat` entry. An empty sync deletes them all. And the app
re-syncs at its next boot, undoing a hand edit anyway — so:

- **Don't sync an app's owner by hand** unless the user asks for exactly that.
  Change the app's schedule config and let it redeploy.
- For ad-hoc schedules, use an owner of your own (`ops`) and send its full set
  every time.

`tuber-cli schedule-sync <owner> <file>` sends a whole set from a JSON file
(`-` for stdin) as one sync, and refuses an empty file unless given
`--allow-empty`:

```bash
cat > ops-schedule.json <<'JSON'
[
  {"name": "nightly-report", "tube": "reports", "cron": "0 2 * * *",
   "zone": "Australia/Melbourne", "idp": "nightly-report", "ttr": 600,
   "body": "./generate-report.sh"},
  {"name": "heartbeat", "tube": "ops", "every": "5m", "ttr": 60, "body": "true"}
]
JSON
tuber-cli schedule-sync ops ops-schedule.json
# {"added": 2, "changed": 0, "owner": "ops", "removed": 0, "unchanged": 0}
```

Each entry takes `name`, `tube`, `body` (a string is put verbatim; a JSON
object or array is put as written, less whitespace), and exactly one of
`cron` (with an optional `zone`), `every` (seconds, or `"10m"`, with an
optional `offset`) or `spec` (as tuber reads it). Optional: `pri`, `delay`,
`ttr` (defaults 65536, 0, 120, as tuber-ruby and `put` have them), `idp`,
`con`, `grp`, `aft` (the tag's value, e.g. `"con": "maintenance:2"`), and
`catchup` (`"once"`, the default; `"never"` or
`false`; or seconds). An unknown key is an error, so a misspelled `zone` can't
silently mean UTC.

Without tuber-cli, a sync is staged on one connection and committed by it, so
it must be a single `nc` session (closing the connection mid-sync aborts it):

```bash
# schedule-put <name> <tube> <pri> <delay> <ttr> <bytes> [tags] <spec>\r\n<body>\r\n
# <bytes> is the body's exact byte length, as for put.
printf 'schedule-begin ops\r\nschedule-put nightly-report reports 1024 0 600 20 idp:nightly-report 0 2 * * * Australia/Melbourne\r\n./generate-report.sh\r\nschedule-put heartbeat ops 1024 0 60 4 every 5m\r\ntrue\r\nschedule-commit\r\n' | nc -w 1 localhost 11300
# SYNCING ops / STAGED / STAGED / SYNCED 2 0 0 0      (added changed removed unchanged)

# Remove all of an owner's entries: an empty sync
printf 'schedule-begin ops\r\nschedule-commit\r\n' | nc -w 1 localhost 11300
# SYNCING ops / SYNCED 0 0 2 0
```

If any line is refused — `BAD_SCHEDULE` (unknown zone, a cron that never
matches), `BAD_FORMAT`, `JOB_TOO_BIG` — the commit replies `ABORTED` and
**nothing changes**: the old set keeps running. Fix the line and resend the
whole sync. `tuber-cli schedule-sync` aborts at the refused entry and exits 5
naming it: `{"error": "BAD_SCHEDULE", "message": "tuber refused schedule
nightly-report for ops: BAD_SCHEDULE; nothing changed, the previous schedule is
still running"}`.

Specs: 5-field cron (`5 * * * *`, names like `MON-FRI`), optionally followed
by an IANA zone (`0 2 * * * Australia/Melbourne`; default UTC) or prefixed
`CRON_TZ=<zone>`; `@hourly`, `@daily`, `@weekly`, `@monthly`, `@yearly`; or
`every 30s|10m|1h|1d [offset 5m]`, aligned to the epoch (`every 10m` fires at
:00, :10, :20). Tags are `put`'s (`idp:`, `con:`, `grp:`, `aft:`, `rate:`; not
`tube:`, as the entry names its tube), plus `catchup:<secs>`: after downtime,
missed ticks fire **once** by default; `catchup:300` fires that one only if it's
under 5 minutes stale, `catchup:0` never. Give recurring entries an `idp:` key
so a fire is skipped while the last one's job is still waiting; a fire that
finds it buried kicks it, as above.

---

## Running jobs: `tuber work`

`tuber work` is the shell's way to actually *consume* jobs. Each job body is
run with `sh -c`, so a job is a shell command:

```bash
tuber put -t thumbs "convert in.jpg -resize 200x200 out.jpg"

tuber work -t thumbs              # one worker
tuber work -t thumbs -j 4         # four workers, each on its own connection
timeout 300 tuber work -t thumbs  # bounded run: work for 5 minutes, then stop cleanly
```

| The command… | The job is… |
| --- | --- |
| exits 0 | deleted |
| exits non-zero | buried, for the reason `exit-<code>`, or `signal-<n>` if a signal killed it (look with `list-jobs`, retry with `kick-buried`; before tuber 0.31.0, `peek-buried` and `kick`, and no reason) |
| is still running | touched every ttr/2, so long commands keep their reservation |
| is running when the worker gets SIGINT/SIGTERM | killed, and the job released to ready |

- **The command is told which job it's running** (`tuber work` 0.34.0, against
  any server): `TUBER_JOB_ID`, `TUBER_TUBE`, `TUBER_TTR` (seconds) and
  `TUBER_RESERVES` (this try: 1 on the first). Single-quote the job so the
  worker's shell expands them, not yours:
  `tuber put -t thumbs 'echo "job $TUBER_JOB_ID, try $TUBER_RESERVES" >&2; ./thumb.sh'`.
  If the server can't say, only `TUBER_JOB_ID` is set.
- **It runs until signalled** — it does not exit when the tube is empty. From
  an agent, run it in the background or under `timeout`; `timeout`'s SIGTERM
  is the clean shutdown, so the in-flight job is released, not lost.
- The command's own stdout/stderr pass straight through. The worker's log
  lines (`worker 0: job 6 completed`, `worker 0: job 7 failed (exit 3), buried`)
  go to stderr, and are safe to pipe: `tuber work 2>&1 | grep -m1 completed`
  leaves the worker running after `grep` exits.
- **Don't pipe a worker's stdout into something that exits early** (`| head`).
  The jobs inherit that stdout, so once the reader is gone any job that prints
  dies on the closed pipe — and is buried as a failure.
- `-t` watches that one tube only (it ignores `default`).
- Dropped connections are retried with backoff (1s, doubling to 30s); a worker
  gives up after 10 consecutive failed connects.
- **Anyone who can put to the tube can run commands on the worker host.** Only
  point `tuber work` at tubes whose producers you trust.

`tuber work` reserves, runs, and deletes or buries on one connection, so the
trap below doesn't apply to it.

---

## The connection-scoped trap

**A job reservation belongs to the connection that made it, and each
`tuber-cli` invocation is a new connection that closes on exit.** So nothing
can follow `tuber-cli reserve` to finish the job: the reservation dies with the
process, and the job goes **straight back to the queue** the moment `tuber-cli`
exits (its `reserves` count still went up). Do that to one job five times in a
row and it's buried: see **TTR matters** below. To look at a job, `peek`. The
same holds for an `nc` session — when `nc` exits, everything it reserved goes
back too, unless it sent [`session`](#connection-scoped-commands) first, which
`tuber-cli` never does. Commands that only make sense inside one live session:

| Command | Why it can't be a one-shot |
| --- | --- |
| `bury`, `release`, `touch` | Require the job reserved *by this connection* — from a fresh one they can only answer `NOT_FOUND` |
| `touch-all` | Heartbeats this connection's reserved set — a fresh one holds nothing, so it always answers `TOUCHED_ALL 0` |
| `session` | Keeps this connection's reservations if it drops |
| `watch` / `ignore` | Mutate this connection's watch list |
| `reserve-mode` | Sets `fifo`/`weighted`/`weighted-fair` for this connection |
| `reserve-meta` | Puts the job's stats on this connection's `RESERVED` lines |
| `peek-reserved`, `list-reserved` | Show jobs this connection reserved |
| `list-tube-used`, `list-tubes-watched` | Report this connection's state |
| `schedule-begin` / `-put` / `-commit` | A sync is staged on this connection; a one-shot can begin one but never commit it |

`tuber-cli reserve` / `reserve-batch` / `reserve-job` are therefore for
*inspection* — seeing what a worker would get. To actually consume a job,
reserve and finish it on one connection: `tuber work` for shell-command jobs,
otherwise `tuber-lib`'s `TuberClient` (which has `release`, `bury`, `touch` and
`touch_all`), a beanstalkd client library, or a single `printf`/`nc` session.

---

## Raw protocol fallback

Tuber (and beanstalkd) speak a line-based text protocol over TCP (default port
11300). All commands are `\r\n` terminated. Use `printf` over `echo -e` for
multi-command sessions — a single `nc` invocation is a single connection, which
is what makes reserve/bury/touch compose.

```bash
# Reserve, work, delete -- all on one connection
printf 'watch emails\r\nignore default\r\nreserve-with-timeout 5\r\n' | nc -w 6 localhost 11300

# Bury one specific job: reserve it and bury it on the same connection
printf 'reserve-job 42\r\nbury 42 0\r\n' | nc -w 2 localhost 11300
# Response: RESERVED 42 <bytes> + body, then BURIED

# put <pri> <delay> <ttr> <bytes> [tags...]\r\n<body>\r\n
# bytes must be the EXACT byte length of the body, or you get BAD_FORMAT /
# EXPECTED_CRLF. This is the main reason to prefer tuber-cli.
printf 'use emails\r\nput 0 0 120 21\r\nsend user@example.com\r\n' | nc -w 2 localhost 11300
# Response: INSERTED <id>

# Extension tags ride on the put line
printf 'put 0 0 60 5 idp:unique-key\r\nhello\r\n' | nc -w 2 localhost 11300
printf 'put 0 0 60 5 grp:batch-1\r\nhello\r\n' | nc -w 2 localhost 11300
printf 'put 0 0 60 7 aft:batch-1\r\ncleanup\r\n' | nc -w 2 localhost 11300
printf 'put 0 0 60 5 con:user-42:3\r\nhello\r\n' | nc -w 2 localhost 11300
printf 'put 0 0 60 5 tube:emails\r\nhello\r\nput 0 0 60 5 tube:thumbs\r\nhello\r\n' | nc -w 2 localhost 11300

# Without tuber-cli, its stats-*, list-* and kick-buried are the same names here,
# and options are name=value. Replies are YAML, with hyphenated names
printf 'stats-idp emails welcome-user-42\r\n' | nc -w 1 localhost 11300
printf 'list-jobs emails buried limit=20 reason=Net::ReadTimeout\r\n' | nc -w 1 localhost 11300
printf 'kick-buried emails 100 reason=Net::ReadTimeout\r\n' | nc -w 1 localhost 11300

# Kick in batches: give each the same before=, the time you started, until one
# answers KICKED 0. Without it, jobs that fail again are kicked again, for ever.
# (tuber 0.32.0; tuber-cli has no --before. RFC 3339, with a zone)
printf 'kick-buried emails 100 before=2026-12-16T14:00:00Z\r\n' | nc -w 1 localhost 11300

# Delete a job in any state, whoever has it reserved: for one a hung or vanished
# worker holds, which delete answers NOT_FOUND (tuber 0.34.0; tuber-cli has no
# cancel yet). The worker isn't told, no idp: cooldown starts, and another job
# with the same con: key can start beside it.
printf 'cancel 42\r\n' | nc -w 1 localhost 11300   # CANCELLED | NOT_FOUND; older tuber: UNKNOWN_COMMAND
```

### Connection-scoped commands

These have no working `tuber-cli` equivalent by design (see the trap above):

```bash
# Keep this connection's jobs if it drops, or tuber restarts (with -b): they stay
# reserved until their TTR runs out, for the next connection to send the same id
# (tuber 0.31.0). Once, before the first reserve. Make the id random (1-36
# characters): two workers with one id take each other's jobs.
session <id>\r\n                      # SESSION new | SESSION resumed (list-reserved shows its jobs)
                                      # `quit` ends it, and its jobs go back at once

# Bury a job this connection reserved
bury <id> <pri> [reason=<name>]\r\n   # BURIED | NOT_FOUND. reason (tuber 0.31.0) is one word,
                                      # e.g. Net::ReadTimeout; on BAD_FORMAT, send it without

# Release a reserved job back to ready (or delayed)
release <id> <pri> <delay>\r\n        # RELEASED | BURIED | NOT_FOUND

# Reset the TTR timer on one reserved job
touch <id>\r\n                        # TOUCHED | NOT_FOUND

# Heartbeat EVERY job this connection holds -- the reserve-batch keep-alive.
# reserve-batch starts the TTR clock on all N jobs at once but you process them
# serially, so long batches need this or the tail expires. Takes no ids: jobs
# already deleted/released/buried aren't in your reserved set.
touch-all\r\n                         # TOUCHED_ALL <n>

# Which jobs this connection still holds, with time-left (tuber 0.31.0).
# Always all of them: one that isn't listed is no longer yours.
list-reserved\r\n                     # OK <bytes>, then YAML, "- <id> key=value ..." lines

# Watch set and reserve strategy
watch <tube> [weight]\r\n             # WATCHING <count>
ignore <tube>\r\n                     # WATCHING <count> | NOT_IGNORED
reserve-mode fifo|weighted|weighted-fair\r\n  # RESERVE_MODE <mode> (USING <mode> before tuber 0.31.0) | BAD_FORMAT

# The job's stats on every RESERVED line after this, so no stats-job call is
# needed to learn its tube or how often it was tried. <bytes> is still the
# body's alone. Tags appear only when set. Split on spaces, then at the first
# `=`; values never hold a space. Find fields by key, not position, and ignore
# keys you don't know.
reserve-meta on|off\r\n               # RESERVE_META on|off; any other reply means no fields
                                      # (older tuber: UNKNOWN_COMMAND; beanstalkd: BAD_FORMAT)
# RESERVED 42 5 tube=fetch pri=100 delay=0 ttr=120 age=31 reserves=3 timeouts=0
#   disconnects=0 loss-streak=0 releases=2 buries=0 kicks=0 group=import   (one line)
# A worker that gives up after N tries should count releases-since-kick (tuber
# 0.34.0; also in stats-job): releases since the last kick, so a job kicked
# after a fix gets its tries back. releases never goes back to 0.

# This connection's state
peek-reserved\r\n                     # FOUND <id> <bytes> | NOT_FOUND
list-tube-used\r\n                    # USING <tube>
list-tubes-watched\r\n                # OK <bytes> + YAML list

quit\r\n                              # close the connection
```

`TOUCHED_ALL <n>` is worth watching: `n` is how many jobs you *actually* still
hold. Lower than expected means some hit their TTR and went back to the queue —
possibly already running elsewhere — and nothing else reports that. A batch
worker heartbeating `600 … 600 … 598` has just learned its TTR is too tight.

### Concurrency key settings

Not connection-scoped, so a one-shot `nc` works. tuber-cli has no `con-set`;
`tuber-cli stats-con` and `list-cons` show what's set. `-` clears a setting, and
a setting not named stays as it is.

```bash
printf 'con-set shopify limit=4\r\n' | nc -w 1 localhost 11300
# CON_SET limit=4 interval=0   (the values now in force)

# Compare-and-set against the values in force. `-` expects no setting, so an
# app can send its defaults on every connect without undoing a hand-tuned value.
con-set shopify limit=4 if-limit=-\r\n   # CON_SET ... | CON_CHANGED limit=<n> interval=<ms> (nothing changed)
con-set shopify limit=0\r\n              # pause: running jobs finish, none start
```

`reserve-meta` reports the key's `concurrency-limit` in force.

### Rate key settings

`interval` runs from 1 ms to a day; `-` clears it, and `0` is refused. tuber-cli
has no `rate-set`; `tuber-cli stats-rate` and `list-rates` show what's set.

```bash
printf 'rate-set shopify interval=500\r\n' | nc -w 1 localhost 11300
# RATE_SET interval=500   (now in force; 0 = none)

# Compare-and-set: back off on a 429 without ten workers each doubling it.
rate-set shopify interval=1000 if-interval=500\r\n   # RATE_SET ... | RATE_CHANGED interval=<ms> (nothing changed)
rate-set shopify interval=-\r\n                      # no limit
```

A key waiting out its interval is skipped: `reserve` hands out other jobs,
`reserve-batch` gets at most one of its jobs per interval, and `reserve-job`
on one answers `NOT_FOUND`. `reserve-meta` reports the job's `rate-key` and
the `rate-interval` in force.

### Batch commands

```bash
# Up to 1000 per call
reserve-batch <count>\r\n             # RESERVED_BATCH <n>, then n x RESERVED
                                      # Stops at 16 MiB of bodies too (after 0.39.0), so fewer than
                                      # <count> doesn't mean empty: only 0 does. With reserve-meta on,
                                      # `RESERVED_BATCH <n> more=1` says it stopped for that
delete-batch <id> <id> ...\r\n        # DELETED_BATCH <deleted> <not_found>

# Blocking batch reserve: long-poll up to 30s, then drain what's ready
# (avoids hot-looping on an empty queue). Returns RESERVED_BATCH 0 on timeout,
# or DEADLINE_SOON if one of your reserved jobs is about to hit its TTR.
reserve-batch 5 30\r\n

# Up to 1000 puts into the `use` tube in one command (tuber 0.18+). The line's
# <bytes> is the length of the WHOLE frame that follows: per job, a put line
# without the verb, CRLF, the body, CRLF.
put-batch <count> <bytes>\r\n<pri> <delay> <ttr> <bytes> [tags]\r\n<body>\r\n...
                                      # INSERTED_BATCH <n>, then n put replies
printf 'use emails\r\nput-batch 2 34\r\n0 0 60 5\r\nhello\r\n0 0 60 5\r\nworld\r\n' | nc -w 1 localhost 11300
# USING emails / INSERTED_BATCH 2 / INSERTED 1 / INSERTED 2
```

Before sending `put-batch`, check `stats` for `max-put-batch`: beanstalkd and
older tubers answer `UNKNOWN_COMMAND` and then run the frame's lines as
commands. Size batches from `max-put-batch` (1000) and `max-put-batch-bytes`
(16 MiB, or one `--max-job-size` job if that's larger); `stats` also reports
`max-reserve-batch`, `max-reserve-batch-bytes` and `max-delete-batch`.

- **Each job gets the reply `put` would give it**, in order, and the jobs go
  in as if sent one after another (a repeated `idp:` key in the same batch
  dedups: `INSERTED 1`, `INSERTED 1 READY`).
- **The first refused job stops the batch**: `<n>` is less than `<count>`,
  the last line is the refusal (`OUT_OF_MEMORY`, `DRAINING`, …), and the jobs
  after it weren't tried, so resend from there. A dedup isn't a refusal.
- **A malformed frame is refused whole** with one line (`BAD_FORMAT`,
  `BAD_FORMAT CYCLE`, `JOB_TOO_BIG`, `EXPECTED_CRLF`), nothing is put, and the
  connection carries on.
- **Get the frame length exact.** Too large and the server waits for bytes
  that never come; too small and the leftover bytes are read as commands.
  Another reason to bulk-put with `tuber put`.

## Tips

- **Prefer tuber-cli** — exact byte counts and connection handling are the two
  things that go wrong with raw `nc`.
- **Shell-command jobs? Use `tuber put` + `tuber work`** — no client code, and
  the reserve/run/delete-or-bury happens on one connection.
- **One connection per unit of work** when reserving. Reserve and delete/bury
  in the same session or the reservation evaporates.
- **Default tube** is `default` — no `use`/`watch` needed for it.
- **`use` vs `watch`**: producers `use` a tube (where puts go), consumers
  `watch` tubes (where reserves come from). They're independent sets.
- **TTR matters** — a reserved job goes back to the queue when its TTR runs out
  or its connection closes. Twice in a row and it waits 30 s first, then longer
  each time, and the fifth time it's buried; `kick` starts it again (server
  flags `--max-losses`, `--loss-delay`).
  Long jobs should `touch` (`tuber work` does it for you); batch workers should
  `touch-all`.
- **Job IDs** are sequential integers starting from 1.
- **A schedule sync replaces the owner's whole set** — never send a partial
  list under an app's owner.
