# WAL + TOAST Binary Format Specification

WAL version 10, and 11 read but not yet written, + TOAST version 2 — Tuber
persistence layer.

## Overview

When persistence is enabled (`-b <dir>`), tuber maintains two on-disk stores
side by side:

- **WAL** (`binlog.NNNNNN`) — metadata records (FullJob carrying either an
  inline body or a `BodyId` reference, StateChange for
  delete/release/bury/kick/timeout/disconnect). Replays on startup to rebuild the
  in-memory job map.
- **TOAST** (`toast/body.NNNNNN`) — append-only body segments holding raw job
  payload bytes, addressed by `BodyId`. Holds only bodies large enough to
  amortise its per-body fixed overhead (currently > 256 B); smaller bodies
  live inline inside the WAL FullJob record. The in-memory `BodyId →
  BodyLocation` index is reconstructed on startup by scanning segment
  headers.

```
wal-dir/
  lock              # flock — prevents concurrent access
  mirror            # unless it's a primary's: what a standby's copy holds (src/standby.rs)
  request           # what tuber promote or resync asked for, until it's done
  id                # which queue's it is, once it can have a standby
  binlog.000001     # oldest WAL segment
  binlog.000002
  binlog.000003     # current writable WAL segment
  toast/
    body.000000     # oldest TOAST segment
    body.000001     # current writable TOAST segment
```

All multi-byte integers in both stores are **little-endian**. WAL v11 makes
most of them varints: see [v11: varints](#v11-varints).

The two stores are kept consistent by the **TOAST-then-WAL fsync ordering**:
every WAL fsync is preceded by a TOAST fsync. A crash mid-sync therefore
leaves orphan bodies (TOAST has bytes, WAL doesn't reference them) — wasted
space. Orphans are reclaimed on the next replay. A dangling reference (a
record whose body a crash lost) can only be past the newest segment's last
ToastMark, in records no sync covered; replay cuts them off (see "Crash
Safety").

---

# Part 1 — WAL format

## File Header

```
 0                   1                   2
 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|  'T'  'W'  'A'  'L'  |     version (u32)     |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|   generation (u32)    |
+-+-+-+-+-+-+-+-+-+-+-+-+
```

| Offset | Size | Field      | Value                                      |
|--------|------|------------|--------------------------------------------|
| 0      | 4    | magic      | `TWAL` (`0x5457414C`)                      |
| 4      | 4    | version    | `10` (u32 LE) — written; v3–v9 and v11 still readable |
| 8      | 4    | generation | Replication lineage (u32 LE); `0` for a log never promoted |

**Total: 12 bytes**

The third word was `flags` through v9: reserved, written as 0 and ignored on
read. It now holds the replication generation. `Wal::promote` bumps it and
rolls onto a segment stamped with the new value, so segments written before
the latest promotion can be told apart (`ee/docs/replication.md`,
"Failover"). Reusing the word needed no version bump, since every earlier
segment already reads as generation 0, the right answer for a log that has
never been promoted. If a segment's generation is lower than an earlier
segment's, replay logs an ERROR and replays it anyway. The word is taken, so
it can't hold capability flags.

## Record Types

Eight record types follow the header: FullJob and StateChange, plus
Tombstone and IdMark from v8, ToastMark, ScheduleSet and ScheduleFired from
v9, and Setting from v10. All share a common envelope:

```
+-----------+------------------+------------------+---------+----------+
| type (u8) |   job_id (u64)   | payload_len (u32)|  payload | crc (u32)|
+-----------+------------------+------------------+---------+----------+
     1              8                  4            variable      4
```

The CRC32 (`crc32fast`) covers everything from the type byte through the end
of the payload — the CRC itself is excluded.

From v10 the payload of a FullJob or a StateChange can end in extension
fields, which a reader that doesn't know them skips: see Extension fields
below. A record type a reader doesn't know is damage.

No record has type 0, and none ever will: zeros to the end of the newest
segment are space no record has used yet ("Zeros ahead of the records",
under Durability).

### 0x01 — FullJob (v6+)

Written on `put`. Contains the complete job metadata plus a body section
that is either inline bytes or a `BodyId` reference into the TOAST store.
Per-record `body_kind` discriminant decides which — see "Body section"
below.

```
+------+----------+-------------+-----------------------------------+-----+
| 0x01 | job_id   | payload_len |            payload                | crc |
|  1B  |   8B     |     4B      |          variable                 | 4B  |
+------+----------+-------------+-----------------------------------+-----+
```

**Payload layout (v6)** — field order matches `serialize_full_job`:

```
+------------------------------------------------------------------+
| priority (u32)                                                    |  4
+------------------------------------------------------------------+
| delay_nanos (u64)                                                 |  8
+------------------------------------------------------------------+
| ttr_nanos (u64)                                                   |  8
+------------------------------------------------------------------+
| created_at_epoch_secs (u64)                                       |  8
+------------------------------------------------------------------+
| state (u8)                                                        |  1
+------------------------------------------------------------------+
| reserve_ct (u32)                                                  |  4
+------------------------------------------------------------------+
| timeout_ct (u32)                                                  |  4
+------------------------------------------------------------------+
| release_ct (u32)                                                  |  4
+------------------------------------------------------------------+
| bury_ct (u32)                                                     |  4
+------------------------------------------------------------------+
| kick_ct (u32)                                                     |  4
+------------------------------------------------------------------+
| tube_name_len (u16) | tube_name (bytes)                          |  2+N
+------------------------------------------------------------------+
| idempotency_key          (option_string)                          |  2+N
+------------------------------------------------------------------+
| idempotency_ttl (u32)                                             |  4
+------------------------------------------------------------------+
| group                    (option_string)                          |  2+N
+------------------------------------------------------------------+
| after_group              (option_string)                          |  2+N
+------------------------------------------------------------------+
| concurrency_key          (option_string)                          |  2+N
+------------------------------------------------------------------+
| concurrency_limit (u32)                                           |  4
+------------------------------------------------------------------+
| body_kind (u8)                                                    |  1     <-- v6
+------------------------------------------------------------------+
| body section (variant — see below)                                |  variable
+------------------------------------------------------------------+
| extension fields (see Extension fields)                           |  variable  <-- v10
+------------------------------------------------------------------+
```

**Body section (v6):**

- `body_kind = 0x00` — Inline. Followed by `body_len (u32 LE)` and `body_len`
  raw body bytes. The runtime materialises this as `BodyRef::Tiny` for very
  small bodies (≤ 23 B, no heap allocation) or `BodyRef::Heap` (heap-allocated
  `Vec<u8>`) for larger ones. The on-disk format is the same either way — the
  tier boundary is a runtime choice carried in code, not in the format.
- `body_kind = 0x01` — External. Followed by `body_id (u64 LE)`. The body
  bytes themselves live in TOAST and are read at reserve/peek time using
  this id. Written before v9, and read by every version since v6.
- `body_kind = 0x02` — External with CRC (v9+). Followed by `body_id (u64
  LE)` and `crc32 (u32 LE)`: the body's CRC32, the same value its TOAST
  record header holds. Startup compares the two for every job, from the
  TOAST index, without reading a body; a reserve or peek checks the record
  header against it before sending the bytes. A record whose own CRCs agree
  but whose CRC isn't this one holds another body's bytes, and its job is
  reaped as if the body were missing. Compaction copies bodies unchanged,
  so the value holds wherever a body moves.

The decision of which kind to write happens at `put`-time based on body
length and whether a body store is configured. Bodies up to
`HEAP_INLINE_MAX` (256 B by default) stay inline; larger ones go external
when a body store is available, otherwise they remain inline.

This is what changed in v6: v5 unconditionally serialised a `body_id (u64)`
trailer (the body always lived in TOAST). v6 introduces the discriminant
so small bodies ride inside the WAL record itself, eliminating TOAST
overhead and compaction contention for small-body workloads.

### 0x02 — StateChange (v7+)

Written on `reserve`, `delete`, `cancel`, `bury`, `release`, `kick`, a
flush, a timeout, a disconnect (v10+), an `aft:` job its group lets go,
and a duplicate `idp:` put that raises a job's priority, kicks it or adds
it to a group. The payload is 30 fixed bytes, and from v10 extension
fields can follow them.

```
+------+----------+-------------+-------------------------------+-----+
| 0x02 | job_id   | payload_len |            payload            | crc |
|  1B  |   8B     | 4B (>= 30)  |    30B + extension fields     | 4B  |
+------+----------+-------------+-------------------------------+-----+
                                 |
                                 v
      +-------+-----+----------+--------+-----+--------------+------------+
      | state | pri | delay_ns | expiry | rsn | change_epoch | ext fields |
      |  1B   | 4B  |    8B    |   8B   | 1B  |      8B      | 0+B (v10+) |
      +-------+-----+----------+--------+-----+--------------+------------+
```

| Offset* | Size | Field              | Notes                                   |
|---------|------|--------------------|-----------------------------------------|
| 0       | 1    | state              | New state, or `0xFF` for deleted        |
| 1       | 4    | new_priority       | Updated priority (u32)                  |
| 5       | 8    | new_delay_nanos    | Updated delay in nanoseconds (u64)      |
| 13      | 8    | expiry_epoch_secs  | Pre-v8 idempotency cooldown expiry on a delete (u64), 0 = none. Always 0 from v8 |
| 21      | 1    | reason             | StateChangeReason (see below), v4+      |
| 22      | 8    | change_epoch_secs  | UNIX second the change was written (u64), v7+ |
| 30      | rest | extension fields   | v10+: see Extension fields below        |

*Offsets relative to payload start.

**Total record size: 47 bytes** (1 + 8 + 4 + 30 + 4), more with extension
fields.

Older payloads are shorter, and a reader tells them apart by length:

| Payload     | Written by | Holds                                         |
|-------------|------------|-----------------------------------------------|
| 21 bytes    | v3         | offsets 0–20: no `reason`, no `change_epoch_secs` |
| 22 bytes    | v4–v6      | offsets 0–21: no `change_epoch_secs`          |
| 30 bytes    | v7+        | the fixed fields                              |
| over 30     | v10+       | the fixed fields, then extension fields       |

Any other length is damage, and so is a payload over 30 bytes in a segment
older than v10.

The `reason` byte was added in v4 so replay can reconstruct per-job
counters (`reserve_ct`, `release_ct`, `bury_ct`, `kick_ct`, `timeout_ct`,
and `disconnect_ct` from v10). v3 records replay with `reason = None` and
don't increment counters.

`change_epoch_secs` (v7) is the wall-clock second the change was written.
Replay uses it to give a delayed job its remaining delay instead of the
full one, to date when the job entered its state, and as the bury time of
a job buried before v10, which has no `buried at` field. A record from
before v7 reads it as 0: a delayed job gets its full delay again, and the
job's time in its state starts from the replay.

From v8 a delete writes `expiry_epoch_secs = 0`; a cooldown gets a
Tombstone record of its own. Replay still honours the field in older
records (see Idempotency Tombstones below).

### 0x03 — Tombstone (v8+)

An `idp:` cooldown, whole: once a job with `idp:<key>:<ttl>` is deleted, a
put with the same key in the same tube is answered with the deleted job's
id until the cooldown expires. `job_id` is the deleted job's id.

| Offset* | Size | Field              | Notes                                   |
|---------|------|--------------------|-----------------------------------------|
| 0       | 8    | expires_epoch_secs | UNIX second the cooldown ends (u64); `0` clears it |
| 8       | 2    | tube_len           | u16                                     |
| 10      | N    | tube               | UTF-8                                   |
| 10+N    | 2    | key_len            | u16                                     |
| 12+N    | M    | key                | UTF-8                                   |

A record supersedes every earlier one for the same tube and key. While its
cooldown lasts it holds a reference on its segment, so GC keeps the
segment, and compaction rewrites it into the current segment as it does
live jobs. A clearing record (`expires_epoch_secs = 0`, written by
`flush-tube`) holds no reference: it only matters while an earlier record
for the key survives, and GC collects segments oldest first.

### 0x04 — IdMark (v8+)

The first record of every segment, written as the segment is created. Its
`job_id` field holds the highest job id assigned so far; the payload is
empty (`payload_len = 0`, record 17 bytes). GC never removes the newest
segment, so replay always finds the mark, and job ids never go backwards
when older segments are collected.

### 0x05 — ToastMark (v9+)

The TOAST recovery point: how far the body store was durable when the
record was written. `job_id` holds the TOAST segment seq and the payload
the offset in it (`u64 LE`, `payload_len = 8`, record 25 bytes): every
segment before `seq`, and `seq` up to `offset`, had been fsynced.

`Wal::sync` writes one after the TOAST fsync that precedes every WAL
fsync, into the batch that fsync makes durable, whenever the point has
moved. Every new segment repeats the latest after its IdMark, so GC never
takes the last one. Compaction moves bodies and fsyncs them with no WAL
write of its own, so the tick marks the WAL dirty when the body store's
fsyncs have passed the last mark, and the backstop sync records a new one.

At startup the latest mark is read from the newest WAL segment back
(`Wal::read_toast_mark`) before TOAST is opened, and decides how much of
the newest TOAST segment a crash could have torn: see TOAST Crash Safety.
Replay itself ignores marks. A mark can lag safely; a stale one only
widens the stretch treated as possibly torn. Once TOAST is open, its end
is the point the replay's new segment opens with, superseding the old one.
Design and alternatives: `docs/toast-recovery-point.md`.

### 0x06 — ScheduleSet (v9+)

One owner's recurring schedule entries, written by a `schedule-commit`
that changes them and synced before `SYNCED`. `job_id` is 0. The payload,
little-endian, with `bytes` = `len u32` + bytes, `time` = `seconds i64` +
`nanos i32`, and `opt_time` = a flag byte, then a `time` if it is 1:

| Field        | Type      | Notes                                         |
|--------------|-----------|-----------------------------------------------|
| owner        | bytes     | UTF-8                                         |
| count        | u32       | entries that follow; `0` when the owner has none left |
| *per entry:* |           |                                               |
| line         | bytes     | the `schedule-put` arguments, e.g. `rollup maint 1024 0 120 40 idp:rollup 5 * * * *` |
| body         | bytes     | the job body each fire puts                   |
| synced_at    | time      | when the definition took effect               |
| last_fire    | opt_time  | absent if it hasn't fired                     |

A set replaces the owner's earlier set and every ScheduleFired written for
the owner since: it carries each entry's last fire. Restore parses each
line back through the protocol parser, so a restored entry passes the
checks a synced one did; one that no longer parses (a zone gone from both
the host's tzdata and tuber's copy) is logged and dropped. A set with
entries holds a reference on its segment until the owner's next set, and
compaction rewrites it into the current segment. An empty one holds none,
for the same reason as a clearing Tombstone.

### 0x07 — ScheduleFired (v9+)

One schedule entry's last fire. `job_id` is 0; the payload is `owner`
(bytes), `name` (bytes) and `last_fire` (opt_time), encoded as in
ScheduleSet. Written for each entry a tick fires, and synced, before any of
its jobs are put: a crash can lose the tick, never fire it twice. A fire the
put refused before queueing anything writes another with the entry's
previous last fire, unsynced, so a restart sees the tick as missed. It
holds a reference on its segment until the entry's next ScheduleFired or
its owner's next ScheduleSet.

Before v9, schedules were two files beside the WAL, `schedules` and
`schedules.fired`. A start on a WAL with no schedule records moves their
entries into it as ScheduleSet records, syncs, and removes the files.

### 0x08 — Setting (v10+)

A setting made on a running server, so that it outlasts a restart. `job_id`
is 0.

| Field | Type | Notes                                             |
|-------|------|---------------------------------------------------|
| kind  | u8   | which setting, below                              |
| name  | u16 + bytes | the key or tube it's on, UTF-8             |
| set   | u8   | `1` if it's set, and its value follows; `0` clears it |
| value |      | by kind, below                                    |

| Kind | Setting                        | Name | Value                         |
|------|--------------------------------|------|-------------------------------|
| `1`  | `con-set`'s limit              | key  | limit (u32)                   |
| `2`  | `pause-tube`                   | tube | length in seconds (u32), then when it ends (`time`, as in ScheduleSet) |
| `3`  | `rate-set`'s interval          | key  | interval in ms (u32)          |

A record supersedes every earlier one of the same kind and name. While its
setting holds, until it's changed or cleared or the pause is over, it holds a
reference on its segment, and compaction rewrites it into the current one. A
clearing record holds none, for the same reason as a clearing Tombstone.

A reader skips a kind it doesn't know, so a new kind needs no version bump.
A kind's value never changes: a setting that needs a different one gets a new
kind.

## Encoding Details

### State Encoding

| Value  | State      |
|--------|------------|
| `0x00` | Ready      |
| `0x01` | Reserved   |
| `0x02` | Delayed    |
| `0x03` | Buried     |
| `0xFF` | Deleted    |

### StateChangeReason Encoding (v4+)

| Value | Reason   | Counter incremented on replay |
|-------|----------|------------------------------|
| `0`   | None     | (none)                       |
| `1`   | Reserve  | `reserve_ct`                 |
| `2`   | Release  | `release_ct`                 |
| `3`   | Bury     | `bury_ct`                    |
| `4`   | Kick     | `kick_ct`                    |
| `5`   | Timeout  | `timeout_ct`                 |
| `6`   | Disconnect | `disconnect_ct` (v10+)     |

A reader takes a reason it doesn't know as `0`.

Timeout and Disconnect also add to the job's loss streak, in a segment that's
v10 or later, and Release, Bury and Kick end it. One that leaves the job Buried, as the last loss `--max-losses`
allows does, adds to `bury_ct` too.

### option_string

Variable-length nullable string, used for extension fields.

```
+----------------+-----------------+
| len (u16 LE)   | bytes (UTF-8)   |
+----------------+-----------------+
```

- `len = 0` → None (no bytes follow)
- `len > 0` → Some(string), `len` bytes of UTF-8 follow

### Extension fields (v10+)

Whatever follows the fixed layout of a FullJob or a StateChange is a run of
fields, up to the end of the payload:

| Offset* | Size | Field | Notes                          |
|---------|------|-------|--------------------------------|
| 0       | 1    | id    | which field (u8)               |
| 1       | 2    | len   | u16 LE                         |
| 3       | len  | value | the field's own encoding       |

*Offsets relative to the field's start.

The two record types number their fields separately. A FullJob's:

| Id  | Field       | Value                                                  |
|-----|-------------|--------------------------------------------------------|
| `1` | `rate:` key | the key, UTF-8                                         |
| `2` | buried at   | when the job was buried, if it still is: u64 LE, nanoseconds since the epoch |
| `3` | disconnects | `disconnect_ct`, if not 0: u32 LE                      |
| `4` | loss streak | timeouts and disconnects in a row, if not 0: u32 LE    |
| `5` | bury reason | why the job was buried, if it still is and has one: UTF-8 |
| `6` | session     | while the job is reserved in one, its ID: 1 to 36 bytes of ASCII |
| `7` | joined group | a group the job is in besides the fixed `group`: its name, UTF-8. One field for each |
| `8` | `idp:` key held until reserved | there for `idp:<key>:until-reserved`, and empty. The fixed layout's TTL is 0, so a reader that skips this holds the key until the job is deleted |
| `9` | releases since the last kick | u32 LE, for a job released since it was kicked. Without it the count is the fixed layout's `release_ct` if `kick_ct` is 0, and otherwise 0 |

A StateChange's:

| Id  | Field     | Value                                                    |
|-----|-----------|----------------------------------------------------------|
| `1` | buried at | on a change to Buried: as a FullJob's                    |
| `2` | bury reason | on a change to Buried: as a FullJob's                  |
| `3` | session   | on a change to Reserved, in a session: as a FullJob's    |
| `4` | joined group | the group a duplicate put added the job to: its name, UTF-8. The state is what the put left: the job's own, or Ready or Delayed if it was kicked |
| `5` | delay     | v11 only: the new delay in nanoseconds, a varint, if not 0. v10 has it in the fixed layout |

A record with no fields is what v9 wrote.

- **A field is added without a version bump.** A reader skips an id it
  doesn't know. So an older v10 tuber starts on the directory but loses the
  field, for good once it rewrites the record: from a job, when compaction
  moves it. Add one only where starting without it is acceptable.
- **An id is never reused,** and a field's encoding never changes. A field
  that needs a different encoding gets a new id.
- **A field is left out when it has nothing to say,** so a job pays only for
  what it uses.
- **A field that runs past the payload is damage,** as a bad CRC is.

The fixed layouts don't change within a version. A new record type still
needs a bump, but a new kind of Setting (0x08) doesn't.

### Idempotency Tombstones

From v8 each cooldown is a Tombstone record (above). Before v8, the delete
StateChange's `expiry_epoch_secs` carried the expiry and replay took the
key from the job's FullJob record, so a cooldown was lost once GC
collected the segment holding that record or the delete itself. Replay
still rebuilds such cooldowns from v7-and-earlier records, and startup
rewrites each as a Tombstone record and syncs it.

## v11: varints

v11 holds v10's records in fewer bytes
([#99](https://github.com/tuberq/tuber/issues/99)): integers are varints,
and a FullJob leaves out what is 0 or missing. 0.36.0 reads v11 and still
writes v10, so that a later release, which writes v11, can be rolled back to
it. Now that a release reads it, a change to the layout needs v12.

Each record is read in its own segment's version, so a WAL can hold
segments of both.

**Integers.** An unsigned field is LEB128: seven bits a byte, low bits
first, the top bit set on every byte but the last. A signed one (a time's
seconds and nanoseconds) is zigzagged first, so 0, -1, 1, -2 are written as
0, 1, 2, 3. Only the shortest encoding is valid: a longer one, one past 64
bits, or a value too big for its field is damage. Three stay fixed-width,
since a varint would be as long or longer: the record's CRC, a TOAST body's
CRC, and a bury time (`u64` LE nanoseconds since the epoch, which a varint
takes 9 bytes for).

**Envelope.**

```
+-----------+----------------+--------------------+---------+----------+
| type (u8) | job_id varint  | payload_len varint | payload | crc (u32)|
+-----------+----------------+--------------------+---------+----------+
     1           1–10                1–5             variable     4
```

The CRC covers everything before it, as in v10. A record cut short anywhere
is a write not yet whole, at the end of the newest segment; a varint in the
envelope longer than it need be, or a length past a `u32`, is damage.

**Strings and bytes.** Each length is a varint, where v10 has a `u16` or a
`u32`.

**FullJob.**

```
priority      varint
state         u8, as in State Encoding
flags         u8, a bit for each part that's there only when set:
                0 delay   1 counters   2 idp: key   3 grp:   4 aft:
                5 con: key   6 TTR in nanoseconds   7 must be 0
delay         varint nanoseconds                             (bit 0)
ttr           varint: seconds, or nanoseconds with bit 6
created_at    varint UNIX seconds
counters      5 varints: reserves, timeouts, releases,       (bit 1)
              buries, kicks
tube          string
idp: key      string, then held-after-delete seconds varint  (bit 2)
grp:          string                                         (bit 3)
aft:          string                                         (bit 4)
con: key      string, then limit varint                      (bit 5)
body          kind u8, then: inline, len varint + bytes;
              external, body_id varint; external with CRC,
              body_id varint + crc32 u32 LE
ext fields    as in v10, with the changes below
```

A part that's left out is 0, or none. A TTR that's whole seconds, as nearly
all are, is written in seconds; another is written in nanoseconds with bit 6
set. A flag says whether a key or group is there, so v10's option_string,
where an empty string is none, isn't used.

**StateChange.**

```
state+reason  u8: bits 0–2 the state, bits 3–7 the reason
priority      varint
change_epoch  varint UNIX seconds
ext fields    as in v10, with the changes below
```

The state is 0–3 as in State Encoding, or 7 for a delete; 4 to 6 are
damage. The reason is as in StateChangeReason Encoding. `expiry_epoch_secs`
is gone: nothing has written one but 0 since v8. The delay is extension
field `5`, written when it isn't 0. There's no fixed length to check, as
v10's payload has.

**Extension fields.** `id u8 | len varint | value`. A value that's an
integer is a varint: disconnects, the loss streak, releases since a kick and
a StateChange's delay. A bury time stays a fixed `u64` LE, and strings and
the empty `until-reserved` marker are as in v10. Fields are added as in
v10, without a version bump.

**The other records**, Tombstone, IdMark, ToastMark, ScheduleSet,
ScheduleFired and Setting, keep v10's fields in v10's order, each integer
and length a varint.

**Size.** The records the v9 and v10 fixtures hold (`tests/fixtures`),
written by released tubers, take 4,823 bytes as v10 and 1,885 as v11.

**Writing it.** v10 is still written by default. `--wal-format 11` (env
`TUBER_WAL_FORMAT`), hidden from `--help` until v11 is the default, writes
v11, for tests and for trying it. On a v10 WAL it needs `--migrate-wal`, as
any new version does, since 0.35.0 and older can't read v11. Started without
the flag after that, the server writes v10 again after the v11 segments and
keeps everything, so turning it off is a rollback that loses nothing; turning
it on again then needs `--migrate-wal` again, as the newest segment is v10.
`tuber check` takes the flag too, to say whether a start with it would need
`--migrate-wal`. The v11 segments stay, between v10 ones, until compaction or
GC empties them, and 0.35.0 refuses the directory while one is left. `tuber
check` counts them: `v10 (33), v11 (2)` on its `WAL` line. Replication sends v10 records whichever version the WAL
holds.

## Replay Semantics

On startup, files are read in sequence order. For each record:

- **FullJob (v6)**: Insert or replace in the job map. The `body_kind`
  discriminant decides: kind `0x00` → inline bytes materialised as
  `BodyRef::Tiny` (≤ 23 B) or `BodyRef::Heap`; kind `0x01` →
  `BodyRef::External(BodyId, None)` whose bytes are looked up from TOAST
  at reserve/peek time; kind `0x02` (v9) → the same with the body's CRC.
  A job without one takes its CRC from the TOAST index after replay.
- **FullJob (v5)**: `body` is set to `BodyRef::External(BodyId)` — every
  v5 body lives in TOAST.
- **FullJob (v3/v4)**: Inline body bytes are read directly into the
  appropriate tier (`Tiny`/`Heap`). The post-replay migration step
  (see "Legacy migration" below) pushes only bodies larger than
  `HEAP_INLINE_MAX` into TOAST; smaller bodies stay inline and get
  rewritten as v6 inline records on the next put. v3/v4 reads require
  the `--migrate-wal` flag.
- **StateChange (delete)**: Remove from job map. If `expiry_epoch_secs > now`
  (pre-v8) and the job's FullJob record survives, restore its cooldown.
  Track the body's `BodyId` as a candidate orphan for the post-replay
  reclaim step.
- **Tombstone (v8)**: Replaces any cooldown for the same tube and key. If
  `expires_epoch_secs > now` the cooldown is restored and the record's
  segment gains a reference; otherwise (expired, or cleared) the key is
  free.
- **IdMark (v8)**: Raises the next job id to at least `job_id + 1`.
- **ToastMark (v9)**: Ignored; read before replay by `read_toast_mark`.
- **ScheduleSet (v9)**: Replaces the owner's entries, dropping any
  ScheduleFired since its last set. With entries, the record's segment
  gains a reference; empty, the owner is gone.
- **ScheduleFired (v9)**: Replaces the entry's last fire, if its owner has
  a set; the record's segment gains a reference.
- **Setting (v10)**: Replaces the setting of the same kind and name. If it's
  set, and for a pause hasn't ended, the record's segment gains a reference;
  otherwise the setting is gone.
- **StateChange (other)**: Update the job's state, priority, and delay.
  Increment the counter named by `reason` (v4+).

A tube's buried jobs are kicked oldest bury first, by each one's `buried at`,
so it doesn't matter where in the log compaction has put its record. One
without it, buried before v10, gets the second its StateChange was written,
or failing that its place in the log.

State adjustments during replay:

- **Reserved → Ready**, unless the record has a session — a reservation ends
  with the connection that held it, but a session's worker may be back for it.
  One in a session stays Reserved, held for that session with no connection,
  and takes its `con:` key again. Its deadline isn't on disk: it's the job's TTR,
  or 30 seconds if that's longer, from when the server starts serving
- **Delayed** — `deadline_at` reconstructed as `Instant::now() + delay`
- `reserver_id` always set to `None`

### Orphan body reclamation

After replay, the WAL returns a list of `BodyId`s belonging to jobs whose
StateChange-delete records survived but whose owning job is no longer in
the live set. Replay filters out any id that has been re-used by a re-put
within the same WAL (same job_id, fresh body) so live bodies are never
collected. The remaining ids are passed to `BodyStore::delete_many` to
reclaim disk space — this is what makes a crash between TOAST fsync and
runtime `BodyStore::delete` self-healing.

The runtime delete waits for the WAL sync that makes the job's delete
durable (`ServerState::bodies_to_free`, drained by `sync_wal`). TOAST
compaction drops bodies no longer in the index, so a body freed sooner
could be gone when a crash before that sync brings its job back.

### Legacy migration (`--migrate-wal`)

When the newest WAL segment predates the version the server writes, it
refuses to start unless `--migrate-wal` is set, since older tuber
versions can't read the segments the new one writes. Only the newest
segment counts: a started server opens a current-version segment, so
older segments left behind (until compaction or GC empties them) don't
ask for the flag again. From v5 on nothing
is converted. For v3/v4, with the flag, the replay
path lifts inline body bytes that exceed `HEAP_INLINE_MAX` from v3/v4
FullJob records into TOAST (assigning fresh `BodyId`s), fsyncs TOAST, and
proceeds. Smaller v3/v4 inline bodies stay inline and will be rewritten
as v6 inline records the next time their owning job's state changes
(or on a subsequent put of a successor). Subsequent fresh writes are v6.

The migration is one-way and in-place. Back up the WAL directory first if
you want a rollback option, and roll back by restoring it: tuber 0.15
quarantines v8 segments as `.corrupt` and starts without them.

### A segment from a newer tuber

A segment whose header has the `TWAL` magic and a version above the
newest this binary reads, by up to 16 (`wal::NEWER_FORMAT_SPAN`), was written by a newer
tuber, so the directory is being rolled back. That isn't damage: a crash
leaves a header cut short, not one from the future. The server refuses to
start, naming the segment and both versions, whether the segment is the
newest or an older one, and with `--wal-skip-corrupt` too:

```
WAL segment /var/lib/tuber/binlog.000412 was written by a newer tuber (WAL
v12; this binary reads v3-v11). Start the newer version, or restore the
backup taken before upgrading. If no newer tuber has run on this directory,
the header is damaged: move the segment aside to start without its records.
```

No segment is touched: no quarantine, no truncation, no new segment, and
TOAST isn't opened. Only the `lock` file is created, if it's missing, as
every start does before reading the directory. `Wal::open` checks every
header before anything else reads the directory. TOAST does the same for
a body segment up to 16 above its version, checking every header before
it scans any. Both return `wal::NewerFormat` inside the `io::Error`.

A version further up is no version a tuber could have written, so the
header is damaged, and it's handled as a bad header below: an older segment
stops startup unless `--wal-skip-corrupt` is set, and the newest is set
aside. The header has no CRC, so damage that leaves the version within 16
above, such as v10 read as v14, still reads as newer; the message's last
sentence is for that case. In TOAST, a version that's neither current nor
newer is damage like a bad magic.

Tuber 0.20.0 and older take such a segment for damage. The newest is
quarantined and the server starts without its records, and an older one
stops startup with a message suggesting `--wal-skip-corrupt`, which would
start without it. Starting one of those on a directory a later tuber has
written to can lose jobs, and bring deleted ones back.

To find out before switching, run the binary you're switching to as
`tuber check -b <dir> --scratch <dir>` (0.21.0 and later). It runs the
start on a copy and reports this refusal, a `--migrate-wal` gate, damage,
and what the start would cut or set aside; see the README's Check section.

### Corruption handling

A crash can only damage the **newest** segment: it cuts the last writes
short. A corrupt or truncated record there ends processing of that file;
the valid records before it are kept, a copy of the whole segment is kept
as `<segment>.corrupt`, and the file is truncated at the bad offset so the
next restart doesn't trip on it again. A newest segment shorter than its
header (a crash between creating it and fsyncing the header) holds no
records and is removed.

If all that's left of the newest segment, from the first byte that isn't a
record, is zeros, it isn't damage: that's space a strict-mode server hadn't
used. It's cut off, with an INFO and no copy. If it can't be, the start
fails, since zeros in an older segment are damage. Zeros after part of a
record are part of that damage.

Damage anywhere else stops the server from starting (the TOAST body
store follows the same rule; see its Crash Safety section):

- a corrupt or truncated record, or a bad header, in an **older**
  segment. Rotation fsyncs a segment before creating the next one, and
  creating a segment fsyncs its header, so a crash can't explain it.
  Records there were durable.
- any segment, newest included, that can't be read (EIO, permissions).

Replaying past either would lose the changes recorded there. A lost
delete brings its job back, and a lost put loses its job. The error
names the segment and the damage, and nothing on disk is changed. Restore the WAL
directory from a backup, or start with `--wal-skip-corrupt` (env
`TUBER_WAL_SKIP_CORRUPT`) to replay what remains. A segment with a bad
header or a read error is then renamed to `<segment>.corrupt`, and one
with a corrupt record is copied there and truncated at the bad offset, so
a later start doesn't need the flag again. If the copy can't be written
(a full disk, say), the server refuses to start, saying why, and leaves
the segment whole, since it is then the only place the records past the
damage are; once the copy can be written, the same flag gets past it. A
torn tail in the newest segment is truncated either way, since appends
continue past it.

A segment that was cut can be damaged again, in what's left of it. The first
copy is then the only place that what the first cut dropped still is, so
it's never written over: the next one is `<segment>.corrupt.1`, and so on,
for TOAST's segments too. A start that made a copy and then stopped, say
because it couldn't keep the bodies (below), finds that copy the same as the
segment and uses its name again, so one that keeps being restarted doesn't
fill the disk.

**Job ids aren't given out again.** A client may have been told the id of a
job whose record was cut, and `cancel` and `stats-job` go by it. So the next
id is above every one the segment names, past the damage too. If no record
after the damage says how far they had got, as when the damage is at the end,
as many are skipped as the unreadable bytes had room for (one for each 16
bytes), so `total-jobs-created` can be too high by that. The same goes for a
newest segment that can't be read. What a crash loses unsynced leaves
nothing to count, and those ids are given out again.

With a `.corrupt` copy, the start keeps the TOAST bodies the records past
the damage name, as `<copy>.bodies`: for each job, the body
its last record there names, unless a later record there deletes it.
Once those records are cut nothing names the bodies, and the same start
drops them from TOAST with the other bodies no job points at, so they're
copied first. The file is a TOAST segment: its file header, then a
record for each body, holding its id and CRC as TOAST had them. It's
written beside the copy, fsynced and renamed into place before the cut,
so a crash leaves either the damage, for the next start to find and keep
them from, or the bodies kept. If it can't be written, an older segment
is left whole and the server refuses to start, as when its copy can't
be; the newest is cut regardless. A body TOAST no longer has is left
out. The start's log and `tuber check` say how many were kept and how
many had gone. A segment set aside whole for a bad header keeps its
jobs' bodies the same way, its records read in the newest version its
first record reads in, or the first that any version reads, if the damage
goes on past the header. If none does in its first 1 MiB, or the segment
can't be read at all, there's no telling which bodies were its jobs', and
TOAST drops them: the start logs an ERROR that says so.

`tuber wal dump` reads a `.corrupt` copy, or any segment, past the
damage: at a record that doesn't read it looks for the next one whose CRC
verifies, a byte at a time, and marks the records from there on as
recovered. Each frame's CRC covers its type, job id and length as well
as its payload, so with the type and length checked first, a false match
is about one in 4 billion a byte. A job's body that `<copy>.bodies` holds
is shown as the job's, once its CRC is checked against the record's. See
the README's WAL dump section.

## Durability

Writes pass through a 64 KiB userland `BufWriter` to amortise syscall
overhead. `fsync` cadence is controlled by `--sync-interval` (env
`TUBER_SYNC_INTERVAL`, default `100ms`). The legacy `--wal-sync-interval`
flag is accepted as a hidden alias for backward compatibility.

The same interval drives both WAL and TOAST fsyncs. On every sync tick,
TOAST is fsynced *first*, then WAL — see the ordering rationale in the
overview.

- **`--sync-interval 0`** — TOAST and WAL are flushed and `fsync`'d on every
  put/state-change *before* the server acknowledges the client. Zero
  ack-vs-durable window; the engine task blocks on fsync, so throughput
  drops sharply.
- **`--sync-interval <duration>`** (e.g. `100ms`, `1s`) — writes are buffered
  and `fsync` runs at most once per interval, plus once on segment rotation
  and once on clean shutdown. Up to `interval` of acknowledged records can
  be lost on a crash. On clean shutdown the tail is always synced regardless
  of interval.

### Zeros ahead of the records

With `--sync-interval 0`, the newest segment is filled with zeros ahead of
its records, 1 MiB at a time and up to the segment's size, and synced with
`fdatasync`. An fsync of a file that has grown waits for the filesystem's
journal as well as the data. One of blocks the file already had needs only
the data, which on ext4 took about a third of the time
(`docs/future/preallocated-segments.md`).

- **The zeros come after the header's fsync**, with the segment's first
  record, so a crash can't leave zeros where the header should be.
- **Only the newest segment can end in them, and only until a clean stop.**
  A rotation, a promotion and a clean stop cut the segment to its records
  and fsync it, before the next segment is created.
- **If they can't be written** (a full disk), the segment grows with its
  records, as it does at any other interval.
- **A standby is never sent them.** A manifest's lengths count records.

The disk can write blocks in any order, so a power cut can lose one record
and keep a later one, where a growing file only loses its end. Replay stops
at the first it can't read, as ever, and nothing past the last fsync had been
answered for.

There is no "never fsync" mode: if you don't care about durability at all,
don't pass `-b`/`--binlog-dir`. Setting a very large interval (e.g. `24h`)
approximates that behaviour while still syncing on clean shutdown.

When `sync_interval` is shorter than the engine's 100 ms tick, the tick
shortens to match so fsyncs don't back up behind tick cadence.

### Starting after a failed write

After a failed writeback, Linux keeps the pages it couldn't write in the
page cache and marks them clean. We tested this on ext4, with and without its
journal, and on btrfs; Rebello et al. (USENIX ATC '20) found XFS does the
same. A process restarted without a reboot reads those pages, though they
never reached the disk, and a supervisor restarting a server that exited 74
is such a restart.

So before a start reads a WAL or TOAST segment, it fsyncs the segment and
drops its cached pages (`posix_fadvise(POSIX_FADV_DONTNEED)`,
`src/page_cache.rs`), and reads what the disk has. An fsync error stops the
start. That fsync also reports, once, a failed write that no process was told
about. `tuber check` does the same to the directory it copies.

It fsyncs the folder too. A server killed just after it created a segment may
not have fsynced the folder holding its name. The restart finds the segment and
appends to it, and without that fsync a power cut could take the whole file,
with the jobs the restart acknowledged. That comes from the crash simulator
(`kill_test` in `src/server/crash_tests.rs`), not from a real disk: ext4, XFS
and btrfs normally make a new file's name durable with its first fsync, though
POSIX doesn't promise it.

Without this, on dm-flakey (a device failing its writes for about 2 s), the
restart served every acknowledged job, including those whose writes had
failed, and appended after them:

- **TOAST:** the restart keeps appending to the newest TOAST segment. After
  the reboot that segment read zeros before its recovery point, so the start
  refused. Starting with `--wal-skip-corrupt` lost about 95 % of the jobs
  acknowledged after the restart.
- **WAL:** the restart starts a new segment, so a failed WAL write left the
  hole in an older segment, which also stops the start.

With it, the restart loses what a crash at the failure would (in interval
mode, what was acknowledged since the last sync), and nothing after.

ext4 with a journal goes read-only, and needs a remount, only once a journal
commit fails: about 5 s into a failure, or sooner if a start writes during it.
A shorter failure leaves the same hole.

## File Management

### Segmentation and Rotation

WAL files rotate when the current segment reaches `max_file_size` (default
10 MiB). The current file is cut to its records, if it has zeros past them,
and fsynced before a new segment is created.

StateChange records are allowed to slightly exceed the size limit — this
avoids per-file balancing complexity while keeping segments roughly bounded.

### Garbage Collection

Each WAL file tracks a reference count (`refs`): the live jobs whose most
recent FullJob record is in that file, plus the live cooldowns whose
Tombstone record is, the schedule records still current (each owner's
latest ScheduleSet, and each ScheduleFired written since it), and the
Setting records that hold. On each server tick, head files with `refs == 0`
are deleted, oldest first. The current writable file is never removed;
each opens with an IdMark, which keeps the job-id high-water mark, and
then the latest ToastMark.

### WAL compaction

When the dead-to-live ratio across all WAL files reaches 2:1, the engine
migrates jobs out of the oldest file into the current one (re-writing
their FullJob records) at a rate of `ratio` jobs per tick, and the same
number of live cooldowns (re-writing their Tombstone records), of `con:`
limits, `rate:` intervals and pauses (re-writing their Setting records), and of schedule
owners with a record there (re-writing each owner's ScheduleSet, which
carries its entries' last fires). This frees the oldest file for GC. Self-regulating: more waste = more migration.

### Storage budget

`--max-storage-bytes` is **mandatory** when `-b` is set. It caps the
combined WAL + TOAST footprint. Puts return `OUT_OF_STORAGE` once the
projected footprint plus a one-WAL-segment reserve would exceed the
budget. State changes (delete, release, bury, kick, touch) bypass the
cap entirely so an operator can always drain a wedged queue.

The WAL reserve guarantees there's always room to journal the deletes
that would free TOAST space — without it, a TOAST-full state would
deadlock. It also covers the zeros a strict-mode server writes ahead in the
WAL, which are within that segment, so they aren't counted. Nor are TOAST's,
so in strict mode the files can take up to 1 MiB more than the budget says.

### Directory Locking

The WAL directory is exclusively locked via `flock(2)` on a `lock` file.
This prevents multiple tuber instances from writing to the same WAL.

## Version History

| Version | Header Size | Changes |
|---------|-------------|---------|
| 1       | 8 bytes     | Initial format: magic + version. |
| 2       | 12 bytes    | Added `flags` (u32). Added `expiry_epoch_secs` to StateChange for idempotency tombstones. Added `concurrency_limit` and `idempotency_ttl` to FullJob payload. |
| 3       | 12 bytes    | Reordered FullJob payload: body moved to end, idempotency_ttl grouped with idempotency_key, concurrency_limit grouped with concurrency_key. |
| 4       | 12 bytes    | Added `reason` (u8) byte to StateChange payload (21 → 22 bytes), enabling per-job counter reconstruction on replay. |
| 5       | 12 bytes    | Replaced inline body bytes (`body_len u32` + raw bytes) in FullJob with `body_id (u64)` reference. Bodies live in TOAST. v3/v4 reads still supported via `--migrate-wal`. |
| 6       | 12 bytes    | FullJob body field becomes a 1-byte `body_kind` discriminant followed by inline (`body_len u32` + bytes) or external (`body_id u64`). Small bodies stay inline; only larger bodies go to TOAST. Per-record kind decouples the on-disk format from the runtime threshold. v3–v5 reads still supported (v3/v4 via `--migrate-wal`). |
| 7       | 12 bytes    | StateChange payload gains `change_epoch_secs` (u64), so a delayed job replays with its remaining delay. |
| 8       | 12 bytes    | Tombstone (0x03) and IdMark (0x04) records. A cooldown no longer depends on its job's FullJob record surviving GC, and job ids never go backwards. Deletes write `expiry_epoch_secs = 0`. Startup on an older WAL needs `--migrate-wal`; an older tuber can't read v8 segments. |
| 9       | 12 bytes    | ToastMark (0x05) records the TOAST recovery point, so startup tells a torn TOAST tail from corruption. FullJob body kind 0x02 carries the TOAST body's CRC32. ScheduleSet (0x06) and ScheduleFired (0x07) hold the recurring schedules, which were two files beside the WAL. Startup on an older WAL needs `--migrate-wal`. An older tuber sets a v9 newest segment aside as `.corrupt` and starts without it, and refuses an older one. The header's third word, `flags`, was still written as 0 and ignored on read. It later became the replication generation with no version change (see File Header). |
| 10      | 12 bytes    | FullJob and StateChange can end in extension fields, which a reader that doesn't know them skips. Setting (0x08) records keep a `con:` key's limit, a `rate:` key's interval and a tube's pause over a restart. Startup on an older WAL needs `--migrate-wal`. 0.21.0 to 0.23.0 refuse a v10 segment; older tubers take it for damage (below). |
| 11      | 12 bytes    | Integers and lengths are varints, and a FullJob leaves out what's 0 or missing, for records about 40% smaller, or more where names and keys are short (see v11: varints). StateChange loses `expiry_epoch_secs`, and its delay becomes an extension field. Read from 0.36.0, which still writes v10 (v11 with `--wal-format 11`); 0.24.0 to 0.35.0 refuse a v11 segment. |

## Compatibility

What each release writes and reads, and what it does with a directory that
a newer release has written to. Every one needs `--migrate-wal` to start on
a WAL older than it writes.

| Release     | Writes WAL | Reads WAL | TOAST  | On a newer WAL                     |
|-------------|------------|-----------|--------|------------------------------------|
| 0.6         | v5         | v3–v5     | v1     | Skips the newer segments with a warning |
| 0.7–0.9     | v6         | v3–v6     | v1     | The same                           |
| 0.10–0.15   | v7         | v3–v7     | v1     | Sets each newer segment aside as `.corrupt` and starts without it |
| 0.16        | v8         | v3–v8     | v1, v2 | Sets a newer newest segment aside and starts without it; an older one stops startup as damage |
| 0.17–0.20   | v9         | v3–v9     | v1, v2 | The same as 0.16                   |
| 0.21–0.23   | v9         | v3–v9     | v1, v2 | Refuses to start, naming both versions, and changes nothing |
| 0.24–0.35   | v10        | v3–v10    | v1, v2 | The same as 0.21                   |
| 0.36        | v10        | v3–v11    | v1, v2 | The same as 0.21                   |

0.16 and later write TOAST v2, and earlier ones v1. 0.15 refuses to start
once a v2 TOAST segment exists.

0.36 reads v11 before any release writes it by default, so the one that
does can be rolled back to it without flags: it starts on the v11 segments
and writes v10 after them. 0.36 writes v11 only with `--wal-format 11`.

0.37 and earlier take the zeros a killed strict-mode server leaves for a torn
record: they start with every job, but log an ERROR and keep a `.corrupt`
copy. After a clean stop there are none. 0.39 and earlier cut TOAST's off
with a WARN, as a torn tail.

---

# Part 2 — TOAST format

The TOAST ("The Oversized-Attribute Storage Technique") store holds raw
job body bytes, addressed by monotonically-increasing `BodyId`. WAL
records reference body ids; the in-memory `BodyId → BodyLocation` index
maps each id to a `(segment_seq, offset, len)` triple. The index is
**not** persisted — it's rebuilt on startup by scanning the file header
and per-body record headers in each segment file (body bytes themselves
are skipped during scan, so recovery cost is bounded by job count, not
body volume).

## Files

```
toast/
  body.000000     # oldest TOAST segment
  body.000001
  body.000002     # current writable segment
```

Files are named `body.NNNNNN` (zero-padded sequence number). New segments
are created when the current one would exceed the segment size limit
(default 64 MiB). Segments are sealed and `fsync`'d before rotation; a
freshly-created segment is also `fsync`'d after writing its file header.

## File Header

```
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
| 'T'  'B'  'O'  'D' | version  |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|         reserved (u64)         |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
```

| Offset | Size | Field    | Value                            |
|--------|------|----------|----------------------------------|
| 0      | 4    | magic    | `TBOD` (`0x54424F44`)            |
| 4      | 4    | version  | `2` (u32 LE); `1` is still read  |
| 8      | 8    | reserved | `0` — for future use             |

**Total: 16 bytes**

## Body Records

After the file header, each body is laid out as:

```
+------------------------------------+
| body_id (u64)                       |  8
+------------------------------------+
| len (u32)                           |  4
+------------------------------------+
| crc32 (u32)                         |  4
+------------------------------------+
| header_crc32 (u32)                  |  4
+------------------------------------+
| body bytes (len)                    |  N
+------------------------------------+
```

**Header total: 20 bytes** + `len` body bytes.

- `body_id` — the logical id stored in the WAL's FullJob record.
- `len` — body byte count (does not include the header).
- `crc32` — `crc32fast` over the body bytes only.
- `header_crc32` — `crc32fast` over the 16 header bytes before it
  (`body_id`, `len`, `crc32`). Version 1 segments have zero here and are
  read without the check.

The body CRC is verified on every read. Compaction also re-verifies it
when copying bodies to a new segment, so silent disk corruption surfaces
loudly rather than silently propagating. The header CRC is verified by
the startup scan, so a damaged id or length is caught there instead of
being misread (see Crash Safety).

## Zeros ahead of the bodies

With `--sync-interval 0`, the newest segment is filled with zeros ahead of its
bodies, 1 MiB at a time and up to the segment's size, for the reason the WAL is
([Zeros ahead of the records](#zeros-ahead-of-the-records)). A header of zeros
fails its `header_crc32`, so they can't be read as bodies.

- **An fsync writes them, for the fsyncs after it**, when the bodies have used
  up the last ones. It has a file that has grown to sync anyway. So a segment
  has none until its first fsync, by when its header is durable.
- **Not if it has more than 128 KiB of bodies to sync.** What goes over zeros
  is written twice, and past about that size it's no faster than growing the
  file. That covers large bodies, large batches, and compaction's copies.
- **Only the newest segment can end in them, and only until a clean stop.** A
  rotation and a clean stop cut the segment to its bodies and fsync it, before
  the next segment is created.
- **If they can't be written** (a full disk), what was is cut off again, and
  the segment grows with its bodies.
- **A standby is never sent them**, as a manifest's lengths count bodies.

## In-RAM Index

The store maintains:

```rust
HashMap<BodyId, BodyLocation { seq, offset, len }>
```

- `seq` — the segment sequence number where the body lives.
- `offset` — byte offset of the **body data** within the file (i.e. the
  body header sits at `offset - 20`).
- `len` — body byte count (mirrors the header field for fast budget
  accounting).

The index is reconstructed on startup by `BodyStore::open`: each segment
is opened, its file header is validated, and its body record headers are
walked sequentially. Body bytes are skipped during scan; only header
bytes are read, except past the recovery point (see Crash Safety).

## Compaction

A background tokio task scans every 5 seconds for sealed segments whose
**live ratio** (`live_bytes / total_bytes`, where `live_bytes` excludes
deleted bodies) has dropped below `0.5`. The most-wasted qualifying
segment is compacted: its surviving bodies are migrated into the current
write segment (with a stale-entry guard so concurrent deletes can't
resurrect a body), then the old segment file is unlinked.

Outstanding `Arc<File>` handles held by in-flight readers keep the file
descriptor valid through the unlink (POSIX semantics) — that's what makes
unlink-during-read safe.

Compaction works precisely *because* the WAL references logical
`BodyId`s, not physical locations: the index update is the only
synchronisation point.

## Crash Safety

- **TOAST-then-WAL fsync ordering** (see overview) — no sync makes a WAL
  record durable before the body it references. A crash leaves orphan
  bodies.
- **Records ahead of their bodies** — the WAL's buffer reaches the file
  between syncs (the tick flushes it, a full one writes through), so a
  crash can keep records whose bodies TOAST hadn't fsynced. A sync
  fsyncs TOAST and then writes a ToastMark, whenever TOAST moved or a
  `FullJob` with a TOAST body was written since the last mark (a
  compaction rewrite names a body already durable, and needs one too:
  without it, a rewrite a sync covered looked unsynced, and once its job
  was deleted and its body compacted away, a start cut the synced records
  after it). So those are past the newest segment's last mark. Replay cuts the segment at the first `FullJob`
  there whose body is missing (`Wal::job_without_its_body`), dropping it
  and what follows, as with a torn tail: none of it was synced. Unreadable
  records past it are kept as `.corrupt` first. A missing body before the
  last mark was durable once, and its job is reaped as lost data.
- **Torn tail recovery** — a crash can only cut short what was written
  after the last completed fsync. Rotation fsyncs a segment before
  creating the next, and fsyncs the new segment's file header, so that
  is in the newest segment, and from the WAL's TOAST recovery point on
  (its latest ToastMark; all of the newest segment without one, as
  before WAL v9, and none of it when the mark names a later segment,
  since deleted). There, `BodyStore::open` stops at the first partial
  record, failed header CRC or length running past the end of the file,
  and truncates the segment at it. The next write resumes at that point.

  It reads each body there too, and checks its CRC. Where bodies went over
  zeros, the disk can have written a body's header and not all of the
  body, or a later body and not an earlier one. The segment is cut at the
  first that fails. A WAL from before v9 can't say where the recovery
  point is, so with one no body is checked. A v9 WAL with no mark says
  that nothing in TOAST was ever synced, and all of the segment is.

  A body the disk gives a read error for isn't one a crash cut short, so
  nothing is cut: it's logged as an ERROR and kept, and so are the ones
  after it, which compaction may have left the only copies of. A reserve
  that can't read it buries its job as `unreadable-body`. A header that
  can't be read stops the start, naming the file and offset, as there's no
  telling where the next body is.

  If nothing but zeros is left there, that's space a strict-mode server
  hadn't used. It's cut off with an INFO, and `tuber check` doesn't list
  it. If it can't be, the start fails, since zeros in an older segment
  are damage.

  The newest segment is not just recent writes: compaction appends the
  live bodies of older segments to it, then unlinks them. Without the
  recovery point a bad header in the middle of it was taken for a torn
  tail, and every body after it was truncated away, durable or not.
- **Damage** — the same findings before the recovery point in the
  newest segment, anywhere in an older segment, or a segment with a bad
  file header, mean bodies that were durable are gone, and the server
  refuses to start, leaving the files alone. So does a newest segment
  that ends before the recovery point; with `--wal-skip-corrupt` it
  starts without the bodies that were past its end. With `--wal-skip-corrupt`
  it starts with the bodies before the damage and keeps a copy of the
  segment as `<segment>.corrupt` (or moves it there when its file header
  is bad), or `<segment>.corrupt.1` and so on if an earlier copy has that.
  The segment is then truncated at the damage, so a later
  start doesn't need the flag again. If the copy can't be written, the
  server refuses to start and leaves the segment whole, since the bodies
  past the damage may still be recoverable from it. Jobs whose
  bodies are lost are reaped as missing-body jobs (below).
- **Version 1 segments** — read without the header check. A version 1
  newest segment is not appended to; the first write starts a version 2
  segment.
- **Orphan reclamation** — bodies whose owning jobs were deleted before
  the runtime `BodyStore::delete` could run are detected during WAL
  replay and dropped via `BodyStore::delete_many`.
- **Compaction restart** — if a crash happens between writing the
  migrated body and unlinking the old segment, the same `BodyId` exists
  in two segments. On restart the header scan iterates segments in seq
  order; the new (later) location wins via `index.insert`. Subsequent
  compaction reclaims the duplicate.
- **Missing-body reaping** — TOAST-then-WAL ordering rules out the
  WAL→missing-body direction *for clean crashes*, but disk corruption,
  manual file removal, and the corruption-drop path in `compact_segment`
  can all leave WAL FullJob records pointing at body ids that no longer
  exist in the index, or (v9) at a record whose CRC isn't the one the
  FullJob carries. On startup, every such job is reaped (logged with
  `body_id` / `tube` / `state`, deleted from the live set, and journalled
  as a state-change-delete so the warning doesn't re-fire). The reaped
  count is surfaced as `recovered-missing-bodies` in `stats`. A
  missing-body job that survived to runtime would `INTERNAL_ERROR` every
  reserve attempt against it — startup reaping prevents that poison-pill
  state.

  **Operational note:** `rm -rf <wal-dir>/toast/` (or any other
  catastrophic loss of TOAST while the WAL survives) reaps **every**
  job — there's nothing to serve their bodies from. This is honest:
  the bodies are gone, so the jobs are. Move the WAL aside too if you
  want a clean restart with no recovery noise.
- **Stranded-body reclamation** — symmetric to missing-body reaping.
  On startup, the reclamation walks the TOAST index and drops any
  `BodyId` that no live job points at. Counted as
  `reclaimed-stranded-bodies`.

  It then compacts the affected segments so the bytes physically leave
  disk, but only those that have gone sparse (live ratio below
  `COMPACTION_LIVE_RATIO_THRESHOLD`, the same bar
  `compaction_candidate` applies on the background tick). Compaction
  copies every *live* body out before unlinking, so rewriting a
  mostly-live segment to reclaim a sliver is the wrong trade — and
  startup, before the listener is up, is the worst moment to make it.
  A qualifying segment that is still the current write target gets a
  forced rotation first, since neither this pass nor the background
  tick can compact the segment being appended to; the rotation costs
  one 16-byte file header, and is skipped when the segment doesn't
  qualify so a restart loop can't mint a segment per boot.

  The orphan pass (`reclaimed-orphan-bodies`) hands its segments to
  this step via `delete_many_tracking_segments`. Its ids are already
  out of the index by then, so the scan above cannot rediscover their
  segments — without the hand-off those bytes would wait for the
  segment to seal on its own. One compaction step covers both passes;
  the counters stay separate.
  The orphan pass counts the bodies it finds in the index, not the
  deletes the WAL names: a WAL segment is kept while any job in it is
  live, so many of the deletes it names are of bodies compaction has
  already removed. The space compaction frees is logged on a line of
  its own, since it covers both passes.

  **This is normally routine, not a failure signal.** TOAST has no
  on-disk deletion tombstone: `BodyStore::delete` drops the index
  entry and decrements the segment's live-bytes counter, but the
  bytes stay in the segment until compaction rewrites it. Because
  `BodyStore::open` rebuilds the index by *scanning* the segment
  files, every deleted-but-uncompacted body reappears as live on the
  next start. Ones the retained WAL still names are re-killed by the
  orphan pass (`reclaimed-orphan-bodies`); ones whose WAL segment has
  already been reclaimed have no reference left anywhere and land
  here. So the count tracks delete volume since the last compaction
  of the affected segments.

  It gets large when a segment never rotates: `compaction_candidate`
  skips the current write segment, so a store that has only ever
  filled one segment (default 64 MiB) accumulates every dead body
  until either the segment fills or a restart triggers this pass —
  which force-rotates and compacts, so the reclaim usually frees most
  of the store's disk in one go.

  A nonzero count also repeats across restarts when the garbage sits
  in a segment above the compaction threshold: the bodies leave the
  index each time but the bytes stay, so the next scan re-finds them.
  That's working as intended — the segment isn't worth rewriting yet —
  but it means a *stable* count is not by itself evidence of a leak.

  The genuine leak lands here too: `cmd_put` writes TOAST first, then
  WAL, so a WAL write that fails after `write_body` succeeded leaves
  a body with no reference. On disk it is indistinguishable from
  delete garbage — see the alerting note in the matrix below.

### TOAST/WAL write-failure matrix for one put

`cmd_put` writes TOAST first (it needs the `BodyId` to build the WAL
record), then WAL. The fsync ordering at sync time is the same: TOAST
fsync runs before WAL fsync. Each cell shows what's left on disk and
which startup path cleans it up.

|   | TOAST ✓ | TOAST ✗ |
|---|---------|---------|
| **WAL ✓** | Happy path. Body durable, WAL durable. Client acked (immediately in relaxed mode, after sync in strict). | *Unreachable* — WAL is only attempted after `write_body` succeeds. |
| **WAL ✗** | The leak. Body in TOAST, no WAL reference. The server exits (status 74). On restart: stranded-body reclamation drops the index entry and force-compacts the segment. Counted as `reclaimed-stranded-bodies` — but so is ordinary delete garbage, so `rate>0` is *not* an alertable signal on its own (see above). The one signal that discriminates is the WAL write error itself: the leak always logs one and exits, and delete garbage never does. Alert on that, or on the restart. A count that grows restart over restart is corroborating, not diagnostic — threshold-gated compaction can carry the same garbage across several boots. | *Unreachable* — `write_body` errored first; cmd_put returned `INTERNAL_ERROR` and never touched WAL. Equivalent to TOAST ✗ alone. No state, no leak. |

The complementary direction — WAL has a FullJob but TOAST is missing
the body (segment header bit-rot, manual `rm`, the corruption-drop
path in `compact_segment`) — is handled by the missing-body reaping
described above. Counted as `recovered-missing-bodies`.

The two paths are independent. A single restart can produce nonzero
counts on both if multiple distinct failures happened.

A TOAST write that fails partway (a full disk) can leave part of its
record past the segment's end, where the next write starts. It's cut off
at once, and rotation cuts a segment to its end before sealing it, so a
start never finds part of a record in a sealed segment, which it would
refuse as damage.

A rotation that fails seals the old segment all the same, once it's
fsynced, and takes the new segment's number only when that segment is
made. So a failed one leaves at most the new file, the newest, which the
next rotation makes again and a start repairs, and nothing is written on
in a segment older than the newest that a start would hold to its fsync.

An fsync that fails stops TOAST until a restart, as a WAL I/O error drops
the WAL: Linux can drop the pages it couldn't write and report the next
fsync of the file done, so no later one is trusted. Every write, fsync and
compaction is refused (`BodyStore::has_failed`), so compaction never
removes a segment whose bodies it moved into copies a failed fsync covered,
and the WAL's next sync fails, an idle WAL's too
(`Wal::note_toast_progress`), which drops the WAL. Compaction fsyncs before
it removes a segment even when it moved nothing on this pass.

## TOAST Version History

| Version | Changes |
|---------|---------|
| 1       | Initial format: 16-byte file header + 20-byte body record headers + raw bytes. CRC32 over body bytes only. |
| 2       | The body header's last 4 bytes, reserved in v1, hold `header_crc32` over the 16 bytes before them, checked by the startup scan. v1 segments are still read. An older tuber refuses to start on a v2 segment (`TOAST bad version: 2`). |
