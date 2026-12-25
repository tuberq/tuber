# Preallocated segments

> **Status: built.** The WAL's part (2026-12-23) is in 0.38.0, and TOAST's
> (2026-12-25) after 0.39.0. What was decided, and what changed in the
> building, is at the end.

With `--sync-interval 0`, fill the WAL segment with zeros a little ahead of
the records, and sync with `fdatasync`. A sync then costs about a third of
what it does now. No new WAL version.

## Why

Every sync today is of a file that has just grown, so the filesystem commits
its journal as well as writing the data. Overwriting blocks that are already
there needs only the data. beanstalkd and PostgreSQL both work this way.

On buildhost (4 vCPUs, ext4, Linux 6.1), the mean of a write and a sync:

| Bytes a sync | Growing the file (today) | `fallocate` | Zeros, 1 MiB at a time |
|---|---|---|---|
| 150 (one put) | 739 µs | 299 µs | 255 µs |
| 1,200 (8 puts) | 776 µs | 425 µs | 323 µs |
| 9,600 (64 puts) | 940 µs | 797 µs | 363 µs |
| 1 KB to TOAST, then 150 to the WAL | 1,706 µs | 804 µs | 577 µs |

These use `fdatasync`. By itself that gains little: 710 µs, against 812 for
`fsync`. Each column is noisy by 10 to 20%, and the order of them wasn't.

From that table I expected one producer to go from about 1,000 puts a second to
a bit over 2,000. [It did](#what-it-gained).

## What changes

**Only in strict mode.** At the default 100 ms there are 10 syncs a second,
however many puts, so there's little to save, and it writes every WAL byte
twice. The same disk, syncing every 100 ms what that many 150-byte puts
write:

| Puts a second | Syncing, in each second: today | With zeros | Written a second: today | With zeros |
|---|---|---|---|---|
| 100 | 18 ms | 15 ms | 0.01 MB | 0.02 MB |
| 5,000 | 22 ms | 16 ms | 0.7 MB | 1.4 MB |
| 50,000 | 42 ms | 50 ms | 7 MB | 14 MB |

So it's under 1% of the engine's time either way, and a loss for a busy
server. The times are from short runs, which filled 1 MiB more often than a
server putting 100 a second would: without the fills that row's second figure
is nearer 8 ms. They're a script's writes and not tuber's, which is enough to
settle it.

**Filling.** When a record would go past the zeros, write the next 1 MiB of
them first, at their own offset, up to the segment's size. The next sync covers
them. That's one longer sync in about 7,000 puts. Filling the whole 10 MiB at
once was no faster on average, its worst 1% took 3.6 ms rather than 0.5, and
each start would write 10 MiB. If the zeros can't be written (a full disk), the
segment grows as it does now, and nothing fails.

**Sealing.** A rotation, a clean stop and a promotion cut the segment to its
records and `fsync` it before anything else is written. So:

> Only the newest segment can end in zeros, and only after a crash or a kill.

**Starting.** Replay reaches a byte it can't read in the newest segment. If
everything from there on is zero, that's the end of the log: cut it there,
fsync, and log it at INFO, with no `.corrupt` copy. No record type is 0, so
zeros can't read as a record, and `docs/wal-format.md` will reserve it. If the
cut fails, the start does too, since the segment is about to stop being the
newest. Zeros at the end of an older segment stay damage.

**Tools.** `tuber wal dump` gets a third kind of ending (`Scanned::Unused`),
says how many bytes aren't used yet, and exits 0, as a running strict server's
newest segment will always look like that. `tuber check` runs the real start,
so it needs no change of its own.

**Counting.** `bytes_written` and `total_disk_bytes` stay the records' bytes,
as rotation and compaction go by them. The unused zeros, 1 MiB at most, are
added only in `stats`.

## Going back to 0.36

I added 1 MiB of zeros to segments by hand and started today's code on them.
Its replay is 0.36.0's.

| | Start | `tuber check` | `tuber wal dump` |
|---|---|---|---|
| After a clean stop | As now: there are no zeros | | |
| Zeros in the newest segment (a crash, then the downgrade) | Every job back. Logs an ERROR and keeps a `.corrupt` copy | 0, "what a crash leaves" | 1, damage |
| Zeros in an older segment | **Refuses** | 2 | 0 for the newest |

The last row is why sealing comes before the next segment is created, and why
a start that can't cut must stop. A new WAL version would make this worse:
0.36 would then refuse every one of these.

## The crash model

`crash_sim` takes each crash to leave a prefix of a file. With blocks written
in place, any of them can reach the disk and any not, so there can be a hole
with good records after it. The model gets this in place of the prefix, for a
file that already had the bytes:

- each 512-byte sector changed since the last fsync is, on its own, old or new;
- the images always include none, all, each cut the prefix model makes (with
  zeros after it), and one lost sector with the rest there, then random ones.

Past the durable end it stays a prefix, for zeros being added. The segment's
fill is a `WalConfig` size, so tests use a few KiB and cross the edge often.
Zeros are plain writes, so all this runs on macOS too, which `fallocate`
wouldn't.

New checks: no image has zeros at the end of an older segment, and
`tests/sigkill.rs` finds no `.corrupt` file after killing a strict server,
since a kill tears nothing.

A hole in strict mode is only ever in records nobody was answered for. Replay
will still call it damage, keep a copy and log an ERROR, as it does a torn
record now. I'd leave that.

## A standby

Nothing changes in `src/mirror.rs`, `src/standby.rs` or `ee/`. The manifest's
length is `WalFile::durable`, which counts records and not the file, and the
sender reads only that far, so a standby's copy never has the zeros. The one
care needed is at startup: `scan_dir` takes `durable` from the file's length,
so the cut has to correct it before the first manifest. A crash test checks
that after every start.

## TOAST

A body over 256 bytes costs a TOAST sync and a WAL sync, and both files grow.
Doing the WAL alone takes the pair from about 1,500 µs to 1,160, and both to
about 560. TOAST would work the same way: `rotate` already cuts a segment to
its bodies before sealing it, and the startup scan already cuts what's past the
recovery point. Zeros there would be cut without today's WARN.

I'd do it second, as its own PR, once the WAL's has been through a release.

## What it gained

tuber itself on buildhost, jobs a second with `--sync-interval 0`: 0.37.0, this
on top of it, and beanstalkd 1.13 with `-f 0`. Medians of five rounds, every
case shuffled in each, the server on two cores and the clients on the other two:

| | 0.37.0 | With zeros | beanstalkd |
|---|---|---|---|
| `put`, 1 producer | 1,097 | 2,342 | 1,920 |
| `put`, 2 producers | 1,227 | 2,714 | |
| `put`, 8 producers | 6,122 | 12,608 | 2,432 |
| `put`, 64 producers | 28,927 | 45,990 | |
| `put`, 1 producer, 1,000-byte bodies (TOAST) | 593 | 762 | |
| `put-batch` of 1,000, 1 producer | 338,111 | 484,502 | |
| `reserve` and `delete`, 1 worker | 529 | 1,129 | |

Bodies are 64 bytes where it doesn't say. In every row, the slowest round with
zeros beat the fastest without.

The fills don't show up as pauses. One producer's 40,000 puts of 250 bytes,
through about a dozen fills and a rotation, once each:

| | Half within | 99% | 99.9% | Slowest | Over 5 ms |
|---|---|---|---|---|---|
| 0.37.0 | 0.96 ms | 2.1 ms | 7.5 ms | 34 ms | 92 puts |
| With zeros | 0.44 ms | 0.8 ms | 4.0 ms | 16 ms | 29 puts |

The default 100 ms mode takes as many instructions a put as it did, to within
0.2%.

## What I'd not do

- **`fallocate`.** As good for one small put, and it writes nothing twice. But
  ext4 has to mark blocks as written the first time each is, so at 64 puts a
  sync it was hardly better than today.
- **Reuse old segments**, as PostgreSQL does, to save writing the zeros. The
  tail is then old records with good CRCs, so each record would need to say
  which segment it's from: a new WAL version.
- **A flag.** On btrfs and ZFS nothing is overwritten in place, so the zeros
  gain nothing and cost a second write of the WAL. PostgreSQL has a setting for
  that. I'd wait for someone to need it. I've measured only ext4. macOS gains
  nothing either, as each sync there flushes the whole drive.

## Size

`src/wal.rs` (`append`, `sync`, `rotate`, `flush_and_sync`, `promote`, replay's
unreadable-record arm), `src/wal/scan.rs`, `src/cmd_wal.rs`,
`src/crash_sim.rs`, the tests, and `docs/wal-format.md`.

## Decided (2026-12-23)

1. **One release**, reading and writing both, with a CHANGES note on the ERROR
   a downgrade after a crash logs. v11 went out read first, written later, but
   0.36 already starts on what this writes and loses nothing.
2. **Strict mode only.**
3. **The WAL first**, as the test of the idea. TOAST after, as its own PR.
4. **Without waiting for replication to finish.** This first said after it.
   The replication session then said the two hardly overlap: the sender reads
   each segment as far as the manifest says, and never the file's length.

## What changed in the building

- **`--max-storage-bytes` doesn't count the zeros.** It already keeps one
  segment's worth in reserve, and the zeros are within that segment. Counting
  them too would have refused puts 1 MiB sooner for nothing.
- **Replay cuts the zeros before it reads the segment**, not where it meets a
  record it can't read, so how it treats damage is untouched.
- **A segment gets its first zeros with its first record**, not when it's
  created: a crash could otherwise leave zeros where the header should be,
  which is a bad header.
- **Only a promotion or a clean stop has zeros to cut.** They never go past
  the segment's size, so size-based rotation has used them up.

## TOAST, as built

It works as the WAL's does, but for three things:

- **The startup scan had to check bodies.** The WAL's replay checks every
  record's CRC, so a hole stops it. TOAST's scan read only headers, and went by
  the file's length to tell that a body was cut short. With zeros ahead the
  length is there already, so a header could be whole and its body not, and a
  job whose put was never answered came back with a body that couldn't be read.
  The scan now checks bodies past the recovery point. With that check off, the
  crash tests fail.
- **The fsync writes the zeros, not the append.** By then it's known how much
  there is to sync. Bodies can be far bigger than WAL records, and each byte
  over zeros is written twice, so above 128 KiB a sync it goes without.
- **The zeros aren't within a reserve**, as the WAL's are, so the files can go
  1 MiB over `--max-storage-bytes`.

Jobs a second with `--sync-interval 0`: 0.39.0, 0.39.0 again (what differs
between those two is noise), and this. Medians of seven rounds, every case
shuffled in each, the server on two cores and the clients on the other two of a
4-vCPU cloud VM (ext4, Linux 6.18):

| | 0.39.0 | 0.39.0 again | With zeros in TOAST |
|---|---|---|---|
| `put`, 1 producer, 1,000-byte bodies | 3,664 | 3,453 | 5,049 |
| `put`, 1 producer, 16,000 bytes | 2,635 | 2,444 | 4,276 |
| `put`, 1 producer, 100,000 bytes | 1,592 | 1,629 | 1,682 |
| `put`, 1 producer, 500,000 bytes | 770 | 807 | 737 |
| `put`, 8 producers, 1,000 bytes | 15,195 | 13,000 | 24,060 |
| `put`, 64 producers, 1,000 bytes | 43,609 | 41,853 | 47,268 |
| `put-batch` of 1,000, 1 producer, 1,000 bytes | 160,645 | 167,086 | 159,803 |
| `put`, 1 producer, 64 bytes (no TOAST) | 9,189 | 10,108 | 9,371 |

This isn't buildhost, and its disk syncs several times faster (it's mounted
`nobarrier`), so compare the columns and not these with the table above. The
first, second and fifth rows are gains: the ranges hardly overlap, or don't. The
rest are within the noise.
