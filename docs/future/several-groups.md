# Several `grp:` groups on one job

> **Status: built, for the release after 0.32.0 (#68) (2026-12-16).** How to
> use it is in [protocol.md](../protocol.md#a-duplicates-group); this is why
> it's as it is. It was shelved on 2026-12-10 because nobody was known to hit
> the bug, and then one of our apps could.

## The bug

A duplicate `idp:` put adds no job. It gets the first job's id and state, and
its `grp:` was dropped:

```
put ... idp:cover-9 grp:batch-1     INSERTED 50
put ... idp:cover-9 grp:batch-2     INSERTED 50 READY   (grp:batch-2 is dropped)
put ... aft:batch-2                 doesn't wait for job 50
```

There was one job, in batch-1 only. Batch 2 asked for cover-9 and was told
it's queued, but its `aft:` job could run before cover-9 was done.

## Who hits it

Anything that rebuilds a whole from parts, where two wholes share a part. One
of our apps prices lists of books:

- A list's update finds some books' prices out of date. It puts a fetch for
  each, `idp:<book> grp:<list>`, then itself again, `aft:<list>`.
- A book can be on many lists. If list A had queued its fetch, list B's put was
  a duplicate, so B didn't wait for it. B's update could run early, find the
  price still out of date, and leave the list as it was until somebody next
  looked at it.

The fetch is one job, and both lists wait on it. `idp:` is right to keep it to
one, and `grp:` should be able to say the rest. This is from reading the app's
code; we haven't measured how often it happens.

Without `idp:`, `con:<book> grp:<list>` gets round it on an older tuber. Each
list gets a fetch of its own, they run one at a time, and the second finds the
work done, if the worker checks for that. It costs a job per list.

## The fix

**A duplicate put adds its group to the job it matched.** The job counts as
pending, and as buried while it is, in each of its groups. There's no new
syntax: a put still has at most one `grp:`.

Only the group is added. The duplicate's `con:`, `rate:` and `aft:` are dropped,
as now: the first put decides how the job runs, and it may already be running.

| The job is | A duplicate with a new group |
|---|---|
| ready, delayed or reserved | joins it |
| buried | kicks it, as any duplicate does (#62), and joins it |
| buried, with a body tuber can't read | joins it. The group waits until the job is deleted, or replaced (#66), and then the new job needs all the old one's groups |
| deleted, in cooldown | has nothing to join. The work is done |

- **A job already in the group** is left as it is, so a plain retry costs what
  it does now and is never refused.
- **Joining gets the cycle check,** which a duplicate used to skip. The job's
  own `aft:` group counts only while it may still hold it. So a duplicate that
  was accepted before can get `BAD_FORMAT CYCLE`.
- **A refused put changes nothing:** no join, no kick, no raised priority.
  Dropping only the group would be the bug again.

`put-batch` and a schedule's fires go through the same code, so they do it too.

### A limit

The first design stopped at 16 groups a job. That's too few here: a popular
book can be on more lists than that while the fetches are backed up, and the
17th list's put would be refused. The limit was for a buried job that a nightly
batch asks for again for ever, and since #62 asking kicks it.

A job that never finishes can still gain groups, so there's a limit, but a high
one: 1,000 (`MAX_JOB_GROUPS`). The names count towards `--max-jobs-size`, which
no other tag does. Past either, the put is refused with `OUT_OF_MEMORY`. A full
disk budget refuses it with `OUT_OF_STORAGE`, since it's a put that writes.

## Storage

The WAL stays v10. Each of these is an extension field
(`docs/wal-format.md`, "Extension fields"):

- **On a `StateChange`: the group joined.** A duplicate that raises the
  priority, or kicks a buried job, writes one of these already. The group goes
  in that same record, so a crash keeps all of the put or none. If neither
  happened, it's a record with the job's state as it is.
- **On a `FullJob`: the groups after the first,** for when compaction rewrites
  the job. One field for each, as a field holds at most 65,535 bytes and 1,000
  names can be 200,000.

An older v10 tuber skips both, so after a rollback the job is in its first
group only, which is the bug as it is now. No `--migrate-wal`.

## Cost

- **A put or delete with no `grp:`:** nothing to notice. The extra groups
  hang off `JobExt`, which a job without tags doesn't have. A tagged job is no
  bigger: making `after_group` a `Box<str>` made room, so `JobExt` is still 128
  bytes, one of the allocator's sizes.
- **A duplicate that joins a new group:** a WAL record of about 50 bytes and
  the name, where most duplicates write nothing. In strict mode it therefore
  waits for the batch's fsync, as a new job's put does.
- **Deleting, burying or kicking a job in several groups:** a hash lookup for
  each group, and the release of whatever each was holding.

Measured on an M1 Max against the version before, as the server's instructions
for each job, sent with `put-batch` over a Unix socket. The old version against
itself differs by up to 0.5%.

| Each job | in memory | with `-b` |
|---|---|---|
| put and deleted, no tags | 29,051 → 29,268 | 32,360 → 32,791 |
| put and deleted, `grp:` | 32,047 → 32,197 | 35,302 → 34,885 |
| duplicate, no `grp:` | 4,766 → 4,821 | 4,791 → 4,844 |
| duplicate, in the group already | 5,286 → 5,556 | 5,313 → 5,588 |
| duplicate, joining a new group | 5,740 → 8,902 | 5,827 → 10,576 |

`benches/throughput.rs` shows no difference past its noise: 20 runs of each,
shuffled, had medians within 4%, where the old version against itself was within 2%.

## Reporting

- `stats-job` keeps `group`, the first, and adds `groups: "batch-1,batch-2"`.
  A group's name can't have a comma.
- `reserve-meta`, `list-jobs` and `list-reserved` keep `group` and add only how
  many there are, `group-count`, when there's more than one: 1,000 names would
  put 200 kB on a `RESERVED` line. `stats-job` has it too, as every other field
  there is one of its.
- `stats-group` counts a job in each of its groups.

## Left out

**Several `grp:` tags on one put.** The first design had it, but a put that
knows all its groups at once isn't what anyone has needed. A second one stays
`BAD_FORMAT` (`protocol::once`), so it can be allowed later.
