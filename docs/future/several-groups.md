# Several `grp:` groups on one job

> **Status: shelved (2026-12-10).** It fixes an ordering bug that needs
> `idp:`, `grp:` and `aft:` together on overlapping batches, and nobody is
> known to hit it. `docs/protocol.md` warns of it. WAL v10 (#13) leaves room
> to add this later ("Room in the WAL", below).

## The bug

A duplicate `idp:` put adds no job. It gets the first job's id and state, and
everything else it carried is dropped but a more urgent priority
(`ServerState::idempotent_retry`). That loses its group:

```
put ... idp:cover-9 grp:batch-1     INSERTED 50
put ... idp:cover-9 grp:batch-2     INSERTED 50 READY   (grp:batch-2 is dropped)
put ... aft:batch-2                 doesn't wait for job 50
```

There is one job, in batch-1 only. Batch 2 asked for cover-9 and was told
it's queued, but its `aft:` job can run before cover-9 is done. A job with
one group can't be in both.

## The fix

- A put accepts several `grp:` tags. The job counts as pending, and as buried
  while it is, in each of its groups.
- **A duplicate put adds its groups to the job it matched.** Only groups: its
  `con:` key and `aft:` are dropped, as now. The first put decides how the job
  runs, and the job may already be running.
  - Ready, delayed or reserved: the job joins.
  - Buried: it joins, and the group waits for it to be kicked and finished,
    or deleted, as for any buried member.
  - Deleted, in cooldown: nothing to join. The work is done.
- **Joining gets the cycle check** for each group, which a duplicate skips
  today. The job's own `aft:` group counts only while it may still hold it.
- **Cap the groups per job**, at 16, say. Nothing leaves a group until it's
  deleted, so a buried job that a nightly batch keeps asking for would gain
  one a night for ever. A put that would pass the cap is refused: dropping the
  group without a word is the bug above again. A duplicate that adds no new
  group is never refused, so plain retries aren't affected.

`idp:` and `aft:` stay at one per job.

## Reporting and storage

- `stats-job` and `reserve-meta` keep `group`, for the first, and add
  `groups: "batch-1,batch-2"`. Group names have no comma, and the field no
  space, which `reserve-meta` promises.
- **A group added by a duplicate put** has to be journalled too, or a restart
  forgets it: a record of its own, or the job's `FullJob` written again. Not
  worked out yet.

## Room in the WAL

Nothing needs reserving for this. #13 plans an extension block at the end of
`FullJob`, whose fields each have an id and a length, so that a later release
can add one with no version change. Extra groups would be one.

A tuber rolled back to from that release would skip the field, so it would
forget the extra groups. Before 1.0 that's accepted: the backup taken before
the upgrade is the way back.

## Before then: refuse a repeated tag

`parse_tag` (`src/protocol.rs`) keeps the last of a repeated `idp:`, `grp:`,
`aft:` or `con:` tag and drops the rest without a word. Refuse any repeat
with `BAD_FORMAT` now. Nothing tuber or the gem sends repeats one, so nothing
breaks, and a client that tries two learns at once that they aren't
supported. When this lands, only `grp:` is relaxed.
