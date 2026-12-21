# WAL fixtures

WAL directories written by released tubers, for checking that a later one
still reads them (`tests/binlog.rs`). Don't regenerate one: that a release
wrote it is the point.

## wal-v9

Written by tuber 0.22.0 (WAL v9, TOAST v2) on 2026-12-10. One segment and
one TOAST segment, never restarted on, so the records are as first written:

| Job | Tube   | What                                                        |
|-----|--------|-------------------------------------------------------------|
| 1   | plain  | ready, a small inline body                                  |
| 2   | tagged | ready, `idp:order-1:600 grp:batch con:shopify:3`            |
| 3   | tagged | `aft:batch`, waiting for job 2                              |
| 4   | big    | ready, a 1000-byte body in TOAST                            |
| 5   | later  | put with a delay of 4,000,000,000 s                         |
| 6   | buried | buried second                                               |
| 7   | buried | buried first                                                |
| 8   | busy   | ready: released, buried, kicked and timed out once each     |
| 9   | gone   | deleted, leaving a cooldown on `idp:paid-9:4000000000`      |
| 10  | gone   | deleted, its 1000-byte body still in TOAST                  |
| 11  | gone   | deleted                                                     |
| 12  | parked | released with a delay of 4,000,000,000 s                    |
| 13  | cron   | put by the schedule `fired`                                 |
| 14  | second | ready                                                       |

Owner `app` has two schedules, both `catchup:0`, so a missed tick never
fires in a test: `fired`, which fired once at 2026-12-10T08:39Z and is next
due a year on, and `unfired`, for each 29 February.

## wal-v10

Written by tuber 0.35.0 (WAL v10, TOAST v2) on 2026-12-21, never restarted
on. Jobs 15 to 43514 were put and deleted to fill the first segment, so that
compaction rewrote jobs 1 to 14 into `binlog.000002` with every extension
field a `FullJob` has, and GC removed the first. The jobs from 43515 on, and
the changes after the rewrite, give a `StateChange` each of its extension
fields:

| Job   | Tube    | What                                                      |
|-------|---------|-----------------------------------------------------------|
| 1     | plain   | ready, a small inline body                                |
| 2     | tagged  | ready, `idp:order-1:600 grp:batch con:shopify:3 rate:api` |
| 3     | tagged  | `aft:batch`, waiting for job 2                            |
| 4     | big     | ready, a 1000-byte body in TOAST                          |
| 5     | later   | put with a delay of 4,000,000,000 s                       |
| 6     | buried  | buried with `reason=Net::ReadTimeout`                     |
| 7     | held    | ready, `idp:held-7:until-reserved`                        |
| 8     | lost    | ready, lost once: the connection that reserved it closed  |
| 9     | kicked  | ready: buried, kicked, then released                      |
| 10    | joined  | ready, `idp:joined-10`, in groups `first`, `second` (a duplicate put before the rewrite) and `third` (one after) |
| 11    | session | reserved in session `worker-1`, with a TTR of 4,000,000,000 s |
| 12    | gone    | deleted, leaving a cooldown on `idp:paid-12:4000000000`   |
| 13    | gone    | deleted, its 1000-byte body still in TOAST                |
| 14    | paused  | ready, in a tube paused for 4,000,000,000 s               |
| 43515 | buried  | buried with `reason=later`                                |
| 43516 | session | reserved in session `worker-2`, with a TTR of 4,000,000,000 s |
| 43517 | parked  | released with a delay of 4,000,000,000 s                  |

`con:shopify` has a limit of 2, set again to 4 after the rewrite, and
`rate:api` an interval of 1000 ms.
