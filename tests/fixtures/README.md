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
