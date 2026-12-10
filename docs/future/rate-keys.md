# `rate:` keys

> **Status: planned for WAL v10 (#13) (2026-12-10).** The same release, so
> that the interval never reaches the disk among `con:`'s settings, which it
> moves out of: `con-set` got it in 0.22.0, and it isn't on disk until v10.

```
put ... con:order-9 rate:shopify

rate-set shopify interval=500
```

- **`con:`** is how many run at once.
- **`rate:`** is how often they start.

## Why

Since 0.22.0 `con:` has done both, and a job has one `con:` key, so it can't
have a lock of its own and a shared pace. Say two kinds of job each work on
an order, and both call Shopify. They want both:

- `con:order-9`, so the two never run on one order at once;
- `shopify`, which paces every job that calls Shopify.

A job that picks the lock can't be paced by tuber, so its app has to: a worker
sleeps until its turn, holding a job it was given too early.

## The option

- `rate:<key>` on `put`, `put-batch` and `schedule-put`, one per job. Keys
  are global, as `con:` keys are, and separate from them: `con:x` and
  `rate:x` have nothing to do with each other.
- **No number on the job.** `rate:shopify:500` is `BAD_FORMAT`. Jobs that
  declare a number can disagree, which is why `con:`'s `:N` is deprecated.
  The job says which rate limit applies, and the server what it is.
- **No setting, no limit.** A `con:` key starts at one at a time; a `rate:`
  key holds nothing back until `rate-set` gives it an interval. So jobs can
  carry one from day one and be throttled later, those already queued too.
- A job can be reserved when its `con:` key is under its limit and its
  `rate:` key is past its interval. Reserving it takes the slot and starts
  the interval in one step, and a job that's waiting holds neither, so two
  jobs can't deadlock. Needing both at once can mean a long wait.

An older tuber refuses a put with a tag it doesn't know (`BAD_FORMAT`), so a
client has to know the server has `rate:` before it sends one.

## Commands

As `con-set`, `stats-con` and `list-cons`:

- `rate-set <key> [interval=<ms>|-] [if-interval=<ms>|-]`, replying
  `RATE_SET interval=<ms>` or `RATE_CHANGED interval=<ms>`.
- `stats-rate <key>`.
- `list-rates`, the keys with settings.

`rate-set` works before any job uses the key, as `con-set` does. A mistyped
key is therefore set without complaint. That's accepted: it can't be told
from a key about to be used, and `list-rates` shows it.

`con-set`'s `interval=` and `if-interval=` go once these exist, by 1.0 at the
latest, with `concurrency-interval` and `tuber_con_interval_seconds`. Clients
that set an interval today would move over.

## The ready queue

`ReadyQueue` (`src/tube.rs`) groups jobs by `con:` key, so a reserve steps
past a blocked key's whole backlog in one move. With two keys, group by
`rate:` first and by `con:` within that: each `rate:` key's jobs are a
`ReadyQueue` as it is now, and jobs with no `rate:` key are one more, which
is never blocked.

- **A blocked `rate:` key** is passed in one move, whatever `con:` keys its
  jobs have.
- **A free one** is searched as now: one move per blocked `con:` key.
- Groups are tried best job first, stopping when the next group's best is
  behind the best job found.

So a reserve passes at most one entry per blocked `rate:` key, and one per
blocked `con:` key in each group that isn't. It never goes job by job.

**Not the other way round, and not by the pair.** There may be a `con:` key
per order. Either way a blocked `shopify` would be met once per order, and a
key with an interval is blocked most of the time.

## Reporting

- `stats-job` and `reserve-meta`: `rate-key` and `rate-interval`, sent by
  `reserve-meta` only when the job has the tag.
- `/metrics`: for each key with settings, as `con:` keys have.

## Storage

- **WAL:** one more optional field, in v10's `FullJob` extension block.
- **Settings:** one record per key, as v10 plans for `con:` keys, with the
  interval in this one and not in that.
- **Schedules** store their tags as text, through `JobExt`'s `Display`.
- **Replication** ships WAL records, so it follows the WAL.

## Decided

- **No pause.** `pause-tube` stops a tube, and `con-set limit=0` a `con:` key.
  An interval of a day, the longest, comes close for a `rate:` key.
- **`interval=0` is refused.** As a rate it would be a pause, and as a gap
  between starts it's no limit, so it's too easy to get the opposite of what
  was meant. `-` clears the interval.
- **`:N` goes from `con:` at 1.0**, as planned, once v10 keeps `con-set`'s
  limits over a restart. A limit protects something shared, so batches can
  share a key, `con:import`, with its limit set once.

## Considered instead

- **Several `con:` keys on one job**, `con:order-9 con:shopify`. Every
  client and every reply has to deal in lists. The ready queue is also harder: grouping by the set of keys is the pair, above, and filing
  each job under one of its keys means choosing which, then checking the
  others job by job.
- **One `tag:` in place of `con:` and `grp:`**, several to a job, with
  settings on the server: `tag-set shopify limit=3 interval=500`. A name
  that does several jobs is harder to reason about than options that each do
  one, and what it saves is a little typing:
  - `aft:shopify` would wait until no job anywhere uses Shopify, which may
    be never.
  - `con:order-9 aft:order-9` is allowed today, since keys and groups are
    separate names. As one tag, the job would wait for itself.
  - `grp:import` and `con:import` would become one name.
- **Dependencies set on the server**, an `aft-tag-set`. Losing a limit in a
  restart makes jobs run too fast; losing a dependency runs them in the wrong
  order.
