# tuber beside beanstalkd

`run.sh` measures the jobs a second in the [README's tables](../../README.md#performance):
tuber with its log on, in memory and in strict mode, and beanstalkd in the same
modes. It needs bash, awk and Rust.

```sh
cargo build --release

# beanstalkd's own build doesn't optimise, so ask it to
git clone --branch v1.13 --depth 1 https://github.com/beanstalkd/beanstalkd ../beanstalkd
make -C ../beanstalkd CFLAGS="-O2 -Wno-error=stringop-truncation"

BEANSTALKD=../beanstalkd/beanstalkd benches/compare/run.sh
```

It prints a median for each case with its slowest and fastest run, and keeps
every run in a CSV in `target/compare`. Ten rounds take about 25 minutes
on the README's VM, and longer on a Mac, whose fsync is slower.
`run.sh 1` is a quick look. Without `BEANSTALKD` it measures only tuber. The
other settings are at the top of the script.

## What it does

- Each run has a new server, an empty log and 64-byte bodies.
- The load is `load.rs`: a blocking thread for each connection, which waits for
  each reply before it sends the next command.
- The server is pinned to two cpus and the load to two others, on Linux with 4
  or more. tuber has its default one thread.
- The cases are in a new order each round, so a slow spell on the machine
  doesn't all land on one of them.
- "wal" syncs at most every 100 ms: tuber's default, and `-f 100` for
  beanstalkd. "strict" syncs before each reply: `--sync-interval 0` and `-f 0`.

## Reading it

- **Your numbers will differ from the README's.** The strict ones are mostly
  about the disk. Compare the servers with each other on one machine, in one
  run.
- **Use an idle machine.** In one round on a laptop in use, tuber's reserves and
  deletes ran at a quarter of the speed they did minutes later.
- **Use ten rounds to compare.** On the README's VM, 4 connections putting ran
  at about 62,000 a second in some runs and 80,000 in others, with nothing
  changed.
- **Put the logs on the disk you mean to measure**, with `BENCH_DIR`. An fsync
  in tmpfs costs nothing, so it refuses one.
- **On a Mac, don't compare the strict ones.** There tuber's fsync makes the
  drive write out its own cache, and beanstalkd's doesn't, so beanstalkd looks
  far faster and a power cut can lose what it answered. Nothing is pinned
  there either.

To compare two versions of tuber, see [Measuring](../../docs/performance.md#measuring).
