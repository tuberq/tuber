#!/usr/bin/env bash
# The jobs a second in the README's Performance tables: tuber in each mode,
# and beanstalkd beside it. See README.md here.
#
# usage: run.sh [rounds]          (default 10, about 25 minutes with beanstalkd)
#
#   TUBER        the server to measure     (default: target/release/tuber)
#   BEANSTALKD   a beanstalkd to compare   (default: none, its cases are skipped)
#   SERVER_CPUS  cpus to pin the server to (default: 2-3, on Linux with 4 or more)
#   CLIENT_CPUS  cpus to pin the load to   (default: 0-1, the same)
#   BENCH_DIR    where the logs being measured go, on the disk to measure
#                                          (default: target/compare)
#   PORT                                   (default: 11540)
set -euo pipefail
cd "$(dirname "$0")/../.."

rounds=${1:-10}
tuber=${TUBER:-target/release/tuber}
beanstalkd=${BEANSTALKD:-}
port=${PORT:-11540}
dir=${BENCH_DIR:-target/compare}
mkdir -p "$dir"

[ -x "$tuber" ] || { echo "No $tuber: run 'cargo build --release', or set TUBER." >&2; exit 1; }
if [ -n "$beanstalkd" ] && [ ! -x "$beanstalkd" ]; then
  echo "BEANSTALKD=$beanstalkd isn't a program." >&2; exit 1
fi
if (exec 3<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null; then
  echo "Something is already listening on port $port: set PORT." >&2; exit 1
fi

# Apart from each other, so the load doesn't take the server's cpu.
server_pin=() client_pin=()
if command -v taskset >/dev/null && [ "$(nproc)" -ge 4 ]; then
  server_pin=(taskset -c "${SERVER_CPUS:-2-3}")
  client_pin=(taskset -c "${CLIENT_CPUS:-0-1}")
else
  echo "Not pinning to cpus: that needs taskset, and 4 cpus." >&2
fi
if [ "$(df -T "$dir" 2>/dev/null | awk 'NR==2{print $2}')" = tmpfs ]; then
  echo "$dir is in memory (tmpfs), so fsyncs cost nothing there: set BENCH_DIR." >&2; exit 1
fi

rustc --edition 2024 -O -o "$dir/load" benches/compare/load.rs
out=$dir/results-$(date +%Y%m%d-%H%M%S).csv
echo "round,server,setup,mode,conns,jobs,batch,jobs_sec" > "$out"

pid='' data=''
stop() {
  [ -z "$pid" ] || { kill -TERM "$pid" 2>/dev/null || true; wait "$pid" 2>/dev/null || true; }
  [ -z "$data" ] || rm -rf "$data"
  pid='' data=''
}
trap stop EXIT
trap 'exit 130' INT TERM

start() { # server setup
  local args
  data=$(mktemp -d "$dir/data.XXXXXX")
  mkdir "$data/log"
  case "$1:$2" in
    # Both sync every 100 ms with a log, and before each reply when strict.
    tuber:wal)         args=("$tuber" server -b "$data/log" -s 20g --max-jobs-size 0) ;;
    tuber:strict)      args=("$tuber" server -b "$data/log" -s 20g --max-jobs-size 0 -i 0) ;;
    tuber:mem)         args=("$tuber" server --max-jobs-size 0) ;;
    beanstalkd:wal)    args=("$beanstalkd" -b "$data/log" -f 100) ;;
    beanstalkd:strict) args=("$beanstalkd" -b "$data/log" -f 0) ;;
    beanstalkd:mem)    args=("$beanstalkd") ;;
  esac
  ${server_pin[@]+"${server_pin[@]}"} "${args[@]}" -l 127.0.0.1 -p "$port" >"$data/out" 2>&1 &
  pid=$!
  for _ in $(seq 200); do
    (exec 3<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null && return
    sleep 0.05
  done
  echo "$1 didn't start:" >&2; cat "$data/out" >&2; exit 1
}

# server setup mode conns jobs batch
servers=(tuber)
[ -z "$beanstalkd" ] || servers+=(beanstalkd)
cases=()
for s in "${servers[@]}"; do
  for setup in wal mem; do
    cases+=("$s $setup put 1 60000 1" "$s $setup put 4 200000 1"
            "$s $setup reserve-delete 1 60000 1" "$s $setup reserve-delete 4 200000 1")
  done
  cases+=("$s strict put 1 12000 1" "$s strict put 8 16000 1")
done
cases+=("tuber strict put 64 64000 1")
[ -z "$beanstalkd" ] || cases+=("beanstalkd strict put 64 32000 1")
# beanstalkd has no batch commands.
cases+=("tuber wal put-batch 1 1000000 1000" "tuber wal put-batch 4 1000000 1000"
        "tuber wal reserve-batch 1 1000000 1000" "tuber wal reserve-batch 4 1000000 1000"
        "tuber strict put-batch 1 1000000 1000")

# A new server and an empty log for every case, and the cases in a new order
# each round, so a slow spell on the machine doesn't land on one of them.
for r in $(seq "$rounds"); do
  while read -r s setup mode conns jobs batch; do
    start "$s" "$setup"
    got=$(${client_pin[@]+"${client_pin[@]}"} "$dir/load" "127.0.0.1:$port" "$mode" "$conns" "$jobs" "$batch" 64)
    stop
    echo "$r,$s,$setup,$mode,$conns,$jobs,$batch,${got##*jobs_sec=}" >> "$out"
  done < <(printf '%s\n' "${cases[@]}" | sort -R)
  echo "round $r of $rounds done" >&2
done

echo "Jobs a second, medians of $rounds. Every run: $out"
tail -n +2 "$out" | sort -t, -k3,3r -k4,4 -k5,5n -k2,2r -k8,8n | awk -F, '
  function show() {
    if (n) printf "%-7s %-15s %3s conns  %-11s %9.0f   (%d to %d)\n",
      setup, mode, conns, server, (v[int((n+1)/2)] + v[int(n/2)+1]) / 2, v[1], v[n]
  }
  { k = $3 FS $4 FS $5 FS $2 }
  k != last { show(); n = 0; last = k; setup = $3; mode = $4; conns = $5; server = $2 }
  { v[++n] = $8 }
  END { show() }'
