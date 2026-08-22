#!/usr/bin/env bash
#
# Load-test sweeps for MemCask. Writes a CSV of every run and a readable
# report to results/bench-<os>-<backend>.{csv,txt}.
#
#   scripts/bench.sh              all sweeps
#   scripts/bench.sh connections  just the connection-count sweep
#   scripts/bench.sh threads shards
#
# The load generator runs on this same machine and competes with the server
# for the same cores, over loopback. Every number this produces is therefore a
# single-box figure, not a network benchmark, and the split of cores between
# client and server is recorded with the results.

set -uo pipefail
REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO"

PORT="${PORT:-7940}"
REPLICA_PORT="${REPLICA_PORT:-7941}"
DURATION="${DURATION:-10}"
WARMUP="${WARMUP:-3}"
VALUE_SIZE="${VALUE_SIZE:-64}"
KEYSPACE="${KEYSPACE:-100000}"
SET_PERCENT="${SET_PERCENT:-10}"
MEMORY="${MEMORY:-512m}"

NCPU="$(getconf _NPROCESSORS_ONLN 2>/dev/null || echo 4)"
SERVER_THREADS="${SERVER_THREADS:-$(( NCPU / 2 > 0 ? NCPU / 2 : 1 ))}"
LOAD_THREADS="${LOAD_THREADS:-$(( NCPU - SERVER_THREADS > 0 ? NCPU - SERVER_THREADS : 1 ))}"
SHARDS="${SHARDS:-$(( SERVER_THREADS * 4 ))}"

OS="$(uname -s | tr '[:upper:]' '[:lower:]')"
case "$OS" in
  linux)  BACKEND=epoll ;;
  darwin) BACKEND=kqueue ;;
  *)      BACKEND=unknown ;;
esac

mkdir -p results
CSV="results/bench-${OS}-${BACKEND}.csv"
TXT="results/bench-${OS}-${BACKEND}.txt"

make -j"$NCPU" >/dev/null || exit 1
make bench -j"$NCPU" >/dev/null || exit 1

SERVER_PID=""
REPLICA_PID=""
cleanup() {
  [ -n "$REPLICA_PID" ] && kill "$REPLICA_PID" 2>/dev/null
  [ -n "$SERVER_PID" ] && kill "$SERVER_PID" 2>/dev/null
  return 0
}
trap cleanup EXIT

wait_port() {
  for _ in $(seq 1 100); do
    nc -z 127.0.0.1 "$1" 2>/dev/null && return 0
    sleep 0.1
  done
  return 1
}

start_server() {  # threads shards
  stop_server
  ./build/bin/memcask --port "$PORT" --threads "$1" --shards "$2" \
    --memory "$MEMORY" --backlog 4096 >/dev/null 2>&1 &
  SERVER_PID=$!
  wait_port "$PORT" || { echo "server failed to start" >&2; exit 1; }
}

stop_server() {
  if [ -n "$SERVER_PID" ]; then
    kill "$SERVER_PID" 2>/dev/null
    wait "$SERVER_PID" 2>/dev/null
    SERVER_PID=""
  fi
}

start_replica() {
  ./build/bin/memcask --port "$REPLICA_PORT" --threads 2 --shards "$SHARDS" \
    --memory 0 --replicaof "$PORT" >/dev/null 2>&1 &
  REPLICA_PID=$!
  wait_port "$REPLICA_PORT" || { echo "replica failed to start" >&2; exit 1; }
  # Let the snapshot finish so the measured window is steady-state tailing.
  sleep 2
}

stop_replica() {
  if [ -n "$REPLICA_PID" ]; then
    kill "$REPLICA_PID" 2>/dev/null
    wait "$REPLICA_PID" 2>/dev/null
    REPLICA_PID=""
  fi
}

# label connections load_threads depth [set_percent]
run_case() {
  local label="$1" conns="$2" lthreads="$3" depth="$4"
  local setpct="${5:-$SET_PERCENT}"
  local row
  row="$(./build/bin/loadgen --port "$PORT" --connections "$conns" \
      --threads "$lthreads" --depth "$depth" --duration "$DURATION" \
      --warmup "$WARMUP" --value-size "$VALUE_SIZE" --keyspace "$KEYSPACE" \
      --set-percent "$setpct" --csv --label "$label")"
  local status=$?
  if [ -z "$row" ]; then
    echo "$label,$conns,$lthreads,$depth,,,,,FAILED,,,,,," >> "$CSV"
    echo "  $label conns=$conns FAILED" >&2
    return 1
  fi
  echo "$row" >> "$CSV"
  printf '  %-28s %s\n' "$label conns=$conns" \
    "$(echo "$row" | awk -F, '{printf "%9.0f ops/s  p50 %7.1fus  p99 %8.1fus  err %s drop %s", $9, $10, $11, $14, $15}')"
  return $status
}

sweep_connections() {
  echo "== connection sweep (server threads=$SERVER_THREADS shards=$SHARDS)" | tee -a "$TXT"
  start_server "$SERVER_THREADS" "$SHARDS"
  for c in 1 2 4 8 16 32 64 128 256 512 1024 2048 4096 8192 10000; do
    local lt="$LOAD_THREADS"
    [ "$c" -lt "$lt" ] && lt="$c"
    run_case "connections" "$c" "$lt" 1 | tee -a "$TXT"
  done
  stop_server
}

sweep_threads() {
  echo "== server thread sweep (connections=256 shards=$SHARDS)" | tee -a "$TXT"
  for t in 1 2 4 8; do
    start_server "$t" "$SHARDS"
    run_case "server_threads=$t" 256 "$LOAD_THREADS" 1 | tee -a "$TXT"
    stop_server
  done
}

sweep_shards() {
  echo "== shard sweep (connections=256 server threads=$SERVER_THREADS)" | tee -a "$TXT"
  for s in 1 2 4 8 16 32 64 128; do
    start_server "$SERVER_THREADS" "$s"
    run_case "shards=$s" 256 "$LOAD_THREADS" 1 | tee -a "$TXT"
    stop_server
  done
}

# At depth 1 the cost of one operation is dominated by the syscalls and
# wakeups around it, which hides whatever the shard lock is doing. Pipelining
# amortizes that overhead away, so this sweep is where lock striping either
# earns its keep or does not.
sweep_shards_pipelined() {
  echo "== shard sweep under pipelining (connections=64 depth=32 100% writes)" | tee -a "$TXT"
  for s in 1 2 4 8 16 32 64 128; do
    start_server "$SERVER_THREADS" "$s"
    run_case "pipelined_shards=$s" 64 "$LOAD_THREADS" 32 100 | tee -a "$TXT"
    stop_server
  done
}

sweep_write_mix() {
  echo "== write mix (connections=256 server threads=$SERVER_THREADS)" | tee -a "$TXT"
  start_server "$SERVER_THREADS" "$SHARDS"
  for w in 0 10 50 100; do
    run_case "set_percent=$w" 256 "$LOAD_THREADS" 1 "$w" | tee -a "$TXT"
  done
  stop_server
}

sweep_depth() {
  echo "== pipeline depth sweep (connections=64 server threads=$SERVER_THREADS)" | tee -a "$TXT"
  start_server "$SERVER_THREADS" "$SHARDS"
  for d in 1 4 16 64; do
    run_case "depth=$d" 64 "$LOAD_THREADS" "$d" | tee -a "$TXT"
  done
  stop_server
}

# Replication only records writes, so a read-heavy mix would say nothing
# about its cost. Both mixes are measured with and without a follower.
sweep_replication() {
  echo "== replication cost (connections=256 server threads=$SERVER_THREADS)" | tee -a "$TXT"
  start_server "$SERVER_THREADS" "$SHARDS"
  run_case "replicas=0_writes=10%" 256 "$LOAD_THREADS" 1 10 | tee -a "$TXT"
  run_case "replicas=0_writes=100%" 256 "$LOAD_THREADS" 1 100 | tee -a "$TXT"
  start_replica
  run_case "replicas=1_writes=10%" 256 "$LOAD_THREADS" 1 10 | tee -a "$TXT"
  run_case "replicas=1_writes=100%" 256 "$LOAD_THREADS" 1 100 | tee -a "$TXT"
  stop_replica
  stop_server
}

# ------------------------------------------------------------------- header

: > "$TXT"
{
  echo "date:          $(date -u '+%Y-%m-%dT%H:%M:%SZ')"
  echo "host:          $(uname -srm)"
  echo "compiler:      $(${CXX:-c++} --version | head -1)"
  echo "backend:       $BACKEND"
  echo "logical cpus:  $NCPU"
  echo "server:        --threads $SERVER_THREADS --shards $SHARDS --memory $MEMORY --backlog 4096"
  echo "load:          --threads $LOAD_THREADS --value-size $VALUE_SIZE --keyspace $KEYSPACE --set-percent $SET_PERCENT"
  echo "timing:        ${WARMUP}s warmup discarded, ${DURATION}s measured"
  echo "note:          the load generator runs on this same machine over loopback"
  echo "               and competes with the server for the same cores."
  echo
} > "$TXT"

echo "label,connections,load_threads,depth,value_size,set_percent,seconds,ops,ops_per_sec,p50_us,p99_us,p999_us,max_us,errors,dropped" > "$CSV"

sweeps=("$@")
if [ "${#sweeps[@]}" -eq 0 ] || [ "${sweeps[0]}" = "all" ]; then
  sweeps=(connections threads shards shards_pipelined write_mix depth replication)
fi

for sweep in "${sweeps[@]}"; do
  case "$sweep" in
    connections) sweep_connections ;;
    threads)     sweep_threads ;;
    shards)      sweep_shards ;;
    shards_pipelined) sweep_shards_pipelined ;;
    write_mix)   sweep_write_mix ;;
    depth)       sweep_depth ;;
    replication) sweep_replication ;;
    *) echo "unknown sweep: $sweep" >&2; exit 2 ;;
  esac
  echo | tee -a "$TXT"
done

echo "wrote $CSV and $TXT" >&2
