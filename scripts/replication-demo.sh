#!/usr/bin/env bash
#
# End-to-end replication check against the real binary: starts a primary and
# a replica as separate processes, writes to the primary, and verifies the
# replica converges. Writes a transcript to results/replication-demo.txt.

set -uo pipefail
REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO"

PRIMARY_PORT="${PRIMARY_PORT:-7921}"
REPLICA_PORT="${REPLICA_PORT:-7922}"
KEYS="${KEYS:-5000}"

mkdir -p results
OS="$(uname -s | tr '[:upper:]' '[:lower:]')"
OUT="results/replication-demo-${OS}.txt"
make -j"$(getconf _NPROCESSORS_ONLN 2>/dev/null || echo 4)" >/dev/null || exit 1

# Sends inline commands on one connection and prints the replies. QUIT makes
# the server close, so netcat returns immediately instead of waiting.
talk() {
  local port="$1"; shift
  { printf '%s\r\n' "$@"; printf 'QUIT\r\n'; } | nc 127.0.0.1 "$port"
}

wait_port() {
  for _ in $(seq 1 100); do
    nc -z 127.0.0.1 "$1" 2>/dev/null && return 0
    sleep 0.1
  done
  return 1
}

./build/bin/memcask --port "$PRIMARY_PORT" --threads 4 --shards 16 \
  --memory 0 >/dev/null 2>&1 &
primary=$!
./build/bin/memcask --port "$REPLICA_PORT" --threads 2 --shards 16 \
  --memory 0 --replicaof "$PRIMARY_PORT" >/dev/null 2>&1 &
replica=$!
trap 'kill "$primary" "$replica" 2>/dev/null' EXIT

wait_port "$PRIMARY_PORT" || { echo "primary did not start" >&2; exit 1; }
wait_port "$REPLICA_PORT" || { echo "replica did not start" >&2; exit 1; }

# Write the dataset to the primary.
{
  for i in $(seq 1 "$KEYS"); do echo "SET repl:$i value-$i"; done
  echo "QUIT"
} | nc 127.0.0.1 "$PRIMARY_PORT" > /dev/null

# Poll the replica until its key count matches, so the transcript reports a
# real convergence time rather than a guessed sleep.
start=$(date +%s)
converged=no
for _ in $(seq 1 300); do
  n=$(talk "$REPLICA_PORT" "DBSIZE" | tr -d '\r' | grep '^:' | head -1)
  if [ "$n" = ":$KEYS" ]; then converged=yes; break; fi
  sleep 0.1
done
elapsed=$(( $(date +%s) - start ))

# Delete a key on the primary and confirm the delete reaches the replica.
talk "$PRIMARY_PORT" "DEL repl:1" > /dev/null
deleted=no
for _ in $(seq 1 100); do
  r=$(talk "$REPLICA_PORT" "GET repl:1" | tr -d '\r' | head -1)
  if [ "$r" = '$-1' ]; then deleted=yes; break; fi
  sleep 0.1
done

{
  echo "date:    $(date -u '+%Y-%m-%dT%H:%M:%SZ')"
  echo "host:    $(uname -srm)"
  echo "primary: memcask --port $PRIMARY_PORT --threads 4 --shards 16 --memory 0"
  echo "replica: memcask --port $REPLICA_PORT --threads 2 --shards 16 --memory 0 --replicaof $PRIMARY_PORT"
  echo
  echo "wrote $KEYS keys to the primary"
  echo "replica reached the same key count: $converged (within ${elapsed}s of polling)"
  echo "DEL on primary observed as a miss on replica: $deleted"
  echo
  echo "-- primary DBSIZE / GET repl:42 --"
  talk "$PRIMARY_PORT" "DBSIZE" "GET repl:42" | tr -d '\r' | grep -v '^+OK$'
  echo
  echo "-- replica DBSIZE / GET repl:42 --"
  talk "$REPLICA_PORT" "DBSIZE" "GET repl:42" | tr -d '\r' | grep -v '^+OK$'
  echo
  echo "-- primary REPLINFO --"
  talk "$PRIMARY_PORT" "REPLINFO" | tr -d '\r' | sed -n '/^replication:/,/^recording:/p'
  echo
  echo "-- replica INFO --"
  talk "$REPLICA_PORT" "INFO" | tr -d '\r' | sed -n '/^role:/,/^keyspace_misses:/p'
} > "$OUT"

cat "$OUT"
[ "$converged" = yes ] && [ "$deleted" = yes ]
