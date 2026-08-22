#!/usr/bin/env bash
#
# Starts a server with a small budget, drives enough traffic to force
# eviction, and captures a real INFO reply into results/info-sample.txt.

set -uo pipefail
REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO"

PORT="${PORT:-7911}"
mkdir -p results
make -j"$(getconf _NPROCESSORS_ONLN 2>/dev/null || echo 4)" >/dev/null

./build/bin/memcask --port "$PORT" --threads 4 --shards 32 --memory 1m \
  >/dev/null 2>&1 &
server=$!
trap 'kill "$server" 2>/dev/null' EXIT

for _ in $(seq 1 50); do
  if nc -z 127.0.0.1 "$PORT" 2>/dev/null; then break; fi
  sleep 0.1
done

# Inline commands over one connection: write more than the budget holds, then
# read a mix of live and evicted keys so the hit and miss counters move.
{
  for i in $(seq 1 6000); do
    echo "SET load:$i 0123456789012345678901234567890123456789012345678901234567890123"
  done
  for i in $(seq 1 4000); do echo "GET load:$i"; done
  echo "INFO"
  echo "QUIT"
} | nc 127.0.0.1 "$PORT" | tail -c 400 > results/info-sample.raw

{
  echo "date:    $(date -u '+%Y-%m-%dT%H:%M:%SZ')"
  echo "host:    $(uname -srm)"
  echo "command: memcask --port $PORT --threads 4 --shards 32 --memory 1m"
  echo "load:    6000 SET of a 64 byte value, then 4000 GET, over one connection"
  echo
  sed -n '/^poller:/,/^keyspace_misses:/p' results/info-sample.raw
} > results/info-sample.txt
rm -f results/info-sample.raw

cat results/info-sample.txt
