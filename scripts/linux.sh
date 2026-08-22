#!/usr/bin/env bash
#
# Runs a command against this checkout inside a Linux container, so the epoll
# backend can be built, tested and benchmarked from a macOS working copy.
#
#   scripts/linux.sh 'make -j6 check'
#   scripts/linux.sh 'scripts/bench.sh'
#
# On Linux this script is unnecessary: run the commands directly.
#
# The sources are mirrored to $MEMCASK_LINUX_MIRROR (default
# ~/.memcask-linux) because macOS privacy protection stops the VM from
# reaching paths under ~/Documents. Anything the command writes under
# results/ is copied back into the checkout.

set -uo pipefail

REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
MIRROR="${MEMCASK_LINUX_MIRROR:-$HOME/.memcask-linux}"
IMAGE="${MEMCASK_LINUX_IMAGE:-memcask-build:bookworm}"

if ! command -v docker >/dev/null 2>&1; then
  echo "scripts/linux.sh: docker not found on PATH" >&2
  exit 127
fi

if [ "$#" -eq 0 ]; then
  echo "usage: scripts/linux.sh '<command to run inside Linux>'" >&2
  exit 2
fi

mkdir -p "$MIRROR" "$REPO/results"
rsync -a --delete \
  --exclude '.git/' --exclude 'build/' --exclude '.claude/' \
  "$REPO"/ "$MIRROR"/

# ThreadSanitizer needs to disable ASLR, which the default seccomp profile
# blocks. Opt in only when actually running an instrumented build.
extra=()
if [ "${MEMCASK_LINUX_SANITIZE:-0}" = "1" ]; then
  extra+=(--security-opt seccomp=unconfined --cap-add SYS_PTRACE)
fi

docker run --rm -i --init \
  --ulimit nofile=200000:200000 \
  ${extra[@]+"${extra[@]}"} \
  -v "$MIRROR:/work" -w /work \
  "$IMAGE" bash -c "$*"
status=$?

rsync -a "$MIRROR/results/" "$REPO/results/" 2>/dev/null || true
exit $status
