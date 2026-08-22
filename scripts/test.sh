#!/usr/bin/env bash
#
# Builds and runs the full test suite, writing a transcript to
# results/tests-<os>-<backend>.txt so the claims in README.md can be checked
# against a real run.
#
#   scripts/test.sh              plain -O2 build
#   scripts/test.sh thread       ThreadSanitizer build
#   scripts/test.sh address,undefined

set -uo pipefail

REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO"

SAN="${1:-}"
OS="$(uname -s | tr '[:upper:]' '[:lower:]')"
case "$OS" in
  linux)  BACKEND=epoll ;;
  darwin) BACKEND=kqueue ;;
  *)      BACKEND=unknown ;;
esac

SUFFIX=""
MAKEARGS=()
if [ -n "$SAN" ]; then
  SUFFIX="-san-${SAN//,/+}"
  MAKEARGS+=("SAN=$SAN")
fi

mkdir -p results
OUT="results/tests-${OS}-${BACKEND}${SUFFIX}.txt"

{
  echo "date:     $(date -u '+%Y-%m-%dT%H:%M:%SZ')"
  echo "host:     $(uname -srm)"
  echo "compiler: $(${CXX:-c++} --version | head -1)"
  echo "backend:  $BACKEND"
  echo "flags:    ${SAN:-none}"
  echo
} > "$OUT"

make ${MAKEARGS[@]+"${MAKEARGS[@]}"} -j"$(getconf _NPROCESSORS_ONLN 2>/dev/null || echo 4)" check 2>&1 \
  | grep -v -E '^(g\+\+|c\+\+|clang)' | tee -a "$OUT"
status=${PIPESTATUS[0]}

echo >> "$OUT"
echo "exit status: $status" >> "$OUT"
echo "wrote $OUT" >&2
exit "$status"
