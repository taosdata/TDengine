#!/usr/bin/env bash
# Standalone build helper for lastcache_bench.
#
#   ./build.sh                      # uses ../../.. as the source root
#   ./build.sh /path/to/taos-community
#
# Expects a built or installed libtaos. Resolution order:
#   1. $TAOS_LIB_DIR / $TAOS_INCLUDE_DIR when set
#   2. <root>/debug/build/{lib,include}
#   3. system default (-ltaos)
set -euo pipefail

ROOT="${1:-$(cd "$(dirname "$0")/../../.." && pwd)}"
HERE="$(cd "$(dirname "$0")" && pwd)"
OUT="${OUT:-$HERE/lastcache_bench}"

INCS=()
LIBS=()
if [[ -n "${TAOS_INCLUDE_DIR:-}" ]]; then INCS+=("-I$TAOS_INCLUDE_DIR"); fi
if [[ -d "$ROOT/debug/build/include" ]]; then INCS+=("-I$ROOT/debug/build/include"); fi
INCS+=("-I$ROOT/include/client")

if [[ -n "${TAOS_LIB_DIR:-}" ]]; then
  LIBS+=("-L$TAOS_LIB_DIR" "-Wl,-rpath,$TAOS_LIB_DIR")
elif [[ -d "$ROOT/debug/build/lib" ]]; then
  LIBS+=("-L$ROOT/debug/build/lib" "-Wl,-rpath,$ROOT/debug/build/lib")
elif [[ -d "$ROOT/debug/lib" ]]; then
  LIBS+=("-L$ROOT/debug/lib" "-Wl,-rpath,$ROOT/debug/lib")
fi

set -x
cc -std=c11 -O2 -Wall -Wextra -pthread "${INCS[@]}" "$HERE/lastcache_bench.c" -o "$OUT" "${LIBS[@]}" -ltaos
set +x

echo "built: $OUT"
