#!/usr/bin/env bash
# Runs the shared variable-length / fault-resume contract suite against the
# authoritative imboy-journal/tools/journal_node_rekey.escript copy.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
IMBOY_REPO="${IMBOY_REPO:-$(cd "$ROOT/../imboy" && pwd)}"
TEST_PY="$IMBOY_REPO/test/scripts/imboy/journal_node_rekey_test.py"

if [ ! -f "$TEST_PY" ]; then
  echo "missing shared rekey contract test: $TEST_PY (set IMBOY_REPO)" >&2
  exit 2
fi

REKEY_TOOL="$ROOT/tools/journal_node_rekey.escript" \
RA_EBIN="$IMBOY_REPO/deps/ra/ebin" \
  exec python3 "$TEST_PY"
