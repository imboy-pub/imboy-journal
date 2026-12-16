#!/bin/sh
# check_rekey_tool_consistency.sh — CI/gate helper.
# Verifies the two journal_node_rekey.escript copies are byte-identical by
# SHA256. Pure POSIX shell; only needs sha256sum (Linux) or shasum (macOS).
#
# Usage:
#   check_rekey_tool_consistency.sh [TOOL1 TOOL2]
# Defaults (resolved relative to this script's directory, the authoritative
# imboy-journal/tools checkout):
#   TOOL1 = <script_dir>/journal_node_rekey.escript        (authoritative)
#   TOOL2 = <script_dir>/../../imboy/scripts/release/journal_node_rekey.escript
#
# Output: prints both SHA256 values and IDENTICAL|MISMATCH.
# Exit codes: 0 identical | 1 mismatch | 2 missing file or no sha tool.
set -u

SCRIPT_DIR=$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)
TOOL1=${1:-"$SCRIPT_DIR/journal_node_rekey.escript"}
TOOL2=${2:-"$SCRIPT_DIR/../../imboy/scripts/release/journal_node_rekey.escript"}

if [ ! -f "$TOOL1" ] || [ ! -f "$TOOL2" ]; then
    echo "check_rekey_tool_consistency: missing file(s): $TOOL1 $TOOL2" >&2
    exit 2
fi

sha256_of() {
    if command -v sha256sum >/dev/null 2>&1; then
        sha256sum "$1" | awk '{print $1}'
    elif command -v shasum >/dev/null 2>&1; then
        shasum -a 256 "$1" | awk '{print $1}'
    else
        echo "check_rekey_tool_consistency: no sha256sum/shasum available" >&2
        exit 2
    fi
}

H1=$(sha256_of "$TOOL1")
H2=$(sha256_of "$TOOL2")

echo "tool1=$TOOL1"
echo "sha1=$H1"
echo "tool2=$TOOL2"
echo "sha2=$H2"

if [ "$H1" = "$H2" ]; then
    echo "IDENTICAL"
    exit 0
fi
echo "MISMATCH"
exit 1
