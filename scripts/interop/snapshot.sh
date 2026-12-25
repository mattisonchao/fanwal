#!/usr/bin/env bash
# Checks fanwal's reset in place (`Log::reset`) against what the Go WAL does
# for a follower that installed a snapshot: `Clear`, then the next entry
# appended with the CRC it chains from (`AppendAsyncWithPreviousCrc`).
#
# One V1 directory goes back and forth between the two, as in switch.sh;
# resets happen on both sides, past the head and below it:
#
#   1. Go appends 0..600.
#   2. fanwal resets to 1000 and appends 1000..1400.
#   3. Go appends 1400..1800.
#   4. fanwal resets to 1700, below its head, and appends 1700..1900.
#   5. Go resets to 3000 and appends 3000..3200.
#   6. fanwal appends 3200..3400.
#
# After every turn both sides read the whole directory and the two dumps
# must be identical (offsets, CRCs, bytes), and the directory must be,
# file by file, byte for byte, the one the Go WAL wrote alone from the same
# plans.
#
# A reset with no entry after it is not compared: fanwal's empty log is the
# segment `<offset>.txnx`, the Go WAL's `0.txnx`; neither keeps the CRC to
# chain from until an entry is written.
#
# Usage: scripts/interop/snapshot.sh <clone of the Go WAL's repository> [segment size] [io mode]
#
# Needs Go and cargo.
set -euo pipefail

clone=$(realpath "${1:?usage: snapshot.sh CLONE [SEGMENT_SIZE] [IO_MODE]}")
size=${2:-65536}
mode=${3:-auto}
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
source "$(dirname "$0")/common.sh"
build_tools

shared=$work/shared/default/shard-0
alone=$work/alone/default/shard-0
# who, reset (offset and CRC, or "-"), first and last offset appended + 1
turns=(
    "go - 0 600"
    "fanwal 1000:1a2b3c4d 1000 1400"
    "go - 1400 1800"
    "fanwal 1700:deadbeef 1700 1900"
    "go 3000:00000001 3000 3200"
    "fanwal - 3200 3400"
)

# Reads the directory $1 with $2 (go or fanwal) from a copy of it.
dump_with() {
    local copy=$work/copy-$2
    rm -rf "$copy"
    mkdir -p "$copy/default"
    cp -r "$1" "$copy/default/shard-0"
    if [[ $2 == go ]]; then
        "$work/walgo" dump "$copy" "$size"
    else
        "$bench" interop-dump --dir "$copy/default/shard-0" --segment-size "$size" --mode "$mode"
    fi
}

echo "== segment size $size; fanwal io mode $mode"
for i in "${!turns[@]}"; do
    read -r who reset from to <<< "${turns[$i]}"
    plan=$work/plan-$i.txt
    : > "$plan"
    if [[ $reset != - ]]; then
        echo "reset ${reset%%:*} ${reset##*:}" >> "$plan"
    fi
    "$work/walgo" range "$work/range-$i.txt" "$from" "$to" "$((i + 1))"
    cat "$work/range-$i.txt" >> "$plan"
    if [[ $who == go ]]; then
        "$work/walgo" write "$work/shared" "$size" "$plan"
    else
        "$bench" interop-write --dir "$shared" --plan "$plan" --segment-size "$size" --mode "$mode"
    fi
    "$work/walgo" write "$work/alone" "$size" "$plan"

    dump_with "$shared" go > "$work/by-go.txt"
    dump_with "$shared" fanwal > "$work/by-fanwal.txt"
    cmp "$work/by-go.txt" "$work/by-fanwal.txt"
    diff <(ls "$shared" | sort) <(ls "$alone" | sort)
    files=0
    for name in $(ls "$alone"); do
        cmp "$shared/$name" "$alone/$name"
        files=$((files + 1))
    done
    first=$(head -n 1 "$work/by-go.txt" | cut -d' ' -f1)
    last=$(tail -n 1 "$work/by-go.txt" | cut -d' ' -f1)
    [[ $last -eq $((to - 1)) ]] || { echo "expected the last entry at $((to - 1)), read $last" >&2; exit 1; }
    printf 'turn %d: %-6s reset %-17s appended %4d..%4d | both read %4d..%4d, identical | %2d files as the Go WAL alone\n' \
        "$((i + 1))" "$who" "$reset" "$from" "$((to - 1))" "$first" "$last" "$files"
done

dump_with "$alone" go > "$work/alone.txt"
cmp "$work/by-go.txt" "$work/alone.txt"
echo "== ok"
