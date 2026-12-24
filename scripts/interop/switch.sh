#!/usr/bin/env bash
# Hands one V1 directory back and forth between the Go WAL and fanwal:
# Go, fanwal, Go, fanwal, Go, each appending the next range of entries to
# the same files (with segment roll-overs inside and across turns).
#
# After every turn both sides read the whole directory (each from its own
# copy) and the two dumps must be identical: same offsets, CRCs and bytes.
# At the end the directory is compared, file by file, with one the Go WAL
# wrote alone in the same turns.
#
# Usage: scripts/interop/switch.sh <clone of the Go WAL's repository> [segment size] [io mode]
#
# Needs Go and cargo. CI runs it (the interop job) at several segment sizes,
# in both I/O modes.
set -euo pipefail

clone=$(realpath "${1:?usage: switch.sh CLONE [SEGMENT_SIZE] [IO_MODE]}")
size=${2:-65536}
mode=${3:-auto}
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
source "$(dirname "$0")/common.sh"
build_tools

shared=$work/shared/default/shard-0
alone=$work/alone/default/shard-0
turns=(go fanwal go fanwal go)
per_turn=400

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

echo "== segment size $size; fanwal io mode $mode; $per_turn entries per turn"
for i in "${!turns[@]}"; do
    who=${turns[$i]}
    from=$((i * per_turn))
    to=$((from + per_turn))
    "$work/walgo" range "$work/plan-$i.txt" "$from" "$to" "$((i + 1))"
    if [[ $who == go ]]; then
        "$work/walgo" write "$work/shared" "$size" "$work/plan-$i.txt"
    else
        "$bench" interop-write --dir "$shared" --plan "$work/plan-$i.txt" --segment-size "$size" --mode "$mode"
    fi
    "$work/walgo" write "$work/alone" "$size" "$work/plan-$i.txt"

    dump_with "$shared" go > "$work/by-go.txt"
    dump_with "$shared" fanwal > "$work/by-fanwal.txt"
    cmp "$work/by-go.txt" "$work/by-fanwal.txt"
    count=$(wc -l < "$work/by-go.txt")
    [[ $count -eq $to ]] || { echo "expected $to entries, read $count" >&2; exit 1; }
    segments=$(ls "$shared" | grep -c '[.]txnx$')
    printf 'turn %d: %-6s appended %4d..%4d | both read %4d entries, identical | %2d segments\n' \
        "$((i + 1))" "$who" "$from" "$((to - 1))" "$count" "$segments"
done

echo "== the shared directory against the Go WAL alone, file by file"
diff <(ls "$shared" | sort) <(ls "$alone" | sort)
same=0
for name in $(ls "$alone"); do
    cmp "$shared/$name" "$alone/$name"
    same=$((same + 1))
done
echo "$same files, byte for byte the same"
dump_with "$alone" go > "$work/alone.txt"
cmp "$work/by-go.txt" "$work/alone.txt"
echo "== ok"
