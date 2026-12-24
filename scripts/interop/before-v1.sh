#!/usr/bin/env bash
# Checks that fanwal reads a Go WAL directory that still holds segments of
# the Go WAL's format before V1 (`.txn`, `.idx`), and that the Go WAL reads
# what fanwal leaves there. The Go WAL writes that format only into a `.txn`
# segment it finds: each directory starts from an empty `0.txn`.
#
#   1. Go writes entries into 0.txn without filling it; fanwal opens the
#      directory (sealing 0.txn, rolling over to a V1 segment) and appends;
#      then Go, then fanwal again, each appending the next range.
#   2. Go fills 0.txn and rolls over to V1 itself; fanwal appends, then
#      truncates into 0.txn and appends again.
#
# After every turn both sides read the whole directory (each from its own
# copy) and the two dumps must be identical: same offsets, CRCs (0 before
# V1) and bytes.
#
# Usage: scripts/interop/before-v1.sh <clone of the Go WAL's repository> [segment size] [io mode]
#
# Needs Go and cargo. CI runs it (the interop job) at several segment sizes,
# in both I/O modes.
set -euo pipefail

clone=$(realpath "${1:?usage: before-v1.sh CLONE [SEGMENT_SIZE] [IO_MODE]}")
size=${2:-65536}
mode=${3:-auto}
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
source "$(dirname "$0")/common.sh"
build_tools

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

# Runs the plan $3 on the directory $2 (under the root $work/$1) with $4.
run_plan() {
    local root=$work/$1 dir=$2 plan=$3 who=$4
    if [[ $who == go ]]; then
        "$work/walgo" write "$root" "$size" "$plan"
    else
        "$bench" interop-write --dir "$dir" --plan "$plan" --segment-size "$size" --mode "$mode"
    fi
}

# Both sides read $1; the dumps must match and hold $2 entries.
check() {
    dump_with "$1" go > "$work/by-go.txt"
    dump_with "$1" fanwal > "$work/by-fanwal.txt"
    cmp "$work/by-go.txt" "$work/by-fanwal.txt"
    local count
    count=$(wc -l < "$work/by-go.txt")
    [[ $count -eq $2 ]] || { echo "expected $2 entries, read $count" >&2; exit 1; }
    local zero
    zero=$(awk '$2 == "00000000"' "$work/by-go.txt" | wc -l)
    printf '%-44s both read %4d entries, identical (%d without a CRC) | %s\n' \
        "$3" "$count" "$zero" "$(ls "$1" | tr '\n' ' ')"
}

echo "== segment size $size; fanwal io mode $mode"
dir=$work/a/default/shard-0
mkdir -p "$dir"
: > "$dir/0.txn"
turns=(go fanwal go fanwal)
ranges=(0 40 200 400 500)
for i in "${!turns[@]}"; do
    who=${turns[$i]} from=${ranges[$i]} to=${ranges[$((i + 1))]}
    "$work/walgo" range "$work/plan.txt" "$from" "$to" "$((i + 1))"
    run_plan a "$dir" "$work/plan.txt" "$who"
    check "$dir" "$to" "turn $((i + 1)): $who appended $from..$((to - 1))"
done
ls "$dir" | grep -q '^0[.]txn$' || { echo "0.txn is gone" >&2; exit 1; }

dir=$work/b/default/shard-0
mkdir -p "$dir"
: > "$dir/0.txn"
"$work/walgo" range "$work/plan.txt" 0 300 1
run_plan b "$dir" "$work/plan.txt" go
check "$dir" 300 "go appended 0..299, rolling over"
"$work/walgo" range "$work/plan.txt" 300 400 2
run_plan b "$dir" "$work/plan.txt" fanwal
check "$dir" 400 "fanwal appended 300..399"
"$work/walgo" range "$work/appends.txt" 30 120 3
{ echo "truncate 30"; cat "$work/appends.txt"; } > "$work/plan.txt"
run_plan b "$dir" "$work/plan.txt" fanwal
check "$dir" 120 "fanwal truncated into 0.txn, appended 30..119"
"$work/walgo" range "$work/plan.txt" 120 200 4
run_plan b "$dir" "$work/plan.txt" go
check "$dir" 200 "go appended 120..199"
echo "== ok"
