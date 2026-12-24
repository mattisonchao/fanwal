#!/usr/bin/env bash
# Checks fanwal's V1 format against the Go WAL, both ways, on real files:
#
#   1. the Go WAL and fanwal run the same plan (appends that roll segments
#      over, truncates into a sealed and into the current segment, a reopen,
#      a trim, a close) with the same segment size;
#   2. the two directories hold the same files, byte for byte;
#   3. the Go WAL reads both directories, and so does fanwal: four dumps of
#      every entry's offset, CRC and bytes, which must be identical.
#
# Usage: scripts/interop/run.sh <clone of the Go WAL's repository> [segment size] [io mode]
#
# Needs Go (the clone's toolchain version is fetched if needed) and cargo. CI
# runs it (the interop job) at several segment sizes, in both I/O modes.
set -euo pipefail

clone=$(realpath "${1:?usage: run.sh CLONE [SEGMENT_SIZE] [IO_MODE]}")
size=${2:-262144}
mode=${3:-auto}
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
source "$(dirname "$0")/common.sh"
build_tools

"$work/walgo" plan "$work/plan.txt"
echo "== plan: $(grep -c '^append' "$work/plan.txt") appends, $(grep -vc '^append' "$work/plan.txt") other operations; segment size $size; fanwal io mode $mode"

go_dir=$work/go-root/default/shard-0
fanwal_dir=$work/fanwal
"$work/walgo" write "$work/go-root" "$size" "$work/plan.txt"
"$bench" interop-write --dir "$fanwal_dir" --plan "$work/plan.txt" --segment-size "$size" --mode "$mode"

echo "== files, byte for byte"
list() { ls "$1" | grep -E '[.](txnx|idxx)$' | sort -n; }
diff <(list "$go_dir") <(list "$fanwal_dir")
for name in $(list "$go_dir"); do
    cmp "$go_dir/$name" "$fanwal_dir/$name"
    echo "same: $name ($(stat -c %s "$go_dir/$name") bytes)"
done

echo "== reading back"
# Each reader gets its own copy: opening a WAL changes its files (the
# segment being written loses its index, and gets it back on close).
copy() { mkdir -p "$2/default"; cp -r "$1" "$2/default/shard-0"; }
copy "$go_dir" "$work/go-by-go"
copy "$go_dir" "$work/go-by-fanwal"
copy "$fanwal_dir" "$work/fanwal-by-go"
copy "$fanwal_dir" "$work/fanwal-by-fanwal"
"$work/walgo" dump "$work/go-by-go" "$size" > "$work/go-by-go.txt"
"$work/walgo" dump "$work/fanwal-by-go" "$size" > "$work/fanwal-by-go.txt"
"$bench" interop-dump --dir "$work/go-by-fanwal/default/shard-0" --segment-size "$size" --mode "$mode" > "$work/go-by-fanwal.txt"
"$bench" interop-dump --dir "$work/fanwal-by-fanwal/default/shard-0" --segment-size "$size" --mode "$mode" > "$work/fanwal-by-fanwal.txt"
for dump in fanwal-by-go go-by-fanwal fanwal-by-fanwal; do
    cmp "$work/go-by-go.txt" "$work/$dump.txt"
done
first=$(head -n 1 "$work/go-by-go.txt" | cut -d' ' -f1)
last=$(tail -n 1 "$work/go-by-go.txt" | cut -d' ' -f1)
echo "same entries, CRCs and bytes in all four dumps: $(wc -l < "$work/go-by-go.txt") entries, offsets $first..$last"
echo "== ok"
