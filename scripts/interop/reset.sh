#!/usr/bin/env bash
# Checks that the Go WAL opens a V1 directory where fanwal's emptying of the
# log (a truncate to at or below the first offset) was cut short by a crash.
# Such a truncate makes the new segment under a temporary name, removes the
# old segments newest first, then renames the new one; a crash in between
# leaves the temporary file beside some of the old segments.
#
#   1. fanwal appends entries over several segments.
#   2. The crash is laid out by hand: the temporary file of a truncate to
#      1000, and the newest old segment already gone.
#   3. The Go WAL opens it (it doesn't list the temporary file, and reads
#      the old segments left); fanwal opens it, finishes the truncate (an
#      empty log at 1000), and the Go WAL opens that too.
#   4. The same with the name fanwal 0.6 and 0.7 gave that file
#      (`reset-<base>.txnx`): the Go WAL fails to open it, and once fanwal
#      opened it, the Go WAL opens it again.
#
# Usage: scripts/interop/reset.sh <clone of the Go WAL's repository> [segment size] [io mode]
#
# Needs Go and cargo.
set -euo pipefail

clone=$(realpath "${1:?usage: reset.sh CLONE [SEGMENT_SIZE] [IO_MODE]}")
size=${2:-65536}
mode=${3:-auto}
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
source "$(dirname "$0")/common.sh"
build_tools

echo "== segment size $size; fanwal io mode $mode"
log=$work/log
"$work/walgo" range "$work/plan.txt" 0 400 1
"$bench" interop-write --dir "$log" --plan "$work/plan.txt" --segment-size "$size" --mode "$mode"
echo "fanwal wrote: $(ls "$log" | tr '\n' ' ')"

# Lays out, in a new directory under the root $1, the crash of a truncate to
# 1000 whose temporary file is named $2.
crashed() {
    local dir=$work/$1/default/shard-0 newest
    mkdir -p "$dir"
    cp "$log"/* "$dir"
    head -c "$((size + 1))" /dev/zero > "$dir/$2"
    newest=$(ls "$dir" | grep -E '^[0-9]+[.]txnx$' | sort -n | tail -n 1)
    rm "$dir/$newest" "$dir/${newest%.txnx}.idxx"
    echo "$dir"
}

# The Go WAL opens the directory under the root $1 and reads all of it;
# prints how many entries it read.
go_reads() {
    "$work/walgo" dump "$work/$1" "$size" | wc -l
}

# fanwal opens the directory $1 (finishing the truncate) and reads it;
# prints how many entries it read.
fanwal_reads() {
    "$bench" interop-dump --dir "$1" --segment-size "$size" --mode "$mode" | wc -l
}

for name in reset-1000.pending reset-1000.txnx; do
    root=crash-${name##*.}
    dir=$(crashed "$root" "$name")
    echo "== a crash left $name: $(ls "$dir" | tr '\n' ' ')"
    if [[ $name == *.txnx ]]; then
        if go_reads "$root" > /dev/null 2>&1; then
            echo "the Go WAL opened a directory holding $name" >&2
            exit 1
        fi
        echo "the Go WAL fails to open it, as with fanwal 0.6 and 0.7"
    else
        echo "the Go WAL opens it and reads $(go_reads "$root") entries"
    fi
    count=$(fanwal_reads "$dir")
    [[ $count -eq 0 ]] || { echo "fanwal read $count entries after the truncate" >&2; exit 1; }
    [[ -f $dir/1000.txnx ]] || { echo "no segment at 1000: $(ls "$dir")" >&2; exit 1; }
    echo "fanwal finishes the truncate: $(ls "$dir" | tr '\n' ' ')"
    count=$(go_reads "$root")
    [[ $count -eq 0 ]] || { echo "the Go WAL read $count entries after the truncate" >&2; exit 1; }
    echo "the Go WAL opens it, empty"
done
echo "== ok"
