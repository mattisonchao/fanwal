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
# Needs Go (the clone's toolchain version is fetched if needed) and cargo. Not
# run in CI.
set -euo pipefail

clone=$(realpath "${1:?usage: run.sh CLONE [SEGMENT_SIZE] [IO_MODE]}")
size=${2:-262144}
mode=${3:-auto}
here=$(cd "$(dirname "$0")" && pwd)
repo=$(cd "$here/../.." && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

# The import path of the package in the clone's directory $1.
import_path() {
    local dir=$1 root=$1
    while [[ ! -f $root/go.mod ]]; do root=$(dirname "$root"); done
    local module
    module=$(awk '$1 == "module" { print $2; exit }' "$root/go.mod")
    echo "$module${dir#"$root"}"
}

wal_dir=$(dirname "$(find "$clone" -path '*/dataserver/wal/wal_impl.go' -print -quit)")
proto_dir=$(dirname "$(grep -rl --include='*.pb.go' '^type LogEntry struct' "$clone" | head -n 1)")
[[ -d $wal_dir && -d $proto_dir ]] || { echo "run.sh: no Go WAL found in $clone" >&2; exit 1; }

echo "== building the Go harness against $clone"
mkdir -p "$work/go"
sed -e "s#@WAL@#$(import_path "$wal_dir")#" -e "s#@PROTO@#$(import_path "$proto_dir")#" \
    "$here/go/main.go.in" > "$work/go/main.go"
go_version=$(awk '$1 == "go" { print $2; exit }' "$clone/go.work")
printf 'module walgo\n\ngo %s\n' "$go_version" > "$work/go/go.mod"
use_lines='/^use [(]/ { inside = 1; next } inside && /^[)]/ { inside = 0 } inside { print $1 }'
uses=$(awk "$use_lines" "$clone/go.work")
modules=()
for use in $uses; do modules+=("$clone/$use"); done
(cd "$work/go" && go work init . "${modules[@]}" && go build -o "$work/walgo" .)

echo "== building fanwal-bench"
cargo build --quiet --release -p fanwal-bench --manifest-path "$repo/Cargo.toml"
bench=$repo/target/release/fanwal-bench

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
