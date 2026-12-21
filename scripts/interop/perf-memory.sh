#!/usr/bin/env bash
# Memory of the Go WAL, fanwal V1 and fanwal V2 (direct and buffered I/O) on
# the continuous-write and tail-read workloads. For each run prints:
#
#   anon_mb   peak anonymous RSS: heap, buffers, fanwal's chunk cache
#   file_mb   peak file-backed RSS: the Go WAL's mapped segments count here
#   cache_mb  page cache holding the log's files when the process exits
#             (fincore), memory the kernel keeps for this log
#
# RSS is sampled every 20 ms from /proc/PID/status.
#
# Usage: scripts/interop/perf-memory.sh <clone> <dir on the disk to measure> [seconds]
set -euo pipefail

clone=$(realpath "${1:?usage: perf-memory.sh CLONE DIR [SECONDS]}")
disk=$(realpath "${2:?usage: perf-memory.sh CLONE DIR [SECONDS]}")
seconds=${3:-4}
size=$((64 << 20))
work=$(mktemp -d)
run=$disk/perf-memory
trap 'rm -rf "$work" "$run"' EXIT
source "$(dirname "$0")/common.sh"
build_tools

field() { sed -n "s/.*\b$1=\([0-9.]*\).*/\1/p" <<<"$2"; }
kb() { awk -v key="$1:" '$1 == key { print $2 }' "$2" 2>/dev/null || true; }

# Runs "$@" with its output in $work/line, and sets anon, file (peak RSS, kB).
measure() {
    "$@" > "$work/line" &
    local pid=$! a f
    anon=0 file=0
    while kill -0 "$pid" 2>/dev/null; do
        a=$(kb RssAnon "/proc/$pid/status"); f=$(kb RssFile "/proc/$pid/status")
        (( ${a:-0} > anon )) && anon=$a
        (( ${f:-0} > file )) && file=$f
        sleep 0.02
    done
    wait "$pid"
}

# The page cache, in MB, holding the files under $1.
cached_mb() {
    find "$1" -type f -print0 | xargs -0 -r fincore --bytes --noheadings --output RES \
        | awk '{ sum += $1 } END { printf "%.1f", sum / 1048576 }'
}

echo "workload,case,mode,mb_per_s,anon_mb,file_mb,cache_mb" | tee "$work/memory.csv"
workloads=(
    "stream 1000 16"
    "stream 100 16"
    "tail 16000 256 32"
    "tail 1000 32 8"
)
for workload in "${workloads[@]}"; do
    read -r kind value arg readers <<<"$workload"
    for case in go v1:direct v2:direct v2:buffered; do
        rm -rf "$run"; mkdir -p "$run"
        format=${case%%:*} mode=${case#*:}
        if [[ $kind == stream ]]; then
            window=$(((arg << 20) / value))
            name="stream ${value}B window ${arg}MB"
            if [[ $case == go ]]; then
                measure "$work/walgo" stream "$run/go" "$size" "$value" "$window" "$seconds"
                entry_bytes=$(field entry_bytes "$(cat "$work/line")")
            else
                measure "$bench" perf-stream --dir "$run/log" --format "$format" --mode "$mode" \
                    --entry-bytes "$entry_bytes" --window "$window" --seconds "$seconds" --segment-size "$size"
            fi
        else
            name="tail ${value}B batch $arg x$readers readers"
            if [[ $case == go ]]; then
                measure "$work/walgo" tail "$run/go" "$size" "$value" "$arg" "$seconds" "$readers"
                entry_bytes=$(field entry_bytes "$(cat "$work/line")")
            else
                measure "$bench" perf-tail --dir "$run/log" --format "$format" --mode "$mode" \
                    --entry-bytes "$entry_bytes" --batch "$arg" --seconds "$seconds" \
                    --readers "$readers" --segment-size "$size"
            fi
        fi
        line=$(cat "$work/line")
        mbs=$(awk -v b="$(field bytes "$line")" -v s="$(field seconds "$line")" 'BEGIN { printf "%.0f", b / s / 1e6 }')
        [[ $case == go ]] && mode=mmap
        printf '%s,%s,%s,%s,%.1f,%.1f,%s\n' "$name" "$format" "$mode" "$mbs" \
            "$(awk -v k="$anon" 'BEGIN { print k / 1024 }')" "$(awk -v k="$file" 'BEGIN { print k / 1024 }')" \
            "$(cached_mb "$run")" | tee -a "$work/memory.csv"
    done
done
column -s, -t "$work/memory.csv"
