#!/usr/bin/env bash
# Compares reading on the Go WAL, fanwal V1 and fanwal V2.
#
#   catch-up: fill a log (about $mb MB), close it, then read it whole with 1
#             and 8 readers at once: warm (right after writing, files in the
#             page cache) and cold (the files evicted from the page cache).
#   tail:     one writer appends durable batches while 1 or 8 readers follow
#             the head; the time from an entry's append to each reader.
#
# fanwal reads with direct I/O, so warm and cold differ only for the Go WAL,
# which reads through the page cache. Go readers are goroutines; fanwal's
# cursors are tasks on the log's one thread, sharing its cache.
#
# Usage: scripts/interop/perf-read.sh <clone> <dir on the disk to measure> [rounds] [mb]
set -euo pipefail

clone=$(realpath "${1:?usage: perf-read.sh CLONE DIR [ROUNDS] [MB]}")
disk=$(realpath "${2:?usage: perf-read.sh CLONE DIR [ROUNDS] [MB]}")
rounds=${3:-2}
mb=${4:-256}
size=$((64 << 20))
work=$(mktemp -d)
trap 'rm -rf "$work" "$disk/perf-read"' EXIT
source "$(dirname "$0")/common.sh"
build_tools

field() { sed -n "s/.*\b$1=\([0-9.]*\).*/\1/p" <<<"$2"; }
evict() { find "$1" -type f -exec dd if={} iflag=nocache count=0 status=none \;; }
out=${PERF_OUT:-$work/perf-read.csv}
echo "round,test,case,value_bytes,param,readers,entry_bytes,entries,bytes,seconds,p50_us,p99_us" | tee "$out"

for round in $(seq 1 "$rounds"); do
    for value in 100 1000 16000; do
        rm -rf "$disk/perf-read"
        mkdir -p "$disk/perf-read"
        line=$("$work/walgo" fill "$disk/perf-read/go" "$size" "$value" "$mb")
        entry_bytes=$(field entry_bytes "$line")
        for case in v1 v2; do
            "$bench" perf-fill --dir "$disk/perf-read/$case" --format "$case" \
                --entry-bytes "$entry_bytes" --total-mb "$mb" --segment-size "$size"
        done
        for temp in warm cold; do
            for readers in 1 8; do
                for case in go v1 v2; do
                    [[ $temp == cold ]] && evict "$disk/perf-read/$case"
                    if [[ $case == go ]]; then
                        line=$("$work/walgo" read "$disk/perf-read/go" "$size" "$readers")
                    else
                        line=$("$bench" perf-read --dir "$disk/perf-read/$case" --format "$case" \
                            --readers "$readers" --segment-size "$size")
                    fi
                    echo "$round,catchup,$case,$value,$temp,$readers,$entry_bytes,$(field entries "$line"),$(field bytes "$line"),$(field seconds "$line"),," | tee -a "$out"
                done
            done
        done
    done
    for batch in 32 256; do
        for readers in 1 8; do
            for case in go v1 v2; do
                rm -rf "$disk/perf-read"
                mkdir -p "$disk/perf-read"
                if [[ $case == go ]]; then
                    line=$("$work/walgo" tail "$disk/perf-read/go" "$size" 1000 "$batch" 4 "$readers")
                    entry_bytes=$(field entry_bytes "$line")
                else
                    line=$("$bench" perf-tail --dir "$disk/perf-read/$case" --format "$case" \
                        --entry-bytes "$entry_bytes" --batch "$batch" --seconds 4 --readers "$readers" \
                        --segment-size "$size")
                fi
                echo "$round,tail,$case,1000,$batch,$readers,$(field entry_bytes "$line"),$(field entries "$line"),$(field bytes "$line"),$(field seconds "$line"),$(field p50_us "$line"),$(field p99_us "$line")" | tee -a "$out"
            done
        done
    done
done
