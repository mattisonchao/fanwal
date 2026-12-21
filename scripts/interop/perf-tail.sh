#!/usr/bin/env bash
# Tail reads on the Go WAL, fanwal V1 and fanwal V2: one writer appends
# durable batches while N readers follow the head. For every value size,
# batch size and reader count, prints the writer's throughput and the time
# from an entry's append to each reader (p50, p99, p99.9), in rounds that
# interleave the three cases. Both sides hand readers durable entries only;
# the Go WAL can't wait for new entries, so its readers poll every 20 us.
#
# Usage: scripts/interop/perf-tail.sh <clone> <dir on the disk to measure> [rounds] [seconds]
#
# VALUES, BATCHES and READERS (space-separated) pick part of the matrix.
set -euo pipefail

clone=$(realpath "${1:?usage: perf-tail.sh CLONE DIR [ROUNDS] [SECONDS]}")
disk=$(realpath "${2:?usage: perf-tail.sh CLONE DIR [ROUNDS] [SECONDS]}")
rounds=${3:-2}
seconds=${4:-4}
size=$((64 << 20))
work=$(mktemp -d)
trap 'rm -rf "$work" "$disk/perf-tail"' EXIT
source "$(dirname "$0")/common.sh"
build_tools

field() { sed -n "s/.*\b$1=\([0-9.]*\).*/\1/p" <<<"$2"; }
out=${PERF_OUT:-$work/perf-tail.csv}
echo "round,case,value_bytes,batch,readers,entry_bytes,entries,bytes,seconds,delivered,p50_us,p99_us,p999_us" | tee "$out"

for round in $(seq 1 "$rounds"); do
    for value in ${VALUES:-100 1000 16000}; do
        for batch in ${BATCHES:-1 32 256}; do
            for readers in ${READERS:-1 8 32}; do
                for case in go v1 v2; do
                    rm -rf "$disk/perf-tail"
                    mkdir -p "$disk/perf-tail"
                    if [[ $case == go ]]; then
                        line=$("$work/walgo" tail "$disk/perf-tail/go" "$size" "$value" "$batch" "$seconds" "$readers")
                        entry_bytes=$(field entry_bytes "$line")
                    else
                        line=$("$bench" perf-tail --dir "$disk/perf-tail/$case" --format "$case" \
                            --entry-bytes "$entry_bytes" --batch "$batch" --seconds "$seconds" \
                            --readers "$readers" --segment-size "$size")
                    fi
                    printf '%s,%s,%s,%s,%s' "$round" "$case" "$value" "$batch" "$readers" | tee -a "$out"
                    for f in entry_bytes entries bytes seconds delivered p50_us p99_us p999_us; do
                        printf ',%s' "$(field "$f" "$line")"
                    done | tee -a "$out"
                    echo | tee -a "$out"
                done
            done
        done
    done
done
