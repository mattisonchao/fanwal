#!/usr/bin/env bash
# Compares three logs on one workload: the Go WAL, fanwal V1 and fanwal V2.
# A single writer appends a batch of entries and waits until the batch is
# durable, then the next, for a few seconds. Each case runs for every value
# size and batch size, in rounds that interleave the three so that load on
# the machine hits them alike.
#
# Prints one CSV line per run (to stdout and $out), then the medians.
#
# Usage: scripts/interop/perf.sh <clone> <dir on the disk to measure> [rounds] [seconds]
#
# Needs Go and cargo. Not run in CI.
set -euo pipefail

clone=$(realpath "${1:?usage: perf.sh CLONE DIR [ROUNDS] [SECONDS]}")
disk=$(realpath "${2:?usage: perf.sh CLONE DIR [ROUNDS] [SECONDS]}")
rounds=${3:-3}
seconds=${4:-4}
size=$((64 << 20))
work=$(mktemp -d)
trap 'rm -rf "$work" "$disk/perf-run"' EXIT
source "$(dirname "$0")/common.sh"
build_tools

values=(100 1000 16000)
batches=(1 32 256)
out=${PERF_OUT:-$work/perf.csv}
echo "round,case,value_bytes,batch,entry_bytes,entries,bytes,seconds,p50_us,p99_us,p999_us" | tee "$out"

field() { sed -n "s/.*\b$1=\([0-9.]*\).*/\1/p" <<<"$2"; }

for round in $(seq 1 "$rounds"); do
    for value in "${values[@]}"; do
        for batch in "${batches[@]}"; do
            for case in go v1 v2; do
                rm -rf "$disk/perf-run"
                mkdir -p "$disk/perf-run"
                if [[ $case == go ]]; then
                    line=$("$work/walgo" bench "$disk/perf-run" "$size" "$value" "$batch" "$seconds")
                    entry_bytes=$(field entry_bytes "$line")
                else
                    line=$("$bench" perf --dir "$disk/perf-run/log" --format "$case" \
                        --entry-bytes "$entry_bytes" --batch "$batch" --seconds "$seconds" \
                        --segment-size "$size")
                fi
                printf '%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s\n' "$round" "$case" "$value" "$batch" \
                    "$(field entry_bytes "$line")" "$(field entries "$line")" "$(field bytes "$line")" \
                    "$(field seconds "$line")" "$(field p50_us "$line")" "$(field p99_us "$line")" \
                    "$(field p999_us "$line")" | tee -a "$out"
            done
        done
    done
done

echo "== medians over $rounds rounds: entries/s, MB/s, batch p50 / p99 (us)"
awk -F, 'NR > 1 {
    key = $3 "," $4 "," $2
    eps[key] = eps[key] " " $6 / $8
    mbs[key] = mbs[key] " " $7 / $8 / 1e6
    p50[key] = p50[key] " " $9
    p99[key] = p99[key] " " $10
}
function median(list,   n, a, i, j, t) {
    n = split(list, a, " ")
    for (i = 1; i <= n; i++) for (j = i + 1; j <= n; j++) if (a[j] < a[i]) { t = a[i]; a[i] = a[j]; a[j] = t }
    return a[int((n + 1) / 2)]
}
END {
    printf "%-6s %-5s %-6s %12s %9s %9s %9s\n", "value", "batch", "case", "entries/s", "MB/s", "p50", "p99"
    for (key in eps) {
        split(key, k, ",")
        printf "%-6s %-5s %-6s %12.0f %9.1f %9.0f %9.0f\n", k[1], k[2], k[3], median(eps[key]), median(mbs[key]), median(p50[key]), median(p99[key])
    }
}' "$out" | sort -k1,1n -k2,2n -k3,3
