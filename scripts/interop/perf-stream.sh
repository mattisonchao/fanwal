#!/usr/bin/env bash
# Continuous writes on the Go WAL, fanwal V1 and fanwal V2: one writer
# appends without stopping while the log makes what was appended durable,
# group after group; at most WINDOW_MB of entries wait to be durable. For
# each value size, prints the entries made durable per second and the time
# from an entry's append to durable (p50, p99, p99.9), in rounds that
# interleave the three cases. On the Go side a goroutine calls Sync in a
# loop; fanwal's writer task does the same on its own.
#
# Usage: scripts/interop/perf-stream.sh <clone> <dir on the disk to measure> [rounds] [seconds]
#
# VALUES (space-separated) and WINDOW_MB pick the workload.
set -euo pipefail

clone=$(realpath "${1:?usage: perf-stream.sh CLONE DIR [ROUNDS] [SECONDS]}")
disk=$(realpath "${2:?usage: perf-stream.sh CLONE DIR [ROUNDS] [SECONDS]}")
rounds=${3:-3}
seconds=${4:-4}
size=$((64 << 20))
window_bytes=$((${WINDOW_MB:-16} << 20))
work=$(mktemp -d)
trap 'rm -rf "$work" "$disk/perf-stream"' EXIT
source "$(dirname "$0")/common.sh"
build_tools

field() { sed -n "s/.*\b$1=\([0-9.]*\).*/\1/p" <<<"$2"; }
out=${PERF_OUT:-$work/perf-stream.csv}
echo "round,case,value_bytes,window,entry_bytes,entries,bytes,seconds,p50_us,p99_us,p999_us" | tee "$out"

for round in $(seq 1 "$rounds"); do
    for value in ${VALUES:-100 1000 16000}; do
        window=$((window_bytes / value))
        for case in go v1 v2; do
            rm -rf "$disk/perf-stream"
            mkdir -p "$disk/perf-stream"
            if [[ $case == go ]]; then
                line=$("$work/walgo" stream "$disk/perf-stream/go" "$size" "$value" "$window" "$seconds")
                entry_bytes=$(field entry_bytes "$line")
            else
                line=$("$bench" perf-stream --dir "$disk/perf-stream/$case" --format "$case" \
                    --entry-bytes "$entry_bytes" --window "$window" --seconds "$seconds" \
                    --segment-size "$size")
            fi
            printf '%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s\n' "$round" "$case" "$value" "$window" \
                "$(field entry_bytes "$line")" "$(field entries "$line")" "$(field bytes "$line")" \
                "$(field seconds "$line")" "$(field p50_us "$line")" "$(field p99_us "$line")" \
                "$(field p999_us "$line")" | tee -a "$out"
        done
    done
done

echo "== medians over $rounds rounds: entries/s, MB/s, append-to-durable p50 / p99 (us)"
awk -F, 'NR > 1 {
    key = $3 "," $2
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
    printf "%-6s %-6s %12s %9s %9s %9s\n", "value", "case", "entries/s", "MB/s", "p50", "p99"
    for (key in eps) {
        split(key, k, ",")
        printf "%-6s %-6s %12.0f %9.1f %9.0f %9.0f\n", k[1], k[2], median(eps[key]), median(mbs[key]), median(p50[key]), median(p99[key])
    }
}' "$out" | sort -k1,1n -k2,2
