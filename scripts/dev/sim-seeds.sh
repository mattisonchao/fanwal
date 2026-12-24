#!/usr/bin/env bash
# Checks that the seed shards of a simulated run (`just sim-shard`), taken
# together, ran seeds 0 to SEEDS-1 of every simulated test exactly once: no
# seed missing, none run by two shards, no test left out. It reads the sweep
# reports compio-sim writes with COMPIO_SIM_REPORT=<dir> (one
# `<test binary>.jsonl` per binary, one line per test: its name and the
# seeds it ran) from every directory under DIR, one per shard, and compares
# the tests that reported with TESTS, a file of `binary::test` lines (`just
# sim-seeds` lists them from the archive).
#
#   scripts/dev/sim-seeds.sh DIR SEEDS TESTS
#
# Needs bash, jq and POSIX awk.
set -euo pipefail

if [ "$#" -ne 3 ]; then
  echo "usage: $0 DIR SEEDS TESTS" >&2
  exit 2
fi
dir=$1
seeds=$2
tests=$3

shopt -s nullglob
reports=("${dir}"/*/*.jsonl)
if [ "${#reports[@]}" -eq 0 ]; then
  echo "sim-seeds: no reports under ${dir}" >&2
  exit 1
fi
shards=("${dir}"/*/)
echo "sim-seeds: ${#reports[@]} reports from ${#shards[@]} shards"

# One row per sweep: binary, test, first seed, end (exclusive). A report's
# file name is its binary's, with a hash that is the same in every shard.
rows=$(for report in "${reports[@]}"; do
  binary=$(basename "${report}" .jsonl)
  jq -r --arg binary "${binary%-*}" '[$binary, .test, .seeds.start, .seeds.end] | @tsv' "${report}"
done | sort -t$'\t' -k1,1 -k2,2 -k3,3n)

# Every listed test must have reported, and nothing else.
missing=$(comm -3 <(sort -u "${tests}") <(cut -f1,2 <<<"${rows}" | sed 's/\t/::/' | sort -u))
if [ -n "${missing}" ]; then
  echo "sim-seeds: tests listed but not reported (left), or reported but not listed (right):" >&2
  echo "${missing}" >&2
  exit 1
fi

# Walk each test's sweeps in seed order: each must start where the last
# ended, the first at 0, and the last must end at SEEDS.
if ! count=$(awk -F'\t' -v seeds="${seeds}" '
  function close_test() {
    if (key != "" && next_seed != seeds) {
      printf "%s: seeds %d to %d not run\n", key, next_seed, seeds - 1; bad = 1
    }
  }
  {
    k = $1 "::" $2
    if (k != key) { close_test(); key = k; next_seed = 0; count++ }
    if ($3 > next_seed) { printf "%s: seeds %d to %d not run\n", key, next_seed, $3 - 1; bad = 1 }
    if ($3 < next_seed) { printf "%s: seeds %d to %d run twice\n", key, $3, next_seed - 1; bad = 1 }
    if ($4 > next_seed) next_seed = $4
  }
  END { close_test(); if (bad) exit 1; print count }
' <<<"${rows}"); then
  echo "${count}" >&2
  echo "sim-seeds: the shards did not run every seed exactly once" >&2
  exit 1
fi
echo "sim-seeds: all ${count} tests ran seeds 0 to $((seeds - 1)), each exactly once"
