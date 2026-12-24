# Build and test tasks for fanwal. Run `just` to list them.
# CI runs these same recipes.

set shell := ["bash", "-euo", "pipefail", "-c"]

# Simulated runs: compio-sim runs the tests of fanwal-integration on a
# seeded scheduler, virtual time and a simulated disk. Under `--cfg
# compio_sim` (Linux), compio is the compio-dst crate: compio with the hooks
# compio-sim needs.
sim_env := "RUSTFLAGS=\"--cfg compio_sim\" RUSTDOCFLAGS=\"--cfg compio_sim\" CARGO_TARGET_DIR=target/sim"

# The crates whose unit-test coverage `just coverage` measures.
coverage_crates := "-p fanwal -p fanwal-cache -p fanwal-codec -p fanwal-segment"

# The seeds `sim-shard` runs twice, to check that they replay; the rest run once.
sim_replay_seeds := "64"

# List the recipes.
default:
    @just --list

# Format the code.
fmt:
    cargo fmt --all

# Check formatting without changing files.
fmt-check:
    cargo fmt --all --check

# Report style-guide findings (Google's Rust style guide plus our single-thread
# rules; see AGENTS.md), warnings as errors. The nightly-only rustfmt options
# are checked when a nightly toolchain is installed.
style:
    CLIPPY_CONF_DIR=style cargo clippy --workspace --all-targets -- -D warnings \
        -W clippy::undocumented_unsafe_blocks -W clippy::wildcard_imports \
        -W clippy::unwrap_used -W clippy::exhaustive_enums -W clippy::needless_for_each \
        -W clippy::disallowed_methods -W clippy::disallowed_types
    @if rustup toolchain list 2>/dev/null | grep -q nightly; then \
        cargo +nightly fmt --all --check -- --config-path style/rustfmt.toml; \
    else echo "style: install a nightly toolchain to check the nightly-only rustfmt options"; fi

# Check that lib.rs and mod.rs hold declarations only (style/api.md); no build.
module-files:
    scripts/dev/module-files.sh

# Lint with clippy, warnings as errors.
lint:
    cargo clippy --workspace --all-targets -- -D warnings

# Run the tests, with direct I/O where the file system supports it.
test *args:
    cargo test --workspace {{args}}

# Run the tests with the buffered fallback forced.
test-buffered *args:
    FANWAL_IO_MODE=buffered cargo test --workspace {{args}}

# Lint and test fanwal without its default `opentelemetry` feature (no
# metrics), and check that neither nanometer nor opentelemetry is then a
# dependency.
no-default-features:
    cargo clippy -p fanwal --no-default-features --all-targets -- -D warnings
    cargo test -p fanwal --no-default-features
    @if cargo tree -p fanwal --no-default-features -e normal | grep -E 'nanometer|opentelemetry'; then \
        echo "no-default-features: fanwal still depends on the crates above" >&2; exit 1; fi

# Build the API docs, warnings as errors.
doc:
    RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps

# Everything a change must pass before it lands.
check: fmt-check module-files lint style test test-buffered no-default-features doc

# Check that relative links in the Markdown files point at files that exist.
doc-links:
    python3 scripts/doc-links.py

# Run the benchmark matrix (appenders x entry sizes x I/O modes, then fan-out)
# in DIR, which should be on the disk being measured.
bench dir *args:
    cargo run --release -p fanwal-bench -- matrix --dir {{dir}} {{args}}

# Run the kill -9 crash test in DIR: `just crash /mnt/disk --rounds 20 --mode direct`.
crash dir *args:
    cargo run --release -p fanwal-bench -- crash --dir {{dir}} {{args}}

# Type-check the workspace under compio-sim.
sim-check:
    {{sim_env}} cargo check --workspace --all-targets

# Lint under compio-sim, warnings as errors.
sim-lint:
    {{sim_env}} cargo clippy --workspace --all-targets -- -D warnings

# Run the simulated tests, each seed twice to check that it replays;
# `just sim-test 1000` runs 1000 seeds.
sim-test seeds="64" *args:
    {{sim_env}} COMPIO_SIM_SEEDS={{seeds}} COMPIO_SIM_CHECK_DETERMINISM=${COMPIO_SIM_CHECK_DETERMINISM:-1} \
        cargo test -p fanwal-integration --profile sim {{args}}

# Build the simulated tests once into a cargo-nextest archive, which
# `sim-shard` runs on other machines without building (CI's sim jobs).
sim-archive file="target/sim/sim.tar.zst":
    {{sim_env}} cargo nextest archive -p fanwal-integration --cargo-profile sim --archive-file {{file}}

# Split seeds 0 to SEEDS-1 into shards for `sim-shard`, as a JSON list of
# {first, last, count}: WIDTH seeds a shard, half that below $sim_replay_seeds,
# which run twice. CI runs one job per shard: `just sim-plan 512 32`.
sim-plan seeds width:
    @first=0; shards=(); \
    while [ "${first}" -lt {{seeds}} ]; do \
        if [ "${first}" -lt {{sim_replay_seeds}} ]; then width=$(( {{width}} / 2 )); end={{sim_replay_seeds}}; \
        else width={{width}}; end={{seeds}}; fi; \
        end=$(( end < {{seeds}} ? end : {{seeds}} )); count=$(( end - first < width ? end - first : width )); \
        shards+=("{\"first\":${first},\"last\":$(( first + count - 1 )),\"count\":${count}}"); \
        first=$(( first + count )); \
    done; \
    (IFS=,; echo "[${shards[*]}]")

# Run seeds FIRST to FIRST+COUNT-1 of every simulated test from an archive
# (`sim-archive`). Seeds below $sim_replay_seeds run twice to check that they
# replay, the rest once: `just sim-shard target/sim/sim.tar.zst 64 32`.
sim-shard archive first count *args:
    replay=$(( {{first}} < {{sim_replay_seeds}} ? {{sim_replay_seeds}} - {{first}} : 0 )); \
    COMPIO_SIM_FIRST_SEED={{first}} COMPIO_SIM_SEEDS={{count}} \
        COMPIO_SIM_CHECK_DETERMINISM=$(( replay > 0 )) COMPIO_SIM_CHECK_DETERMINISM_SEEDS=${replay} \
        cargo nextest run --archive-file {{archive}} --workspace-remap . --no-fail-fast {{args}}

# Check that the shards' sweep reports (COMPIO_SIM_REPORT, one directory per
# shard under DIR) cover seeds 0 to SEEDS-1 of every test in the archive,
# each seed once.
sim-seeds archive dir seeds:
    tests=$(mktemp); trap 'rm -f "${tests}"' EXIT; \
    cargo nextest list --archive-file {{archive}} --workspace-remap . --message-format json \
        | jq -r '."rust-suites"[] | ."binary-name" as $binary | .testcases | keys[] | "\($binary)::\(.)"' > "${tests}"; \
    scripts/dev/sim-seeds.sh {{dir}} {{seeds}} "${tests}"

# Replay one seed, e.g. `just sim-replay 17 crash`.
sim-replay seed *args:
    {{sim_env}} COMPIO_SIM_SEED={{seed}} cargo test -p fanwal-integration --profile sim {{args}}

# Needs cargo-llvm-cov and the llvm-tools component; extra arguments go to
# the report, e.g. `--fail-under-lines 99` or `--show-missing-lines`.
# Unit-test line coverage of the library crates, direct I/O and buffered merged.
coverage *args:
    cargo llvm-cov clean --workspace
    cargo llvm-cov --no-report {{coverage_crates}}
    FANWAL_IO_MODE=buffered cargo llvm-cov --no-report {{coverage_crates}}
    cargo llvm-cov report {{coverage_crates}} --ignore-filename-regex '(^|/)src/tests/' {{args}}
