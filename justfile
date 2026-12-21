# Build and test tasks for fanwal. Run `just` to list them.
# CI runs these same recipes.

set shell := ["bash", "-euo", "pipefail", "-c"]

# List the recipes.
default:
    @just --list

# Format the code.
fmt:
    cargo fmt --all

# Check formatting without changing files.
fmt-check:
    cargo fmt --all --check

# Check that lib.rs and mod.rs hold declarations only (style/api.md); no build.
module-files:
    scripts/module-files.sh

# Lint with clippy, warnings as errors.
lint:
    cargo clippy --workspace --all-targets -- -D warnings

# Run the tests, with direct I/O where the file system supports it.
test *args:
    cargo test --workspace {{args}}

# Run the tests with the buffered fallback forced.
test-buffered *args:
    FANWAL_IO_MODE=buffered cargo test --workspace {{args}}

# Build the API docs, warnings as errors.
doc:
    RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps

# Everything a change must pass before it lands.
check: fmt-check module-files lint test test-buffered doc
