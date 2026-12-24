# Development rules

Rules for everyone working on fanwal, people and coding agents alike.

## Build and test

All tasks run through [`just`](https://github.com/casey/just); `just` lists them. `just check` is what every change must pass: fmt, module files, clippy, tests (direct and buffered) and docs. Use the recipes rather than raw cargo commands.

## Code

- **All code is our own.** Don't copy or translate code, comments or tests from other projects. Specifications and observed behaviour are fine. No third-party license headers.
- **Single thread, `!Send`.** A log, its buffer and its readers live on one compio thread. Per-thread types don't take `Send` bounds. Nothing on the write or read path takes a lock or uses an atomic, with one sanctioned exception: `Permits`, the process-wide counter of free cache memory, which a thread's `Buffer` touches only above its minimum (one relaxed compare-and-swap per 256 KiB chunk taken, one add per chunk given back).
- **One owner per piece of state.** The log's state is owned by one state machine (events and the current time in, actions out), run by a thin driver task. Other tasks send it commands or read what it publishes. Never hold a `RefCell` borrow across an `.await`.
- **The writer comes first.** Nothing a reader does may block or slow the writer.
- **Two kinds of tests:**
  - **Unit tests live in the source**, next to the code they test: each module's tests in `src/tests/`, at the module's path (`src/read/cursor.rs` → `src/tests/read/cursor.rs`), declared in the module with `#[cfg(test)] #[path = "../tests/read/cursor.rs"] mod tests;` so they see its private items. Helpers the tests share live there too (`src/tests/support.rs`, or `src/tests/v1/support.rs` for helpers of `v1`), declared the same way under `#[cfg(test)]`. `src/tests/` itself is never a module. Every module with behaviour has them. They run on the real file system (`just test`).
  - **Integration tests run on compio-sim**, in `fanwal-integration`: the public API end to end, under many seeds, with crashes, power loss and disk faults (`just sim-test`). The library crates have no `tests/` directory.
- **Every I/O path is tested twice:** with direct I/O, and with the buffered fallback (`just test` and `just test-buffered` for unit tests; the seed picks the mode in integration tests).
- **Errors** use `thiserror`.
- **Dependencies** are declared once in the root `Cargo.toml` under `[workspace.dependencies]`; crates inherit them with `{ workspace = true }`.
- **Crates live under `crates/`**, flat, one `src/` each:
  - `fanwal`: the public API (`Log`, `Cursor`, `Entry`) and the I/O coroutine. The only supported API. Laid out by path: `log/`, `write/`, `read/`, `state/`.
  - `fanwal-codec`: the segment formats: `v1/` (one record per entry, the chained CRC, the index file) and `v2/` with `record/` (blocks, fragments, the CRC chain) and `batch/`. No I/O.
  - `fanwal-segment`: segment files, laid out by I/O mode: `direct/` (direct I/O), `buffered/` (the buffered fallback) and `file/` (names, opening, syncing). No file-system abstraction: two implementations.
  - `fanwal-cache`: the cache: per-log chunk maps in a per-thread `Buffer` over process-wide `Permits`, with chunks in `chunk/`. Memory only, no I/O.
  - `fanwal-bench`: benchmarks and crash tests.
  - `fanwal-integration`: the integration tests on compio-sim (`just sim-test`). Under `--cfg compio_sim` every crate takes compio from `compio-dst`; code that would go around compio (listing or removing a directory) goes through compio under the cfg.

  The inner crates are internal: their APIs may change in any release. `fanwal` and its three inner crates are published to crates.io; `fanwal-bench` is not.

## Style

We follow [Google's Rust style guide](https://google.github.io/styleguide/rustguide.html), on top of rustfmt and clippy. `just style` checks what tools can check (the clippy settings are in [style/clippy.toml](style/clippy.toml), the nightly-only rustfmt options in [style/rustfmt.toml](style/rustfmt.toml)), and `just check` runs it.

In short:
- **Imports:** one module per `use` line (no `::` inside `{}`); no glob imports, except `use super::*` in test modules and `use Enum::*` inside a function about that enum. Import traits in the function that uses them.
- **Unsafe:** only where there is no safe way, inside a safe abstraction, with a `# Safety` doc section and a `// SAFETY:` comment on every `unsafe` block and impl.
- **Panics:** a panic is a bug. Outside tests, use `expect("why it can't fail")`, not `unwrap()`; document `# Panics`; give `assert!` a message that says more than the condition. Never `catch_unwind`.
- **APIs:** borrow (`&str`, `&[T]`, `Option<&T>`), don't clone to dodge the borrow checker; return iterators rather than `Vec` in library code; an `enum` instead of a `bool` parameter whose meaning isn't obvious; implement standard traits (`FromStr`, `Default`, `From`) instead of look-alike methods; `#[must_use]` on error types and on functions whose result must be used; `#[non_exhaustive]` on public enums and option structs that may grow.
- **Names:** `new`, `try_new`, `from_*` constructors; `foo`/`foo_mut`/`set_foo`/`take_foo`/`with_foo` accessors; builder setters without a prefix; extension traits end in `Ext`; no abbreviations a newcomer wouldn't know. The full getter, setter, builder and field rules are in [style/api.md](style/api.md).
- **Module files:** `lib.rs` and `mod.rs` hold declarations only: docs, `mod` and `pub use` lines, public trait definitions and type aliases. No `impl` blocks, functions or types with behavior; those live in files named after the module or type ([style/api.md](style/api.md#module-files)). `just module-files` checks it.
- **Code:** write out the type for `.into()`, `.parse()` and long iterator chains; prefer `if let`/`let else` over check-then-unwrap; no `Iterator::for_each`; macros only when a function can't do it.
- **Tests:** tests go in `src/tests/<module path>.rs` (see above), not an inline `mod tests { .. }`.
- **Comments:** detailed docs on public items; internal code needs few comments.

Exceptions for fanwal, where its model needs them:
- **`Rc` and `RefCell` are the norm** (the guide says avoid them): a log, its buffer and its cursors live on one thread, which is what keeps atomics and locks off the write and read paths.
- **No locks or atomics** (but `Permits`, above), and no `std::thread::spawn` or `std::thread::sleep`: work runs in compio coroutines on the log's thread. Only a test of `Permits` across threads spawns threads.
- **Cargo's layout** (`src/`), not the guide's flat Chromium layout; unit tests in `src/`, integration tests in `fanwal-integration`.
- **Tests use `#[test]`, `#[compio::test]` and `#[compio_sim::test]`**, not a codebase-specific framework.

Our own rules, on top of the guide, are in [Code](#code): single thread and `!Send`, one owner per piece of state, the writer first, and every I/O path tested with direct I/O and the buffered fallback.

## Commits

- Small commits, one logical change each, with a message that says what changed (`log: ...`, `cursor: ...`, `codec: ...`, `docs: ...`).
- Sign off every commit (`git commit -s`).
- No `Co-Authored-By` trailers and no "generated with" lines.
- Main always builds and passes every check above.

## Docs

- User-facing documentation and examples live in `skills/`: one folder per topic with a `SKILL.md` (frontmatter `name` and `description`, then a short guide) and its example code. Prefer a small diagram (Mermaid) over long prose.
- The README stays short: why, status, contributing, license.
- There is no changelog file; each release has a written release page on GitHub Releases.

## Releases

Versions ship in order (0.1, 0.2, ...). A version ships only when every feature planned for it is implemented and tested; a release is never just a version bump.

CI on pull requests and pushes to main is kept small (about ten minutes, 64 simulated seeds). The full run is on a release candidate, and a release reuses it:

1. **RC tag.** On the release commit (version bumped), push the tag `vX.Y.Z-rc.N`.
2. **Full run.** The tag starts `.github/workflows/rc.yml`: every check on Linux x86_64, arm64 and macOS, the Go WAL interop matrix, and 512 simulated seeds of every test. It sets the commit status `rc-result` on that commit. On a failure, fix it and tag the fixed commit `-rc.N+1`. (`gh workflow run rc.yml -f ref=<ref>` runs it by hand.)
3. **Release tag on the same commit.** Only once `rc-result` passed: `gh api repos/mattisonchao/fanwal/commits/<sha>/status --jq '.statuses[] | select(.context == "rc-result") | .state'` must print `success`. Then tag that commit `vX.Y.Z`. Don't run the tests again.
4. **Publish** from that tag, then write the release page.
