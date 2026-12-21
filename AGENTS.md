# Development rules

Rules for everyone working on fanwal, people and coding agents alike.

## Build and test

All tasks run through [`just`](https://github.com/casey/just); `just` lists them. `just check` is what every change must pass: fmt, module files, clippy, tests (direct and buffered) and docs. Use the recipes rather than raw cargo commands.

## Code

- **All code is our own.** Don't copy or translate code, comments or tests from other projects. Specifications and observed behaviour are fine. No third-party license headers.
- **Single thread, `!Send`.** A log, its buffer and its readers live on one compio thread. Per-thread types don't take `Send` bounds. Nothing on the write or read path takes a lock or uses an atomic.
- **One owner per piece of state.** The log's state is owned by one state machine (events and the current time in, actions out), run by a thin driver task. Other tasks send it commands or read what it publishes. Never hold a `RefCell` borrow across an `.await`.
- **The writer comes first.** Nothing a reader does may block or slow the writer.
- **Every I/O path is tested twice:** with direct I/O, and with the buffered fallback.
- **Errors** use `thiserror`.
- **Dependencies** are declared once in the root `Cargo.toml` under `[workspace.dependencies]`; crates inherit them with `{ workspace = true }`.
- **Crates live under `crates/`**, flat, one `src/` each:
  - `fanwal`: the public API (`Log`, `Cursor`, `Entry`) and the I/O coroutine. The only supported API.
  - `fanwal-codec`: the record format. No I/O.
  - `fanwal-segment`: segment files, direct I/O and the buffered fallback. No file-system abstraction: two implementations.
  - `fanwal-cache`: the per-log cache. Memory only, no I/O.
  - `fanwal-bench`: benchmarks and crash tests.

  The inner crates are internal: their APIs may change in any release. No crate is published to crates.io.

## Style

We follow [Google's Rust style guide](https://google.github.io/styleguide/rustguide.html), on top of rustfmt (stable) and clippy.

In short:
- **Imports:** one module per `use` line; no glob imports, except `use super::*` in test modules.
- **Unsafe:** only where there is no safe way, inside a safe abstraction, with a `# Safety` doc section and a `// SAFETY:` comment on every `unsafe` block.
- **Panics:** a panic is a bug. Outside tests, use `expect("why it can't fail")`, not `unwrap()`; document `# Panics`.
- **APIs:** borrow rather than clone; an `enum` instead of an unclear `bool` parameter; standard traits (`Default`, `From`, `FromStr`) instead of look-alike methods; `#[must_use]` where a result must be used; `#[non_exhaustive]` on public enums and option structs that may grow.
- **Names:** `new`, `try_new`, `from_*` constructors; `foo`/`foo_mut`/`set_foo`/`take_foo` accessors, builder setters without a prefix; no abbreviations a newcomer wouldn't know. The full rules are in [style/api.md](style/api.md).
- **Module files:** `lib.rs` and `mod.rs` hold declarations only.
- **Tests:** large test blocks go in `foo/tests.rs` (`mod tests;`), not an inline `mod tests { .. }`.
- **Comments:** detailed docs on public items; internal code needs few comments.

Exceptions for fanwal, where its model needs them:
- **`Rc` and `RefCell` are the norm** (the guide says avoid them): everything lives on one thread.
- **Cargo's layout** (`src/`, `tests/`), not the guide's flat layout.

## Commits

- Small commits, one logical change each, with a message that says what changed (`log: ...`, `reader: ...`, `docs: ...`).
- Sign off every commit (`git commit -s`).
- No `Co-Authored-By` trailers and no "generated with" lines.
- Main always builds and passes every check above.

## Docs

- User-facing documentation and examples live in `skills/`: one folder per topic with a `SKILL.md` and its example code. Prefer a small diagram (Mermaid) over long prose.
- The README stays short: why, status, contributing, license.
- There is no changelog file; each release has a written release page on GitHub Releases.

## Releases

Versions ship in order (0.1, 0.2, ...). A version ships only when every feature planned for it is implemented and tested; a release is never just a version bump.
