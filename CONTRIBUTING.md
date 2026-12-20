# Contributing to fanwal

Thanks for helping. Issues and pull requests are welcome. For a large change,
open an issue first so we can agree on the shape.

The development rules (code, style, the single-thread model, tests) are in
[AGENTS.md](AGENTS.md), for people and coding agents alike.

## Build and test

You need stable Rust (`rust-toolchain.toml` picks stable) and
[`just`](https://github.com/casey/just). Every task is a recipe; `just` lists
them. `just check` is what every change must pass.

## Commits

- Small commits, one logical change each. The message starts with the area
  (`log: ...`, `reader: ...`, `docs: ...`) and says what changed; the body
  says why.
- Sign off every commit (`git commit -s`), certifying the
  [Developer Certificate of Origin](https://developercertificate.org/).
- All code is your own: don't copy code, comments or tests from other
  projects.
