<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/logo-dark.svg">
    <img src="assets/logo.svg" width="160" alt="fanwal logo">
  </picture>
</p>

<h2 align="center">fanwal</h2>

A fan-out append-only log for [compio]'s thread-per-core runtime (io_uring on Linux): one writer, many cursors, direct I/O, and one shared cache per log in a per-thread memory buffer.

<p align="center">
  <a href="https://github.com/mattisonchao/fanwal/blob/main/LICENSE"><img src="https://img.shields.io/badge/license-Apache%202.0-white.svg" alt="License"></a>
</p>

### Why fanwal

A write-ahead log or a message-queue log is written once and read by many readers at different positions. Most logs leave the read side to the page cache, so memory is hard to bound and one slow reader can push out the data every other reader needs.

- **Direct I/O.** Log files bypass the page cache. fanwal buffers what it writes and reads itself, so its memory use is what you configure.
- **One shared cache, many cursors.** Cursors read the same in-memory chunks; nothing is copied per cursor. Cursors open and close at any time, at any offset.
- **A slow cursor never hurts the others.** When memory is short, the cache drops the earliest chunks no cursor holds, so a slow cursor reads from disk while the fast ones keep theirs. The writer is never blocked by cursors.
- **Single thread, no locks.** A log and its readers live on one compio thread, with `Rc` and `RefCell` instead of atomics.
- **Generic.** Records are opaque bytes with offsets, for a WAL, a message queue, or anything else that appends.

### Status

Early development: 0.5.3 is out, and main holds 0.6.0, a breaking redesign of the API ([migrating from 0.5](skills/migrating/SKILL.md)). Linux and macOS, on compio 0.19. See [getting started](skills/getting-started/SKILL.md) and the [architecture](skills/architecture/SKILL.md).

### Contributing

Issues and pull requests are welcome. See [CONTRIBUTING.md](CONTRIBUTING.md); the development rules are in [AGENTS.md](AGENTS.md).

### License

[Apache License 2.0](LICENSE)

[compio]: https://github.com/compio-rs/compio
