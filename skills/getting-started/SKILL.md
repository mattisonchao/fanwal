---
name: getting-started
description: Open a fanwal log, append entries, read them with cursors, trim and truncate. Use when starting with fanwal.
---

# Getting started

fanwal runs on [compio]: a log lives on one compio thread. Add both:

```toml
[dependencies]
compio = { version = "0.19.2", features = ["macros"] }
fanwal = { git = "https://github.com/mattisonchao/fanwal", tag = "v0.1.0" }
```

The example in [`src/main.rs`](src/main.rs) runs from the repository root:

```sh
cargo run -p skill-getting-started
```

## Open

```rust
let log = Log::builder("/data/wal")
    .memory_limit(64 << 20)   // the cache shared by every cursor
    .open()
    .await?;
```

`open` creates the directory or recovers what is in it. It must run inside a compio runtime (`Error::NoRuntime` otherwise). `Log` is a cheap handle: clone it for every task that appends or reads.

## Append

```rust
let offset = log.append(&encoded).await?;
```

`append` copies the bytes into the open batch at once; the future resolves to the entry's offset when it is durable. Offsets are entry numbers in call order. The log batches by itself: everything appended while a write is in flight goes into the next write. Dropping the future doesn't cancel the write.

## Read

```mermaid
flowchart LR
  A[log.cursor from] --> B{from}
  B -->|below first_offset| T[Err Trimmed]
  B -->|past head| O[Err OutOfRange]
  B -->|in range| C[cursor.next]
  C -->|an entry| C
  C -->|at the head| W[waits for appends]
  C -->|log closed| N[Ok None]
```

```rust
let mut cursor = log.cursor(from)?;
while let Some(entry) = cursor.next().await? {
    handle(entry.offset(), &entry);   // Entry derefs to [u8]
}
```

A cursor is also a `futures_core::Stream`. An `Entry` points into the shared cache without a copy and keeps its chunk in memory while you hold it, so drop entries promptly.

## Delete and rewind

- `log.trim(before)` deletes whole segments below `before`; fanwal never deletes on its own.
- `log.truncate(head)` drops the entries at and after `head`. At or below the first offset it empties the log, which continues at `head`, for example after installing a snapshot.
- `log.close()` writes what is pending; `log.delete()` also removes the directory.

[compio]: https://github.com/compio-rs/compio
