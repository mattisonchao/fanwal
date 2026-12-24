---
name: getting-started
description: Open a fanwal log, append entries, read them with cursors, trim it (by hand or up to a commit offset) and truncate. Use when starting with fanwal.
---

# Getting started

fanwal runs on [compio]: a log lives on one compio thread. Add both:

```toml
[dependencies]
compio = { version = "0.19.2", features = ["macros"] }
fanwal = "0.5.3"
```

The example in [`src/main.rs`](src/main.rs) runs from the repository root:

```sh
cargo run -p skill-getting-started
```

## Open

```rust
let log = Log::builder("/data/wal").open().await?;
```

`open` creates the directory or recovers what is in it. It must run inside a compio runtime (`Error::NoRuntime` otherwise). `Log` is a cheap handle: clone it for every task that appends or reads.

A log opened like this caches its chunks in a buffer of its own, over 64 MiB of its own. A server with many logs gives the process one `Permits` and each thread one `Buffer`:

```rust
let permits = fanwal::Permits::new(1 << 30);          // once, for the whole process
let buffer = fanwal::Buffer::new(&permits)?;           // on each thread, for its logs
let shard = Log::builder("/data/wal/7").buffer(&buffer).open().await?;
```

The buffer holds every chunk of its thread's logs. It takes memory from the permits only above its minimum (`Buffer::builder(&permits).min(bytes)`, two chunks by default); when the permits run out it evicts its own oldest unreferenced chunk, from the log holding the most, and reuses it. `buffer.used()` is what its logs take together.

## Append

```rust
let appended = log.append(&encoded).await?;
let offset = appended.offset;   // appended.checksum: the record's CRC in V1
```

`append` copies the bytes into the open batch at once; the future resolves to an `EntryMeta` when the entry is durable: its `offset` and, in V1, the `checksum` its record stores and the `previous_checksum` it chains from (`None` in V2). A cursor's `entry.meta()` gives the same `EntryMeta` back. Offsets are entry numbers in call order. `log.next_offset()` is the offset the next `append` gets; `log.head()` the next one to become durable. The log batches by itself: everything appended while a write is in flight goes into the next write. Dropping the future doesn't cancel the write.

The `Append` future can be cloned: every clone resolves to the same result, and it is counted in the metrics once. To wait for an offset without its `Append`, from any task:

```rust
log.wait_durable(offset).await?;   // once log.head() > offset
```

It resolves at once for an offset already below the head (even one trimmed since), fails with `Err(Failed)` or `Err(Closed)` if the log stops first, and with `Err(OutOfRange)` (or `Err(Trimmed)` after emptying the log past it) when a truncate drops the offset before it is durable.

## Status and errors

`log.status()` is a `LogStatus`: `Open`, `Failed` or `Closed`. A failed write or sync of the log's files stops it: writing a batch (with a segment roll-over, its directory sync and a V1 index), `truncate`, or the last write of `close`. So does a panic in the log's writer task. The call that saw it, and every later one, gets `Err(Failed(cause))` with the same `cause`, the `io::Error` that stopped the log (a `truncate` that finds a damaged segment gets `Err(Corrupt)`, and later calls `Failed` with it as the cause); reopen the log. `Err(Io)` means the log goes on: a failed `trim`, open or read.

A disk with no room for the next segment doesn't stop the log: the appends waiting for that segment, and the ones after them not yet durable, fail with `Err(DiskFull)`, and nothing of theirs is written. Their offsets go to the next appends, and the next batch tries the roll-over again. No room inside a segment is a failed write: it stops the log.

`log.downgrade()` gives a `WeakLog`, which doesn't keep the log alive; `weak.upgrade()` is `Some(log)` while a handle, cursor or pending append still holds it. A `Commit` that reads the log holds one (a `Log` in it would keep the log alive forever). `WeakLog::default()` points at nothing, to fill in once `open` returns: while `open` recovers a V1 log it may ask the `Commit` for its commit offset before any `Log` exists.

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

## Trimming

A log keeps everything until it is trimmed. Trimming is by whole segments: a segment goes once every entry in it may go.

Give the log your commit offset through the `Commit` trait and it trims itself:

```rust
use fanwal::Commit;

struct Applied(Rc<Db>);

impl Commit for Applied {
    /// The highest committed offset, `None` when nothing is committed.
    async fn commit_offset(&self) -> Option<u64> {
        self.0.applied()
    }

    /// Runs before the entries up to `offset` leave the log.
    async fn before_trim(&self, offset: u64) -> std::io::Result<()> {
        self.0.flush().await   // make what they did durable first
    }
}

let log = Log::builder("/data/wal").commit(Applied(db.clone())).open().await?;
```

```mermaid
sequenceDiagram
  participant W as Writer
  participant T as Trim task
  participant A as Your Commit
  W->>W: segment full, start the next
  W->>T: spawn (one at a time)
  T->>A: commit_offset()
  T->>A: before_trim(offset)
  T->>W: trim the sealed segments <= offset
  W->>W: delete or recycle the files
```

- The log asks when a segment is sealed, never on a timer. The sealed segments whose entries are all at or below the commit offset go. One still holding uncommitted entries waits for the next segment to be sealed, so expect up to about one segment more on disk than the commit offset needs.
- `commit_offset` and `before_trim` run in a task of their own, so appends go on while your hook flushes. Both futures may be `!Send`: the log lives on one thread.
- `before_trim` gets the last offset that leaves (at most the commit offset). If it fails, that trim is skipped and counted in `fanwal.trim.errors`; the log goes on and the next sealed segment tries again. It does nothing by default.
- A truncate or close while a trim's hook runs skips that trim. `close` and `delete` first wait for the hook (or `commit_offset`) in flight to return, start no trim after, and drop the log's `Commit` before they return.
- Cursors below the new first offset get `Err(Trimmed)` on their next read.
- Without a `Commit` nothing is trimmed on its own. `log.trim(before)` deletes the whole segments below `before` by hand, with or without one.

With a quorum commit watch (`LogBuilder::quorum_commit_watch`), opening discards a damaged tail of the last segment that starts past the quorum offset (a write a crash cut short) and zeroes it; damage at or below it, or any damage without a quorum watch, fails the open with `Corrupt`. This is the same in V1 and V2. `truncate` refuses a head at or below the quorum offset with `BelowCommit`, and with an applied watch (`LogBuilder::commit_watch`) `trim` goes no further than the applied offset.

## Rewind and delete

- `log.truncate(head)` drops the entries at and after `head`. At or below the first offset it empties the log, which continues at `head`, for example after installing a snapshot. Appends made after `truncate` is called fail with `Err(OutOfRange)` until it is done: it would drop them.
- To start a log over at an offset (a snapshot installed past the head), delete it and open it again with `.initial_offset(offset)`, and in V1 `.initial_crc(crc)` for the chain. Both are used only when `open` creates the log; an existing log ignores them (a V1 log with no entry yet takes `initial_crc` again).
- `log.close()` writes what is pending; `log.delete()` also removes the directory. It renames it to `<dir>.deleting-<n>` and syncs the parent first, so a crash leaves the whole log or none of it, then removes the files off the thread. If that fails, `fanwal::remove(dir)` (or opening `dir` again) finishes it; `remove` also deletes a log that isn't open.

[compio]: https://github.com/compio-rs/compio
