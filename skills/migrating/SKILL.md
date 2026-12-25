---
name: migrating
description: Move code from fanwal 0.8 to 0.9 (additive: CommitWatch::subscribe and CommitSubscription), from 0.7 to 0.8 (LogBuilder::retain_size removed; flush in Hooks::before_trim), from 0.6 to 0.7 (a failed write is retryable, Error::WriteFailed) and from 0.5 to 0.6 - every removed API and what replaces it, commit watches and hooks instead of Commit, Permits and Buffer instead of Cache, snapshot install with delete and initial_offset, and the behaviour that changed. Use when upgrading from 0.5, 0.6, 0.7 or 0.8.
---

# Migrating from 0.8 to 0.9

## `CommitWatch::subscribe` (additive)

Nothing to change. `CommitWatch::subscribe()` is new: it returns a `CommitSubscription`, which reads the watch and waits for it (`wait(offset)` resolves once the watch is at `offset` or past it) but can't set it. Any number of subscriptions may wait at once. If you kept a second copy of a commit offset only to wait on it, subscribe to the watch instead:

```rust
// 0.8: your own offset and notifier beside the watch.
quorum.set(offset);
my_notify.set(offset);

// 0.9: subscribe to the watch itself.
let mut committed = quorum.subscribe();
committed.wait(next).await;
```

A subscription is `!Send` like the watch; its `wait` allocates nothing and is cancellation-safe. The log's trimmer is now a subscription to the applied watch, beside yours; trimming behaves as in 0.8.

# Migrating from 0.7 to 0.8

## `LogBuilder::retain_size` is removed

`retain_size` kept a number of applied log bytes after a segment before the automatic trimmer removed it. Log bytes don't measure what a state machine has made durable: a write it rejects (a failed version check, say) takes its whole value in the log and almost nothing in its memtable, so a trim after `retain_size` bytes could still lose an acknowledged write in a crash. Flush in `Hooks::before_trim` instead; an `Err` skips the trim:

```rust
struct Flush(Rc<Db>);

impl fanwal::Hooks for Flush {
    async fn before_trim(&self, offset: u64) -> std::io::Result<()> {
        self.0.flush().await   // an Err keeps the segments
    }
}

let log = Log::builder("/data/wal")
    .commit_watch(&applied)
    .hooks(Flush(db))          // was .retain_size(bytes)
    .open()
    .await?;
```

Without `retain_size` a sealed segment is trimmed as soon as its entries are all at or below the applied offset, as with the default of 0 in 0.7.

# Migrating from 0.6 to 0.7

## A failed write no longer stops the log

In 0.6 a failed write or sync of the log's files stopped the log: every later call got `Error::Failed(cause)` until it was reopened. In 0.7 the log recovers:

| 0.6 | 0.7 |
|---|---|
| a failed write or sync of a batch, a roll-over or its directory sync: `Error::Failed(cause)`, the log stops | `Error::WriteFailed(cause)` for that batch and the appends after it not yet durable; the log cuts its segment back to the last durable entry and takes appends again |
| a failed `truncate`: `Error::Failed`, the log stops | `Error::Io` for a failed read (nothing changed); `Error::WriteFailed` for a failed write the log couldn't redo at once: the recovery finishes the truncate |
| a failed last write in `close`: `Error::Failed` | `Error::WriteFailed` if the log couldn't recover; it closes either way |
| a roll-over that can't make its file (not ENOSPC): `Error::Failed` | `Error::WriteFailed`, like `Error::DiskFull`: the next batch tries again |
| no room inside a segment: `Error::Failed` | `Error::WriteFailed` whose cause's kind is `StorageFull` |
| `Hooks::on_failed` for any failed write | `Hooks::on_write_error(cause)` for each failure the log recovers from; `on_failed` only when it stops for good |

`Error::Failed` now means only what the log can't recover from: a panic in its writer task, a segment found corrupt while writing (a `truncate` into a damaged segment), or a write its own state forbids (a broken invariant). Code that reopened the log on `Failed` keeps working, and should retry on `WriteFailed`:

```rust
match log.append(&entry).await {
    Ok(meta) => { /* durable */ }
    // The log recovers by itself; retry (the entry gets the next offset).
    Err(Error::WriteFailed(_) | Error::DiskFull) => { /* retry, or give up later */ }
    // Stopped for good: reopen.
    Err(Error::Failed(_)) => { /* reopen */ }
    Err(other) => { /* ... */ }
}
```

`Error` is `#[non_exhaustive]`, so a `match` already had a catch-all arm; new: `fanwal.write.recoveries` counts recoveries, and `fanwal.append.errors` has `error.type` `write_failed`.

# Migrating from 0.5 to 0.6

0.6 is a clean break: nothing removed has a deprecated alias. The files on disk don't change; a 0.5 directory opens as it is.

## Removed, and what replaces it

| 0.5 | 0.6 |
|---|---|
| `trait Commit`, `LogBuilder::commit` | `CommitWatch`es the app sets: `commit_watch` (applied, the trim limit) and `quorum_commit_watch` (the barrier); `Hooks::before_trim` |
| `WeakLog`, `Log::downgrade` | not needed: hooks hold app state, not the log |
| `Log::reset(head, crc)` | `delete`, then open with `initial_offset` / `initial_crc` |
| `Log::status`, `LogStatus` | `Error::Failed(cause)` from any call; `Hooks::on_failed` |
| `Log::wait_durable(offset)` | await the `Append`: appends resolve in offset order |
| `Log::next_offset` | track the offsets your appends resolved to |
| `Append: Clone` | keep the `EntryMeta` the `Append` resolved to |
| `Cache`, `LogBuilder::cache`, `LogBuilder::memory_limit` | `Permits` + `Buffer`, `LogBuilder::buffer` |
| `LogBuilder::chunk_size` | fixed at 256 KiB |
| `LogBuilder::sync` | every log is durable |
| `Entry::checksum()` | `entry.meta().checksum` |
| `Error::Failed` (unit) | `Error::Failed(Arc<io::Error>)`, the cause |

## Commit offsets and trimming

```rust
// 0.5
let log = Log::builder(dir).commit(MyCommit(state.clone())).open().await?;

// 0.6
let applied = CommitWatch::new(None);   // what the state machine applied
let quorum = CommitWatch::new(None);    // what a quorum committed
let log = Log::builder(dir)
    .commit_watch(&applied)
    .quorum_commit_watch(&quorum)
    .hooks(Flush(db.clone()))          // before_trim: what Commit::before_trim did
    .open()
    .await?;
applied.set(offset);                    // forward only; costs a comparison
```

- `open` reads the watches and awaits no app code (0.5 called `Commit::commit_offset` during `open`).
- Set `applied` to what the state machine holds, never past `quorum`. A retention floor goes into it too: set the lower of the two.
- One trimmer task per log replaces the task per seal; see [getting started](../getting-started/SKILL.md#trimming).
- A watch belongs to one log: giving one watch to two logs fails with `InvalidOption`.

## Memory

```rust
// 0.5
let cache = Cache::new(1 << 30);
let log = Log::builder(dir).cache(&cache).open().await?;

// 0.6
let permits = Permits::new(1 << 30);   // once per process, Send + Sync
let buffer = Buffer::new(&permits)?;   // once per thread
let log = Log::builder(dir).buffer(&buffer).open().await?;
```

`memory_limit(n)` on a lone log becomes `.buffer(&Buffer::new(&Permits::new(n))?)`; with neither, a log has its own 64 MiB.

## Snapshot install

```rust
// 0.5
log.reset(snapshot + 1, crc).await?;

// 0.6: delete when the snapshot starts, open at its first entry
log.delete().await?;
// ... install the snapshot ...
let log = Log::builder(dir)
    .format(Format::V1)
    .initial_offset(snapshot + 1)
    .initial_crc(crc)   // V1: the CRC the next record chains from
    .open()
    .await?;
```

`initial_offset` and `initial_crc` apply only when `open` creates the log; an existing log ignores them. Hold the log as an `Option<Log>` while it is deleted.

## Behaviour that changed

- **A damaged tail fails `open` without a quorum watch.** 0.5 cut V2 at the damage, and V1 at the damage past the commit offset. 0.6 discards a damaged tail only past the quorum offset, in both formats; give the log a `quorum_commit_watch`.
- **An unset `format` keeps what is on disk.** A V1 log stays V1; 0.5 moved it to V2. Moving now needs `.format(Format::V2)`.
- **`truncate(n)` fails with `BelowCommit`** when `n` is at or below the quorum offset, and `trim` stops at the applied offset.
- **A full disk is retryable:** `Error::DiskFull` fails the appends that needed the next segment; the log stays open.
- **An empty entry is rejected**, with `Error::Io` of kind `InvalidInput`.
- **`delete` renames the directory first** and can be retried; `fanwal::remove(dir)` deletes a log without a handle.
- **An entry can be up to about a segment** in both formats; `segment_size` is whole 32 KiB blocks, at least 64 KiB.
