---
name: getting-started
description: Open a fanwal log, append entries, read them with cursors (and ack and rewind a follower's cursor), trim it (by hand or up to the applied offset), react to it with hooks, truncate, reset it in place after a snapshot, and delete it. Use when starting with fanwal.
---

# Getting started

fanwal runs on [compio]: a log lives on one compio thread. Add both:

```toml
[dependencies]
compio = { version = "0.19.2", features = ["macros"] }
fanwal = "0.8.0"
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
let appended = log.append(log.next_offset(), &encoded).await?;
let offset = appended.offset;   // appended.checksum: the record's CRC in V1
```

`append` copies the bytes into the open batch at once; the future resolves to an `EntryMeta` when the entry is durable: its `offset` and, in V1, the `checksum` its record stores and the `previous_checksum` it chains from (`None` in V2). A cursor's `entry.meta()` gives the same `EntryMeta` back. Offsets are entry numbers; each append carries the one it must get, the log's `log.next_offset()` (the head plus the appends not yet durable), and an append with any other offset resolves at once to `Err(OutOfOrder { offset, expected })`, writing nothing and changing nothing for the other appends. `log.append(log.next_offset(), entry)` with no `.await` in between is never refused for its order. `log.head()` is the next offset to become durable. The log batches by itself: everything appended while a write is in flight goes into the next write. Dropping the future doesn't cancel the write.

Appends resolve in offset order: when one resolves `Ok`, every append made before it is durable too. To know a batch is durable, await its last append; track the last offset you appended from what it resolves to.

## Errors

A failed write or sync of the log's files doesn't stop it. The batch it was writing fails, and so does every append after it not yet durable: `Err(WriteFailed(cause))`, with the `io::Error` as the cause. None of their entries is ever read, and their offsets are given again: `next_offset()` goes back to the head, and offsets, and the V1 CRC chain, go on from the last durable entry. Appends made with offsets given before the failure get `Err(OutOfOrder)`, so none lands at an offset that isn't its own; take the next offset again once you hear of the failure. A full disk (`DiskFull`) and a `truncate` move `next_offset()` back the same way. The log then recovers on its own, and takes appends again:

```mermaid
flowchart LR
    F[write or sync fails] --> D[fail the batch and the appends after it]
    D --> R[reopen the segment file]
    R --> Z[zero what the write may have reached, sync it and the directory]
    Z --> A[take appends]
    Z -- fails --> W[appends fail with WriteFailed; try again on the next append, waiting 10 ms doubling to 1 s]
    W --> R
```

The failed batch is never synced again: after a failed `fsync` Linux may drop the dirty pages and report the next `fsync` clean, so the log writes over what it may have left instead. This covers a batch's write and sync, a segment roll-over and its directory sync, and `truncate`. A `truncate` reads first (a failed read changes nothing: `Err(Io)`); when one of its writes fails and the recovery can't finish it at once, it returns `Err(WriteFailed)`, and the recovery finishes it before the log takes appends again (appends made meanwhile get `Err(OutOfRange)`, as a truncate gives them). While the disk stays bad, `append`, `truncate` and a `trim` that has a truncate to finish fail with `Err(WriteFailed)`; retry them. `close` tries once more and returns `Err(WriteFailed)` if it couldn't. `Hooks::on_write_error` hears of each failure; `fanwal.write.recoveries` counts the recoveries.

A disk with no room for the next segment is the same, but the error is `Err(DiskFull)`: the appends waiting for that segment, and the ones after them not yet durable, fail, and nothing of theirs is written. The next batch tries the roll-over again. No room inside a segment is a failed write: `Err(WriteFailed)` whose cause is `StorageFull`.

Only what the log can't recover from stops it: a panic in its writer task, a segment a `truncate` finds damaged, or a write its own state forbids (a broken invariant). The call that saw it, and every later one, gets `Err(Failed(cause))` with the same `cause` (a `truncate` that finds a damaged segment gets `Err(Corrupt)`, and later calls `Failed` with it as the cause); reopen the log. `Hooks::on_failed` gets the same cause once. `Err(Io)` means the log goes on: a failed `trim`, open or read; a failed V1 index write is only counted.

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

## Replication

A replication leader keeps one cursor per follower and acks it with what the follower made durable. `cursor.ack(offset)` is cumulative and only moves forward (a lower or repeated ack does nothing); `cursor.acked()` reads it back. `cursor.rewind()` moves the cursor to just after the ack (to where it was opened, before any ack) and drops what it held in memory.

```rust
let mut cursor = log.cursor(follower_next)?;
loop {
    if let Some(durable) = follower.durable() {
        cursor.ack(durable);
    }
    match cursor.next().await {
        Ok(Some(entry)) => {
            if follower.send(&entry).await.is_err() {
                cursor.rewind();               // the stream broke: send again after the ack
            }
        }
        Ok(None) => break,                     // the log closed
        Err(Error::Trimmed { first }) => {
            follower.install_snapshot(first - 1).await?;
            cursor.ack(first - 1);             // the snapshot holds everything up to it
            cursor.rewind();                   // on from the entry after it
        }
        Err(error) => return Err(error),
    }
}
```

- After a rewind, `next` behaves like a new cursor at that offset: `Err(Trimmed)` below the first offset, a wait at the head, `Err(OutOfRange)` past it (an ack past the head, or a `truncate` that dropped acked entries) until the head passes it. These errors leave the cursor where it is, so it can be acked and rewound again.
- An ack may be past what the cursor read (a snapshot) or before where it was opened.
- Acks don't hold back trimming or keep chunks in memory: trimming follows the applied watch only, and a follower left behind gets `Trimmed` and then a snapshot.
- A rewind works the same on a cursor read as a `Stream`, one that already returned an error, and one idle past `cursor_ttl`. During a `truncate`, `next` waits for it, then reads what is in the log after it.

## Trimming

A log keeps everything until it is trimmed. Trimming is by whole segments: a segment goes once every entry in it may go.

Give the log your applied offset through a `CommitWatch` and it trims itself:

```rust
use fanwal::CommitWatch;

let applied = CommitWatch::new(None);
let log = Log::builder("/data/wal").commit_watch(&applied).open().await?;
// As your state machine applies entries:
applied.set(offset);
```

```mermaid
sequenceDiagram
  participant A as Your app
  participant T as Trimmer
  participant W as Writer
  A->>A: applied.set(offset)
  T->>T: wakes once applied passes the oldest sealed segment
  T->>W: trim the sealed segments <= applied
  W->>W: delete or recycle the files
```

- One trimmer task per log waits for the applied offset to reach the last entry of the oldest sealed segment (with nothing sealed, for a seal). There is no timer. A segment holding entries not applied yet stays, so expect up to about one segment more on disk than the applied offset needs.
- Setting the watch costs a comparison with the lowest offset a subscription waits for; it wakes only the subscriptions it reaches (see [Waiting on a watch](#waiting-on-a-watch)).
- Set it to what is applied, never to the quorum offset: the log never lets go of an entry the application doesn't hold yet. A watch belongs to one open log.
- `close` and `delete` stop the trimmer and let go of the watches before they return.
- Cursors below the new first offset get `Err(Trimmed)` on their next read.
- Without an applied watch nothing is trimmed on its own. `log.trim(before)` deletes the whole segments below `before` by hand, with or without one; with one, never past the applied offset.

### Waiting on a watch

`watch.subscribe()` gives a `CommitSubscription`: it reads the watch and waits for it, but can't set it. Hand one to each task that follows the watch: an applier on the quorum watch, a sender per follower. `subscription.wait(offset)` resolves once the watch is at `offset` or past it. Any number of subscriptions may wait at once, beside the log's trimmer (itself a subscription to the applied watch); each waits for one offset at a time.

```rust
// An applier: apply each committed offset once.
let mut committed = quorum.subscribe();
let mut next = 0;
loop {
    committed.wait(next).await;
    let upto = committed.get().expect("reached, so set");
    for offset in next..=upto {
        apply(offset);
    }
    next = upto + 1;
}
```

- `wait` looks at the offset first: it resolves at once when the watch is already there, so a late subscriber misses nothing. While the watch is `None` (nothing committed) it waits, for offset 0 too.
- `set` wakes the subscriptions it reaches and only those; a `set` that reaches none costs one comparison, however many wait.
- A wait allocates nothing: it waits in the subscription's one slot, made by `subscribe`.
- Dropping a `wait` future (in a `select!` with a timer, say) stops the wait: it is cancellation-safe. Dropping a subscription forgets it.
- A watch and its subscriptions are `!Send`: use them on the watch's thread. A subscription holds the watch, so if every `CommitWatch` clone is dropped, nobody can set it and a wait stays pending.

### A state machine that flushes lazily

Applied isn't always durable: a state machine that keeps what it applies in memtables and flushes them later would lose those writes if the log trimmed their entries and the process then crashed. Make them durable in `Hooks::before_trim` (see [Hooks](#hooks)), which runs before every automatic trim. On an `Err` the trim is skipped, and the trimmer tries again at the next change:

```rust
struct Flush(Rc<Db>);

impl fanwal::Hooks for Flush {
    async fn before_trim(&self, offset: u64) -> std::io::Result<()> {
        // Everything applied up to `offset` must survive a crash once the log lets go of it.
        self.0.flush().await   // an Err keeps the segments
    }
}

let log = Log::builder("/data/wal").commit_watch(&applied).hooks(Flush(db)).open().await?;
```

Log bytes are no stand-in for a flush: a write the state machine rejects (a failed version check, say) takes its whole value in the log and almost nothing in a memtable.

With a quorum commit watch (`LogBuilder::quorum_commit_watch`), opening discards a damaged tail of the last segment that starts past the quorum offset (a write a crash cut short) and zeroes it; damage at or below it, or any damage without a quorum watch, fails the open with `Corrupt`. This is the same in V1 and V2. `truncate` refuses a head at or below the quorum offset with `BelowCommit`, and with an applied watch (`LogBuilder::commit_watch`) `trim` goes no further than the applied offset.

## Hooks

`LogBuilder::hooks` takes your `Hooks`: async methods, each a no-op by default. [A state machine that flushes lazily](#a-state-machine-that-flushes-lazily) shows one.

- `before_trim(offset)` runs in the trimmer, beside the writer, before the sealed segments up to `offset` (at most the applied offset) go. An error skips that trim, is counted in `fanwal.trim.errors`, and the trimmer waits for the next seal or move of the applied offset.
- The others run in order from one queue on the log's thread, never on the writer's path: `on_recover(Recovery)` first, then `on_seal(SealedSegment)`, `after_trim(first_offset)`, `on_disk_full()` when the next segment found no room, `on_write_error(cause)` for each failed write or sync the log recovers from (and each failed try to recover), and `on_failed(cause)` once when the log stops for good.
- `close` and `delete` run what is queued, then drop the hooks (and the watches) before they return.

## Rewind and delete

- `log.truncate(head)` drops the entries at and after `head`. At or below the first offset it empties the log, which continues at `head`. Appends made after `truncate` is called fail with `Err(OutOfRange)` until it is done: it would drop them.
- `log.reset(offset, previous_crc)` empties the log, which goes on at `offset`; see [Snapshot install](#snapshot-install).
- `log.close()` writes what is pending; `log.delete()` also removes the directory. It renames it to `<dir>.deleting-<n>` and syncs the parent first, so a crash leaves the whole log or none of it, then removes the files off the thread. If that fails, `fanwal::remove(dir)` (or opening `dir` again) finishes it; `remove` also deletes a log that isn't open.

## Snapshot install

A follower that installed a snapshot up to `snapshot` goes on at `snapshot + 1`. In V1 its next record chains from the CRC of the leader's entry at `snapshot`, which the follower learns only from the first entry the leader sends after the snapshot (`previous_entry_crc`). Reset the log in place then:

```rust
// The first entry after the snapshot arrived, with the CRC it chains from.
log.reset(snapshot + 1, previous_crc).await?;   // V2 ignores the CRC
let meta = log.append(snapshot + 1, &entry).await?;   // the next offset is snapshot + 1
```

```mermaid
flowchart LR
    S[make reset-offset durable] --> R[remove the old segments, newest first]
    R --> N[rename it to the offset's segment, sync the directory]
    N --> A[take appends at offset]
```

- The log is emptied whatever `offset` is: below the head, at it, past it, or a log that is already empty.
- Every `Log` handle, and the cursors, watches and hooks, stay valid. A cursor below `offset` gets `Err(Trimmed)`, one past it `Err(OutOfRange)`, one at it waits for the new entries. `log.next_offset()` is `offset` once it returns. Appends made before the call are written first; appends made after it fail with `Err(OutOfRange)` until it is done.
- With a quorum watch, `offset` must be past the quorum offset (`Err(BelowCommit)` otherwise), as for `truncate`. The applied watch only moves forward: after a reset below it, the new log's sealed segments at or below it count as applied and are trimmed.
- A crash leaves the old log or the new empty one, never a mix and never neither: opening finishes a reset whose new segment is on disk.
- `previous_crc` is on disk only once an entry is. To reopen a V1 log that holds no entry since a reset, pass the CRC again with `.initial_crc(crc)`, or its chain starts from 0.
- No segment is sealed and no `after_trim` runs for the segments a reset removes.

Deleting the log and opening it again with `.initial_offset(offset)` and `.initial_crc(crc)` does the same, but the old `Log` is closed: every handle other parts of the program hold gets `Err(Closed)`, and its cursors end. Do that only when the log is held in one place.

| | `reset(offset, crc)` | `delete`, then `open` with `initial_offset` |
|---|---|---|
| handles, cursors, watches, hooks | stay valid | closed; open them again |
| a crash part way | the old log or the new empty one | the whole log, or none, then a new one at `initial_offset` |
| when | when the CRC is known (the first entry after the snapshot) | the log can be gone while the snapshot installs |

[compio]: https://github.com/compio-rs/compio
