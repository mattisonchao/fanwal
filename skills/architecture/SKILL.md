---
name: architecture
description: How fanwal writes, trims, caches and reads - the writer coroutine, batches, segment files, automatic trims, the cache, its buffer and eviction, cursors - and which settings to tune. Use when sizing a fanwal log or debugging its memory or latency.
---

# Architecture

```mermaid
flowchart LR
  A[append] -->|copy| B[Open batch]
  B --> W[Writer coroutine]
  W -->|one write, O_DSYNC| S[(Segment files)]
  W -->|written bytes| C[Cache]
  S -->|load + prefetch| C
  C --> C1[Cursor]
  C --> C2[Cursor]
  C --> C3[Cursor]
```

## Writes

- One writer coroutine per log owns the files. Appends copy into the open batch; the writer takes the whole batch, frames it as one record and writes it. Whatever arrives meanwhile is the next batch, so batches grow with load and there is no batch size to set.
- A write is durable when it completes: files are opened with `O_DSYNC` on Linux (`F_FULLFSYNC` follows each write on macOS).
- With direct I/O (`O_DIRECT` on Linux, `F_NOCACHE` on macOS, chosen by `IoMode::Auto` where the file system supports it) the last partial 4 KiB page stays in memory and each write rewrites it, followed by the new bytes, in one aligned write. Elsewhere (tmpfs, some overlay file systems) the buffered fallback writes only the new bytes.
- A failed write or sync fails its batch, and the appends after it not yet durable, with `Error::WriteFailed(cause)`; the head stays at the last durable entry. The writer then reopens the segment file, zeroes from the last durable entry as far as the failed write may have reached, syncs that and the directory, and takes appends again: the failed batch is written over, never synced again (fsyncgate). While that fails, appends fail too, and the writer tries again on the next one after a wait (10 ms doubling to 1 s). A truncate is planned from reads first and then applied by steps that can each be done again, so a failed one is finished the same way. No room for the next segment is `Error::DiskFull`: the appends waiting for it fail, nothing is written, and the next batch tries again.
- Only a panic in the writer task, a segment found corrupt while writing, or a broken invariant stops the log: every later call fails with `Error::Failed(cause)`, the same cause each time. Reopen it to recover.

## Segment files

- The log is a sequence of segment files, each named by the offset of its first entry (`00000000000000001024.seg` in V2; V1 is in [formats](../formats/SKILL.md)), `segment_size` bytes (64 MiB).
- A segment is 32 KiB blocks of fragments. Each fragment's CRC continues the chain from the one before, so a torn, missing or stale fragment ends the data. On open the last segment is scanned to where the chain ends; a sealed segment that breaks elsewhere is `Error::Corrupt`.
- `trim` keeps up to `recycle_segments` (2) deleted files as `free-*.seg` and reuses them for new segments: overwriting already-written blocks needs no file-system metadata update, so each durable write is cheaper.
- The next segment file is made ready ahead: once the segment being written is half full (late enough that the last roll-over's automatic trim has left its spare), a short task beside the writer opens a spare, or creates `next.seg` and sizes it. A roll-over then only renames it to the new segment's name; the directory sync that makes the name durable runs beside the first write in the new segment, and that write's appends resolve only once both are done. If it isn't ready yet the roll-over waits for it; if making it failed, the roll-over creates the segment itself. Neither fanwal nor the Go WAL reads `next.seg` as a segment; opening a log removes one left behind, and close removes it (a spare stays a spare).
- There is no index file: names give each segment's offsets, and each segment builds a small index in memory as it is read.
- Segments of the Go WAL's format before V1 (`.txn`) are read-only sealed segments in the same map, flagged as such: cursors read them with that format's parser, trims and truncates delete their files and `.idx`, and the writer never adopts one; when one is last at open, it is sealed and a new segment starts at the head ([formats](../formats/SKILL.md#the-go-wals-format-before-v1)).

## Trimming

- Trimming is by whole segments, run by the writer between batches like every change to the files, so it never races an append, a truncate. A segment goes from the log's state before its file is removed (or renamed to a spare), and the directory is synced after. A file that can't be removed puts its segment back and ends the trim there, so the files on disk never have a hole.
- `log.trim(before)` trims by hand. With an applied watch (`LogBuilder::commit_watch`), the log also trims itself: one long-lived trimmer task waits on the watch (a `CommitWatch`: an offset, a target and one waker) until it reaches the last entry of the oldest sealed segment, or for a seal when nothing is sealed, then queues a trim for the writer of the sealed segments wholly at or below the applied offset. A seal, a truncate or a trim wakes it to look again; a trim that removed nothing waits for the next change rather than retrying in a loop. No timer.
- File removal stays on the writer. `close` and `delete` stop and join the trimmer.
- Hooks (`LogBuilder::hooks`): `before_trim` runs in the trimmer before it queues a trim. The others go on one queue that one task runs in order on the log's thread (`on_recover`, `on_seal`, `after_trim`, `on_disk_full`, `on_write_error`, `on_failed`); the writer only pushes to it. `close` and `delete` run what is queued, join the task and drop the hooks.
- A segment not yet applied waits: about one segment more stays on disk than the applied offset needs.

## Truncating

- A truncate runs on the writer, after the appends made before them. Segments after the new head go newest first, so a crash leaves a shorter log, never a hole. A truncate that fails part way leaves the running log at what the disk holds, as reopening it would.
- A truncate at a batch boundary cuts the segment there and zeroes every old byte after the cut, so a record written there again can't chain on to the old ones. A truncate inside a batch first writes the entries it keeps into `cut.seg`, which a rename makes the segment starting at that batch (or the one it replaces, when the batch starts its segment); only then is the old segment zeroed from the batch on. A crash before the rename leaves the batch whole; opening the log removes `cut.seg`.
- A truncate into a `.txn` segment of the format before V1 never writes that format: it removes the segments after it, zeroes it after the cut and rewrites its index, both durably, then starts a new segment at the new head. A crash part way leaves the log as it was or shorter, never with a hole; when it leaves the `.txn` segment last, opening seals it again from its data.
- A reset, or a truncate to or below the first offset (both empty the log), makes its new segment first, durable, as `reset-<base>.seg` (`reset-<base>.pending` in V1, a name the Go WAL, which takes every `*.txnx` and `*.txn` for a segment, doesn't list); then the old segments go and it takes its name. Once that file exists emptying the log is decided: opening the log after a crash finishes it, so the log never forgets its head. Opening also finishes one left under the name 0.6 and 0.7 gave it, `reset-<base>.txnx`.
- Each truncate ends a generation of the log and records the head it ended at. An `Append` remembers the generation it was made in: when that generation has ended, its offset was durable if it is below the head the generation ended at, and otherwise it never will be.

## The cache

- One cache per log, of 256 KiB chunks (a segment's last chunk may be shorter), held in its thread's `Buffer` (by default one of the log's own, over 64 MiB of its own). Written bytes go into it; a cursor that misses loads the chunk from disk and prefetches `prefetch` (1) more while there is room. Every cursor reads the same copy.
- Each cursor holds a ref on the chunk with its next entry. While there is room the cache keeps everything; when memory runs out it evicts the unreferenced chunk with the earliest offset. So cursors at the head share memory and never touch the disk, and a slow cursor reads from disk without pushing out what the fast ones need.
- A cursor idle for longer than `cursor_ttl` (30 s) gives up its ref when the cache needs room; its next read goes to disk if its chunk was evicted.
- Referenced chunks are never evicted, so held `Entry` values and idle cursors can take a buffer over its memory: the limit is soft. Drop entries promptly.

### Permits and buffers

Memory is one `Permits` per process (`Send + Sync`: one atomic counter of free bytes) and one `Buffer` per thread, given to each log of the thread with `LogBuilder::buffer(&buffer)`. A `Buffer` is `!Send`, like a `Log`.

```mermaid
flowchart LR
  P[Permits: one counter per process] --> B1[Buffer: thread 1]
  P --> B2[Buffer: thread 2]
  B1 --> A[log 0]
  B1 --> B[log 1]
  B1 -->|permits out| E[evict from the log holding the most:\nits earliest unreferenced chunk, and reuse it]
```

- A buffer takes its minimum (`BufferBuilder::min`, two chunks by default) from the permits once, when it is built, and fails if it isn't free. Inside the minimum, caching and evicting touch no atomic. Above it, each chunk takes memory with one relaxed compare-and-swap, and chunks removed above the minimum give theirs back.
- When the compare-and-swap fails, the buffer evicts one of its own chunks and reuses its memory. Memory never moves between threads at runtime and no thread wakes another; an idle thread keeps what it took.
- Each log keeps its own chunks, keyed as before; the buffer only counts them together. Closing, deleting, truncating or trimming a log drops only its chunks, and dropping its last handle gives back whatever it held.
- When an insert doesn't fit, the log that holds the most memory gives up its earliest unreferenced chunk, and so on until it fits (on a tie, the inserting log makes room from its own). A log under its fair share keeps its chunks while a busy one churns through its own, so one catch-up reader can't flush every other log's tail. With one log this is exactly the eviction above.
- If that isn't enough, cursors idle past their log's `cursor_ttl`, in every log, give up their refs, and eviction runs again.
- Lookups stay per log and per chunk: sharing adds no work per entry.
- Opening a log warms the cache only with what its buffer has room for when the log opens (at least two chunks).

## Sizing

| Setting | Default | Raise it when |
|---|---|---|
| `Permits::new` | 64 MiB a log | cursors behind the head read from disk too often |
| `segment_size` | 64 MiB | there are very many segments; lower it to trim in smaller steps (whole 32 KiB blocks, at least 64 KiB) |
| `prefetch` | 1 | catch-up cursors wait on disk reads |
| `max_entry_size` | none | an optional cap; an entry can be up to about a segment (`segment_size` - 12 in V1) |

A process with many logs gives them one `Permits` and each thread one `Buffer`; see above.
