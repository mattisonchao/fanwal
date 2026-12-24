---
name: formats
description: fanwal's two segment formats, V1 and V2, how to pick one, how a V1 log moves to V2, and how the Go WAL's format before V1 is read.
---

# Segment formats

A log writes its segments in one format, set with `LogBuilder::format`, and reads segments of either. Unset, a log keeps the format on disk and a new one is `Format::V2`; V1 moves to V2 only with an explicit `.format(Format::V2)`.

- **V2**, fanwal's own: each batch of appends is one record, framed into fragments in 32 KiB blocks with a CRC chained through the segment. Files are `<first offset, 20 digits>.seg`; trimmed files are kept as spares and reused.
- **V1**: one record per entry, `size | previous CRC | CRC | entry` (big-endian `u32`s). The CRC is CRC-32C continued from the previous record's, so it chains across segments; an `EntryMeta` carries it as `checksum`, and the CRC its record chains from as `previous_checksum` (for the first entry of a new log, its `initial_crc`). An append resolves to the same `EntryMeta` that `entry.meta()` reads back; `entry.checksum()` is a shortcut. Files are `<first offset>.txnx`, preallocated with zeros (one byte past `segment_size`); a sealed segment has `<first offset>.idxx`, the CRC then each entry's position. The index is written beside the writer after a roll-over (fanwal reads it only when it opens a log, and rebuilds one that is missing or damaged); trims, truncates and close wait for it, so a closed directory always has it for the Go WAL. V1 segments are under 4 GiB and never recycled.

Both go through the same writer, cache and cursors: in V1 a batch becomes several records written in one write.

```rust
use fanwal::{Commit, Format, Log};

struct Committed(Option<u64>);

impl Commit for Committed {
    async fn commit_offset(&self) -> Option<u64> {
        self.0
    }
}

# async fn example() -> Result<(), fanwal::Error> {
let log = Log::builder("/data/wal")
    .format(Format::V1)
    // In V1, a damaged record past the commit offset is a write a crash cut
    // short and is discarded; without a `Commit`, it fails the open. With
    // one, the log also trims itself up to it (see getting-started).
    .commit(Committed(Some(41)))
    .open()
    .await?;
// In V1 an append resolves to its record's CRC too.
let appended = log.append(b"entry").await?;
let mut cursor = log.cursor(appended.offset)?;
let entry = cursor.next().await?.expect("the entry");
assert_eq!(entry.checksum(), appended.checksum);
// Start over at an offset, the V1 chain from a given CRC: delete the log
// and make it again.
let seed = entry.checksum().unwrap_or(0);
log.delete().await?;
let log = Log::builder("/data/wal")
    .format(Format::V1)
    .initial_offset(1000)
    .initial_crc(seed)
    .open()
    .await?;
# drop(log);
# Ok(())
# }
```

## From V1 to V2

```mermaid
flowchart LR
    A[V1 segments] -- "open with Format::V2" --> B[last V1 segment sealed, its index written]
    B --> C[new segments in V2]
    C -- "trim" --> D[V2 only]
```

Moving is one-way and costs nothing at open: no segment is rewritten. Opening a directory that holds any V2 segment with `Format::V1` fails with `Error::InvalidOption`.
## The Go WAL's format before V1

A Go WAL directory can still hold segments of its format before V1 next to its V1 ones: `<first offset>.txn`, each record a big-endian `u32` size then the entry, with no CRC, and `<first offset>.idx`, each entry's position as a big-endian `u32` with no header. fanwal opens such a directory in place, with either format, and reads the old segments until they are trimmed. It never writes that format.

- Cursors read across them into the newer segments. Their entries have no checksum: `checksum` and `previous_checksum` are `None`. The V1 chain after them starts from 0, as in the Go WAL, so the first V1 entry's `previous_checksum` is `Some(0)`.
- When the last segment is a `.txn` one (the one the Go WAL was writing), opening seals it: it rebuilds its index from the segment, as the Go WAL does with the segment it reopens, writes it durably, and starts a new segment, in the log's format, at the head. The Go WAL would instead go on writing the `.txn` segment until it is full; it reads the directory fanwal leaves either way. A last `.txn` segment with no entry is replaced by the new one.
- Trimming deletes `.txn` segments and their `.idx`; they are never kept as spares.
- A truncate into a `.txn` segment removes the segments after it, zeroes it after the kept entries and rewrites its index (both durably), then starts a new segment at the new head. The Go WAL would write on in the `.txn` segment; the entries kept and read back are the same. A truncate at or before the first offset empties the log, as always.
- A `.txn` segment after a V1 or V2 one isn't a directory the Go WAL leaves: opening it fails with `Error::UnsupportedFormat`.

```mermaid
flowchart LR
    A["0.txn, 40.txn (Go WAL, before V1)"] -- "open" --> B["40.txn sealed, its .idx rebuilt"]
    B --> C["new segments: 90.txnx (V1) or V2"]
    C -- "trim" --> D["no .txn left"]
```
