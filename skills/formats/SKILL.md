---
name: formats
description: fanwal's two segment formats, V1 and V2, how to pick one, and how a V1 log moves to V2.
---

# Segment formats

A log writes its segments in one format, set with `LogBuilder::format` (default `Format::V2`), and reads segments of either.

- **V2**, fanwal's own: each batch of appends is one record, framed into fragments in 32 KiB blocks with a CRC chained through the segment. Files are `<first offset, 20 digits>.seg`; trimmed files are kept as spares and reused.
- **V1**: one record per entry, `size | previous CRC | CRC | entry` (big-endian `u32`s). The CRC is CRC-32C continued from the previous record's, so it chains across segments; an `EntryMeta` carries it as `checksum`, and the CRC its record chains from as `previous_checksum` (the reset seed for the first entry after `Log::reset`). An append resolves to the same `EntryMeta` that `entry.meta()` reads back; `entry.checksum()` is a shortcut. Files are `<first offset>.txnx`, preallocated with zeros (one byte past `segment_size`); a sealed segment has `<first offset>.idxx`, the CRC then each entry's position. The index is written beside the writer after a roll-over (fanwal reads it only when it opens a log, and rebuilds one that is missing or damaged); trims, truncates and close wait for it, so a closed directory always has it for the Go WAL. V1 segments are under 4 GiB and never recycled.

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
// Start over at an offset, the V1 chain from a given CRC.
log.reset(1000, entry.checksum().unwrap_or(0)).await?;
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

Moving is one-way and costs nothing at open: no segment is rewritten. Opening a directory that holds any V2 segment with `Format::V1` fails with `Error::InvalidOption`. A directory with files of the format before V1 (`.txn`, `.idx`) fails with `Error::UnsupportedFormat`.
