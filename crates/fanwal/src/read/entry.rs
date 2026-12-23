use std::fmt;
use std::ops::{Deref, Range};

use crate::state::Storage;

/// What a log knows of an entry besides its bytes: its offset and, in V1,
/// the CRCs of its record. An [`append`](crate::Log::append) resolves to it
/// once the entry is durable, and [`Entry::meta`] gives the same for an
/// entry read back.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EntryMeta {
    /// The entry's offset.
    pub offset: u64,
    /// The record's CRC in V1: the CRC-32C of the entry's bytes continued
    /// from the previous record's, masked, as the record stores it. `None`
    /// in V2, whose CRC covers fragments, not entries, and in a segment of
    /// the format before V1, which has none.
    pub checksum: Option<u32>,
    /// The previous record's CRC as this V1 record stores it: the previous
    /// entry's `checksum`, or for the first entry after a
    /// [`reset`](crate::Log::reset), the checksum it was given (0 for the
    /// first entry of a new log, and for the first after segments of the
    /// format before V1). `None` in V2 and before V1.
    pub previous_checksum: Option<u32>,
}

impl EntryMeta {
    /// The entry at `offset`, with its V1 record's previous CRC and its own.
    pub(crate) fn new(offset: u64, checksums: Option<(u32, u32)>) -> EntryMeta {
        EntryMeta {
            offset,
            checksum: checksums.map(|(_, crc)| crc),
            previous_checksum: checksums.map(|(previous, _)| previous),
        }
    }
}

/// One entry, as a cursor returns it: its [`EntryMeta`] and its bytes.
///
/// It shares the cached chunk it lives in (no copy) and keeps that chunk in
/// memory while held, so drop it promptly. An entry whose record was split
/// across blocks was copied once, when it was read. Derefs to `[u8]`.
#[derive(Clone)]
pub struct Entry {
    meta: EntryMeta,
    storage: Storage,
    range: Range<usize>,
}

impl Entry {
    pub(crate) fn new(meta: EntryMeta, storage: Storage, range: Range<usize>) -> Entry {
        Entry {
            meta,
            storage,
            range,
        }
    }

    /// The entry's offset and V1 record CRCs: the same [`EntryMeta`] its
    /// append resolved to.
    #[must_use]
    pub fn meta(&self) -> EntryMeta {
        self.meta
    }

    /// The entry's offset; `meta().offset`.
    #[must_use]
    pub fn offset(&self) -> u64 {
        self.meta.offset
    }

    /// The entry's CRC in a V1 segment; `meta().checksum`.
    #[must_use]
    pub fn checksum(&self) -> Option<u32> {
        self.meta.checksum
    }
}

impl Deref for Entry {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        &self.storage.bytes()[self.range.clone()]
    }
}

impl AsRef<[u8]> for Entry {
    fn as_ref(&self) -> &[u8] {
        self
    }
}

impl fmt::Debug for Entry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Entry")
            .field("offset", &self.meta.offset)
            .field("len", &self.len())
            .finish()
    }
}

#[cfg(test)]
#[path = "../tests/read/entry.rs"]
mod tests;
