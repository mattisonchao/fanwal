use std::fmt;
use std::ops::{Deref, Range};

use crate::state::Storage;

/// One entry, as a cursor returns it.
///
/// It shares the cached chunk it lives in (no copy) and keeps that chunk in
/// memory while held, so drop it promptly. An entry whose record was split
/// across blocks was copied once, when it was read. Derefs to `[u8]`.
#[derive(Clone)]
pub struct Entry {
    offset: u64,
    storage: Storage,
    range: Range<usize>,
    checksum: Option<u32>,
}

impl Entry {
    pub(crate) fn new(
        offset: u64,
        storage: Storage,
        range: Range<usize>,
        checksum: Option<u32>,
    ) -> Entry {
        Entry {
            offset,
            storage,
            range,
            checksum,
        }
    }

    /// The entry's offset.
    #[must_use]
    pub fn offset(&self) -> u64 {
        self.offset
    }

    /// The entry's CRC in a V1 segment: the CRC-32C of its bytes continued
    /// from the previous entry's CRC, masked, as the record stores it.
    /// `None` in a V2 segment, whose CRC covers fragments, not entries.
    #[must_use]
    pub fn checksum(&self) -> Option<u32> {
        self.checksum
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
            .field("offset", &self.offset)
            .field("len", &self.len())
            .finish()
    }
}

#[cfg(test)]
#[path = "../tests/read/entry.rs"]
mod tests;
