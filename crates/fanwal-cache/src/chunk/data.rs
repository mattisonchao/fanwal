use std::cell::Cell;
use std::fmt;

use crate::chunk::buf::ChunkBuf;

/// The size of a chunk: 256 KiB, eight 32 KiB blocks. The last chunk of a
/// segment may be shorter.
pub const CHUNK_SIZE: usize = 256 << 10;

/// Which bytes a chunk holds: chunk `index` of the segment whose first entry
/// is `segment`. Keys sort in offset order.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ChunkKey {
    segment: u64,
    index: u64,
}

impl ChunkKey {
    /// The key of chunk `index` of the segment with base offset `segment`.
    #[must_use]
    pub fn new(segment: u64, index: u64) -> ChunkKey {
        ChunkKey { segment, index }
    }

    /// The segment's base offset.
    #[must_use]
    pub fn segment(&self) -> u64 {
        self.segment
    }

    /// The chunk's index in the segment.
    #[must_use]
    pub fn index(&self) -> u64 {
        self.index
    }
}

/// A chunk of a segment's bytes. Its filled bytes never change; the writer
/// may append after them until the chunk is full.
pub struct Chunk {
    key: ChunkKey,
    buf: ChunkBuf,
    verified: Cell<usize>,
}

impl Chunk {
    /// An empty chunk that the writer fills, up to `capacity` bytes.
    #[must_use]
    pub fn with_capacity(key: ChunkKey, capacity: usize) -> Chunk {
        Chunk {
            key,
            buf: ChunkBuf::with_capacity(capacity),
            verified: Cell::new(0),
        }
    }

    /// A chunk holding `bytes`, read from disk.
    #[must_use]
    pub fn from_vec(key: ChunkKey, bytes: Vec<u8>) -> Chunk {
        Chunk {
            key,
            buf: ChunkBuf::from_vec(bytes),
            verified: Cell::new(0),
        }
    }

    /// Which bytes it holds.
    #[must_use]
    pub fn key(&self) -> ChunkKey {
        self.key
    }

    /// The filled bytes.
    #[must_use]
    pub fn bytes(&self) -> &[u8] {
        self.buf.bytes()
    }

    /// How many bytes are filled.
    #[must_use]
    pub fn len(&self) -> usize {
        self.buf.bytes().len()
    }

    /// Whether no byte is filled.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The memory it takes.
    #[must_use]
    pub fn capacity(&self) -> usize {
        self.buf.capacity()
    }

    /// Appends `bytes` after the filled ones. Slices of the filled bytes
    /// stay valid.
    ///
    /// # Panics
    ///
    /// If they don't fit in the capacity.
    pub fn append(&self, bytes: &[u8]) {
        self.buf.append(bytes);
    }

    /// How many bytes from the start are known to check out: whole records
    /// whose checksums were verified, or bytes the writer encoded itself.
    /// Readers may skip checking the records inside them.
    #[must_use]
    pub fn verified(&self) -> usize {
        self.verified.get()
    }

    /// Records that the bytes `from..to` check out. They extend the verified
    /// bytes only if they start inside them or right after; otherwise there
    /// would be a gap, and nothing changes.
    pub fn mark_verified(&self, from: usize, to: usize) {
        let verified = self.verified.get();
        if from <= verified && to > verified {
            self.verified.set(to.min(self.len()));
        }
    }
}

impl fmt::Debug for Chunk {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Chunk")
            .field("key", &self.key)
            .field("len", &self.len())
            .field("capacity", &self.capacity())
            .finish()
    }
}

#[cfg(test)]
#[path = "../tests/chunk/data.rs"]
mod tests;
