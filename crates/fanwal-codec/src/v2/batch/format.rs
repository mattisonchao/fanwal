use std::ops::Range;

use crate::error::CodecError;
use crate::v2::batch::{decode_varint, encode_varint};

/// The fixed header of a batch payload: the first entry's offset (8 bytes)
/// and the number of entries (4), little-endian.
pub const BATCH_HEADER_SIZE: usize = 12;

/// Builds the payload of a batch record: the header, then each entry as a
/// variable-length size followed by its bytes.
#[derive(Clone, Debug)]
pub struct BatchBuilder {
    first_offset: u64,
    buffer: Vec<u8>,
    ends: Vec<usize>,
    /// The entries' own bytes, without their size prefixes.
    entry_bytes: usize,
}

impl BatchBuilder {
    /// An empty batch whose first entry will have `first_offset`.
    #[must_use]
    pub fn new(first_offset: u64) -> BatchBuilder {
        BatchBuilder {
            first_offset,
            buffer: vec![0; BATCH_HEADER_SIZE],
            ends: Vec::new(),
            entry_bytes: 0,
        }
    }

    /// The bytes of the entries themselves: what was pushed, without the
    /// header and the size before each entry.
    #[must_use]
    pub fn entry_bytes(&self) -> usize {
        self.entry_bytes
    }

    /// The first entry's offset.
    #[must_use]
    pub fn first_offset(&self) -> u64 {
        self.first_offset
    }

    /// The number of entries.
    #[must_use]
    pub fn len(&self) -> usize {
        self.ends.len()
    }

    /// Whether the batch holds no entry.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.ends.is_empty()
    }

    /// The last entry's offset, or `None` for an empty batch.
    #[must_use]
    pub fn last_offset(&self) -> Option<u64> {
        (!self.ends.is_empty()).then(|| self.first_offset + (self.ends.len() as u64 - 1))
    }

    /// The payload's size with the first `count` entries.
    #[must_use]
    pub fn payload_len(&self, count: usize) -> usize {
        match count {
            0 => BATCH_HEADER_SIZE,
            count => self.ends[count - 1],
        }
    }

    /// Adds an entry.
    pub fn push(&mut self, entry: &[u8]) {
        encode_varint(entry.len() as u64, &mut self.buffer);
        self.buffer.extend_from_slice(entry);
        self.ends.push(self.buffer.len());
        self.entry_bytes += entry.len();
    }

    /// The entries' bytes, in offset order.
    pub fn entries(&self) -> impl Iterator<Item = &[u8]> + '_ {
        let mut start = BATCH_HEADER_SIZE;
        self.ends.iter().map(move |end| {
            let (_, taken) =
                decode_varint(&self.buffer[start..]).expect("the batch wrote the size");
            let entry = &self.buffer[start + taken..*end];
            start = *end;
            entry
        })
    }

    /// Keeps the first `count` entries and returns a batch with the rest.
    ///
    /// # Panics
    ///
    /// If `count` is larger than the number of entries.
    #[must_use]
    pub fn split_off(&mut self, count: usize) -> BatchBuilder {
        assert!(
            count <= self.ends.len(),
            "split_off({count}) of a batch of {} entries",
            self.ends.len()
        );
        let mut rest = BatchBuilder::new(self.first_offset + count as u64);
        let cut = self.payload_len(count);
        let mut start = cut;
        for end in &self.ends[count..] {
            let (size, prefix) =
                decode_varint(&self.buffer[start..*end]).expect("each entry starts with its size");
            debug_assert_eq!(
                start + prefix + size as usize,
                *end,
                "an entry's size and end"
            );
            rest.entry_bytes += *end - start - prefix;
            start = *end;
        }
        self.entry_bytes -= rest.entry_bytes;
        rest.buffer.extend_from_slice(&self.buffer[cut..]);
        let shift = cut - BATCH_HEADER_SIZE;
        rest.ends = self.ends[count..].iter().map(|end| end - shift).collect();
        self.buffer.truncate(cut);
        self.ends.truncate(count);
        rest
    }

    /// The finished payload.
    #[must_use]
    pub fn finish(&mut self) -> &[u8] {
        let count = u32::try_from(self.ends.len()).expect("a batch holds fewer than 2^32 entries");
        self.buffer[0..8].copy_from_slice(&self.first_offset.to_le_bytes());
        self.buffer[8..12].copy_from_slice(&count.to_le_bytes());
        &self.buffer
    }
}

/// A decoded batch payload.
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodedBatch {
    /// The first entry's offset.
    pub first_offset: u64,
    /// Where each entry's bytes are in the payload, in offset order.
    pub entries: Vec<Range<usize>>,
}

/// Decodes a batch payload.
///
/// # Errors
///
/// [`CodecError::Batch`] when the payload is malformed.
pub fn decode_batch(payload: &[u8]) -> Result<DecodedBatch, CodecError> {
    let header = payload
        .get(..BATCH_HEADER_SIZE)
        .ok_or(CodecError::Batch("shorter than its header"))?;
    let first_offset = u64::from_le_bytes(header[0..8].try_into().expect("eight bytes"));
    let count = u32::from_le_bytes(header[8..12].try_into().expect("four bytes"));
    // Each entry takes at least its one-byte size, so don't reserve room for
    // more entries than there are bytes left: a corrupt count can be 2^32 - 1.
    let room = (payload.len() - BATCH_HEADER_SIZE).min(count as usize);
    let mut entries = Vec::with_capacity(room);
    let mut position = BATCH_HEADER_SIZE;
    for _ in 0..count {
        let (size, taken) = decode_varint(&payload[position..])
            .ok_or(CodecError::Batch("an entry size is cut short"))?;
        position += taken;
        let size = usize::try_from(size).map_err(|_| CodecError::Batch("an entry is too large"))?;
        let end = position
            .checked_add(size)
            .filter(|end| *end <= payload.len())
            .ok_or(CodecError::Batch("an entry runs past the payload"))?;
        entries.push(position..end);
        position = end;
    }
    if position != payload.len() {
        return Err(CodecError::Batch("bytes left after the last entry"));
    }
    Ok(DecodedBatch {
        first_offset,
        entries,
    })
}

#[cfg(test)]
#[path = "../../tests/v2/batch/format.rs"]
mod tests;
