use crate::v2::record::{
    BLOCK_SIZE, FragmentKind, HEADER_SIZE, block_remaining, chain_seed, fragment_crc, mask,
};

/// Frames records into fragments, continuing a segment's CRC chain.
///
/// The writer tracks the position in the segment where the next byte goes,
/// and the chain value after the last fragment. When fewer than a header's
/// bytes (plus one) are left in a block, it zero-fills them and moves to the
/// next block.
#[derive(Clone, Debug)]
pub struct RecordWriter {
    log_number: u32,
    position: u64,
    crc: u32,
}

impl RecordWriter {
    /// A writer at the start of an empty segment with `log_number`.
    #[must_use]
    pub fn new(log_number: u32) -> RecordWriter {
        RecordWriter::resume(log_number, 0, chain_seed(log_number))
    }

    /// A writer that continues a segment at `position`, where the chain value
    /// is `crc`.
    #[must_use]
    pub fn resume(log_number: u32, position: u64, crc: u32) -> RecordWriter {
        RecordWriter {
            log_number,
            position,
            crc,
        }
    }

    /// The segment's log number.
    #[must_use]
    pub fn log_number(&self) -> u32 {
        self.log_number
    }

    /// The position the next byte goes to.
    #[must_use]
    pub fn position(&self) -> u64 {
        self.position
    }

    /// The chain value after the last fragment written.
    #[must_use]
    pub fn crc(&self) -> u32 {
        self.crc
    }

    /// How many bytes [`write`](RecordWriter::write) would add for a payload
    /// of `payload_len` bytes, padding and headers included.
    #[must_use]
    pub fn encoded_len(&self, payload_len: usize) -> usize {
        let mut position = self.position;
        let mut rest = payload_len;
        let mut total = 0;
        loop {
            let left = block_remaining(position);
            if left <= HEADER_SIZE {
                total += left;
                position += left as u64;
                continue;
            }
            let take = rest.min(left - HEADER_SIZE);
            total += HEADER_SIZE + take;
            position += (HEADER_SIZE + take) as u64;
            rest -= take;
            if rest == 0 {
                return total;
            }
        }
    }

    /// The most bytes [`encoded_len`](RecordWriter::encoded_len) can return
    /// for `payload_len`, wherever the writer is.
    #[must_use]
    pub fn max_encoded_len(payload_len: usize) -> usize {
        let per_block = BLOCK_SIZE - HEADER_SIZE;
        let fragments = payload_len / per_block + 2;
        payload_len + fragments * HEADER_SIZE + HEADER_SIZE
    }

    /// Appends the fragments of a record holding `payload` to `out`.
    pub fn write(&mut self, payload: &[u8], out: &mut Vec<u8>) {
        let mut rest = payload;
        let mut first = true;
        loop {
            let left = block_remaining(self.position);
            if left <= HEADER_SIZE {
                out.resize(out.len() + left, 0);
                self.position += left as u64;
                continue;
            }
            let take = rest.len().min(left - HEADER_SIZE);
            let last = take == rest.len();
            let kind = match (first, last) {
                (true, true) => FragmentKind::Full,
                (true, false) => FragmentKind::First,
                (false, true) => FragmentKind::Last,
                (false, false) => FragmentKind::Middle,
            };
            let (fragment, remaining) = rest.split_at(take);
            let crc = fragment_crc(self.crc, kind, self.log_number, fragment);
            let length = u16::try_from(take).expect("a fragment fits in a block");
            out.extend_from_slice(&mask(crc).to_le_bytes());
            out.extend_from_slice(&length.to_le_bytes());
            out.push(kind.as_byte());
            out.extend_from_slice(&self.log_number.to_le_bytes());
            out.extend_from_slice(fragment);
            self.position += (HEADER_SIZE + take) as u64;
            self.crc = crc;
            rest = remaining;
            first = false;
            if last {
                return;
            }
        }
    }
}

#[cfg(test)]
#[path = "../../tests/v2/record/writer.rs"]
mod tests;
