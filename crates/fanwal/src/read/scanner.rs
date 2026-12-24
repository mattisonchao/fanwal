use std::collections::VecDeque;

use fanwal_codec::{BLOCK_SIZE, End, RecordAssembler, Step, log_number, next_fragment};
use fanwal_segment::SegmentReader;

use crate::error::Error;
use crate::state::IndexPoint;

/// Reads a segment's records in order, straight from disk: at open, to find
/// where the last segment ends, and to find the record a truncate cuts.
pub(crate) struct Scanner {
    reader: SegmentReader,
    base: u64,
    chunk_size: usize,
    segment_size: u64,
    position: u64,
    crc: u32,
    buffer: Vec<u8>,
    buffer_start: u64,
    assembler: RecordAssembler,
    record_start: IndexPoint,
    /// Where the last complete record ends, and the chain value there.
    end: (u64, u32),
    /// The last chunks read, kept to warm the cache.
    kept: VecDeque<(u64, Vec<u8>)>,
    keep: usize,
    /// Reads made from disk, and their bytes.
    reads: (u64, u64),
    /// The data ended in damage: a fragment that breaks the chain, or a
    /// record cut short.
    damaged: bool,
}

/// A record the scanner read.
pub(crate) struct Scanned {
    /// Where the record (or the padding before it) starts, and the chain
    /// value there.
    pub(crate) start: IndexPoint,
    pub(crate) payload: Vec<u8>,
}

impl Scanner {
    /// A scanner of the segment with `base`, starting at `from` and keeping
    /// up to `keep` of the chunks it reads.
    pub(crate) fn new(
        reader: SegmentReader,
        base: u64,
        chunk_size: usize,
        segment_size: u64,
        from: IndexPoint,
        keep: usize,
    ) -> Scanner {
        Scanner {
            reader,
            base,
            chunk_size,
            segment_size,
            position: from.position,
            crc: from.crc,
            buffer: Vec::new(),
            buffer_start: 0,
            assembler: RecordAssembler::new(),
            record_start: from,
            end: (from.position, from.crc),
            kept: VecDeque::new(),
            keep,
            reads: (0, 0),
            damaged: false,
        }
    }

    /// Where the last complete record ends, and the chain value there.
    pub(crate) fn end(&self) -> (u64, u32) {
        self.end
    }

    /// Whether the data ended in damage rather than where nothing was
    /// written: a torn write, or corruption. Known once
    /// [`next_record`](Scanner::next_record) returned `None`.
    pub(crate) fn damaged(&self) -> bool {
        self.damaged
    }

    /// How many reads the scanner made from disk, and their bytes.
    pub(crate) fn reads(&self) -> (u64, u64) {
        self.reads
    }

    /// The chunks kept, oldest first, by index.
    pub(crate) fn take_kept(&mut self) -> VecDeque<(u64, Vec<u8>)> {
        std::mem::take(&mut self.kept)
    }

    /// The next complete record, or `None` where the data ends.
    pub(crate) async fn next_record(&mut self) -> Result<Option<Scanned>, Error> {
        let log = log_number(self.base);
        loop {
            if self.position >= self.segment_size {
                self.damaged = self.assembler.is_partial();
                return Ok(None);
            }
            let buffer_end = self.buffer_start + self.buffer.len() as u64;
            if self.position < self.buffer_start || self.position >= buffer_end {
                self.load(self.position / self.chunk_size as u64).await?;
            }
            let at = usize::try_from(self.position - self.buffer_start).expect("inside a chunk");
            match next_fragment(&self.buffer[at..], self.position, self.crc, log) {
                Step::Padding(skip) => self.position += skip as u64,
                Step::End(end) => {
                    self.damaged = matches!(end, End::Corrupt | End::Incomplete)
                        || self.assembler.is_partial();
                    return Ok(None);
                }
                Step::Fragment(fragment) => {
                    if !self.assembler.is_partial() {
                        self.record_start = IndexPoint {
                            first_offset: 0,
                            position: self.position,
                            crc: self.crc,
                        };
                    }
                    self.position += fragment.size as u64;
                    self.crc = fragment.crc;
                    match self.assembler.push(fragment.kind, fragment.payload) {
                        Ok(true) => {
                            self.end = (self.position, self.crc);
                            return Ok(Some(Scanned {
                                start: self.record_start,
                                payload: self.assembler.take(),
                            }));
                        }
                        Ok(false) => {}
                        // Out of order fragments end the data, as a break in
                        // the chain does.
                        Err(_) => {
                            self.damaged = true;
                            return Ok(None);
                        }
                    }
                }
            }
        }
    }

    async fn load(&mut self, index: u64) -> Result<(), Error> {
        let start = index * self.chunk_size as u64;
        // The segment's last chunk may be shorter.
        let len = usize::try_from(self.segment_size.saturating_sub(start))
            .map_or(self.chunk_size, |left| {
                left.next_multiple_of(BLOCK_SIZE).min(self.chunk_size)
            });
        // A sealed segment written with a smaller `segment_size` ends sooner.
        let bytes = self.reader.read_available(start, len).await?;
        self.reads.0 += 1;
        self.reads.1 += bytes.len() as u64;
        if self.keep > 0 {
            if self.kept.len() == self.keep {
                self.kept.pop_front();
            }
            self.kept.push_back((index, bytes.clone()));
        }
        self.buffer = bytes;
        self.buffer_start = start;
        Ok(())
    }
}

#[cfg(test)]
#[path = "../tests/read/scanner.rs"]
mod tests;
