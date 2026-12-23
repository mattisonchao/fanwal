use std::collections::VecDeque;

use fanwal_codec::v0;
use fanwal_codec::v1;
use fanwal_segment::SegmentReader;

use crate::error::Error;

/// Reads a V1 segment's records in order, straight from disk: to recover
/// the segment being written, to rebuild a sealed segment's index, and to
/// find where a truncate cuts.
pub(crate) struct V1Scanner {
    reader: SegmentReader,
    chunk_size: usize,
    /// Records must end by here: the segment size for the segment being
    /// written, the file's length for a sealed one.
    limit: u64,
    position: u64,
    offset: u64,
    /// File bytes from `buffer_start`, a chunk boundary, in whole chunks
    /// until the file ends.
    buffer: Vec<u8>,
    buffer_start: u64,
    file_ended: bool,
    /// The last chunks read, kept to warm the cache.
    kept: VecDeque<(u64, Vec<u8>)>,
    keep: usize,
    /// Reads from disk, and their bytes.
    reads: (u64, u64),
    /// Reads V0 records.
    v0: bool,
}

/// A record the scanner read.
#[derive(Clone, Copy, Debug)]
pub(crate) struct V1Scanned {
    pub(crate) offset: u64,
    pub(crate) position: u64,
    pub(crate) size: u64,
    pub(crate) previous: u32,
    pub(crate) crc: u32,
}

impl V1Scanned {
    /// Where the record ends.
    pub(crate) fn end(&self) -> u64 {
        self.position + self.size
    }
}

/// What the scanner found at its position.
pub(crate) enum V1Scan {
    Record(V1Scanned),
    /// A zero size, or no room for a header before the limit.
    End,
    /// A record whose CRC fails or that runs past the limit.
    Bad,
}

impl V1Scanner {
    /// A scanner starting at `position`, where the record with `offset` is,
    /// keeping up to `keep` of the chunks it reads.
    pub(crate) fn new(
        reader: SegmentReader,
        chunk_size: usize,
        limit: u64,
        position: u64,
        offset: u64,
        keep: usize,
    ) -> V1Scanner {
        V1Scanner {
            reader,
            chunk_size,
            limit,
            position,
            offset,
            buffer: Vec::new(),
            buffer_start: 0,
            file_ended: false,
            kept: VecDeque::new(),
            keep,
            reads: (0, 0),
            v0: false,
        }
    }

    /// The same scanner, reading V0 records. They have no CRC: only one
    /// that runs past the limit is [`V1Scan::Bad`].
    pub(crate) fn v0(mut self) -> V1Scanner {
        self.v0 = true;
        self
    }

    /// The position of the next record.
    pub(crate) fn position(&self) -> u64 {
        self.position
    }

    /// The offset of the next record.
    pub(crate) fn offset(&self) -> u64 {
        self.offset
    }

    /// How many reads the scanner made from disk, and their bytes.
    pub(crate) fn reads(&self) -> (u64, u64) {
        self.reads
    }

    /// The chunks kept, oldest first, by index.
    pub(crate) fn take_kept(&mut self) -> VecDeque<(u64, Vec<u8>)> {
        std::mem::take(&mut self.kept)
    }

    /// The next record.
    pub(crate) async fn next(&mut self) -> Result<V1Scan, Error> {
        let header_size = if self.v0 {
            v0::HEADER_SIZE
        } else {
            v1::HEADER_SIZE
        };
        if self.position + header_size as u64 > self.limit {
            return Ok(V1Scan::End);
        }
        let mut need = header_size;
        loop {
            let (offset, position) = (self.offset, self.position);
            let v0 = self.v0;
            let bytes = self.fill(need).await?;
            let step = if v0 {
                v0::next_record(bytes)
            } else {
                v1::next_record(bytes)
            };
            match step {
                v1::Step::Record(record) => {
                    let scanned = V1Scanned {
                        offset,
                        position,
                        size: record.size as u64,
                        previous: record.previous,
                        crc: record.crc,
                    };
                    self.position += scanned.size;
                    self.offset += 1;
                    return Ok(V1Scan::Record(scanned));
                }
                v1::Step::End => return Ok(V1Scan::End),
                v1::Step::Corrupt => return Ok(V1Scan::Bad),
                v1::Step::Continues(total) => {
                    // Past the limit, or the file ended first.
                    if self.position.saturating_add(total as u64) > self.limit || total <= need {
                        return Ok(V1Scan::Bad);
                    }
                    need = total;
                }
            }
        }
    }

    /// The bytes from the scanner's position, at least `need` of them
    /// unless the file ends first.
    pub(crate) async fn fill(&mut self, need: usize) -> Result<&[u8], Error> {
        let chunk = self.chunk_size as u64;
        let end = self.buffer_start + self.buffer.len() as u64;
        if self.position < self.buffer_start || self.position > end {
            self.buffer.clear();
            self.buffer_start = self.position - self.position % chunk;
            self.file_ended = false;
        }
        let first_needed = self.position - self.position % chunk;
        if first_needed > self.buffer_start {
            let drop = usize::try_from(first_needed - self.buffer_start)
                .expect("inside the buffer")
                .min(self.buffer.len());
            self.buffer.drain(..drop);
            self.buffer_start = first_needed;
        }
        let want = self.position + need as u64;
        while !self.file_ended && self.buffer_start + (self.buffer.len() as u64) < want {
            let at = self.buffer_start + self.buffer.len() as u64;
            let bytes = self.reader.read_available(at, self.chunk_size).await?;
            self.reads.0 += 1;
            self.reads.1 += bytes.len() as u64;
            if bytes.len() < self.chunk_size {
                self.file_ended = true;
            }
            if self.keep > 0 && !bytes.is_empty() {
                if self.kept.len() == self.keep {
                    self.kept.pop_front();
                }
                self.kept.push_back((at / chunk, bytes.clone()));
            }
            self.buffer.extend_from_slice(&bytes);
        }
        let from = usize::try_from(self.position - self.buffer_start).expect("inside the buffer");
        Ok(self.buffer.get(from..).unwrap_or_default())
    }
}

#[cfg(test)]
#[path = "../tests/read/v1_scanner.rs"]
mod tests;
