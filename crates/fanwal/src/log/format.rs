use std::path::{Path, PathBuf};

use fanwal_segment::{reset_path, segment_path, v1_reset_path, v1_segment_path};

/// The format of the segments a log writes. A log reads segments of either
/// format; see [`LogBuilder::format`](crate::LogBuilder::format) for how a
/// directory moves from V1 to V2.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum Format {
    /// One entry per record: a 12-byte header (size, previous CRC, CRC, as
    /// big-endian `u32`s) then the entry. The CRC chains from each record to
    /// the next, across segments. Segments are named `<first offset>.txnx`,
    /// are preallocated with zeros and end at a zero size; each sealed
    /// segment has an index file, `<first offset>.idxx`, with every
    /// entry's position. Segments are at most 4 GiB and never recycled.
    ///
    /// A V1 directory may also start with segments of the Go WAL's format
    /// before V1 (`<first offset>.txn`: a 4-byte size then the entry, no
    /// CRC; indexes `<first offset>.idx`, bare positions). fanwal reads them
    /// and never writes them: their entries have no checksum, the V1 chain
    /// after them starts from 0, and trimming deletes them. When the last
    /// segment is one (the one the Go WAL was writing), opening seals it and
    /// writes on in a new segment; a truncate into one cuts it there and
    /// does the same.
    V1,
    /// fanwal's own format: batches of entries framed into fragments in
    /// 32 KiB blocks, with a CRC chained through each segment. Segments are
    /// named `<first offset, 20 digits>.seg`.
    #[default]
    V2,
}

impl Format {
    /// The path of the segment with `base` offset in `dir`.
    pub(crate) fn segment_path(self, dir: &Path, base: u64) -> PathBuf {
        match self {
            Format::V1 => v1_segment_path(dir, base),
            Format::V2 => segment_path(dir, base),
        }
    }

    /// Where a reset makes the segment with `base` offset in `dir`, before
    /// the old segments are gone and it takes its name.
    pub(crate) fn reset_path(self, dir: &Path, base: u64) -> PathBuf {
        match self {
            Format::V1 => v1_reset_path(dir, base),
            Format::V2 => reset_path(dir, base),
        }
    }

    /// The length of a new segment file: V1 files have one byte past the
    /// segment's end, as V1 files always have.
    pub(crate) fn file_len(self, segment_size: u64) -> u64 {
        match self {
            Format::V1 => segment_size + 1,
            Format::V2 => segment_size,
        }
    }
}

#[cfg(test)]
#[path = "../tests/log/format.rs"]
mod tests;
