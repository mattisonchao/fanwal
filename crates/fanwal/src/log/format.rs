use std::fmt;
use std::path::{Path, PathBuf};
use std::rc::Rc;

use fanwal_segment::{segment_path, v1_segment_path};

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

    /// The length of a new segment file: V1 files have one byte past the
    /// segment's end, as V1 files always have.
    pub(crate) fn file_len(self, segment_size: u64) -> u64 {
        match self {
            Format::V1 => segment_size + 1,
            Format::V2 => segment_size,
        }
    }
}

/// The caller's commit offset, asked for when the segment being written is
/// recovered: in V1 a damaged record past it is discarded rather than
/// failing the open.
#[derive(Clone)]
pub(crate) struct CommitOffset(pub(crate) Rc<dyn Fn() -> Option<u64>>);

impl CommitOffset {
    /// The offset; `None` when nothing is committed.
    pub(crate) fn get(&self) -> Option<u64> {
        (self.0)()
    }
}

impl fmt::Debug for CommitOffset {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("CommitOffset")
    }
}

#[cfg(test)]
#[path = "../tests/log/format.rs"]
mod tests;
