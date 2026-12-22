use std::io;
use std::path::PathBuf;

use fanwal_segment::SegmentError;

/// What can go wrong with a log.
#[must_use]
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The offset is below the first offset on disk.
    #[error("the offset is below the first offset {first}")]
    Trimmed {
        /// The first offset on disk.
        first: u64,
    },
    /// The offset is past the head.
    #[error("the offset is past the head {head}")]
    OutOfRange {
        /// The offset the next durable entry will get.
        head: u64,
    },
    /// The entry is larger than `max_entry_size`; nothing was written.
    #[error("an entry of {size} bytes is larger than {max}")]
    EntryTooLarge {
        /// The entry's size.
        size: usize,
        /// The largest entry the log takes.
        max: usize,
    },
    /// A write failed earlier; the log accepts no more appends. Reopen it.
    #[error("an earlier write failed; reopen the log")]
    Failed,
    /// The log is closed.
    #[error("the log is closed")]
    Closed,
    /// `open` was called outside a compio runtime.
    #[error("open() was called outside a compio runtime")]
    NoRuntime,
    /// A builder setting can't work.
    #[error("invalid {name}: {reason}")]
    InvalidOption {
        /// The setting.
        name: &'static str,
        /// Why it can't work.
        reason: String,
    },
    /// A segment is damaged where data must be: a record fails its CRC, ends
    /// early or is missing, or a V1 index can't be read or rebuilt.
    #[error("segment {segment} is corrupt at byte {position}")]
    Corrupt {
        /// The segment's base offset.
        segment: u64,
        /// Where in the segment.
        position: u64,
    },
    /// The directory holds segments of a format fanwal doesn't read: the
    /// format before V1 (`.txn` and `.idx` files, with no CRC).
    #[error("{} is in the format before V1, which fanwal doesn't read", file.display())]
    UnsupportedFormat {
        /// The first such file.
        file: PathBuf,
    },
    /// The file system failed.
    #[error(transparent)]
    Io(#[from] io::Error),
}

impl From<SegmentError> for Error {
    fn from(error: SegmentError) -> Error {
        match error {
            SegmentError::DirectUnsupported { dir } => Error::InvalidOption {
                name: "io_mode",
                reason: format!("direct I/O is not supported in {}", dir.display()),
            },
            SegmentError::Io(error) => Error::Io(error),
            other => Error::Io(io::Error::other(other)),
        }
    }
}

#[cfg(test)]
#[path = "tests/error.rs"]
mod tests;
