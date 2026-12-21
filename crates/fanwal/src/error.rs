use std::io;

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
    /// A segment failed its CRC chain somewhere other than the tail.
    #[error("segment {segment} is corrupt at byte {position}")]
    Corrupt {
        /// The segment's base offset.
        segment: u64,
        /// Where in the segment.
        position: u64,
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
