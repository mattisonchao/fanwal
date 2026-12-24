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
    /// The directory holds a segment fanwal can't read: one of the Go WAL's
    /// format before V1 (`.txn`) after a V1 or V2 segment. fanwal reads
    /// `.txn` segments only before the newer ones, as the Go WAL leaves
    /// them (see [`Format::V1`](crate::Format::V1)).
    #[error("{} is in the format before V1 and comes after a newer segment", file.display())]
    UnsupportedFormat {
        /// The first such file.
        file: PathBuf,
    },
    /// The file system failed, or an argument is invalid: an empty entry is
    /// [`InvalidInput`](io::ErrorKind::InvalidInput).
    ///
    /// Some of these failures also stop the log: then
    /// [`Log::status`](crate::Log::status) is
    /// [`LogStatus::Failed`](crate::LogStatus::Failed), every later call
    /// fails with [`Error::Failed`], and the log must be reopened. They are
    /// a failed write or sync of the log's files: writing a batch of appends
    /// (with a segment roll-over and its directory sync),
    /// [`truncate`](crate::Log::truncate),
    /// [`reset`](crate::Log::reset), and the last write of
    /// [`close`](crate::Log::close). A failed [`trim`](crate::Log::trim)
    /// leaves the log open. Check `status()` after an `Io` error to tell
    /// which happened. A failed write of a V1 index file stops nothing: it
    /// is counted in `fanwal.index.errors`, and an open rebuilds the index.
    #[error(transparent)]
    Io(#[from] io::Error),
}

impl Error {
    /// A copy of the error, for each clone of an [`Append`](crate::Append)
    /// to resolve to. An I/O error keeps its kind and message.
    pub(crate) fn duplicate(&self) -> Error {
        match self {
            Error::Trimmed { first } => Error::Trimmed { first: *first },
            Error::OutOfRange { head } => Error::OutOfRange { head: *head },
            Error::EntryTooLarge { size, max } => Error::EntryTooLarge {
                size: *size,
                max: *max,
            },
            Error::Failed => Error::Failed,
            Error::Closed => Error::Closed,
            Error::NoRuntime => Error::NoRuntime,
            Error::InvalidOption { name, reason } => Error::InvalidOption {
                name,
                reason: reason.clone(),
            },
            Error::Corrupt { segment, position } => Error::Corrupt {
                segment: *segment,
                position: *position,
            },
            Error::UnsupportedFormat { file } => Error::UnsupportedFormat { file: file.clone() },
            Error::Io(error) => Error::Io(io::Error::new(error.kind(), error.to_string())),
        }
    }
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
