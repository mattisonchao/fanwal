use std::io;
use std::path::PathBuf;
use std::sync::Arc;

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
    /// The call would drop entries a quorum has committed.
    #[error("the offset is at or below the commit offset {commit}")]
    BelowCommit {
        /// The quorum commit offset.
        commit: u64,
    },
    /// The entry is larger than `max_entry_size`; nothing was written.
    #[error("an entry of {size} bytes is larger than {max}")]
    EntryTooLarge {
        /// The entry's size.
        size: usize,
        /// The largest entry the log takes.
        max: usize,
    },
    /// The disk had no room for the next segment. The appends that needed
    /// it fail with this error, and so do the appends made before the
    /// failure and not yet durable; nothing of theirs was written. The log
    /// stays open: the next append tries to start the segment again.
    #[error("the disk has no room for the next segment")]
    DiskFull,
    /// The log stopped: a write or sync of its files failed, or its writer
    /// task panicked. Every call after that fails with this error and the
    /// same cause; entries already durable can still be read. Reopen the
    /// log to go on.
    ///
    /// What stops the log: a failed write or sync while writing a batch of
    /// appends (with a segment roll-over and its directory sync), a failed
    /// [`truncate`](crate::Log::truncate), a failed last write in
    /// [`close`](crate::Log::close), or a panic in the writer task. A
    /// failed [`trim`](crate::Log::trim), a failed V1 index write, or a
    /// disk with no room for the next segment ([`Error::DiskFull`]),
    /// doesn't stop the log.
    #[error("the log stopped after a failure; reopen it")]
    Failed(#[source] Arc<io::Error>),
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
    /// The file system failed, and the log goes on: opening it, reading,
    /// or a [`trim`](crate::Log::trim); or an argument is invalid: an
    /// empty entry is [`InvalidInput`](io::ErrorKind::InvalidInput). A
    /// failure that stops the log is [`Error::Failed`] instead. A failed
    /// write of a V1 index file stops nothing: it is counted in
    /// `fanwal.index.errors`, and an open rebuilds the index.
    #[error(transparent)]
    Io(#[from] io::Error),
}

impl Error {
    /// A copy of the error, for each clone of an [`Append`](crate::Append)
    /// to resolve to. An I/O error keeps its kind and message; a failure
    /// shares its cause.
    pub(crate) fn duplicate(&self) -> Error {
        match self {
            Error::Trimmed { first } => Error::Trimmed { first: *first },
            Error::OutOfRange { head } => Error::OutOfRange { head: *head },
            Error::BelowCommit { commit } => Error::BelowCommit { commit: *commit },
            Error::EntryTooLarge { size, max } => Error::EntryTooLarge {
                size: *size,
                max: *max,
            },
            Error::DiskFull => Error::DiskFull,
            Error::Failed(cause) => Error::Failed(cause.clone()),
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

    /// The error as the cause of a failure that stops the log: an I/O
    /// error as it is, the cause of an earlier failure again, any other
    /// error wrapped in an I/O error.
    pub(crate) fn into_cause(self) -> Arc<io::Error> {
        match self {
            Error::Io(error) => Arc::new(error),
            Error::Failed(cause) => cause,
            other => Arc::new(io::Error::other(other)),
        }
    }

    /// Whether the error is the file system running out of space.
    pub(crate) fn is_storage_full(&self) -> bool {
        matches!(self, Error::Io(error) if error.kind() == io::ErrorKind::StorageFull)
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
