use std::io;
use std::path::PathBuf;

/// What can go wrong with a segment file.
#[must_use]
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum SegmentError {
    /// `IoMode::Direct` was asked for, and the file system doesn't support
    /// direct I/O.
    #[error("direct I/O is not supported in {}", dir.display())]
    DirectUnsupported {
        /// The log's directory.
        dir: PathBuf,
    },
    /// A write to a sealed segment.
    #[error("segment {base} is read-only")]
    ReadOnly {
        /// The segment's base offset.
        base: u64,
    },
    /// The file system failed.
    #[error(transparent)]
    Io(#[from] io::Error),
}
