use std::path::Path;

use crate::direct::probe;
use crate::error::SegmentError;

/// How a log does its file I/O.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum IoMode {
    /// Direct I/O where the file system supports it, else buffered.
    #[default]
    Auto,
    /// Direct I/O (`O_DIRECT` on Linux, `F_NOCACHE` on macOS); opening fails
    /// where it isn't supported.
    Direct,
    /// Buffered I/O through the page cache.
    Buffered,
}

/// Whether a log in `dir` uses direct I/O, given `mode`. `Auto` and `Direct`
/// probe the directory's file system with a small direct write.
///
/// # Errors
///
/// [`SegmentError::DirectUnsupported`] when `mode` is `Direct` and the probe
/// fails; [`SegmentError::Io`] when the probe can't run at all.
pub async fn resolve_io_mode(dir: &Path, mode: IoMode) -> Result<bool, SegmentError> {
    match mode {
        IoMode::Buffered => Ok(false),
        IoMode::Direct => {
            if probe(dir).await? {
                Ok(true)
            } else {
                Err(SegmentError::DirectUnsupported {
                    dir: dir.to_path_buf(),
                })
            }
        }
        IoMode::Auto => probe(dir).await,
    }
}

#[cfg(test)]
#[path = "tests/io_mode.rs"]
mod tests;
