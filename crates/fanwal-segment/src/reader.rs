use std::path::Path;

use compio::BufResult;
use compio::fs::File;
use compio::io::AsyncReadAtExt;

use crate::aligned_buf::{AlignedBuf, PAGE_SIZE};
use crate::error::SegmentError;
use crate::files::open_read_only;

/// Reads a segment file. Cheap to clone; clones share the file.
#[derive(Clone, Debug)]
pub struct SegmentReader {
    file: File,
    direct: bool,
}

impl SegmentReader {
    pub(crate) fn new(file: File, direct: bool) -> SegmentReader {
        SegmentReader { file, direct }
    }

    /// Opens the segment file at `path` for reading.
    ///
    /// # Errors
    ///
    /// When the file can't be opened.
    pub async fn open(path: &Path, direct: bool) -> Result<SegmentReader, SegmentError> {
        let file = open_read_only(path, direct).await?;
        Ok(SegmentReader { file, direct })
    }

    /// Reads `len` bytes at `position`. With direct I/O both must be
    /// multiples of [`PAGE_SIZE`].
    ///
    /// # Errors
    ///
    /// When the read fails, including when the file ends first.
    ///
    /// # Panics
    ///
    /// With direct I/O, if `position` or `len` isn't page-aligned.
    pub async fn read(&self, position: u64, len: usize) -> Result<Vec<u8>, SegmentError> {
        if self.direct {
            assert!(
                position.is_multiple_of(PAGE_SIZE as u64) && len.is_multiple_of(PAGE_SIZE),
                "a direct read of {len} bytes at {position} isn't page-aligned"
            );
        }
        let page = self
            .read_aligned(position, len.div_ceil(PAGE_SIZE) * PAGE_SIZE)
            .await?;
        let mut bytes = Vec::with_capacity(len);
        bytes.extend_from_slice(&page.as_slice()[..len]);
        Ok(bytes)
    }

    /// Reads `len` bytes, a multiple of [`PAGE_SIZE`], at `position` into an
    /// aligned buffer.
    pub(crate) async fn read_aligned(
        &self,
        position: u64,
        len: usize,
    ) -> Result<AlignedBuf, SegmentError> {
        let buffer = AlignedBuf::with_capacity(len);
        debug_assert_eq!(buffer.capacity(), len, "an aligned read of whole pages");
        let BufResult(result, buffer) = self.file.read_exact_at(buffer, position).await;
        result?;
        Ok(buffer)
    }
}
