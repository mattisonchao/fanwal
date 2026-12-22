use compio::BufResult;
use compio::fs::File;
use compio::io::AsyncWriteAtExt;

use crate::error::SegmentError;
use crate::file::sync_after_write;
use crate::reader::SegmentReader;
use crate::segment::{Segment, SegmentKind};

/// A segment file written through the page cache: the fallback where direct
/// I/O isn't supported (tmpfs, some overlay file systems, macOS).
///
/// It writes only the new bytes, unaligned. Writes are durable through
/// `O_DSYNC` on Linux and `F_FULLFSYNC` on macOS.
#[derive(Debug)]
pub struct BufferedSegment {
    file: File,
    base: u64,
    last_offset: Option<u64>,
    written: u64,
    kind: SegmentKind,
    sync: bool,
    buffer: Option<Vec<u8>>,
}

impl BufferedSegment {
    pub(crate) fn new(file: File, base: u64, sync: bool) -> BufferedSegment {
        BufferedSegment {
            file,
            base,
            last_offset: None,
            written: 0,
            kind: SegmentKind::ReadWrite,
            sync,
            buffer: None,
        }
    }

    async fn write_at_end(&mut self, bytes: &[u8]) -> Result<(), SegmentError> {
        if self.kind == SegmentKind::ReadOnly {
            return Err(SegmentError::ReadOnly { base: self.base });
        }
        let mut buffer = self.buffer.take().unwrap_or_default();
        buffer.clear();
        buffer.extend_from_slice(bytes);
        let BufResult(result, buffer) = self.file.write_all_at(buffer, self.written).await;
        self.buffer = Some(buffer);
        result?;
        Ok(sync_after_write(&self.file, self.sync).await?)
    }
}

impl Segment for BufferedSegment {
    fn kind(&self) -> SegmentKind {
        self.kind
    }

    fn base_offset(&self) -> u64 {
        self.base
    }

    fn last_offset(&self) -> Option<u64> {
        self.last_offset
    }

    fn written(&self) -> u64 {
        self.written
    }

    fn reader(&self) -> SegmentReader {
        SegmentReader::new(self.file.clone(), false)
    }

    async fn append(&mut self, framed: &[u8], last_offset: u64) -> Result<(), SegmentError> {
        self.write_at_end(framed).await?;
        self.written += framed.len() as u64;
        self.last_offset = Some(last_offset);
        Ok(())
    }

    async fn restore(
        &mut self,
        written: u64,
        last_offset: Option<u64>,
    ) -> Result<(), SegmentError> {
        self.written = written;
        self.last_offset = last_offset;
        Ok(())
    }

    async fn truncate(
        &mut self,
        position: u64,
        zeros: usize,
        last_offset: Option<u64>,
    ) -> Result<(), SegmentError> {
        self.restore(position, last_offset).await?;
        let zeros = vec![0; zeros];
        self.write_at_end(&zeros).await
    }

    fn seal(&mut self) {
        self.kind = SegmentKind::ReadOnly;
        self.buffer = None;
    }

    async fn close(self) -> Result<(), SegmentError> {
        Ok(self.file.close().await?)
    }
}

#[cfg(test)]
#[path = "../tests/buffered/segment.rs"]
mod tests;
