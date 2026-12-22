use compio::BufResult;
use compio::fs::File;
use compio::io::AsyncWriteAtExt;

use crate::direct::{AlignedBuf, PAGE_SIZE};
use crate::error::SegmentError;
use crate::file::sync_after_write;
use crate::reader::SegmentReader;
use crate::segment::{Segment, SegmentKind};

/// A segment file written with direct I/O (`O_DIRECT` on Linux, `F_NOCACHE`
/// on macOS), with each write made durable when it must be (`O_DSYNC` on
/// Linux, `F_FULLFSYNC` on macOS).
///
/// Direct writes must cover whole pages, so the segment keeps the last
/// partial page in memory and rewrites it, followed by the new bytes, in one
/// aligned write. Reads bypass the page cache.
#[derive(Debug)]
pub struct DirectSegment {
    file: File,
    base: u64,
    last_offset: Option<u64>,
    written: u64,
    kind: SegmentKind,
    sync: bool,
    tail: AlignedBuf,
    write_buf: Option<AlignedBuf>,
}

impl DirectSegment {
    pub(crate) fn new(file: File, base: u64, sync: bool) -> DirectSegment {
        DirectSegment {
            file,
            base,
            last_offset: None,
            written: 0,
            kind: SegmentKind::ReadWrite,
            sync,
            tail: AlignedBuf::with_capacity(PAGE_SIZE),
            write_buf: None,
        }
    }

    fn partial(&self) -> usize {
        usize::try_from(self.written % PAGE_SIZE as u64).expect("a page offset fits in usize")
    }

    /// Reads the last partial page back into `tail`.
    async fn load_tail(&mut self) -> Result<(), SegmentError> {
        let partial = self.partial();
        self.tail.clear();
        if partial > 0 {
            let page_start = self.written - partial as u64;
            let reader = SegmentReader::new(self.file.clone(), true);
            let page = reader.read_aligned(page_start, PAGE_SIZE).await?;
            self.tail.extend_from_slice(&page.as_slice()[..partial]);
        }
        Ok(())
    }

    /// Writes the partial page followed by `extra` at the start of that page.
    /// With `advance`, the segment then ends after `extra`.
    async fn write_tail(&mut self, extra: &[u8], advance: bool) -> Result<(), SegmentError> {
        if self.kind == SegmentKind::ReadOnly {
            return Err(SegmentError::ReadOnly { base: self.base });
        }
        let partial = self.partial();
        let page_start = self.written - partial as u64;
        let aligned = (partial + extra.len()).div_ceil(PAGE_SIZE) * PAGE_SIZE;
        let mut buffer = match self.write_buf.take() {
            Some(buffer) if buffer.capacity() >= aligned => buffer,
            _ => AlignedBuf::with_capacity(aligned),
        };
        buffer.clear();
        buffer.extend_from_slice(self.tail.as_slice());
        buffer.extend_from_slice(extra);
        buffer.resize(aligned);
        let BufResult(result, buffer) = self.file.write_all_at(buffer, page_start).await;
        let result = match result {
            Ok(()) => sync_after_write(&self.file, self.sync).await,
            Err(error) => Err(error),
        };
        if result.is_ok() && advance {
            let written = self.written + extra.len() as u64;
            let new_partial =
                usize::try_from(written % PAGE_SIZE as u64).expect("a page offset fits in usize");
            let from =
                usize::try_from(written - page_start).expect("a write fits in usize") - new_partial;
            self.tail.clear();
            self.tail
                .extend_from_slice(&buffer.as_slice()[from..from + new_partial]);
            self.written = written;
        }
        self.write_buf = Some(buffer);
        Ok(result?)
    }
}

impl Segment for DirectSegment {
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
        SegmentReader::new(self.file.clone(), true)
    }

    async fn append(&mut self, framed: &[u8], last_offset: u64) -> Result<(), SegmentError> {
        self.write_tail(framed, true).await?;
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
        self.load_tail().await
    }

    async fn truncate(
        &mut self,
        position: u64,
        zeros: usize,
        last_offset: Option<u64>,
    ) -> Result<(), SegmentError> {
        self.restore(position, last_offset).await?;
        let zeros = vec![0; zeros];
        self.write_tail(&zeros, false).await
    }

    fn seal(&mut self) {
        self.kind = SegmentKind::ReadOnly;
        self.write_buf = None;
    }

    async fn close(self) -> Result<(), SegmentError> {
        Ok(self.file.close().await?)
    }
}

#[cfg(test)]
#[path = "../tests/direct/segment.rs"]
mod tests;
