use std::path::Path;

use compio::fs::File;

use crate::direct::DirectSegment;
use crate::error::SegmentError;
use crate::files::{open_segment_file, segment_path, spare_path, sync_dir};
use crate::reader::SegmentReader;
use crate::segment::{Segment, SegmentKind};
use crate::standard::StandardSegment;

/// A segment of either kind. A log picks one kind when it opens, and every
/// segment of the log has it.
#[allow(
    clippy::exhaustive_enums,
    reason = "there are exactly two implementations"
)]
#[derive(Debug)]
pub enum AnySegment {
    /// Direct I/O.
    Direct(DirectSegment),
    /// The buffered fallback.
    Standard(StandardSegment),
}

impl AnySegment {
    /// Creates the segment whose first entry is `base` in `dir`, `size`
    /// bytes long, and makes its name durable. With `spare`, the spare that
    /// was the segment with that base is renamed and reused instead.
    ///
    /// # Errors
    ///
    /// When the file system fails.
    pub async fn create(
        dir: &Path,
        base: u64,
        size: u64,
        direct: bool,
        sync: bool,
        spare: Option<u64>,
    ) -> Result<AnySegment, SegmentError> {
        let path = segment_path(dir, base);
        if let Some(old) = spare {
            compio::fs::rename(spare_path(dir, old), &path).await?;
        }
        let file = open_segment_file(&path, true, direct, sync).await?;
        if file.metadata().await?.len() < size {
            file.set_len(size).await?;
        }
        sync_dir(dir).await?;
        Ok(AnySegment::from_file(file, base, direct, sync))
    }

    /// Opens the existing segment whose first entry is `base`, to recover it
    /// and append to it. A file shorter than `size` is extended.
    ///
    /// # Errors
    ///
    /// When the file system fails.
    pub async fn open(
        dir: &Path,
        base: u64,
        size: u64,
        direct: bool,
        sync: bool,
    ) -> Result<AnySegment, SegmentError> {
        let file = open_segment_file(&segment_path(dir, base), false, direct, sync).await?;
        if file.metadata().await?.len() < size {
            file.set_len(size).await?;
            file.sync_all().await?;
        }
        Ok(AnySegment::from_file(file, base, direct, sync))
    }

    fn from_file(file: File, base: u64, direct: bool, sync: bool) -> AnySegment {
        if direct {
            AnySegment::Direct(DirectSegment::new(file, base, sync))
        } else {
            AnySegment::Standard(StandardSegment::new(file, base, sync))
        }
    }
}

impl Segment for AnySegment {
    fn kind(&self) -> SegmentKind {
        match self {
            AnySegment::Direct(segment) => segment.kind(),
            AnySegment::Standard(segment) => segment.kind(),
        }
    }

    fn base_offset(&self) -> u64 {
        match self {
            AnySegment::Direct(segment) => segment.base_offset(),
            AnySegment::Standard(segment) => segment.base_offset(),
        }
    }

    fn last_offset(&self) -> Option<u64> {
        match self {
            AnySegment::Direct(segment) => segment.last_offset(),
            AnySegment::Standard(segment) => segment.last_offset(),
        }
    }

    fn written(&self) -> u64 {
        match self {
            AnySegment::Direct(segment) => segment.written(),
            AnySegment::Standard(segment) => segment.written(),
        }
    }

    fn reader(&self) -> SegmentReader {
        match self {
            AnySegment::Direct(segment) => segment.reader(),
            AnySegment::Standard(segment) => segment.reader(),
        }
    }

    async fn append(&mut self, framed: &[u8], last_offset: u64) -> Result<(), SegmentError> {
        match self {
            AnySegment::Direct(segment) => segment.append(framed, last_offset).await,
            AnySegment::Standard(segment) => segment.append(framed, last_offset).await,
        }
    }

    async fn restore(
        &mut self,
        written: u64,
        last_offset: Option<u64>,
    ) -> Result<(), SegmentError> {
        match self {
            AnySegment::Direct(segment) => segment.restore(written, last_offset).await,
            AnySegment::Standard(segment) => segment.restore(written, last_offset).await,
        }
    }

    async fn truncate(
        &mut self,
        position: u64,
        last_offset: Option<u64>,
    ) -> Result<(), SegmentError> {
        match self {
            AnySegment::Direct(segment) => segment.truncate(position, last_offset).await,
            AnySegment::Standard(segment) => segment.truncate(position, last_offset).await,
        }
    }

    fn seal(&mut self) {
        match self {
            AnySegment::Direct(segment) => segment.seal(),
            AnySegment::Standard(segment) => segment.seal(),
        }
    }

    async fn close(self) -> Result<(), SegmentError> {
        match self {
            AnySegment::Direct(segment) => segment.close().await,
            AnySegment::Standard(segment) => segment.close().await,
        }
    }
}
