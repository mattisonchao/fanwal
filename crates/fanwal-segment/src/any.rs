use std::path::Path;

use compio::fs::File;

use crate::buffered::BufferedSegment;
use crate::direct::DirectSegment;
use crate::error::SegmentError;
use crate::file::{open_segment_file, sync_dir};
use crate::reader::SegmentReader;
use crate::segment::{Segment, SegmentKind};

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
    Buffered(BufferedSegment),
}

impl AnySegment {
    /// Creates the segment file at `path` in `dir`, whose first entry is
    /// `base`, at least `len` bytes long (zeros), and makes it and its name
    /// durable.
    /// With `spare`, that file is renamed to `path` and reused instead.
    ///
    /// # Errors
    ///
    /// When the file system fails.
    pub async fn create(
        dir: &Path,
        path: &Path,
        base: u64,
        len: u64,
        direct: bool,
        sync: bool,
        spare: Option<&Path>,
    ) -> Result<AnySegment, SegmentError> {
        if let Some(old) = spare {
            compio::fs::rename(old, path).await?;
        }
        let file = open_segment_file(path, true, direct, sync).await?;
        if file.metadata().await?.len() < len {
            file.set_len(len).await?;
            file.sync_all().await?;
        }
        sync_dir(dir).await?;
        Ok(AnySegment::from_file(file, base, direct, sync))
    }

    /// Opens the existing segment file at `path`, whose first entry is
    /// `base`, to recover it and append to it. A file shorter than `len` is
    /// extended with zeros.
    ///
    /// # Errors
    ///
    /// When the file system fails.
    pub async fn open(
        path: &Path,
        base: u64,
        len: u64,
        direct: bool,
        sync: bool,
    ) -> Result<AnySegment, SegmentError> {
        let file = open_segment_file(path, false, direct, sync).await?;
        if file.metadata().await?.len() < len {
            file.set_len(len).await?;
            file.sync_all().await?;
        }
        Ok(AnySegment::from_file(file, base, direct, sync))
    }

    pub(crate) fn from_file(file: File, base: u64, direct: bool, sync: bool) -> AnySegment {
        if direct {
            AnySegment::Direct(DirectSegment::new(file, base, sync))
        } else {
            AnySegment::Buffered(BufferedSegment::new(file, base, sync))
        }
    }
}

impl Segment for AnySegment {
    fn kind(&self) -> SegmentKind {
        match self {
            AnySegment::Direct(segment) => segment.kind(),
            AnySegment::Buffered(segment) => segment.kind(),
        }
    }

    fn base_offset(&self) -> u64 {
        match self {
            AnySegment::Direct(segment) => segment.base_offset(),
            AnySegment::Buffered(segment) => segment.base_offset(),
        }
    }

    fn last_offset(&self) -> Option<u64> {
        match self {
            AnySegment::Direct(segment) => segment.last_offset(),
            AnySegment::Buffered(segment) => segment.last_offset(),
        }
    }

    fn written(&self) -> u64 {
        match self {
            AnySegment::Direct(segment) => segment.written(),
            AnySegment::Buffered(segment) => segment.written(),
        }
    }

    fn reader(&self) -> SegmentReader {
        match self {
            AnySegment::Direct(segment) => segment.reader(),
            AnySegment::Buffered(segment) => segment.reader(),
        }
    }

    async fn append(&mut self, framed: &[u8], last_offset: u64) -> Result<(), SegmentError> {
        match self {
            AnySegment::Direct(segment) => segment.append(framed, last_offset).await,
            AnySegment::Buffered(segment) => segment.append(framed, last_offset).await,
        }
    }

    async fn restore(
        &mut self,
        written: u64,
        last_offset: Option<u64>,
    ) -> Result<(), SegmentError> {
        match self {
            AnySegment::Direct(segment) => segment.restore(written, last_offset).await,
            AnySegment::Buffered(segment) => segment.restore(written, last_offset).await,
        }
    }

    async fn truncate(
        &mut self,
        position: u64,
        zeros: usize,
        last_offset: Option<u64>,
    ) -> Result<(), SegmentError> {
        match self {
            AnySegment::Direct(segment) => segment.truncate(position, zeros, last_offset).await,
            AnySegment::Buffered(segment) => segment.truncate(position, zeros, last_offset).await,
        }
    }

    fn seal(&mut self) {
        match self {
            AnySegment::Direct(segment) => segment.seal(),
            AnySegment::Buffered(segment) => segment.seal(),
        }
    }

    async fn close(self) -> Result<(), SegmentError> {
        match self {
            AnySegment::Direct(segment) => segment.close().await,
            AnySegment::Buffered(segment) => segment.close().await,
        }
    }
}

#[cfg(test)]
#[path = "tests/any.rs"]
mod tests;
