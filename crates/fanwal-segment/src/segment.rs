use crate::error::SegmentError;
use crate::reader::SegmentReader;

/// Whether a segment still takes appends.
#[allow(clippy::exhaustive_enums, reason = "a segment is one or the other")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SegmentKind {
    /// Sealed: full, or closed by a roll-over.
    ReadOnly,
    /// The one being appended to; at most one per log.
    ReadWrite,
}

/// A segment file: framed records appended at its end, each write durable
/// when it returns.
#[allow(
    async_fn_in_trait,
    reason = "a log and its segments live on one thread; callers never need Send"
)]
pub trait Segment: Sized {
    /// Whether it still takes appends.
    fn kind(&self) -> SegmentKind;

    /// The offset of its first entry, which names the file.
    fn base_offset(&self) -> u64;

    /// The offset of its last entry, or `None` while it holds none.
    fn last_offset(&self) -> Option<u64>;

    /// The bytes written and durable, from the start of the file.
    fn written(&self) -> u64;

    /// A reader of the file.
    fn reader(&self) -> SegmentReader;

    /// Appends `framed` bytes holding entries up to `last_offset`, and
    /// returns once they are durable.
    ///
    /// # Errors
    ///
    /// [`SegmentError::ReadOnly`] on a sealed segment, or when the write fails.
    async fn append(&mut self, framed: &[u8], last_offset: u64) -> Result<(), SegmentError>;

    /// Sets where a recovered segment's data ends, and its last entry.
    ///
    /// # Errors
    ///
    /// When the last partial page can't be read back.
    async fn restore(&mut self, written: u64, last_offset: Option<u64>)
    -> Result<(), SegmentError>;

    /// Drops everything from `position` on, which must be where a record
    /// starts: writes `zeros` zero bytes there and makes them durable. The
    /// segment then ends at `position` with `last_offset` as its last entry.
    ///
    /// # Errors
    ///
    /// When the write fails.
    async fn truncate(
        &mut self,
        position: u64,
        zeros: usize,
        last_offset: Option<u64>,
    ) -> Result<(), SegmentError>;

    /// Stops taking appends.
    fn seal(&mut self);

    /// Closes the file.
    ///
    /// # Errors
    ///
    /// When closing fails.
    async fn close(self) -> Result<(), SegmentError>;
}

/// How many bytes to zero at `position` in a V2 segment so that reading
/// there finds the end of the data: the header there, or past a block's
/// padding, the next block's first header.
#[must_use]
pub fn end_marker_len(position: u64) -> usize {
    let left = fanwal_codec::block_remaining(position);
    if left <= fanwal_codec::HEADER_SIZE {
        left + fanwal_codec::HEADER_SIZE
    } else {
        fanwal_codec::HEADER_SIZE
    }
}

#[cfg(test)]
#[path = "tests/segment.rs"]
mod tests;
