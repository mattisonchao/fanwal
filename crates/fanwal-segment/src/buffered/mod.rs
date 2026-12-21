//! Buffered I/O through the page cache: the fallback where direct I/O isn't
//! supported.

mod segment;

pub use segment::BufferedSegment;
