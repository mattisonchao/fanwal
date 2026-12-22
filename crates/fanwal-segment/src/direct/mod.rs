//! Direct I/O (`O_DIRECT` on Linux, `F_NOCACHE` on macOS): segments written
//! in whole aligned pages, the aligned buffer they use, and the probe that
//! finds whether a file system supports it.

mod aligned_buf;
mod probe;
mod segment;

pub use aligned_buf::{AlignedBuf, PAGE_SIZE};
pub(crate) use probe::probe;
pub use segment::DirectSegment;
