//! fanwal's segment files: the [`Segment`] trait, with a direct I/O
//! implementation ([`DirectSegment`]) and a buffered fallback
//! ([`StandardSegment`]).
//!
//! A segment file is named by the offset of its first entry and holds framed
//! records (see `fanwal-codec`). The log hands a segment framed bytes; each
//! implementation handles its own alignment and makes each write durable
//! before it returns.
//!
//! Internal to fanwal; its API may change in any release.

mod aligned_buf;
mod any;
mod direct;
mod error;
mod files;
mod io_mode;
mod reader;
mod segment;
mod standard;

pub use aligned_buf::{AlignedBuf, PAGE_SIZE};
pub use any::AnySegment;
pub use direct::DirectSegment;
pub use error::SegmentError;
pub use files::{FileName, parse_file_name, segment_path, spare_path, sync_dir};
pub use io_mode::{IoMode, resolve_io_mode};
pub use reader::SegmentReader;
pub use segment::{Segment, SegmentKind};
pub use standard::StandardSegment;
