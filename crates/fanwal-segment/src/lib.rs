//! fanwal's segment files: the [`Segment`] trait, with a direct I/O
//! implementation ([`DirectSegment`]) and a buffered fallback
//! ([`BufferedSegment`]).
//!
//! A segment file is named by the offset of its first entry and holds framed
//! records (see `fanwal-codec`). The log hands a segment framed bytes; each
//! implementation handles its own alignment and makes each write durable
//! before it returns.
//!
//! The code is laid out by I/O mode:
//!
//! - `direct/`: [`DirectSegment`], [`AlignedBuf`] and the probe behind
//!   [`IoMode::Auto`];
//! - `buffered/`: [`BufferedSegment`];
//! - `file/`: what both share: file names, opening and syncing.
//!
//! Internal to fanwal; its API may change in any release.

mod any;
mod buffered;
mod direct;
mod error;
mod file;
mod io_mode;
mod reader;
mod segment;

pub use any::AnySegment;
pub use buffered::BufferedSegment;
pub use direct::{AlignedBuf, DirectSegment, PAGE_SIZE};
pub use error::SegmentError;
pub use file::{
    FileName, list_dir, parse_file_name, remove_dir_all, segment_path, spare_path, sync_dir,
};
pub use io_mode::{IoMode, resolve_io_mode};
pub use reader::SegmentReader;
pub use segment::{Segment, SegmentKind};
