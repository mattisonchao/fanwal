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
mod prepared;
mod reader;
mod segment;

#[cfg(test)]
#[path = "tests/support.rs"]
mod test_support;

pub use any::AnySegment;
pub use buffered::BufferedSegment;
pub use direct::{AlignedBuf, DirectSegment, PAGE_SIZE};
pub use error::SegmentError;
pub use file::{
    FileName, create_dir_durable, cut_path, list_dir, next_path, old_v1_reset_path,
    parse_file_name, read_index_file, remove_dir_all, remove_file_if_exists, reset_path,
    segment_path, spare_path, sync_dir, v0_index_path, v0_segment_path, v1_index_path,
    v1_reset_path, v1_segment_path, write_index_file, write_index_file_durable,
};
pub use io_mode::{IoMode, resolve_io_mode};
pub use prepared::PreparedFile;
pub use reader::SegmentReader;
pub use segment::{Segment, SegmentKind, end_marker_len};
