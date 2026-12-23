//! Format V0: the Go WAL's format before V1, read only. One entry per
//! record, `size | payload` (a big-endian `u32` size), with no CRC; and the
//! index file of a sealed segment, each entry's position with no header.
//! Segments are named `<first offset>.txn`, their indexes
//! `<first offset>.idx`.

mod index;
mod record;

#[cfg(test)]
#[path = "../tests/v0/support.rs"]
mod test_support;

pub use index::{decode_index, encode_index};
pub use record::{HEADER_SIZE, next_record};
