//! Format V1: one entry per record, `size | previous CRC | CRC | payload`
//! (big-endian `u32`s), the CRC chained from record to record and across
//! segments; and the index file written when a segment is sealed, a CRC
//! then each entry's position.

mod index;
mod record;

#[cfg(test)]
#[path = "../tests/v1/support.rs"]
mod test_support;

pub use index::{INDEX_HEADER_SIZE, IndexError, decode_index, encode_index, index_position};
pub use record::{HEADER_SIZE, Record, Step, checksum, encode, next_record, next_record_unchecked};
