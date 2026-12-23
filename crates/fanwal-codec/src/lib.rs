//! fanwal's segment formats. Pure code, with no I/O.
//!
//! **V2**, fanwal's own: a segment is a sequence of 32 KiB blocks. A record
//! is split into fragments, none crossing a block boundary; each fragment
//! has an 11-byte header (masked CRC, length, kind, log number). Each
//! fragment's CRC continues from the previous fragment's, so a missing,
//! reordered or stale fragment breaks the chain. A record's payload is a
//! batch of entries. Its items are at the crate root.
//!
//! **V1**, in [`v1`]: one entry per record, a 12-byte header (size, previous
//! CRC, CRC), the CRC chained across segments, and an index file per sealed
//! segment.
//!
//! **V0**, in [`v0`]: the Go WAL's format before V1, read only: one entry
//! per record after a 4-byte size, no CRC, and an index file of bare
//! positions.
//!
//! The code is laid out by format: `v0/`, `v1/`, and `v2/` with `record/` (blocks,
//! fragments and the CRC chain) and `batch/` (the entries inside a record).
//!
//! Internal to fanwal; its API may change in any release.

mod error;
pub mod v0;
pub mod v1;
mod v2;

pub use error::CodecError;
pub use v2::batch::{
    BATCH_HEADER_SIZE, BatchBuilder, DecodedBatch, decode_batch, decode_varint, encode_varint,
};
pub use v2::record::{
    BLOCK_SIZE, End, Fragment, FragmentKind, HEADER_SIZE, RecordAssembler, RecordWriter, Step,
    block_remaining, chain_seed, fragment_crc, log_number, mask, next_fragment,
    next_fragment_unchecked, unmask,
};
