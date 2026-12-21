//! fanwal's record format: 32 KiB blocks, fragment headers, the chained CRC
//! and batch records. Pure code, with no I/O.
//!
//! A segment is a sequence of blocks. A record is split into fragments, none
//! crossing a block boundary; each fragment has an 11-byte header (masked
//! CRC, length, kind, log number). Each fragment's CRC continues from the
//! previous fragment's, so a missing, reordered or stale fragment breaks the
//! chain. A record's payload is a batch of entries.
//!
//! The code is laid out by layer: `record/` (blocks, fragments and the CRC
//! chain) and `batch/` (the entries inside a record).
//!
//! Internal to fanwal; its API may change in any release.

mod batch;
mod error;
mod record;

#[cfg(test)]
mod tests;

pub use batch::{
    BATCH_HEADER_SIZE, BatchBuilder, DecodedBatch, decode_batch, decode_varint, encode_varint,
};
pub use error::CodecError;
pub use record::{
    BLOCK_SIZE, End, Fragment, FragmentKind, HEADER_SIZE, RecordAssembler, RecordWriter, Step,
    block_remaining, chain_seed, fragment_crc, log_number, mask, next_fragment, unmask,
};
