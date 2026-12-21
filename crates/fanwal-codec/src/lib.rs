//! fanwal's record format: 32 KiB blocks, fragment headers, the chained CRC
//! and batch records. Pure code, with no I/O.
//!
//! A segment is a sequence of blocks. A record is split into fragments, none
//! crossing a block boundary; each fragment has an 11-byte header (masked
//! CRC, length, kind, log number). Each fragment's CRC continues from the
//! previous fragment's, so a missing, reordered or stale fragment breaks the
//! chain. A record's payload is a batch of entries.
//!
//! Internal to fanwal; its API may change in any release.

mod assembler;
mod batch;
mod block;
mod error;
mod reader;
mod varint;
mod writer;

#[cfg(test)]
mod tests;

pub use assembler::RecordAssembler;
pub use batch::{BATCH_HEADER_SIZE, BatchBuilder, DecodedBatch, decode_batch};
pub use block::{
    BLOCK_SIZE, FragmentKind, HEADER_SIZE, block_remaining, chain_seed, fragment_crc, log_number,
    mask, unmask,
};
pub use error::CodecError;
pub use reader::{End, Fragment, Step, next_fragment};
pub use varint::{decode_varint, encode_varint};
pub use writer::RecordWriter;
