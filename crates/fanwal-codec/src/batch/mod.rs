//! Batches: a record's payload, a run of entries with consecutive offsets,
//! and the varints its header uses.

mod format;
mod varint;

pub use format::{BATCH_HEADER_SIZE, BatchBuilder, DecodedBatch, decode_batch};
pub use varint::{decode_varint, encode_varint};
