//! Chunks: aligned runs of a segment's bytes, the unit the cache holds, and
//! the buffer they are kept in.

mod buf;
mod data;

pub use data::{CHUNK_SIZE, Chunk, ChunkKey};
