//! fanwal's per-log cache: aligned chunks of segment bytes shared by every
//! cursor of a log.
//!
//! A chunk holds a whole number of blocks of one segment, exactly as they are
//! on disk. Every cursor holds a ref on the chunk with its next entry; a
//! referenced chunk is never evicted. The cache keeps everything while memory
//! allows; when it is full it evicts the unreferenced chunk with the earliest
//! offset, and first makes cursors idle past their TTL give up their refs.
//!
//! Memory only: the cache never does I/O. Internal to fanwal; its API may
//! change in any release.

mod cache;
mod chunk;
mod chunk_buf;
mod slot;

#[cfg(test)]
mod tests;

pub use cache::Cache;
pub use chunk::{Chunk, ChunkKey};
pub use slot::CursorSlot;
