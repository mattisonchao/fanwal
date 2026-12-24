//! fanwal's cache: aligned chunks of segment bytes shared by every cursor of
//! a log, held in a per-thread buffer that takes its memory from permits
//! shared by the whole process.
//!
//! A chunk holds a whole number of blocks of one segment, exactly as they are
//! on disk. Every cursor holds a ref on the chunk with its next entry; a
//! referenced chunk is never evicted. A [`Cache`] is one log's chunks in a
//! [`Buffer`], which holds the chunks of every log of its thread and does
//! all eviction: inside its minimum it touches no atomic; above it, it takes
//! memory from the [`Permits`], and when there is none it evicts the
//! unreferenced chunk with the earliest offset of the cache that takes the
//! most memory, and first makes cursors idle past their TTL give up their
//! refs when nothing else can go.
//!
//! Memory only: the cache never does I/O. Internal to fanwal; its API may
//! change in any release.

mod buffer;
mod cache;
mod chunk;
mod permits;
mod slot;

pub use buffer::{Buffer, Observer};
pub use cache::Cache;
pub use chunk::{CHUNK_SIZE, Chunk, ChunkKey};
pub use permits::Permits;
pub use slot::CursorSlot;
