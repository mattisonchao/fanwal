//! fanwal's cache: aligned chunks of segment bytes shared by every cursor of
//! a log, counted against a memory limit one log has alone or several logs
//! of a thread share.
//!
//! A chunk holds a whole number of blocks of one segment, exactly as they are
//! on disk. Every cursor holds a ref on the chunk with its next entry; a
//! referenced chunk is never evicted. A [`Cache`] keeps everything while its
//! [`Pool`] allows; when the pool is full it evicts the unreferenced chunk
//! with the earliest offset of the cache that takes the most memory, and
//! first makes cursors idle past their TTL give up their refs.
//!
//! Memory only: the cache never does I/O. Internal to fanwal; its API may
//! change in any release.

mod cache;
mod chunk;
mod pool;
mod slot;

pub use cache::Cache;
pub use chunk::{Chunk, ChunkKey};
pub use pool::{Pool, Watch};
pub use slot::CursorSlot;
