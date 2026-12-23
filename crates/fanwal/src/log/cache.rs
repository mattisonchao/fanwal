use std::fmt;

use fanwal_cache::Pool;

use crate::state::Pending;

/// A memory budget for cached chunks that several logs of one thread share.
/// Cheap to clone (a handle); `!Send`.
///
/// Give it to each log's builder with [`LogBuilder::cache`](crate::LogBuilder::cache);
/// those logs then read through it instead of a cache of their own, and
/// their [`memory_limit`](crate::LogBuilder::memory_limit) is ignored. Each
/// log still keeps its own chunks: closing, deleting, truncating or trimming
/// a log drops only its chunks, and dropping its last handle gives back
/// whatever it held.
///
/// When the cache is full, the log that holds the most memory makes room
/// first: its unreferenced chunk with the earliest offset is evicted, and so
/// on, so a log under its fair share keeps its chunks while a busy one
/// churns through its own. If that isn't enough, cursors idle past their
/// log's `cursor_ttl`, in every log, give up their refs. Chunks that
/// cursors, entries or a writer hold are never evicted: they are the only
/// thing that can take the cache over its limit.
///
/// A `Cache` is `!Send`, like a [`Log`](crate::Log): it can only be used on
/// the thread that made it, so every log sharing it runs on that thread.
///
/// ```no_run
/// # async fn example() -> Result<(), fanwal::Error> {
/// use fanwal::{Cache, Log};
///
/// let cache = Cache::new(256 << 20);
/// let first = Log::builder("/data/wal/0").cache(&cache).open().await?;
/// let second = Log::builder("/data/wal/1").cache(&cache).open().await?;
/// assert!(cache.used() <= cache.memory_limit());
/// # Ok(())
/// # }
/// ```
#[derive(Clone)]
pub struct Cache {
    pool: Pool<Pending>,
}

impl Cache {
    /// A cache that may take `memory_limit` bytes, shared by every log
    /// opened with it. Opening a log fails with
    /// [`Error::InvalidOption`](crate::Error::InvalidOption) when the limit
    /// is less than two of that log's chunks.
    #[must_use]
    pub fn new(memory_limit: usize) -> Cache {
        Cache {
            pool: Pool::new(memory_limit),
        }
    }

    /// The memory the cache may take, as given to [`Cache::new`].
    #[must_use]
    pub fn memory_limit(&self) -> usize {
        self.pool.limit()
    }

    /// The memory the chunks of every log sharing the cache take now. It can
    /// be over the limit by what is referenced.
    #[must_use]
    pub fn used(&self) -> usize {
        self.pool.used()
    }

    pub(crate) fn pool(&self) -> &Pool<Pending> {
        &self.pool
    }
}

impl fmt::Debug for Cache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Cache")
            .field("memory_limit", &self.memory_limit())
            .field("used", &self.used())
            .field("logs", &self.pool.caches())
            .finish()
    }
}

#[cfg(test)]
#[path = "../tests/log/cache.rs"]
mod tests;
