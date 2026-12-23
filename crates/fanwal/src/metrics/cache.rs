use std::rc::Rc;
use std::time::{Duration, Instant};

use fanwal_cache::{Cache, Chunk, ChunkKey, CursorSlot, Pool, Watch};

use crate::metrics::defs::{CACHE_EVICTIONS, CACHE_USAGE};
use crate::metrics::{Amount, Counter, Meter};
use crate::state::Pending;

/// The log's cache, in its own pool or one shared with other logs, with its
/// metrics: the pool tells them each time the log's chunks change, even when
/// another log's insert evicted them.
pub(crate) struct LogCache {
    cache: Cache<Pending>,
}

/// The log's cache metrics: the memory its own chunks take, and how many of
/// them were evicted.
struct CacheMetrics {
    usage: Amount,
    evictions: Counter,
}

impl Watch for CacheMetrics {
    fn changed(&self, used: usize, evicted: u64) {
        self.usage.set(i64::try_from(used).unwrap_or(i64::MAX));
        self.evictions.add(evicted);
    }
}

impl LogCache {
    pub(crate) fn new(meter: &Meter, pool: &Pool<Pending>, ttl: Duration) -> LogCache {
        let mut cache = Cache::shared(pool, ttl);
        cache.set_watch(Box::new(CacheMetrics {
            usage: meter.amount(&CACHE_USAGE),
            evictions: meter.counter(&CACHE_EVICTIONS, &[]),
        }));
        LogCache { cache }
    }

    pub(crate) fn get(&self, key: ChunkKey) -> Option<Rc<Chunk>> {
        self.cache.get(key)
    }

    pub(crate) fn has_room(&self, bytes: usize) -> bool {
        self.cache.has_room(bytes)
    }

    pub(crate) fn register(&mut self, slot: &Rc<CursorSlot<Pending>>) {
        self.cache.register(slot);
    }

    /// Caches `chunk`, evicting to make room; see [`Cache::insert`].
    pub(crate) fn insert(&mut self, chunk: Rc<Chunk>, now: Instant) -> Rc<Chunk> {
        self.cache.insert(chunk, now)
    }

    pub(crate) fn remove(&mut self, key: ChunkKey) -> Option<Rc<Chunk>> {
        self.cache.remove(key)
    }

    pub(crate) fn remove_from(&mut self, segment: u64, index: u64) {
        self.cache.remove_from(segment, index);
    }

    pub(crate) fn remove_segment(&mut self, segment: u64) {
        self.cache.remove_segment(segment);
    }

    pub(crate) fn clear(&mut self) {
        self.cache.clear();
    }

    /// The memory the log's own chunks take.
    #[cfg(test)]
    pub(crate) fn used(&self) -> usize {
        self.cache.used()
    }

    /// How many of the log's chunks were evicted.
    #[cfg(test)]
    pub(crate) fn evictions(&self) -> u64 {
        self.cache.evictions()
    }
}

#[cfg(test)]
#[path = "../tests/metrics/cache.rs"]
mod tests;
