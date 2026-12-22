use std::rc::Rc;
use std::time::{Duration, Instant};

use fanwal_cache::{Cache, Chunk, ChunkKey, CursorSlot};

use crate::metrics::defs::{CACHE_EVICTIONS, CACHE_USAGE};
use crate::metrics::{Amount, Counter, Meter};
use crate::state::Pending;

/// The log's cache, with its metrics: after every change it restates the
/// memory its chunks take and counts what it evicted.
pub(crate) struct LogCache {
    cache: Cache<Pending>,
    usage: Amount,
    evictions: Counter,
    /// The cache's evictions counted so far.
    evicted: u64,
}

impl LogCache {
    pub(crate) fn new(meter: &Meter, limit: usize, ttl: Duration) -> LogCache {
        LogCache {
            cache: Cache::new(limit, ttl),
            usage: meter.amount(&CACHE_USAGE),
            evictions: meter.counter(&CACHE_EVICTIONS, &[]),
            evicted: 0,
        }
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
        let chunk = self.cache.insert(chunk, now);
        let evictions = self.cache.evictions();
        self.evictions.add(evictions - self.evicted);
        self.evicted = evictions;
        self.changed();
        chunk
    }

    pub(crate) fn remove(&mut self, key: ChunkKey) -> Option<Rc<Chunk>> {
        let chunk = self.cache.remove(key);
        self.changed();
        chunk
    }

    pub(crate) fn remove_from(&mut self, segment: u64, index: u64) {
        self.cache.remove_from(segment, index);
        self.changed();
    }

    pub(crate) fn remove_segment(&mut self, segment: u64) {
        self.cache.remove_segment(segment);
        self.changed();
    }

    pub(crate) fn clear(&mut self) {
        self.cache.clear();
        self.changed();
    }

    fn changed(&self) {
        self.usage
            .set(i64::try_from(self.cache.used()).unwrap_or(i64::MAX));
    }
}

#[cfg(test)]
#[path = "../tests/metrics/cache.rs"]
mod tests;
