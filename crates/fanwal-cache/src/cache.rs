use std::rc::Rc;
use std::time::{Duration, Instant};

use crate::chunk::{Chunk, ChunkKey};
use crate::pool::{Pool, Watch};
use crate::slot::CursorSlot;

/// A log's chunks, shared by every cursor of the log, counted against a
/// [`Pool`]: its own, or one it shares with other logs of the thread.
///
/// A chunk is referenced while anything but the cache holds it: a cursor, an
/// entry, or the writer. The cache keeps every chunk while the pool is under
/// its limit. To make room the pool evicts unreferenced chunks, earliest
/// offset first, from the cache that takes the most memory; if that isn't
/// enough, cursors idle for longer than the TTL release their refs first.
/// Referenced chunks are never evicted, so the pool can go over its limit
/// by what is referenced.
///
/// Dropping the cache drops its chunks from the pool.
#[derive(Debug)]
pub struct Cache<P> {
    pool: Pool<P>,
    id: usize,
}

impl<P> Cache<P> {
    /// An empty cache with a pool of `limit` bytes of its own, releasing
    /// cursors idle for `ttl`.
    #[must_use]
    pub fn new(limit: usize, ttl: Duration) -> Cache<P> {
        Cache::shared(&Pool::new(limit), ttl)
    }

    /// An empty cache in `pool`, releasing cursors idle for `ttl`.
    #[must_use]
    pub fn shared(pool: &Pool<P>, ttl: Duration) -> Cache<P> {
        Cache {
            id: pool.join(ttl),
            pool: pool.clone(),
        }
    }

    /// The pool it counts against.
    #[must_use]
    pub fn pool(&self) -> &Pool<P> {
        &self.pool
    }

    /// The pool's memory limit.
    #[must_use]
    pub fn limit(&self) -> usize {
        self.pool.budget.borrow().limit()
    }

    /// The memory this cache's chunks take.
    #[must_use]
    pub fn used(&self) -> usize {
        self.pool.budget.borrow().member(self.id).used
    }

    /// How many of this cache's chunks were evicted to make room, by any
    /// cache of the pool, since the cache was made. Chunks removed by
    /// [`remove`](Cache::remove) and the like are not counted.
    #[must_use]
    pub fn evictions(&self) -> u64 {
        self.pool.budget.borrow().member(self.id).evictions
    }

    /// The number of cached chunks.
    #[must_use]
    pub fn len(&self) -> usize {
        self.pool.budget.borrow().member(self.id).chunks.len()
    }

    /// Whether no chunk is cached.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The cached chunk with `key`.
    #[must_use]
    pub fn get(&self, key: ChunkKey) -> Option<Rc<Chunk>> {
        self.pool
            .budget
            .borrow()
            .member(self.id)
            .chunks
            .get(&key)
            .cloned()
    }

    /// Whether `bytes` more fit under the pool's limit right now, without
    /// evicting.
    #[must_use]
    pub fn has_room(&self, bytes: usize) -> bool {
        self.pool.budget.borrow().has_room(bytes)
    }

    /// Tells `watch` the memory this cache's chunks take each time it
    /// changes, and now.
    pub fn set_watch(&mut self, watch: Box<dyn Watch>) {
        self.pool.budget.borrow_mut().set_watch(self.id, watch);
    }

    /// Caches `chunk`, making room for it, and returns it. When a chunk with
    /// its key is already cached, returns that one instead.
    pub fn insert(&mut self, chunk: Rc<Chunk>, now: Instant) -> Rc<Chunk> {
        self.pool.budget.borrow_mut().insert(self.id, chunk, now)
    }

    /// Drops the chunk with `key` from the cache, referenced or not.
    pub fn remove(&mut self, key: ChunkKey) -> Option<Rc<Chunk>> {
        self.pool.budget.borrow_mut().remove(self.id, key)
    }

    /// Drops the chunks of the segment with base offset `segment` from chunk
    /// `index` on.
    pub fn remove_from(&mut self, segment: u64, index: u64) {
        self.pool
            .budget
            .borrow_mut()
            .remove_from(self.id, segment, index);
    }

    /// Drops every chunk of the segment with base offset `segment`.
    pub fn remove_segment(&mut self, segment: u64) {
        self.remove_from(segment, 0);
    }

    /// Drops every chunk.
    pub fn clear(&mut self) {
        self.pool.budget.borrow_mut().clear(self.id);
    }

    /// Tracks a cursor's slot, so its refs can be released when it idles.
    pub fn register(&mut self, slot: &Rc<CursorSlot<P>>) {
        self.pool.budget.borrow_mut().register(self.id, slot);
    }
}

impl<P> Drop for Cache<P> {
    fn drop(&mut self) {
        self.pool.budget.borrow_mut().leave(self.id);
    }
}

#[cfg(test)]
#[path = "tests/cache.rs"]
mod tests;
