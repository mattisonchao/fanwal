use std::collections::BTreeMap;
use std::rc::{Rc, Weak};
use std::time::{Duration, Instant};

use crate::chunk::{Chunk, ChunkKey};
use crate::slot::CursorSlot;

/// A log's chunks, shared by every cursor of the log.
///
/// A chunk is referenced while anything but the cache holds it: a cursor, an
/// entry, or the writer. The cache keeps every chunk while it is under its
/// limit. To make room it evicts the unreferenced chunk with the earliest
/// offset; if that isn't enough, cursors idle for longer than the TTL release
/// their refs first. Referenced chunks are never evicted, so the cache can
/// go over its limit by what is referenced.
#[derive(Debug)]
pub struct Cache<P> {
    limit: usize,
    ttl: Duration,
    used: usize,
    evictions: u64,
    chunks: BTreeMap<ChunkKey, Rc<Chunk>>,
    slots: Vec<Weak<CursorSlot<P>>>,
}

impl<P> Cache<P> {
    /// An empty cache of `limit` bytes, releasing cursors idle for `ttl`.
    #[must_use]
    pub fn new(limit: usize, ttl: Duration) -> Cache<P> {
        Cache {
            limit,
            ttl,
            used: 0,
            evictions: 0,
            chunks: BTreeMap::new(),
            slots: Vec::new(),
        }
    }

    /// The memory limit.
    #[must_use]
    pub fn limit(&self) -> usize {
        self.limit
    }

    /// The memory the cached chunks take.
    #[must_use]
    pub fn used(&self) -> usize {
        self.used
    }

    /// How many chunks were evicted to make room, since the cache was made.
    /// Chunks removed by [`remove`](Cache::remove) and the like are not
    /// counted.
    #[must_use]
    pub fn evictions(&self) -> u64 {
        self.evictions
    }

    /// The number of cached chunks.
    #[must_use]
    pub fn len(&self) -> usize {
        self.chunks.len()
    }

    /// Whether no chunk is cached.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.chunks.is_empty()
    }

    /// The cached chunk with `key`.
    #[must_use]
    pub fn get(&self, key: ChunkKey) -> Option<Rc<Chunk>> {
        self.chunks.get(&key).cloned()
    }

    /// Whether `bytes` more fit under the limit right now, without evicting.
    #[must_use]
    pub fn has_room(&self, bytes: usize) -> bool {
        self.used + bytes <= self.limit
    }

    /// Caches `chunk`, making room for it, and returns it. When a chunk with
    /// its key is already cached, returns that one instead.
    pub fn insert(&mut self, chunk: Rc<Chunk>, now: Instant) -> Rc<Chunk> {
        if let Some(existing) = self.chunks.get(&chunk.key()) {
            return existing.clone();
        }
        self.make_room(chunk.capacity(), now);
        self.used += chunk.capacity();
        self.chunks.insert(chunk.key(), chunk.clone());
        chunk
    }

    /// Drops the chunk with `key` from the cache, referenced or not.
    pub fn remove(&mut self, key: ChunkKey) -> Option<Rc<Chunk>> {
        let chunk = self.chunks.remove(&key)?;
        self.used -= chunk.capacity();
        Some(chunk)
    }

    /// Drops the chunks of the segment with base offset `segment` from chunk
    /// `index` on.
    pub fn remove_from(&mut self, segment: u64, index: u64) {
        let keys: Vec<ChunkKey> = self
            .chunks
            .range(ChunkKey::new(segment, index)..=ChunkKey::new(segment, u64::MAX))
            .map(|(key, _)| *key)
            .collect();
        for key in keys {
            self.remove(key);
        }
    }

    /// Drops every chunk of the segment with base offset `segment`.
    pub fn remove_segment(&mut self, segment: u64) {
        self.remove_from(segment, 0);
    }

    /// Drops every chunk.
    pub fn clear(&mut self) {
        self.chunks.clear();
        self.used = 0;
    }

    /// Tracks a cursor's slot, so its refs can be released when it idles.
    pub fn register(&mut self, slot: &Rc<CursorSlot<P>>) {
        self.slots.retain(|slot| slot.strong_count() > 0);
        self.slots.push(Rc::downgrade(slot));
    }

    fn make_room(&mut self, bytes: usize, now: Instant) {
        if self.has_room(bytes) {
            return;
        }
        self.evict(bytes);
        if !self.has_room(bytes) {
            self.expire(now);
            self.evict(bytes);
        }
    }

    /// Evicts unreferenced chunks, earliest offset first, until `bytes` fit
    /// or nothing more can go.
    fn evict(&mut self, bytes: usize) {
        let mut freed = 0;
        let mut victims = Vec::new();
        for (key, chunk) in &self.chunks {
            if self.used - freed + bytes <= self.limit {
                break;
            }
            if Rc::strong_count(chunk) == 1 {
                victims.push(*key);
                freed += chunk.capacity();
            }
        }
        self.evictions += victims.len() as u64;
        for key in victims {
            self.remove(key);
        }
    }

    /// Releases the refs of cursors idle for longer than the TTL.
    fn expire(&mut self, now: Instant) {
        self.slots.retain(|slot| slot.strong_count() > 0);
        for slot in self.slots.iter().filter_map(Weak::upgrade) {
            if now.saturating_duration_since(slot.settle(now)) >= self.ttl {
                slot.release();
            }
        }
    }
}

#[cfg(test)]
#[path = "tests/cache.rs"]
mod tests;
