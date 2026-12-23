use std::cell::RefCell;
use std::collections::BTreeMap;
use std::fmt;
use std::rc::{Rc, Weak};
use std::time::{Duration, Instant};

use crate::chunk::{Chunk, ChunkKey};
use crate::slot::CursorSlot;

/// Told when a cache's share of its pool changes, whichever cache's insert
/// caused it: another cache sharing the pool may evict its chunks.
pub trait Watch {
    /// The cache's chunks now take `used` bytes; `evicted` of them were just
    /// evicted to make room.
    fn changed(&self, used: usize, evicted: u64);
}

/// A memory limit that several [`Cache`](crate::Cache)s share: every log of
/// one thread, or a single log. Cheap to clone; `!Send`.
///
/// Each cache keeps its own chunks; the pool only counts them against one
/// limit. When an insert doesn't fit, the pool evicts from the cache that
/// holds the most memory (the inserting one on a tie) its unreferenced chunk
/// with the earliest offset, and repeats, so a cache under its fair share never loses chunks to a
/// larger one. If that isn't enough, cursors idle past their cache's TTL
/// release their refs, in every cache, and eviction runs again. Referenced
/// chunks are never evicted, so the pool can go over its limit by what is
/// referenced.
pub struct Pool<P> {
    pub(crate) budget: Rc<RefCell<Budget<P>>>,
}

pub(crate) struct Budget<P> {
    limit: usize,
    used: usize,
    pub(crate) members: Vec<Option<Member<P>>>,
    /// Indices of `members` left empty by dropped caches.
    free: Vec<usize>,
}

pub(crate) struct Member<P> {
    pub(crate) chunks: BTreeMap<ChunkKey, Rc<Chunk>>,
    pub(crate) used: usize,
    pub(crate) evictions: u64,
    ttl: Duration,
    pub(crate) slots: Vec<Weak<CursorSlot<P>>>,
    watch: Option<Box<dyn Watch>>,
}

impl<P> Pool<P> {
    /// A pool of `limit` bytes, with no cache yet.
    #[must_use]
    pub fn new(limit: usize) -> Pool<P> {
        Pool {
            budget: Rc::new(RefCell::new(Budget {
                limit,
                used: 0,
                members: Vec::new(),
                free: Vec::new(),
            })),
        }
    }

    /// The memory limit.
    #[must_use]
    pub fn limit(&self) -> usize {
        self.budget.borrow().limit
    }

    /// The memory the chunks of every cache take.
    #[must_use]
    pub fn used(&self) -> usize {
        self.budget.borrow().used
    }

    /// How many caches share the pool.
    #[must_use]
    pub fn caches(&self) -> usize {
        let budget = self.budget.borrow();
        budget.members.len() - budget.free.len()
    }

    /// Adds a cache releasing cursors idle for `ttl`; returns its index.
    pub(crate) fn join(&self, ttl: Duration) -> usize {
        let member = Member {
            chunks: BTreeMap::new(),
            used: 0,
            evictions: 0,
            ttl,
            slots: Vec::new(),
            watch: None,
        };
        let mut budget = self.budget.borrow_mut();
        if let Some(id) = budget.free.pop() {
            budget.members[id] = Some(member);
            id
        } else {
            budget.members.push(Some(member));
            budget.members.len() - 1
        }
    }
}

impl<P> Clone for Pool<P> {
    fn clone(&self) -> Pool<P> {
        Pool {
            budget: self.budget.clone(),
        }
    }
}

impl<P> fmt::Debug for Pool<P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Pool")
            .field("limit", &self.limit())
            .field("used", &self.used())
            .field("caches", &self.caches())
            .finish()
    }
}

impl<P> Budget<P> {
    pub(crate) fn limit(&self) -> usize {
        self.limit
    }

    pub(crate) fn member(&self, id: usize) -> &Member<P> {
        self.members[id]
            .as_ref()
            .expect("a cache's member lives as long as the cache")
    }

    fn member_mut(&mut self, id: usize) -> &mut Member<P> {
        self.members[id]
            .as_mut()
            .expect("a cache's member lives as long as the cache")
    }

    pub(crate) fn has_room(&self, bytes: usize) -> bool {
        self.used + bytes <= self.limit
    }

    pub(crate) fn set_watch(&mut self, id: usize, watch: Box<dyn Watch>) {
        let member = self.member_mut(id);
        watch.changed(member.used, 0);
        member.watch = Some(watch);
    }

    pub(crate) fn register(&mut self, id: usize, slot: &Rc<CursorSlot<P>>) {
        let member = self.member_mut(id);
        member.slots.retain(|slot| slot.strong_count() > 0);
        member.slots.push(Rc::downgrade(slot));
    }

    /// Caches `chunk` for member `id`, making room for it, and returns it;
    /// or the chunk with its key that is already cached.
    pub(crate) fn insert(&mut self, id: usize, chunk: Rc<Chunk>, now: Instant) -> Rc<Chunk> {
        if let Some(existing) = self.member(id).chunks.get(&chunk.key()) {
            return existing.clone();
        }
        self.make_room(id, chunk.capacity(), now);
        self.used += chunk.capacity();
        let member = self.member_mut(id);
        member.used += chunk.capacity();
        member.chunks.insert(chunk.key(), chunk.clone());
        member.changed(0);
        chunk
    }

    pub(crate) fn remove(&mut self, id: usize, key: ChunkKey) -> Option<Rc<Chunk>> {
        let chunk = self.take(id, key)?;
        self.member(id).changed(0);
        Some(chunk)
    }

    /// Drops member `id`'s chunks of segment `segment` from `index` on.
    pub(crate) fn remove_from(&mut self, id: usize, segment: u64, index: u64) {
        let keys: Vec<ChunkKey> = self
            .member(id)
            .chunks
            .range(ChunkKey::new(segment, index)..=ChunkKey::new(segment, u64::MAX))
            .map(|(key, _)| *key)
            .collect();
        for key in keys {
            self.take(id, key);
        }
        self.member(id).changed(0);
    }

    /// Drops every chunk of member `id`.
    pub(crate) fn clear(&mut self, id: usize) {
        let member = self.member_mut(id);
        let used = std::mem::take(&mut member.used);
        member.chunks.clear();
        member.changed(0);
        self.used -= used;
    }

    /// Drops member `id` with its chunks, giving back what they took.
    pub(crate) fn leave(&mut self, id: usize) {
        let member = self.members[id].take().expect("a cache leaves once");
        self.used -= member.used;
        self.free.push(id);
    }

    fn take(&mut self, id: usize, key: ChunkKey) -> Option<Rc<Chunk>> {
        let member = self.member_mut(id);
        let chunk = member.chunks.remove(&key)?;
        member.used -= chunk.capacity();
        self.used -= chunk.capacity();
        Some(chunk)
    }

    fn make_room(&mut self, id: usize, bytes: usize, now: Instant) {
        if self.has_room(bytes) {
            return;
        }
        self.evict(id, bytes);
        if !self.has_room(bytes) {
            self.expire(now);
            self.evict(id, bytes);
        }
    }

    /// Evicts unreferenced chunks until `bytes` fit or nothing more can go:
    /// each time the earliest one of the member that takes the most memory,
    /// `inserting` on a tie, so the others stay as they are.
    fn evict(&mut self, inserting: usize, bytes: usize) {
        // Per member: where its next unreferenced chunk may be (the chunks
        // before it are referenced, and stay so while this runs), and how
        // many of its chunks were evicted.
        let mut from: Vec<Option<ChunkKey>> = vec![None; self.members.len()];
        let mut exhausted = vec![false; self.members.len()];
        let mut evicted = vec![0_u64; self.members.len()];
        while !self.has_room(bytes) {
            let largest = self
                .members
                .iter()
                .enumerate()
                .filter(|(id, _)| !exhausted[*id])
                .filter_map(|(id, member)| Some((id, member.as_ref()?.used)))
                .max_by_key(|(id, used)| (*used, *id == inserting));
            let Some((id, _)) = largest else {
                break;
            };
            let member = self.member(id);
            let start = from[id].unwrap_or(ChunkKey::new(0, 0));
            let victim = member
                .chunks
                .range(start..)
                .find(|(_, chunk)| Rc::strong_count(chunk) == 1)
                .map(|(key, _)| *key);
            let Some(key) = victim else {
                exhausted[id] = true;
                continue;
            };
            self.take(id, key);
            from[id] = Some(key);
            evicted[id] += 1;
        }
        for (id, count) in evicted.into_iter().enumerate() {
            if count > 0 {
                let member = self.member_mut(id);
                member.evictions += count;
                member.changed(count);
            }
        }
    }

    /// Releases the refs of cursors idle for longer than their cache's TTL.
    fn expire(&mut self, now: Instant) {
        for member in self.members.iter_mut().flatten() {
            member.slots.retain(|slot| slot.strong_count() > 0);
            for slot in member.slots.iter().filter_map(Weak::upgrade) {
                if now.saturating_duration_since(slot.settle(now)) >= member.ttl {
                    slot.release();
                }
            }
        }
    }
}

impl<P> Member<P> {
    fn changed(&self, evicted: u64) {
        if let Some(watch) = &self.watch {
            watch.changed(self.used, evicted);
        }
    }
}

#[cfg(test)]
#[path = "tests/pool.rs"]
mod tests;
