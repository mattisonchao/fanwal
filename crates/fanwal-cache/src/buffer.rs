use std::cell::RefCell;
use std::collections::BTreeMap;
use std::fmt;
use std::rc::{Rc, Weak};
use std::time::{Duration, Instant};

use crate::chunk::{CHUNK_SIZE, Chunk, ChunkKey};
use crate::permits::Permits;
use crate::slot::CursorSlot;

/// Told each time the memory a log's chunks take changes, whichever log's
/// insert caused it: the chunks it now takes, and how many of them were
/// just evicted.
pub type Observer = Box<dyn Fn(usize, u64)>;

/// The memory of one thread's logs: it holds every cached chunk of the
/// [`Cache`](crate::Cache)s made in it and does all their eviction. Cheap to
/// clone; `!Send`.
///
/// It takes its minimum from the [`Permits`] once, when it is made. Inside
/// the minimum, inserting and evicting touch no atomic. Above it, a chunk
/// first takes memory from the permits, with one compare-and-swap; when
/// there is none, the buffer evicts its own unreferenced chunk with the
/// earliest offset, from the cache that takes the most memory (the
/// inserting one on a tie), and reuses that memory. If nothing can be
/// evicted, cursors idle past their cache's TTL release their refs and
/// eviction runs again. Removed chunks give back to the permits what they
/// took above the minimum.
///
/// Referenced chunks are never evicted, so a buffer can go over what it has
/// taken by what is referenced. Memory never moves between buffers: what a
/// buffer took stays with it until its chunks are removed or it is dropped.
pub struct Buffer<P> {
    pub(crate) budget: Rc<RefCell<Budget<P>>>,
}

pub(crate) struct Budget<P> {
    permits: Permits,
    min: usize,
    /// What the buffer took from the permits: `min`, and what it took above.
    reserved: usize,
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
    observer: Option<Observer>,
}

impl<P> Buffer<P> {
    /// A buffer that takes `min` bytes from `permits` now, or `None` when
    /// fewer are free.
    #[must_use]
    pub fn new(permits: &Permits, min: usize) -> Option<Buffer<P>> {
        if !permits.take_exact(min) {
            return None;
        }
        Some(Buffer {
            budget: Rc::new(RefCell::new(Budget {
                permits: permits.clone(),
                min,
                reserved: min,
                used: 0,
                members: Vec::new(),
                free: Vec::new(),
            })),
        })
    }

    /// The permits it takes from.
    #[must_use]
    pub fn permits(&self) -> Permits {
        self.budget.borrow().permits.clone()
    }

    /// The memory it took from the permits when it was made.
    #[must_use]
    pub fn min(&self) -> usize {
        self.budget.borrow().min
    }

    /// The memory it has taken from the permits: its minimum and what it
    /// took above.
    #[must_use]
    pub fn reserved(&self) -> usize {
        self.budget.borrow().reserved
    }

    /// The memory the chunks of every cache take.
    #[must_use]
    pub fn used(&self) -> usize {
        self.budget.borrow().used
    }

    /// How many caches it holds.
    #[must_use]
    pub fn caches(&self) -> usize {
        let budget = self.budget.borrow();
        budget.members.len() - budget.free.len()
    }

    /// The memory a new chunk could take right now without evicting: what
    /// the buffer took and doesn't use, and what is free in the permits.
    #[must_use]
    pub fn room(&self) -> usize {
        let budget = self.budget.borrow();
        budget.reserved.saturating_sub(budget.used) + budget.permits.free()
    }

    /// Adds a cache releasing cursors idle for `ttl`; returns its index.
    pub(crate) fn join(&self, ttl: Duration) -> usize {
        let member = Member {
            chunks: BTreeMap::new(),
            used: 0,
            evictions: 0,
            ttl,
            slots: Vec::new(),
            observer: None,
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

impl<P> Clone for Buffer<P> {
    fn clone(&self) -> Buffer<P> {
        Buffer {
            budget: self.budget.clone(),
        }
    }
}

impl<P> fmt::Debug for Buffer<P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Buffer")
            .field("min", &self.min())
            .field("reserved", &self.reserved())
            .field("used", &self.used())
            .field("caches", &self.caches())
            .finish()
    }
}

impl<P> Budget<P> {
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

    /// Whether `bytes` more fit in what the buffer took, or are free in the
    /// permits, without evicting.
    pub(crate) fn has_room(&self, bytes: usize) -> bool {
        self.fits(bytes) || self.permits.free() >= self.used + bytes - self.reserved
    }

    /// Whether `bytes` more fit in what the buffer took.
    fn fits(&self, bytes: usize) -> bool {
        self.used + bytes <= self.reserved
    }

    pub(crate) fn set_observer(&mut self, id: usize, observer: Observer) {
        let member = self.member_mut(id);
        observer(member.used, 0);
        member.observer = Some(observer);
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
        self.give_back();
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
        self.give_back();
    }

    /// Drops every chunk of member `id`.
    pub(crate) fn clear(&mut self, id: usize) {
        let member = self.member_mut(id);
        let used = std::mem::take(&mut member.used);
        member.chunks.clear();
        member.changed(0);
        self.used -= used;
        self.give_back();
    }

    /// Drops member `id` with its chunks.
    pub(crate) fn leave(&mut self, id: usize) {
        let member = self.members[id].take().expect("a cache leaves once");
        self.used -= member.used;
        self.free.push(id);
        self.give_back();
    }

    fn take(&mut self, id: usize, key: ChunkKey) -> Option<Rc<Chunk>> {
        let member = self.member_mut(id);
        let chunk = member.chunks.remove(&key)?;
        member.used -= chunk.capacity();
        self.used -= chunk.capacity();
        Some(chunk)
    }

    /// Gives back to the permits what the buffer took above its minimum and
    /// no longer uses. Inside the minimum, touches no atomic.
    fn give_back(&mut self) {
        let keep = self.used.max(self.min);
        if self.reserved > keep {
            self.permits.give(self.reserved - keep);
            self.reserved = keep;
        }
    }

    fn make_room(&mut self, id: usize, bytes: usize, now: Instant) {
        if self.fits(bytes) {
            return;
        }
        // Above what the buffer took: take more, a chunk's worth at least.
        let short = self.used + bytes - self.reserved;
        if let Some(taken) = self.permits.take(short, short.next_multiple_of(CHUNK_SIZE)) {
            self.reserved += taken;
            return;
        }
        // None left: reuse the memory of the buffer's own chunks.
        self.evict(id, bytes);
        if !self.fits(bytes) {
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
        while !self.fits(bytes) {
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

impl<P> Drop for Budget<P> {
    fn drop(&mut self) {
        self.permits.give(self.reserved);
    }
}

impl<P> Member<P> {
    fn changed(&self, evicted: u64) {
        if let Some(observer) = &self.observer {
            observer(self.used, evicted);
        }
    }
}

#[cfg(test)]
#[path = "tests/buffer.rs"]
mod tests;
