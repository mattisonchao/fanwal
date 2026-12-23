use std::cell::Cell;

use super::*;
use crate::Cache;

const CHUNK: usize = 1024;
const TTL: Duration = Duration::from_secs(30);

fn chunk(segment: u64, index: u64) -> Rc<Chunk> {
    Rc::new(Chunk::with_capacity(ChunkKey::new(segment, index), CHUNK))
}

/// The keys `cache` holds, in offset order.
fn keys<P>(cache: &Cache<P>) -> Vec<(u64, u64)> {
    let mut keys = Vec::new();
    for segment in 0..10 {
        for index in 0..10 {
            if cache.get(ChunkKey::new(segment, index)).is_some() {
                keys.push((segment, index));
            }
        }
    }
    keys
}

#[test]
fn a_new_pool_is_empty() {
    let pool = Pool::<()>::new(8 * CHUNK);
    assert_eq!(pool.limit(), 8 * CHUNK);
    assert_eq!(pool.used(), 0);
    assert_eq!(pool.caches(), 0);
    let copy = pool.clone();
    let _cache = Cache::shared(&copy, TTL);
    assert_eq!(pool.caches(), 1, "a clone is the same pool");
    assert_eq!(
        format!("{pool:?}"),
        format!("Pool {{ limit: {}, used: 0, caches: 1 }}", 8 * CHUNK)
    );
}

#[test]
fn the_limit_counts_every_cache() {
    let pool = Pool::<()>::new(4 * CHUNK);
    let mut first = Cache::shared(&pool, TTL);
    let mut second = Cache::shared(&pool, TTL);
    let now = Instant::now();
    first.insert(chunk(1, 0), now);
    first.insert(chunk(1, 1), now);
    second.insert(chunk(1, 0), now);
    assert!(first.has_room(CHUNK));
    assert!(
        !second.has_room(2 * CHUNK),
        "three of four chunks are taken"
    );
    second.insert(chunk(1, 1), now);
    assert_eq!(pool.used(), 4 * CHUNK);
    assert_eq!((first.used(), second.used()), (2 * CHUNK, 2 * CHUNK));
}

#[test]
fn evicts_from_the_cache_that_takes_the_most() {
    let pool = Pool::<()>::new(6 * CHUNK);
    let mut big = Cache::shared(&pool, TTL);
    let mut small = Cache::shared(&pool, TTL);
    let now = Instant::now();
    for index in 0..5 {
        big.insert(chunk(1, index), now);
    }
    small.insert(chunk(1, 0), now);
    for index in 1..4 {
        small.insert(chunk(1, index), now);
    }
    assert_eq!(
        keys(&big),
        [(1, 2), (1, 3), (1, 4)],
        "the big cache lost its earliest chunks until it was no larger"
    );
    assert_eq!(
        keys(&small),
        [(1, 1), (1, 2), (1, 3)],
        "on a tie, the inserting cache makes room from its own chunks"
    );
    assert_eq!((big.evictions(), small.evictions()), (2, 1));
    small.insert(chunk(1, 4), now);
    assert_eq!(keys(&small), [(1, 2), (1, 3), (1, 4)]);
    assert_eq!(keys(&big), [(1, 2), (1, 3), (1, 4)], "left alone");
    assert_eq!(pool.used(), 6 * CHUNK);
}

#[test]
fn shares_evenly_among_caches_that_keep_inserting() {
    let pool = Pool::<()>::new(16 * CHUNK);
    let mut caches: Vec<Cache<()>> = (0..4).map(|_| Cache::shared(&pool, TTL)).collect();
    let now = Instant::now();
    // One cache fills the pool first, then the others catch up.
    for index in 0..16 {
        caches[0].insert(chunk(1, index), now);
    }
    for round in 0..40 {
        for cache in caches.iter_mut().skip(1) {
            cache.insert(chunk(2 + round / 10, round % 10), now);
        }
    }
    for cache in &caches {
        assert_eq!(cache.used(), 4 * CHUNK, "each cache holds a quarter");
    }
}

#[test]
fn passes_over_a_cache_whose_chunks_are_all_referenced() {
    let pool = Pool::<()>::new(4 * CHUNK);
    let mut pinned = Cache::shared(&pool, TTL);
    let mut other = Cache::shared(&pool, TTL);
    let now = Instant::now();
    let held: Vec<_> = (0..3)
        .map(|index| pinned.insert(chunk(1, index), now))
        .collect();
    other.insert(chunk(1, 0), now);
    other.insert(chunk(1, 1), now);
    assert_eq!(keys(&pinned).len(), 3, "the largest cache, but all held");
    assert_eq!(keys(&other), [(1, 1)], "so the other gave up a chunk");
    assert_eq!(pool.used(), 4 * CHUNK);
    drop(held);
}

#[test]
fn expires_idle_cursors_of_every_cache() {
    let pool = Pool::<()>::new(2 * CHUNK);
    let mut idle = Cache::shared(&pool, TTL);
    let mut busy = Cache::shared(&pool, Duration::from_secs(3600));
    let start = Instant::now();
    let idle_slot = Rc::new(CursorSlot::new(start));
    let busy_slot = Rc::new(CursorSlot::new(start));
    idle.register(&idle_slot);
    busy.register(&busy_slot);
    idle_slot.set_chunk(Some(idle.insert(chunk(1, 0), start)));
    busy_slot.set_chunk(Some(busy.insert(chunk(1, 0), start)));
    busy.insert(chunk(1, 1), start + TTL);
    assert!(idle_slot.take_released(), "idle past its own cache's TTL");
    assert!(!busy_slot.take_released(), "its cache's TTL is an hour");
    assert!(idle.is_empty(), "its chunk then went");
    assert_eq!(keys(&busy), [(1, 0), (1, 1)]);
}

#[derive(Default)]
struct Seen {
    used: Cell<usize>,
    evicted: Cell<u64>,
    calls: Cell<usize>,
}

struct Recorder(Rc<Seen>);

impl Watch for Recorder {
    fn changed(&self, used: usize, evicted: u64) {
        self.0.used.set(used);
        self.0.evicted.set(self.0.evicted.get() + evicted);
        self.0.calls.set(self.0.calls.get() + 1);
    }
}

#[test]
fn watches_hear_of_evictions_by_other_caches() {
    let pool = Pool::<()>::new(2 * CHUNK);
    let mut watched = Cache::shared(&pool, TTL);
    let mut other = Cache::shared(&pool, TTL);
    let now = Instant::now();
    watched.insert(chunk(1, 0), now);
    let seen = Rc::new(Seen::default());
    watched.set_watch(Box::new(Recorder(seen.clone())));
    assert_eq!(seen.used.get(), CHUNK, "told at once");
    watched.insert(chunk(1, 1), now);
    assert_eq!(seen.used.get(), 2 * CHUNK);
    other.insert(chunk(1, 0), now);
    assert_eq!(seen.used.get(), CHUNK, "the other cache evicted one");
    assert_eq!(seen.evicted.get(), 1);
    watched.remove(ChunkKey::new(1, 1));
    assert_eq!(seen.used.get(), 0);
    watched.insert(chunk(2, 0), now);
    watched.remove_from(2, 0);
    watched.insert(chunk(3, 0), now);
    watched.clear();
    assert_eq!(seen.used.get(), 0);
    assert_eq!(seen.evicted.get(), 1, "removals are not evictions");
    assert_eq!(seen.calls.get(), 8);
}
