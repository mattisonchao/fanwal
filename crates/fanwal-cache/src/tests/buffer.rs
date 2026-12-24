use std::cell::Cell;

use super::*;
use crate::Cache;
use crate::Permits;

const CHUNK: usize = 1024;
const TTL: Duration = Duration::from_secs(30);

/// A buffer of `limit` bytes of its own: all of it its minimum.
fn own<P>(limit: usize) -> Buffer<P> {
    Buffer::new(&Permits::new(limit), limit).unwrap()
}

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
fn a_new_buffer_takes_its_minimum() {
    let permits = Permits::new(8 * CHUNK);
    let buffer = Buffer::<()>::new(&permits, 3 * CHUNK).unwrap();
    assert_eq!(
        (buffer.min(), buffer.reserved(), buffer.used()),
        (3 * CHUNK, 3 * CHUNK, 0)
    );
    assert_eq!(permits.used(), 3 * CHUNK, "taken once, when it is made");
    assert_eq!(buffer.caches(), 0);
    let copy = buffer.clone();
    let _cache = Cache::new(&copy, TTL);
    assert_eq!(buffer.caches(), 1, "a clone is the same buffer");
    assert_eq!(buffer.permits().limit(), 8 * CHUNK);
    assert_eq!(
        format!("{buffer:?}"),
        format!(
            "Buffer {{ min: {}, reserved: {}, used: 0, caches: 1 }}",
            3 * CHUNK,
            3 * CHUNK
        )
    );
    assert!(
        Buffer::<()>::new(&permits, 5 * CHUNK + 1).is_none(),
        "only five chunks are left"
    );
    assert_eq!(permits.used(), 3 * CHUNK, "a failed one takes nothing");
}

#[test]
fn the_limit_counts_every_cache() {
    let buffer = own::<()>(4 * CHUNK);
    let mut first = Cache::new(&buffer, TTL);
    let mut second = Cache::new(&buffer, TTL);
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
    assert_eq!(buffer.used(), 4 * CHUNK);
    assert_eq!((first.used(), second.used()), (2 * CHUNK, 2 * CHUNK));
}

#[test]
fn evicts_from_the_cache_that_takes_the_most() {
    let buffer = own::<()>(6 * CHUNK);
    let mut big = Cache::new(&buffer, TTL);
    let mut small = Cache::new(&buffer, TTL);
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
    assert_eq!(buffer.used(), 6 * CHUNK);
}

#[test]
fn shares_evenly_among_caches_that_keep_inserting() {
    let buffer = own::<()>(16 * CHUNK);
    let mut caches: Vec<Cache<()>> = (0..4).map(|_| Cache::new(&buffer, TTL)).collect();
    let now = Instant::now();
    // One cache fills the buffer first, then the others catch up.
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
    let buffer = own::<()>(4 * CHUNK);
    let mut pinned = Cache::new(&buffer, TTL);
    let mut other = Cache::new(&buffer, TTL);
    let now = Instant::now();
    let held: Vec<_> = (0..3)
        .map(|index| pinned.insert(chunk(1, index), now))
        .collect();
    other.insert(chunk(1, 0), now);
    other.insert(chunk(1, 1), now);
    assert_eq!(keys(&pinned).len(), 3, "the largest cache, but all held");
    assert_eq!(keys(&other), [(1, 1)], "so the other gave up a chunk");
    assert_eq!(buffer.used(), 4 * CHUNK);
    drop(held);
}

#[test]
fn expires_idle_cursors_of_every_cache() {
    let buffer = own::<()>(2 * CHUNK);
    let mut idle = Cache::new(&buffer, TTL);
    let mut busy = Cache::new(&buffer, Duration::from_secs(3600));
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

fn recorder(seen: &Rc<Seen>) -> Observer {
    let seen = seen.clone();
    Box::new(move |used, evicted| {
        seen.used.set(used);
        seen.evicted.set(seen.evicted.get() + evicted);
        seen.calls.set(seen.calls.get() + 1);
    })
}

#[test]
fn observers_hear_of_evictions_by_other_caches() {
    let buffer = own::<()>(2 * CHUNK);
    let mut watched = Cache::new(&buffer, TTL);
    let mut other = Cache::new(&buffer, TTL);
    let now = Instant::now();
    watched.insert(chunk(1, 0), now);
    let seen = Rc::new(Seen::default());
    watched.set_observer(recorder(&seen));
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

/// A chunk of the full size, the unit a buffer takes from its permits.
fn big(segment: u64, index: u64) -> Rc<Chunk> {
    Rc::new(Chunk::with_capacity(
        ChunkKey::new(segment, index),
        CHUNK_SIZE,
    ))
}

#[test]
fn inside_its_minimum_a_buffer_leaves_the_permits_alone() {
    let permits = Permits::new(8 * CHUNK_SIZE);
    let buffer = Buffer::<()>::new(&permits, 2 * CHUNK_SIZE).unwrap();
    let mut cache = Cache::new(&buffer, TTL);
    let now = Instant::now();
    for index in 0..10 {
        cache.insert(big(1, index), now);
        if index > 0 {
            cache.remove(ChunkKey::new(1, index - 1));
        }
    }
    assert_eq!(permits.used(), 2 * CHUNK_SIZE, "never above the minimum");
    cache.insert(big(2, 0), now);
    assert_eq!(buffer.used(), 2 * CHUNK_SIZE);
    cache.clear();
    assert_eq!(buffer.reserved(), 2 * CHUNK_SIZE, "the minimum stays");
    assert_eq!(permits.used(), 2 * CHUNK_SIZE);
}

#[test]
fn above_its_minimum_a_buffer_takes_a_chunk_at_a_time() {
    let permits = Permits::new(4 * CHUNK_SIZE);
    let buffer = Buffer::<()>::new(&permits, CHUNK_SIZE).unwrap();
    let mut cache = Cache::new(&buffer, TTL);
    let now = Instant::now();
    cache.insert(big(1, 0), now);
    assert_eq!(permits.used(), CHUNK_SIZE);
    cache.insert(big(1, 1), now);
    assert_eq!(permits.used(), 2 * CHUNK_SIZE, "one chunk more");
    // Small chunks take a whole chunk's worth, then fill it.
    cache.insert(chunk(2, 0), now);
    assert_eq!(buffer.reserved(), 3 * CHUNK_SIZE);
    cache.insert(chunk(2, 1), now);
    assert_eq!(
        buffer.reserved(),
        3 * CHUNK_SIZE,
        "it fits in what was taken"
    );
    assert_eq!(cache.evictions(), 0);
}

#[test]
fn a_buffer_takes_the_last_free_bytes_when_they_are_enough() {
    let permits = Permits::new(CHUNK_SIZE + 3 * CHUNK);
    let buffer = Buffer::<()>::new(&permits, CHUNK_SIZE).unwrap();
    let mut cache = Cache::new(&buffer, TTL);
    let now = Instant::now();
    cache.insert(big(1, 0), now);
    cache.insert(chunk(2, 0), now);
    assert_eq!(
        buffer.reserved(),
        CHUNK_SIZE + 3 * CHUNK,
        "all that was left"
    );
    assert_eq!(permits.free(), 0);
    cache.insert(chunk(2, 1), now);
    cache.insert(chunk(2, 2), now);
    assert_eq!(cache.evictions(), 0);
    cache.insert(chunk(2, 3), now);
    assert_eq!(cache.evictions(), 1, "out of permits: it evicts");
}

#[test]
fn out_of_permits_a_buffer_evicts_and_reuses_its_own_memory() {
    let permits = Permits::new(3 * CHUNK_SIZE);
    let first = Buffer::<()>::new(&permits, CHUNK_SIZE).unwrap();
    let second = Buffer::<()>::new(&permits, CHUNK_SIZE).unwrap();
    let mut mine = Cache::new(&first, TTL);
    let mut theirs = Cache::new(&second, TTL);
    let now = Instant::now();
    theirs.insert(big(1, 0), now);
    theirs.insert(big(1, 1), now);
    assert_eq!(permits.free(), 0, "the second buffer took the rest");
    mine.insert(big(1, 0), now);
    mine.insert(big(1, 1), now);
    assert_eq!(keys(&mine), [(1, 1)], "it evicted its own chunk");
    assert_eq!(keys(&theirs), [(1, 0), (1, 1)], "never another buffer's");
    assert_eq!(first.reserved(), CHUNK_SIZE);
    assert_eq!(mine.evictions(), 1);
}

#[test]
fn removed_chunks_above_the_minimum_go_back() {
    let permits = Permits::new(8 * CHUNK_SIZE);
    let buffer = Buffer::<()>::new(&permits, CHUNK_SIZE).unwrap();
    let mut cache = Cache::new(&buffer, TTL);
    let now = Instant::now();
    for index in 0..4 {
        cache.insert(big(1, index), now);
    }
    assert_eq!(permits.used(), 4 * CHUNK_SIZE);
    cache.remove(ChunkKey::new(1, 3));
    assert_eq!(permits.used(), 3 * CHUNK_SIZE, "one chunk back");
    cache.remove_from(1, 1);
    assert_eq!(permits.used(), CHUNK_SIZE, "down to the one in use");
    cache.clear();
    assert_eq!(permits.used(), CHUNK_SIZE, "the minimum stays");
    cache.insert(big(1, 0), now);
    cache.insert(big(1, 1), now);
    drop(cache);
    assert_eq!(
        permits.used(),
        CHUNK_SIZE,
        "a dropped cache's chunks go back"
    );
    drop(buffer);
    assert_eq!(permits.used(), 0, "a dropped buffer gives back everything");
}

#[test]
fn held_chunks_take_a_buffer_over_what_it_took() {
    let permits = Permits::new(2 * CHUNK_SIZE);
    let buffer = Buffer::<()>::new(&permits, CHUNK_SIZE).unwrap();
    let mut cache = Cache::new(&buffer, TTL);
    let now = Instant::now();
    let held: Vec<_> = (0..4)
        .map(|index| cache.insert(big(1, index), now))
        .collect();
    assert_eq!(buffer.used(), 4 * CHUNK_SIZE, "the limit is soft");
    assert_eq!(buffer.reserved(), 2 * CHUNK_SIZE);
    assert_eq!(permits.used(), 2 * CHUNK_SIZE, "the permits never go over");
    drop(held);
    cache.remove(ChunkKey::new(1, 3));
    assert_eq!(
        buffer.reserved(),
        2 * CHUNK_SIZE,
        "still over: nothing goes back"
    );
    cache.remove_from(1, 1);
    assert_eq!(buffer.reserved(), CHUNK_SIZE);
    assert_eq!(permits.used(), CHUNK_SIZE);
}

#[test]
fn room_counts_what_was_taken_and_what_is_free() {
    let permits = Permits::new(4 * CHUNK_SIZE);
    let buffer = Buffer::<()>::new(&permits, 2 * CHUNK_SIZE).unwrap();
    let mut cache = Cache::new(&buffer, TTL);
    assert_eq!(buffer.room(), 4 * CHUNK_SIZE);
    cache.insert(big(1, 0), Instant::now());
    assert_eq!(buffer.room(), 3 * CHUNK_SIZE);
    assert!(cache.has_room(3 * CHUNK_SIZE));
    assert!(!cache.has_room(3 * CHUNK_SIZE + 1));
    let _other = Buffer::<()>::new(&permits, 2 * CHUNK_SIZE).unwrap();
    assert!(cache.has_room(CHUNK_SIZE), "in what it took");
    assert!(!cache.has_room(CHUNK_SIZE + 1), "nothing is free");
}
