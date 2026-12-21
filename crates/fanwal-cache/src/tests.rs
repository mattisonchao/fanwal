use std::rc::Rc;
use std::time::{Duration, Instant};

use super::*;

const CHUNK: usize = 1024;

fn chunk(segment: u64, index: u64) -> Rc<Chunk> {
    let chunk = Chunk::with_capacity(ChunkKey::new(segment, index), CHUNK);
    chunk.append(&[u8::try_from(index % 256).unwrap(); 16]);
    Rc::new(chunk)
}

fn keys(cache: &Cache<()>) -> Vec<(u64, u64)> {
    (0..10)
        .flat_map(|segment| (0..10).map(move |index| (segment, index)))
        .filter(|(segment, index)| cache.get(ChunkKey::new(*segment, *index)).is_some())
        .collect()
}

#[test]
fn chunks_grow_without_moving() {
    let chunk = Chunk::with_capacity(ChunkKey::new(0, 0), 64);
    chunk.append(b"hello");
    let before = chunk.bytes();
    chunk.append(b" world");
    assert_eq!(before, b"hello");
    assert_eq!(chunk.bytes(), b"hello world");
    assert_eq!(chunk.len(), 11);
}

#[test]
#[should_panic(expected = "don't fit")]
fn chunks_never_grow_past_their_capacity() {
    let chunk = Chunk::with_capacity(ChunkKey::new(0, 0), 4);
    chunk.append(b"hello");
}

#[test]
fn keeps_everything_under_the_limit() {
    let mut cache = Cache::<()>::new(4 * CHUNK, Duration::from_secs(30));
    let now = Instant::now();
    for index in 0..4 {
        cache.insert(chunk(1, index), now);
    }
    assert_eq!(cache.len(), 4);
    assert_eq!(cache.used(), 4 * CHUNK);
    assert!(!cache.has_room(CHUNK));
}

#[test]
fn evicts_the_earliest_unreferenced_chunk() {
    let mut cache = Cache::<()>::new(3 * CHUNK, Duration::from_secs(30));
    let now = Instant::now();
    let pinned = cache.insert(chunk(1, 0), now);
    cache.insert(chunk(1, 1), now);
    cache.insert(chunk(2, 0), now);
    cache.insert(chunk(2, 1), now);
    // (1, 0) is pinned, so (1, 1) went.
    assert_eq!(keys(&cache), vec![(1, 0), (2, 0), (2, 1)]);
    assert_eq!(cache.evictions(), 1);
    drop(pinned);
    cache.insert(chunk(3, 0), now);
    assert_eq!(keys(&cache), vec![(2, 0), (2, 1), (3, 0)]);
    assert_eq!(cache.evictions(), 2);
    cache.remove(ChunkKey::new(3, 0));
    assert_eq!(cache.evictions(), 2, "a removal is not an eviction");
}

#[test]
fn goes_over_the_limit_only_by_what_is_referenced() {
    let mut cache = Cache::<()>::new(2 * CHUNK, Duration::from_secs(30));
    let now = Instant::now();
    let held: Vec<_> = (0..3)
        .map(|index| cache.insert(chunk(1, index), now))
        .collect();
    assert_eq!(cache.len(), 3);
    drop(held);
    cache.insert(chunk(1, 3), now);
    assert_eq!(cache.used(), 2 * CHUNK);
    assert_eq!(keys(&cache), vec![(1, 2), (1, 3)]);
}

#[test]
fn idle_cursors_release_their_refs_when_the_cache_is_full() {
    let ttl = Duration::from_secs(30);
    let mut cache = Cache::<Rc<Chunk>>::new(2 * CHUNK, ttl);
    let start = Instant::now();
    let idle = Rc::new(CursorSlot::new(start));
    let busy = Rc::new(CursorSlot::new(start));
    cache.register(&idle);
    cache.register(&busy);
    idle.set_chunk(Some(cache.insert(chunk(1, 0), start)));
    busy.set_chunk(Some(cache.insert(chunk(1, 1), start)));
    // The idle cursor's decoded record pins its chunk too.
    idle.set_pending(idle.chunk());

    let later = start + ttl;
    busy.touch(later);
    cache.insert(chunk(1, 2), later);
    assert!(idle.chunk().is_none());
    assert!(idle.pending().is_none());
    assert!(idle.take_released());
    assert!(!idle.take_released());
    assert!(busy.chunk().is_some());
    assert!(cache.get(ChunkKey::new(1, 0)).is_none());
    assert!(cache.get(ChunkKey::new(1, 1)).is_some());
}

#[test]
fn a_second_insert_returns_the_cached_chunk() {
    let mut cache = Cache::<()>::new(4 * CHUNK, Duration::from_secs(30));
    let now = Instant::now();
    let first = cache.insert(chunk(1, 0), now);
    let second = cache.insert(chunk(1, 0), now);
    assert!(Rc::ptr_eq(&first, &second));
    assert_eq!(cache.used(), CHUNK);
}

#[test]
fn removes_a_segment_or_its_tail() {
    let mut cache = Cache::<()>::new(10 * CHUNK, Duration::from_secs(30));
    let now = Instant::now();
    for index in 0..3 {
        cache.insert(chunk(1, index), now);
        cache.insert(chunk(2, index), now);
    }
    cache.remove_from(1, 1);
    assert_eq!(keys(&cache), vec![(1, 0), (2, 0), (2, 1), (2, 2)]);
    cache.remove_segment(2);
    assert_eq!(keys(&cache), vec![(1, 0)]);
    assert_eq!(cache.used(), CHUNK);
}
