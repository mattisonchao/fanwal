use super::*;
use crate::Permits;

const CHUNK: usize = 1024;
const TTL: Duration = Duration::from_secs(30);

/// A buffer of `limit` bytes of its own: all of it its minimum, so it never
/// takes more.
fn own<P>(limit: usize) -> Buffer<P> {
    Buffer::new(&Permits::new(limit), limit).unwrap()
}

fn chunk(segment: u64, index: u64) -> Rc<Chunk> {
    let chunk = Chunk::with_capacity(ChunkKey::new(segment, index), CHUNK);
    chunk.append(&[u8::try_from(index % 256).unwrap(); 16]);
    Rc::new(chunk)
}

/// The keys cached, in offset order.
fn keys<P>(cache: &Cache<P>) -> Vec<(u64, u64)> {
    cache
        .buffer
        .budget
        .borrow()
        .member(cache.id)
        .chunks
        .keys()
        .map(|key| (key.segment(), key.index()))
        .collect()
}

/// How many cursor slots the cache tracks.
fn slots<P>(cache: &Cache<P>) -> usize {
    cache.buffer.budget.borrow().member(cache.id).slots.len()
}

#[test]
fn keeps_everything_under_the_limit() {
    let mut cache = Cache::<()>::new(&own(4 * CHUNK), TTL);
    assert!(cache.is_empty());
    let now = Instant::now();
    for index in 0..4 {
        assert!(cache.has_room(CHUNK), "chunk {index} fits");
        cache.insert(chunk(1, index), now);
    }
    assert_eq!(cache.len(), 4);
    assert_eq!(cache.used(), 4 * CHUNK, "a chunk takes its capacity");
    assert!(!cache.has_room(1));
    assert!(cache.has_room(0));
    assert_eq!(cache.evictions(), 0);
}

#[test]
fn evicts_by_earliest_offset_not_by_insertion_order() {
    let mut cache = Cache::<()>::new(&own(3 * CHUNK), TTL);
    let now = Instant::now();
    // Inserted out of offset order.
    cache.insert(chunk(2, 1), now);
    cache.insert(chunk(1, 5), now);
    cache.insert(chunk(2, 0), now);
    cache.insert(chunk(3, 0), now);
    assert_eq!(
        keys(&cache),
        [(2, 0), (2, 1), (3, 0)],
        "segment 1's chunk is the earliest, though not the oldest"
    );
    cache.insert(chunk(0, 9), now);
    assert_eq!(
        keys(&cache),
        [(0, 9), (2, 1), (3, 0)],
        "a new chunk evicts the earliest other one, not itself"
    );
    assert_eq!(cache.evictions(), 2);
}

#[test]
fn evicts_the_earliest_unreferenced_chunk() {
    let mut cache = Cache::<()>::new(&own(3 * CHUNK), TTL);
    let now = Instant::now();
    let pinned = cache.insert(chunk(1, 0), now);
    cache.insert(chunk(1, 1), now);
    cache.insert(chunk(2, 0), now);
    cache.insert(chunk(2, 1), now);
    assert_eq!(
        keys(&cache),
        [(1, 0), (2, 0), (2, 1)],
        "(1, 0) is referenced, so (1, 1) went"
    );
    assert_eq!(cache.evictions(), 1);
    drop(pinned);
    cache.insert(chunk(3, 0), now);
    assert_eq!(keys(&cache), [(2, 0), (2, 1), (3, 0)]);
    assert_eq!(cache.evictions(), 2);
}

#[test]
fn evicts_as_many_chunks_as_the_new_one_needs() {
    let mut cache = Cache::<()>::new(&own(4 * CHUNK), TTL);
    let now = Instant::now();
    for index in 0..4 {
        cache.insert(chunk(1, index), now);
    }
    let big = Rc::new(Chunk::with_capacity(ChunkKey::new(2, 0), 3 * CHUNK));
    cache.insert(big, now);
    assert_eq!(keys(&cache), [(1, 3), (2, 0)]);
    assert_eq!(cache.evictions(), 3);
    assert_eq!(cache.used(), 4 * CHUNK);
}

#[test]
fn referenced_chunks_are_never_evicted() {
    let mut cache = Cache::<()>::new(&own(2 * CHUNK), TTL);
    let now = Instant::now();
    let held: Vec<_> = (0..5)
        .map(|index| cache.insert(chunk(1, index), now))
        .collect();
    assert_eq!(cache.len(), 5, "every chunk is held, so none goes");
    assert_eq!(cache.used(), 5 * CHUNK);
    assert_eq!(cache.evictions(), 0);
    for chunk in &held {
        assert!(
            cache
                .get(chunk.key())
                .is_some_and(|cached| Rc::ptr_eq(&cached, chunk)),
            "{:?} is still cached",
            chunk.key()
        );
    }
}

#[test]
fn goes_over_the_limit_only_by_what_is_referenced() {
    let mut cache = Cache::<()>::new(&own(2 * CHUNK), TTL);
    let now = Instant::now();
    let mut held: Vec<_> = (0..3)
        .map(|index| cache.insert(chunk(1, index), now))
        .collect();
    assert_eq!(cache.len(), 3);
    // Release one: the next insert brings the cache back down by it.
    held.remove(0);
    cache.insert(chunk(1, 3), now);
    assert_eq!(keys(&cache), [(1, 1), (1, 2), (1, 3)]);
    assert_eq!(cache.used(), 3 * CHUNK, "over by the two referenced chunks");
    drop(held);
    cache.insert(chunk(1, 4), now);
    assert_eq!(keys(&cache), [(1, 3), (1, 4)]);
    assert_eq!(cache.used(), 2 * CHUNK, "back under the limit");
}

#[test]
fn idle_cursors_release_their_refs_when_the_cache_is_full() {
    let mut cache = Cache::<Rc<Chunk>>::new(&own(2 * CHUNK), TTL);
    let start = Instant::now();
    let idle = Rc::new(CursorSlot::new(start));
    let busy = Rc::new(CursorSlot::new(start));
    cache.register(&idle);
    cache.register(&busy);
    idle.set_chunk(Some(cache.insert(chunk(1, 0), start)));
    busy.set_chunk(Some(cache.insert(chunk(1, 1), start)));
    // The idle cursor's decoded record pins its chunk too.
    idle.set_pending(idle.chunk());

    let later = start + TTL;
    busy.touch(later);
    cache.insert(chunk(1, 2), later);
    assert!(idle.chunk().is_none(), "the idle cursor's chunk was taken");
    assert!(idle.pending().is_none(), "and its decoded record");
    assert!(idle.take_released());
    assert!(busy.chunk().is_some(), "the busy cursor keeps its chunk");
    assert!(!busy.take_released());
    assert_eq!(keys(&cache), [(1, 1), (1, 2)]);
    assert_eq!(cache.evictions(), 1);
}

#[test]
fn cursors_idle_for_less_than_the_ttl_keep_their_refs() {
    let mut cache = Cache::<()>::new(&own(CHUNK), TTL);
    let start = Instant::now();
    let slot = Rc::new(CursorSlot::new(start));
    cache.register(&slot);
    slot.set_chunk(Some(cache.insert(chunk(1, 0), start)));
    cache.insert(chunk(1, 1), start + TTL - Duration::from_millis(1));
    assert!(slot.chunk().is_some(), "a millisecond short of the TTL");
    assert!(!slot.take_released());
    assert_eq!(cache.len(), 2, "over the limit by the referenced chunk");
}

#[test]
fn idle_cursors_keep_their_refs_while_eviction_makes_room() {
    let mut cache = Cache::<()>::new(&own(2 * CHUNK), TTL);
    let start = Instant::now();
    let slot = Rc::new(CursorSlot::new(start));
    cache.register(&slot);
    slot.set_chunk(Some(cache.insert(chunk(1, 0), start)));
    cache.insert(chunk(1, 1), start);
    cache.insert(chunk(1, 2), start + 2 * TTL);
    assert!(
        slot.chunk().is_some(),
        "an unreferenced chunk could go, so the idle cursor wasn't touched"
    );
    assert_eq!(keys(&cache), [(1, 0), (1, 2)]);
}

#[test]
fn dropped_cursors_are_forgotten() {
    let mut cache = Cache::<()>::new(&own(CHUNK), TTL);
    let start = Instant::now();
    let gone = Rc::new(CursorSlot::new(start));
    cache.register(&gone);
    drop(gone);
    let kept = Rc::new(CursorSlot::new(start));
    cache.register(&kept);
    assert_eq!(slots(&cache), 1, "registering drops dead slots");
    cache.insert(chunk(1, 0), start);
    cache.insert(chunk(1, 1), start + TTL);
    assert_eq!(slots(&cache), 1);
}

#[test]
fn a_second_insert_returns_the_cached_chunk() {
    let mut cache = Cache::<()>::new(&own(4 * CHUNK), TTL);
    let now = Instant::now();
    let first = cache.insert(chunk(1, 0), now);
    let second = cache.insert(chunk(1, 0), now);
    assert!(Rc::ptr_eq(&first, &second), "the cached chunk wins");
    assert_eq!(cache.used(), CHUNK, "the second one isn't counted");
}

#[test]
fn remove_drops_a_chunk_even_while_it_is_referenced() {
    let mut cache = Cache::<()>::new(&own(4 * CHUNK), TTL);
    let now = Instant::now();
    let held = cache.insert(chunk(1, 0), now);
    let removed = cache.remove(ChunkKey::new(1, 0)).unwrap();
    assert!(Rc::ptr_eq(&held, &removed));
    assert!(cache.is_empty());
    assert_eq!(cache.used(), 0);
    assert!(cache.remove(ChunkKey::new(1, 0)).is_none(), "already gone");
    assert_eq!(cache.evictions(), 0, "a removal is not an eviction");
}

#[test]
fn remove_from_drops_a_segments_tail() {
    let mut cache = Cache::<()>::new(&own(10 * CHUNK), TTL);
    let now = Instant::now();
    for index in 0..3 {
        cache.insert(chunk(1, index), now);
        cache.insert(chunk(2, index), now);
    }
    cache.remove_from(1, 1);
    assert_eq!(
        keys(&cache),
        [(1, 0), (2, 0), (2, 1), (2, 2)],
        "only segment 1's chunks from index 1 on"
    );
    cache.remove_from(2, 7);
    assert_eq!(cache.len(), 4, "nothing past the last chunk");
    cache.remove_from(9, 0);
    assert_eq!(cache.len(), 4, "no such segment");
    assert_eq!(cache.used(), 4 * CHUNK);
    assert_eq!(cache.evictions(), 0);
}

#[test]
fn remove_segment_drops_only_that_segment() {
    let mut cache = Cache::<()>::new(&own(10 * CHUNK), TTL);
    let now = Instant::now();
    for segment in 1..=3 {
        cache.insert(chunk(segment, 0), now);
        cache.insert(chunk(segment, u64::MAX), now);
    }
    cache.remove_segment(2);
    assert_eq!(
        keys(&cache),
        [(1, 0), (1, u64::MAX), (3, 0), (3, u64::MAX)],
        "the neighbours' first and last chunks stay"
    );
    assert_eq!(cache.used(), 4 * CHUNK);
}

#[test]
fn clear_drops_every_chunk() {
    let mut cache = Cache::<()>::new(&own(10 * CHUNK), TTL);
    let now = Instant::now();
    cache.insert(chunk(1, 0), now);
    cache.insert(chunk(2, 0), now);
    cache.clear();
    assert!(cache.is_empty());
    assert_eq!(cache.used(), 0);
    assert!(cache.has_room(10 * CHUNK));
}

#[test]
fn cursors_marked_active_keep_their_refs() {
    let mut cache = Cache::<()>::new(&own(CHUNK), TTL);
    let start = Instant::now();
    let slot = Rc::new(CursorSlot::new(start));
    cache.register(&slot);
    slot.set_chunk(Some(cache.insert(chunk(1, 0), start)));
    slot.mark_active();
    cache.insert(chunk(1, 1), start + 2 * TTL);
    assert!(slot.chunk().is_some(), "marked active since the last check");
    cache.insert(chunk(1, 2), start + 3 * TTL - Duration::from_millis(1));
    assert!(slot.chunk().is_some(), "idle for less than the TTL since");
    cache.insert(chunk(1, 3), start + 3 * TTL);
    assert!(slot.chunk().is_none(), "idle for the TTL since the check");
    assert!(slot.take_released());
}

#[test]
fn dropping_the_cache_gives_its_memory_back_to_the_buffer() {
    let buffer = own::<()>(4 * CHUNK);
    let mut first = Cache::new(&buffer, TTL);
    let mut second = Cache::new(&buffer, TTL);
    let now = Instant::now();
    first.insert(chunk(1, 0), now);
    second.insert(chunk(1, 0), now);
    second.insert(chunk(1, 1), now);
    assert_eq!(buffer.used(), 3 * CHUNK);
    assert_eq!(buffer.caches(), 2);
    drop(second);
    assert_eq!(buffer.used(), CHUNK, "only the first cache's chunk is left");
    assert_eq!(buffer.caches(), 1);
    let third = Cache::<()>::new(&buffer, TTL);
    assert_eq!(third.id, 1, "the dropped cache's place is reused");
    assert!(third.is_empty());
    assert_eq!(first.len(), 1);
    assert!(std::ptr::eq(first.buffer(), &first.buffer));
}

#[test]
fn caches_sharing_a_buffer_keep_their_keys_apart() {
    let buffer = own::<()>(4 * CHUNK);
    let mut first = Cache::new(&buffer, TTL);
    let mut second = Cache::new(&buffer, TTL);
    let now = Instant::now();
    let mine = first.insert(chunk(1, 0), now);
    let theirs = second.insert(chunk(1, 0), now);
    assert!(!Rc::ptr_eq(&mine, &theirs), "the same key, two chunks");
    first.clear();
    assert!(first.is_empty());
    assert_eq!(keys(&second), [(1, 0)], "clearing one leaves the other");
    second.remove_segment(1);
    assert_eq!(buffer.used(), 0);
}
