use super::*;

const CHUNK: usize = 32 << 10;

fn chunk(index: u64) -> Rc<Chunk> {
    Rc::new(Chunk::from_vec(ChunkKey::new(0, index), vec![0; CHUNK]))
}

#[test]
fn inserting_counts_what_the_cache_evicted() {
    let mut cache = LogCache::new(
        &Meter::default(),
        crate::testing::own_buffer(2 * CHUNK).inner(),
        Duration::from_secs(1),
    );
    let now = Instant::now();
    cache.insert(chunk(0), now);
    cache.insert(chunk(1), now);
    assert_eq!(cache.evictions(), 0, "two chunks fit");
    cache.insert(chunk(2), now);
    assert_eq!(cache.evictions(), 1, "the third evicted the first");
    assert!(
        cache.get(ChunkKey::new(0, 0)).is_none(),
        "the earliest went"
    );
    assert!(cache.has_room(0) && !cache.has_room(1), "the cache is full");
}

#[test]
fn removing_frees_room() {
    let mut cache = LogCache::new(
        &Meter::default(),
        crate::testing::own_buffer(4 * CHUNK).inner(),
        Duration::from_secs(1),
    );
    let now = Instant::now();
    for index in 0..4 {
        cache.insert(chunk(index), now);
    }
    assert!(!cache.has_room(CHUNK), "four chunks fill it");
    assert!(
        cache.remove(ChunkKey::new(0, 3)).is_some(),
        "a cached chunk"
    );
    assert!(cache.has_room(CHUNK), "removing one makes room for one");
    cache.remove_from(0, 1);
    assert!(
        cache.get(ChunkKey::new(0, 0)).is_some() && cache.get(ChunkKey::new(0, 1)).is_none(),
        "remove_from keeps the chunks before the index"
    );
    cache.insert(chunk(5), now);
    cache.remove_segment(0);
    assert!(
        cache.has_room(4 * CHUNK),
        "the segment's chunks are all gone"
    );
    cache.insert(chunk(6), now);
    cache.clear();
    assert!(cache.get(ChunkKey::new(0, 6)).is_none(), "clear empties it");
    assert_eq!(cache.evictions(), 0, "removing isn't evicting");
}

#[test]
fn logs_sharing_a_buffer_count_their_own_chunks() {
    let buffer = crate::testing::own_buffer(3 * CHUNK);
    let pool = buffer.inner();
    let mut first = LogCache::new(&Meter::default(), pool, Duration::from_secs(1));
    let mut second = LogCache::new(&Meter::default(), pool, Duration::from_secs(1));
    let now = Instant::now();
    first.insert(chunk(0), now);
    first.insert(chunk(1), now);
    second.insert(chunk(0), now);
    assert_eq!((first.used(), second.used()), (2 * CHUNK, CHUNK));
    second.insert(chunk(1), now);
    assert_eq!(first.evictions(), 1, "the second log's insert evicted it");
    assert_eq!(second.evictions(), 0);
    assert_eq!((first.used(), second.used()), (CHUNK, 2 * CHUNK));
    drop(first);
    assert_eq!(pool.used(), 2 * CHUNK, "a dropped log's share goes back");
}
