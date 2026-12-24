use super::*;
use crate::Log;
use crate::testing::{
    CHUNK, SEGMENT, append_all, builder, shared, temp_dir, v1_builder, v1_path, v2_path, yield_now,
};

/// Waits for `slot`'s load to finish.
async fn finished(slot: &LoadSlot) -> Result<Rc<Chunk>, Error> {
    loop {
        let seen = slot.signal.generation();
        if let Some(result) = slot.result() {
            return result;
        }
        slot.signal.changed(seen).await;
    }
}

/// A log whose first segment is sealed, with an empty cache.
async fn rolled_over(builder: crate::LogBuilder) -> Log {
    let log = builder.open().await.expect("opens");
    append_all(&log, 0..600).await;
    let shared = shared(&log);
    assert!(
        shared.state.borrow().segments.len() > 1,
        "600 entries roll the first segment over"
    );
    shared.cache.borrow_mut().clear();
    log
}

#[compio::test]
async fn a_load_reads_the_chunk_and_caches_it() {
    let dir = temp_dir();
    let log = rolled_over(builder(dir.path())).await;
    let shared = shared(&log);
    let key = ChunkKey::new(0, 1);
    let slot = start_load(&shared, key);
    assert!(
        shared.state.borrow().loading.contains_key(&key),
        "the load is in progress"
    );
    assert!(
        slot.result().is_none(),
        "nothing is read before the task runs"
    );
    let chunk = finished(&slot).await.expect("the load succeeds");

    let file = std::fs::read(v2_path(dir.path(), 0)).expect("the segment reads");
    assert!(
        chunk.bytes() == &file[CHUNK..2 * CHUNK],
        "the chunk holds the file's bytes"
    );
    assert_eq!(chunk.key(), key, "the chunk asked for");
    assert!(
        shared.state.borrow().loading.is_empty(),
        "a finished load is no longer in progress"
    );
    let cached = shared.cache.borrow().get(key).expect("the chunk is cached");
    assert!(
        Rc::ptr_eq(&cached, &chunk),
        "the cache holds the chunk loaded"
    );
}

#[compio::test]
async fn cursors_that_need_the_same_chunk_share_one_load() {
    let dir = temp_dir();
    let log = rolled_over(builder(dir.path())).await;
    let shared = shared(&log);
    let key = ChunkKey::new(0, 2);
    let first = start_load(&shared, key);
    let second = start_load(&shared, key);
    assert!(
        Rc::ptr_eq(&first, &second),
        "the second joins the first load"
    );
    let (a, b) = (
        finished(&first).await.expect("the load succeeds"),
        finished(&second).await.expect("the load succeeds"),
    );
    assert!(Rc::ptr_eq(&a, &b), "both get the same chunk");
}

#[compio::test]
async fn a_load_of_the_segment_being_written_keeps_only_durable_bytes() {
    let dir = temp_dir();
    let log = rolled_over(builder(dir.path())).await;
    let shared = shared(&log);
    let (base, written) = {
        let state = shared.state.borrow();
        let (base, info) = state.segments.iter().next_back().expect("a segment");
        assert!(info.active, "the last segment is being written");
        (*base, info.written)
    };
    let index = written / CHUNK as u64;
    let chunk = finished(&start_load(&shared, ChunkKey::new(base, index)))
        .await
        .expect("the load succeeds");
    assert_eq!(
        chunk.len() as u64,
        written - index * CHUNK as u64,
        "the bytes past what was written are left out"
    );
}

#[compio::test]
async fn a_load_from_a_segment_that_is_gone_fails_as_closed() {
    let dir = temp_dir();
    let log = rolled_over(builder(dir.path())).await;
    let shared = shared(&log);
    let result = finished(&start_load(&shared, ChunkKey::new(12_345, 0))).await;
    assert!(
        matches!(result, Err(Error::Closed)),
        "no such segment: {result:?}"
    );
}

#[compio::test]
async fn the_unaligned_end_of_a_v1_file_reads_what_is_there() {
    let dir = temp_dir();
    let log = rolled_over(v1_builder(dir.path())).await;
    let shared = shared(&log);
    let file = std::fs::read(v1_path(dir.path(), 0)).expect("the segment reads");
    assert_eq!(file.len() as u64, SEGMENT + 1, "one byte past the segment");

    let last = finished(&start_load(&shared, ChunkKey::new(0, 3)))
        .await
        .expect("the load succeeds");
    assert!(
        last.bytes() == &file[3 * CHUNK..4 * CHUNK],
        "the last whole chunk"
    );
    let tail = finished(&start_load(&shared, ChunkKey::new(0, 4)))
        .await
        .expect("a read at the end of the file succeeds");
    assert_eq!(tail.bytes(), [0], "the one byte past the segment, zero");
}

#[compio::test]
async fn prefetch_loads_only_what_is_missing_and_written() {
    let dir = temp_dir();
    let log = rolled_over(builder(dir.path())).await;
    let shared = shared(&log);
    let (active, written) = {
        let state = shared.state.borrow();
        let (base, info) = state.segments.iter().next_back().expect("a segment");
        (*base, info.written)
    };

    let past = ChunkKey::new(active, written.div_ceil(CHUNK as u64) + 1);
    prefetch(&shared, past);
    assert!(
        shared.state.borrow().loading.is_empty(),
        "nothing is written there yet"
    );
    prefetch(&shared, ChunkKey::new(98_765, 0));
    assert!(
        shared.state.borrow().loading.is_empty(),
        "a segment the log doesn't have is skipped"
    );

    let key = ChunkKey::new(0, 0);
    prefetch(&shared, key);
    let slot = shared
        .state
        .borrow()
        .loading
        .get(&key)
        .cloned()
        .expect("an uncached chunk of a sealed segment is loaded ahead");
    finished(&slot).await.expect("the load succeeds");
    prefetch(&shared, key);
    assert!(
        shared.state.borrow().loading.is_empty(),
        "a cached chunk isn't loaded again"
    );
}

#[compio::test]
async fn prefetch_waits_for_room_in_the_cache() {
    let dir = temp_dir();
    let log = rolled_over(builder(dir.path()).buffer(&crate::testing::own_buffer(2 * CHUNK))).await;
    let shared = shared(&log);
    // Hold two chunks, as cursors would: the cache is full.
    let held = [
        finished(&start_load(&shared, ChunkKey::new(0, 0)))
            .await
            .expect("the load succeeds"),
        finished(&start_load(&shared, ChunkKey::new(0, 1)))
            .await
            .expect("the load succeeds"),
    ];
    prefetch(&shared, ChunkKey::new(0, 2));
    assert!(
        shared.state.borrow().loading.is_empty(),
        "no prefetch while {} chunks fill the cache",
        held.len()
    );
}

/// Forgets the reader of sealed segment 0, as a log does for a segment it
/// listed but hasn't read since opening.
fn forget_reader(shared: &Shared) {
    let mut state = shared.state.borrow_mut();
    let info = state.segments.get_mut(&0).expect("segment 0");
    assert!(!info.active, "segment 0 is sealed");
    info.reader = None;
}

#[compio::test]
async fn a_load_opens_the_segment_and_keeps_its_reader() {
    let dir = temp_dir();
    let log = rolled_over(builder(dir.path())).await;
    let shared = shared(&log);
    forget_reader(&shared);
    finished(&start_load(&shared, ChunkKey::new(0, 0)))
        .await
        .expect("the load succeeds");
    assert!(
        shared.state.borrow().segments[&0].reader.is_some(),
        "the reader opened is kept for the next load"
    );
}

#[compio::test]
async fn a_segment_file_that_cant_be_opened_fails_the_load() {
    let dir = temp_dir();
    let log = rolled_over(builder(dir.path())).await;
    let shared = shared(&log);
    forget_reader(&shared);
    std::fs::remove_file(v2_path(dir.path(), 0)).expect("removes the file");
    let result = finished(&start_load(&shared, ChunkKey::new(0, 0))).await;
    assert!(
        matches!(&result, Err(Error::Io(error)) if error.kind() == io::ErrorKind::NotFound),
        "the open's error: {result:?}"
    );
    assert!(
        shared.state.borrow().loading.is_empty(),
        "a failed load is no longer in progress"
    );
}

#[compio::test]
async fn a_chunk_of_a_segment_trimmed_during_its_load_is_not_cached() {
    let dir = temp_dir();
    let log = rolled_over(builder(dir.path())).await;
    let shared = shared(&log);
    forget_reader(&shared);
    let key = ChunkKey::new(0, 1);
    let slot = start_load(&shared, key);
    // Let the load start opening the file, then let the segment go.
    yield_now().await;
    assert!(slot.result().is_none(), "the load is still reading");
    shared.state.borrow_mut().segments.remove(&0);
    let chunk = finished(&slot).await.expect("the bytes read are returned");
    let file = std::fs::read(v2_path(dir.path(), 0)).expect("the segment reads");
    assert!(
        chunk.bytes() == &file[CHUNK..2 * CHUNK],
        "the chunk holds the file's bytes"
    );
    assert!(
        shared.cache.borrow().get(key).is_none(),
        "a chunk of a segment the log no longer has isn't cached"
    );
}

#[compio::test]
async fn a_load_that_outlives_its_log_fails_as_closed() {
    let dir = temp_dir();
    let log = rolled_over(builder(dir.path())).await;
    let slot = start_load(&shared(&log), ChunkKey::new(0, 0));
    drop(log);
    let result = finished(&slot).await;
    assert!(
        matches!(result, Err(Error::Closed)),
        "the log is gone: {result:?}"
    );
}

#[compio::test]
async fn a_read_past_the_end_of_a_v2_file_fails_the_load() {
    let dir = temp_dir();
    let log = rolled_over(builder(dir.path())).await;
    let shared = shared(&log);
    let past = SEGMENT / CHUNK as u64 + 1;
    let result = finished(&start_load(&shared, ChunkKey::new(0, past))).await;
    assert!(
        matches!(&result, Err(Error::Io(_))),
        "the file ends before the chunk: {result:?}"
    );
    assert!(
        shared.cache.borrow().get(ChunkKey::new(0, past)).is_none(),
        "nothing is cached"
    );
}

#[compio::test]
async fn a_load_from_before_a_truncate_is_neither_joined_nor_cached() {
    let dir = temp_dir();
    let log = rolled_over(builder(dir.path())).await;
    let shared = shared(&log);
    let key = ChunkKey::new(0, 1);
    let old = start_load(&shared, key);
    // A truncate ended the generation while the load was in progress.
    shared.state.borrow_mut().generation += 1;
    let new = start_load(&shared, key);
    assert!(
        !Rc::ptr_eq(&old, &new),
        "a load of the new generation doesn't join the old one"
    );
    let stale = finished(&old).await.expect("the old load finishes");
    let chunk = finished(&new).await.expect("the new load finishes");
    assert!(!Rc::ptr_eq(&stale, &chunk), "two reads");
    let cached = shared
        .cache
        .borrow()
        .get(key)
        .expect("the new chunk is cached");
    assert!(Rc::ptr_eq(&cached, &chunk), "the new load's chunk");
    assert!(
        shared.state.borrow().loading.is_empty(),
        "no load in progress"
    );
}

#[compio::test]
async fn a_load_that_finishes_during_a_truncate_is_not_cached() {
    let dir = temp_dir();
    let log = rolled_over(builder(dir.path())).await;
    let shared = shared(&log);
    let key = ChunkKey::new(0, 1);
    let slot = start_load(&shared, key);
    shared.state.borrow_mut().truncating = true;
    finished(&slot).await.expect("the load finishes");
    shared.state.borrow_mut().truncating = false;
    assert!(
        shared.cache.borrow().get(key).is_none(),
        "a chunk read while a truncate ran isn't cached"
    );
}

#[compio::test]
async fn a_file_opened_during_a_truncate_is_not_kept_as_the_segments_reader() {
    let dir = temp_dir();
    let log = rolled_over(builder(dir.path())).await;
    let shared = shared(&log);
    if let Some(info) = shared.state.borrow_mut().segments.get_mut(&0) {
        info.reader = None;
    }
    let slot = start_load(&shared, ChunkKey::new(0, 1));
    shared.state.borrow_mut().truncating = true;
    finished(&slot).await.expect("the load finishes");
    shared.state.borrow_mut().truncating = false;
    assert!(
        shared.state.borrow().segments[&0].reader.is_none(),
        "the file it opened may be one the truncate replaced"
    );
}
