use std::future::poll_fn;
use std::path::PathBuf;

use super::*;
use crate::testing::{
    CHUNK, WakeCount, append_all, builder, entry, fail, is_test_failure, read_all, shared,
    temp_dir, v1_builder,
};
use crate::{IoMode, Log, LogBuilder};

/// Payload sizes that put V1 record boundaries on and around chunk
/// boundaries: a header that straddles the end of chunk 0, a header that
/// ends exactly at the end of chunk 1, a record that ends exactly at the end
/// of chunk 2, and records longer than a chunk after that.
fn awkward_sizes() -> Vec<usize> {
    let header = v1::HEADER_SIZE;
    let mut sizes = Vec::new();
    let mut end = 0;
    let mut push = |sizes: &mut Vec<usize>, size: usize| {
        sizes.push(size);
        end += header + size;
        end
    };
    // Ends 5 bytes before chunk 0 does: the next header straddles.
    assert_eq!(push(&mut sizes, CHUNK - 5 - header), CHUNK - 5, "the plan");
    let after = push(&mut sizes, 100);
    // Ends 12 bytes before chunk 1 does: the next header fills them.
    push(&mut sizes, 2 * CHUNK - header - after - header);
    let after = push(&mut sizes, 50);
    // Ends at the end of chunk 2: the next record starts a chunk.
    assert_eq!(
        push(&mut sizes, 3 * CHUNK - after - header),
        3 * CHUNK,
        "the plan"
    );
    push(&mut sizes, 10);
    push(&mut sizes, CHUNK + 3000);
    push(&mut sizes, 2);
    sizes
}

/// The payload of `size` bytes for the record at `offset`.
fn payload(offset: u64, size: usize) -> Vec<u8> {
    let start = usize::try_from(offset).expect("small") * 13;
    (0..size)
        .map(|at| u8::try_from((start + at) % 251).expect("a byte"))
        .collect()
}

/// Appends a payload of each size, one at a time.
async fn append_sizes(log: &Log, sizes: &[usize]) {
    for (offset, size) in (0..).zip(sizes) {
        let got = log
            .append(log.next_offset(), &payload(offset, *size))
            .await
            .expect("appends")
            .offset;
        assert_eq!(got, offset, "offsets in order");
    }
}

/// Reads `sizes` back from `from`, checking bytes and the CRC chain.
async fn read_sizes(log: &Log, sizes: &[usize], from: u64) {
    let mut cursor = log.cursor(from).expect("a cursor inside the log");
    let mut previous = None;
    for (offset, size) in (from..).zip(&sizes[usize::try_from(from).expect("small")..]) {
        let read = cursor
            .next()
            .await
            .expect("reading succeeds")
            .expect("the log is open");
        assert_eq!(read.offset(), offset, "entries in offset order");
        assert!(
            *read == *payload(offset, *size),
            "the record of {offset}, {size} bytes, comes back whole"
        );
        if let Some(previous) = previous {
            assert_eq!(
                read.meta().checksum,
                Some(v1::checksum(previous, &read)),
                "the CRC of {offset} chains from the record before"
            );
        }
        previous = read.meta().checksum;
    }
}

#[compio::test]
async fn v1_records_across_chunk_boundaries_read_back() {
    let dir = temp_dir();
    let sizes = awkward_sizes();
    let log = v1_builder(dir.path()).open().await.expect("opens");
    append_sizes(&log, &sizes).await;

    // From the chunks the writer cached.
    read_sizes(&log, &sizes, 0).await;
    // From disk, chunk by chunk.
    shared(&log).cache.borrow_mut().clear();
    read_sizes(&log, &sizes, 0).await;
    // Starting at each record, from the index or the segment's start.
    for from in 1..sizes.len() as u64 {
        shared(&log).cache.borrow_mut().clear();
        read_sizes(&log, &sizes, from).await;
    }
    log.close().await.expect("closes");

    // From what recovery scanned and kept.
    let log = v1_builder(dir.path()).open().await.expect("reopens");
    assert_eq!(log.head(), sizes.len() as u64, "every record recovered");
    read_sizes(&log, &sizes, 0).await;
}

#[compio::test]
async fn a_v1_header_straddling_a_chunk_is_joined_as_the_writer_fills_it() {
    let dir = temp_dir();
    let sizes = awkward_sizes();
    let log = v1_builder(dir.path()).open().await.expect("opens");
    let mut cursor = log.cursor(0).expect("a cursor at the start");
    // A cursor that waits at the head reads each record as it comes,
    // including the one whose header is cut by the end of a chunk.
    for (offset, size) in (0..).zip(&sizes) {
        let appended = log.append(log.next_offset(), &payload(offset, *size));
        let read = cursor
            .next()
            .await
            .expect("reading succeeds")
            .expect("the log is open");
        assert_eq!(appended.await.expect("appends").offset, offset, "in order");
        assert!(
            *read == *payload(offset, *size),
            "the record of {offset} comes back whole"
        );
    }
}

#[compio::test]
async fn v1_records_larger_than_a_chunk_read_back_across_segments() {
    let dir = temp_dir();
    let log = v1_builder(dir.path()).open().await.expect("opens");
    let sizes: Vec<usize> = (0..20).map(|at| 30_000 + at * 500).collect();
    append_sizes(&log, &sizes).await;
    assert!(
        shared(&log).state.borrow().segments.len() >= 4,
        "the records fill several segments"
    );
    read_sizes(&log, &sizes, 0).await;
    shared(&log).cache.borrow_mut().clear();
    read_sizes(&log, &sizes, 0).await;
}

#[compio::test]
async fn a_cursor_yields_after_its_budget() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    let total = 2 * u64::from(BUDGET) + 44;
    append_all(&log, 0..total).await;
    let mut cursor = log.cursor(0).expect("a cursor at the start");
    let (waker, wakes) = WakeCount::waker();
    let mut cx = Context::from_waker(&waker);

    let mut run = |cursor: &mut Cursor| {
        let mut read = 0;
        while let Poll::Ready(entry) = cursor.poll_entry(&mut cx) {
            let entry = entry.expect("reading succeeds").expect("an entry");
            assert_eq!(entry.offset(), cursor.offset() - 1, "in order");
            read += 1;
        }
        read
    };
    assert_eq!(run(&mut cursor), BUDGET, "a full budget, then a yield");
    assert_eq!(wakes.get(), 1, "a yield wakes the task to go on");
    assert_eq!(run(&mut cursor), BUDGET, "the budget starts over");
    assert_eq!(wakes.get(), 2, "and yields again");
    assert_eq!(run(&mut cursor), 44, "the rest, up to the head");
    assert_eq!(wakes.get(), 2, "at the head it waits instead of yielding");
    assert_eq!(cursor.offset(), total, "at the head");
}

#[compio::test]
async fn a_cursor_waits_while_a_truncate_runs() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..10).await;
    let shared = shared(&log);
    let mut cursor = log.cursor(0).expect("a cursor at the start");
    let (waker, wakes) = WakeCount::waker();
    let mut cx = Context::from_waker(&waker);

    shared.state.borrow_mut().truncating = true;
    assert!(
        cursor.poll_entry(&mut cx).is_pending(),
        "no entry is read while the log is being cut"
    );
    shared.state.borrow_mut().truncating = false;
    shared.head.notify();
    assert_eq!(wakes.get(), 1, "the end of the truncate wakes the cursor");
    let entry = match cursor.poll_entry(&mut cx) {
        Poll::Ready(Ok(Some(entry))) => entry,
        other => panic!("the cursor reads on: {other:?}"),
    };
    assert_eq!(entry.offset(), 0, "from where it was");
}

#[compio::test]
async fn a_cursor_finds_its_place_again_after_a_truncate() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..50).await;
    let mut ahead = log.cursor(0).expect("a cursor at the start");
    let mut behind = log.cursor(0).expect("a cursor at the start");
    for _ in 0..30 {
        ahead.next().await.expect("reads").expect("an entry");
    }
    for _ in 0..10 {
        behind.next().await.expect("reads").expect("an entry");
    }
    log.truncate(20).await.expect("truncates");
    assert!(
        matches!(ahead.next().await, Err(Error::OutOfRange { head: 20 })),
        "a cursor past the new head is out of range"
    );
    for offset in 20..40 {
        let appended = log.append(log.next_offset(), format!("new {offset}").as_bytes());
        assert_eq!(appended.await.expect("appends").offset, offset, "in order");
    }
    for offset in 10..20 {
        let read = behind.next().await.expect("reads").expect("an entry");
        assert!(*read == *entry(offset), "entry {offset} was kept");
    }
    for offset in 20..40 {
        let read = behind.next().await.expect("reads").expect("an entry");
        assert_eq!(
            &*read,
            format!("new {offset}").as_bytes(),
            "the entry written after the truncate, not the one before"
        );
    }
    let read = ahead.next().await.expect("reads").expect("an entry");
    assert_eq!(
        (read.offset(), &*read),
        (30, &b"new 30"[..]),
        "the cursor that was ahead reads on once the head passes it"
    );
}

#[compio::test]
async fn a_cursor_whose_refs_were_released_reads_on() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..400).await;
    let mut cursor = log.cursor(0).expect("a cursor at the start");
    for _ in 0..100 {
        cursor.next().await.expect("reads").expect("an entry");
    }
    cursor.slot.release();
    shared(&log).cache.borrow_mut().clear();
    assert!(
        cursor.slot.chunk().is_none(),
        "a released slot holds no chunk"
    );
    for offset in 100..400 {
        let read = cursor.next().await.expect("reads").expect("an entry");
        assert!(
            *read == *entry(offset),
            "entry {offset} read again from disk"
        );
    }
}

#[compio::test]
async fn a_damaged_v1_segment_fails_the_read() {
    let dir = temp_dir();
    let log = v1_builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..10).await;
    shared(&log)
        .state
        .borrow_mut()
        .segments
        .get_mut(&0)
        .expect("segment 0")
        .damaged = true;
    let mut cursor = log.cursor(0).expect("a cursor at the start");
    assert!(
        matches!(
            cursor.next().await,
            Err(Error::Corrupt {
                segment: 0,
                position: 0
            })
        ),
        "a segment whose index couldn't be read fails the reads that reach it"
    );
}

#[compio::test]
async fn a_cursor_is_a_stream_of_entries() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..300).await;
    let mut cursor = log.cursor(0).expect("a cursor at the start");
    for offset in 0..300 {
        let item = poll_fn(|cx| futures_core::Stream::poll_next(Pin::new(&mut cursor), cx)).await;
        let read = item.expect("a stream item").expect("reading succeeds");
        assert_eq!(read.offset(), offset, "the stream's items in order");
    }
    log.clone().close().await.expect("closes");
    let end = poll_fn(|cx| futures_core::Stream::poll_next(Pin::new(&mut cursor), cx)).await;
    assert!(end.is_none(), "a closed log ends the stream");
}

#[compio::test]
async fn debug_shows_the_offset() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..3).await;
    let cursor = log.cursor(2).expect("a cursor inside the log");
    assert_eq!(
        format!("{cursor:?}"),
        "Cursor { offset: 2 }",
        "its offset only"
    );
    read_all(&log, 0, 3).await;
}

/// Reads from the start until reading fails; the entries read before.
async fn entries_before_an_error(log: &Log) -> u64 {
    let mut cursor = log.cursor(0).expect("a cursor at the start");
    let mut read = 0;
    loop {
        match cursor.next().await {
            Ok(Some(got)) => {
                assert!(*got == *entry(read), "entry {read} is whole");
                read += 1;
            }
            Ok(None) => panic!("the log closed"),
            Err(error) => {
                assert!(matches!(error, Error::Corrupt { .. }), "{error:?}");
                return read;
            }
        }
    }
}

/// The checks cursors share: the writer's chunk needs none, a chunk read
/// from disk is checked once, and a damaged one fails every cursor.
async fn checks_are_shared(builder: LogBuilder, path: PathBuf) {
    let log = builder.open().await.expect("opens");
    append_all(&log, 0..40).await;
    let key = ChunkKey::new(0, 0);
    let cached = |log: &Log| shared(log).cache.borrow().get(key).expect("cached");
    let chunk = cached(&log);
    assert_eq!(chunk.verified(), chunk.len(), "the writer's bytes");
    drop(chunk);

    // Read from disk: the first cursor checks, so the chunk is verified.
    shared(&log).cache.borrow_mut().clear();
    read_all(&log, 0, 40).await;
    let chunk = cached(&log);
    assert_eq!(chunk.verified(), chunk.len(), "checked by the first read");
    read_all(&log, 0, 40).await;
    drop(chunk);

    // A byte flipped on its way from disk: every cursor stops at it.
    shared(&log).cache.borrow_mut().clear();
    let mut bytes = std::fs::read(&path).expect("reads the segment");
    let written = usize::try_from(log.shared().state.borrow().segments[&0].written).unwrap();
    bytes.truncate(written);
    bytes[written / 2] ^= 1;
    let damaged = Rc::new(Chunk::from_vec(key, bytes));
    shared(&log)
        .cache
        .borrow_mut()
        .insert(damaged.clone(), std::time::Instant::now());
    let first = entries_before_an_error(&log).await;
    assert!(first < 40, "the damage is found");
    assert!(damaged.verified() <= written / 2, "not past the damage");
    assert_eq!(entries_before_an_error(&log).await, first, "again");
}

#[compio::test]
async fn v2_cursors_share_their_checks() {
    let dir = temp_dir();
    checks_are_shared(builder(dir.path()), crate::testing::v2_path(dir.path(), 0)).await;
}

#[compio::test]
async fn v1_cursors_share_their_checks() {
    let dir = temp_dir();
    checks_are_shared(
        v1_builder(dir.path()),
        crate::testing::v1_path(dir.path(), 0),
    )
    .await;
}

/// Reads `[from, to)` and checks that each V1 entry chains from the one
/// before, the first from `previous`.
async fn read_chain(log: &Log, from: u64, to: u64, mut previous: u32) {
    let mut cursor = log.cursor(from).expect("a cursor inside the log");
    for offset in from..to {
        let read = cursor.next().await.expect("reads").expect("an entry");
        assert_eq!(
            read.meta().previous_checksum,
            Some(previous),
            "entry {offset} stores the CRC it chains from"
        );
        previous = read.meta().checksum.expect("a V1 CRC");
    }
}

#[compio::test]
async fn v1_entries_carry_the_crc_they_chain_from() {
    let dir = temp_dir();
    let sizes = awkward_sizes();
    let log = v1_builder(dir.path()).open().await.expect("opens");
    append_sizes(&log, &sizes).await;
    let count = sizes.len() as u64;
    // From the cache, then from disk, where records longer than a chunk
    // are joined.
    read_chain(&log, 0, count, 0).await;
    shared(&log).cache.borrow_mut().clear();
    read_chain(&log, 0, count, 0).await;

    // A log made again at an offset: its first entry stores the checksum
    // it was given.
    log.delete().await.expect("deletes");
    let log = v1_builder(dir.path())
        .initial_offset(1000)
        .initial_crc(0x1234_5678)
        .open()
        .await
        .expect("opens");
    for offset in 1000..1010 {
        log.append(log.next_offset(), &payload(offset, 100))
            .await
            .expect("appends");
    }
    read_chain(&log, 1000, 1010, 0x1234_5678).await;
}

#[compio::test]
async fn v2_entries_have_no_crcs() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    log.append(log.next_offset(), b"entry")
        .await
        .expect("appends");
    let mut cursor = log.cursor(0).expect("a cursor at the start");
    let read = cursor.next().await.expect("reads").expect("an entry");
    assert_eq!(
        (read.meta().checksum, read.meta().previous_checksum),
        (None, None),
        "V2's CRC covers fragments"
    );
}

/// Appends four entries of 10 000 bytes of `fill` in one batch: one record
/// of more than a block, so a cursor joins it from fragments.
async fn append_joined_record(log: &Log, fill: u8) {
    let appends: Vec<_> = (0..4)
        .map(|_| log.append(log.next_offset(), &[fill; 10_000]))
        .collect();
    for append in appends {
        append.await.expect("appends");
    }
}

#[compio::test]
async fn v2_cursors_share_a_record_joined_from_fragments() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    append_joined_record(&log, 1).await;
    let mut first = log.cursor(0).expect("a cursor");
    let mut second = log.cursor(0).expect("a cursor");
    let joined = first.next().await.expect("reads").expect("an entry");
    let shared = second.next().await.expect("reads").expect("an entry");
    assert!(*joined == [1; 10_000][..], "the entry comes back whole");
    assert_eq!(
        joined.as_ptr(),
        shared.as_ptr(),
        "the second cursor shares the record the first joined"
    );
    for offset in 1..4 {
        for cursor in [&mut first, &mut second] {
            let read = cursor.next().await.expect("reads").expect("an entry");
            assert_eq!(read.offset(), offset, "the entries after it, in order");
            assert!(*read == [1; 10_000][..], "entry {offset} comes back whole");
        }
    }
    append_joined_record(&log, 2).await;
    for cursor in [&mut first, &mut second] {
        let read = cursor.next().await.expect("reads").expect("an entry");
        assert_eq!(read.offset(), 4, "both go on past the shared record");
        assert!(*read == [2; 10_000][..], "the next record");
    }
}

#[compio::test]
async fn a_record_joined_before_a_truncate_is_not_shared_after_it() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    append_joined_record(&log, 1).await;
    let mut before = log.cursor(0).expect("a cursor");
    // Held, so the record joined before the truncate stays alive.
    let old = before.next().await.expect("reads").expect("an entry");
    log.truncate(0).await.expect("truncates");
    append_joined_record(&log, 2).await;
    let mut after = log.cursor(0).expect("a cursor");
    let read = after.next().await.expect("reads").expect("an entry");
    assert!(
        *read == [2; 10_000][..],
        "the record written at the same place after the truncate"
    );
    assert!(
        *old == [1; 10_000][..],
        "an entry read before stays as it was"
    );
}

#[compio::test]
async fn a_joined_record_no_cursor_holds_is_joined_again() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    append_joined_record(&log, 3).await;
    let mut first = log.cursor(0).expect("a cursor");
    for _ in 0..4 {
        drop(first.next().await.expect("reads").expect("an entry"));
    }
    drop(first);
    let mut second = log.cursor(0).expect("a cursor");
    for offset in 0..4 {
        let read = second.next().await.expect("reads").expect("an entry");
        assert_eq!(read.offset(), offset, "in order");
        assert!(*read == [3; 10_000][..], "joined again, whole");
    }
}

#[compio::test]
async fn forgotten_joined_records_are_pruned() {
    let dir = temp_dir();
    let log = Log::builder(dir.path())
        .io_mode(crate::testing::io_mode())
        .chunk_size(CHUNK)
        .segment_size(64 * CHUNK as u64)
        .buffer(&crate::testing::own_buffer(16 * CHUNK))
        .max_entry_size(16 << 10)
        .open()
        .await
        .expect("opens");
    let records = JOINED_PRUNE as u64 + 8;
    for fill in 0..records {
        append_joined_record(&log, u8::try_from(fill).expect("small")).await;
    }
    let mut cursor = log.cursor(0).expect("a cursor");
    for offset in 0..4 * records {
        let read = cursor.next().await.expect("reads").expect("an entry");
        assert_eq!(read.offset(), offset, "in order");
    }
    let joined = log.shared().state.borrow().joined.len();
    assert!(
        joined <= JOINED_PRUNE,
        "{joined} joined records tracked after {records}, most held by no cursor"
    );
}

/// Makes `bytes` the only chunk with `key` in the log's cache, marked
/// checked up to `verified` bytes.
fn cache_only(log: &Log, key: ChunkKey, bytes: Vec<u8>, verified: usize) -> Rc<Chunk> {
    let chunk = Rc::new(Chunk::from_vec(key, bytes));
    chunk.mark_verified(0, verified);
    let shared = shared(log);
    let mut cache = shared.cache.borrow_mut();
    cache.clear();
    cache.insert(chunk.clone(), std::time::Instant::now());
    chunk
}

/// The bytes of the cached chunk with `key`.
fn cached_bytes(log: &Log, key: ChunkKey) -> Vec<u8> {
    let chunk = shared(log).cache.borrow().get(key).expect("cached");
    chunk.bytes().to_vec()
}

/// How far the segment with `base` is written.
fn written(log: &Log, base: u64) -> u64 {
    shared(log).state.borrow().segments[&base].written
}

/// Appends each payload, one record each: every append is awaited before
/// the next.
async fn append_each(log: &Log, payloads: &[Vec<u8>]) {
    for (offset, payload) in (log.head()..).zip(payloads) {
        let got = log
            .append(log.next_offset(), payload)
            .await
            .expect("appends")
            .offset;
        assert_eq!(got, offset, "offsets in order");
    }
}

/// Reads `payloads` back from offset 0.
async fn read_payloads(log: &Log, payloads: &[Vec<u8>]) {
    let mut cursor = log.cursor(0).expect("a cursor at the start");
    for (offset, payload) in (0..).zip(payloads) {
        let read = cursor.next().await.expect("reads").expect("an entry");
        assert_eq!(read.offset(), offset, "in order");
        assert!(*read == **payload, "entry {offset} comes back whole");
    }
}

#[compio::test]
async fn a_cursor_at_the_head_of_a_failed_log_fails() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..3).await;
    let mut cursor = log.cursor(0).expect("a cursor at the start");
    fail(&shared(&log));
    for offset in 0..3 {
        let read = cursor.next().await.expect("reads").expect("an entry");
        assert_eq!(read.offset(), offset, "what was durable is still read");
    }
    assert!(
        cursor
            .next()
            .await
            .is_err_and(|error| is_test_failure(&error)),
        "at the head, the failure instead of a wait"
    );
}

#[compio::test]
async fn a_cursor_whose_segment_is_gone_finds_its_offset_trimmed() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    append_each(&log, &(0..5).map(entry).collect::<Vec<_>>()).await;
    let mut cursor = log.cursor(0).expect("a cursor at the start");
    for _ in 0..2 {
        cursor.next().await.expect("reads").expect("an entry");
    }
    // The segment it reads goes without a new generation.
    shared(&log).state.borrow_mut().segments.remove(&0);
    assert!(
        matches!(cursor.next().await, Err(Error::Trimmed { first: 0 })),
        "no segment holds its offset any more"
    );
}

#[compio::test]
async fn a_chunk_that_fails_to_load_fails_the_read() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..10).await;
    shared(&log)
        .state
        .borrow_mut()
        .segments
        .get_mut(&0)
        .expect("segment 0")
        .reader = None;
    shared(&log).cache.borrow_mut().clear();
    std::fs::remove_file(crate::testing::v2_path(dir.path(), 0)).expect("removes");
    let mut cursor = log.cursor(0).expect("a cursor at the start");
    assert!(
        matches!(cursor.next().await, Err(Error::Io(_))),
        "the segment file can't be opened"
    );
}

#[compio::test]
async fn a_cursor_skips_the_padding_at_the_end_of_a_block() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    // Three records of 10 896 + 25 bytes end 5 bytes before the block
    // does: too few for a header, so the writer pads them.
    let mut payloads: Vec<Vec<u8>> = (0..3).map(|at| vec![at; 10_896]).collect();
    append_each(&log, &payloads).await;
    assert_eq!(written(&log, 0), CHUNK as u64 - 5, "the plan");
    payloads.push(vec![7; 100]);
    log.append(log.next_offset(), &payloads[3])
        .await
        .expect("appends");
    read_payloads(&log, &payloads).await;
    shared(&log).cache.borrow_mut().clear();
    read_payloads(&log, &payloads).await;
}

#[compio::test]
async fn fragments_out_of_order_are_corrupt() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    append_joined_record(&log, 1).await;
    let key = ChunkKey::new(0, 0);
    let mut bytes = cached_bytes(&log, key);
    assert_eq!(
        FragmentKind::from_byte(bytes[6]),
        Some(FragmentKind::First),
        "the record starts with its first fragment"
    );
    // A middle fragment with no first before it; checked, so only the
    // order can fail.
    bytes[6] = FragmentKind::Middle.as_byte();
    let len = bytes.len();
    cache_only(&log, key, bytes, len);
    let mut cursor = log.cursor(0).expect("a cursor at the start");
    assert!(
        matches!(
            cursor.next().await,
            Err(Error::Corrupt {
                segment: 0,
                position: 0
            })
        ),
        "a record can't start in its middle"
    );
}

#[compio::test]
async fn a_record_that_is_not_a_batch_is_corrupt() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..3).await;
    // A whole fragment whose 3 bytes are too few for a batch.
    let mut bytes = vec![0; 4];
    bytes.extend_from_slice(&3_u16.to_le_bytes());
    bytes.push(FragmentKind::Full.as_byte());
    bytes.extend_from_slice(&log_number(0).to_le_bytes());
    bytes.extend_from_slice(&[1, 2, 3]);
    let len = bytes.len();
    cache_only(&log, ChunkKey::new(0, 0), bytes, len);
    let mut cursor = log.cursor(0).expect("a cursor at the start");
    assert!(
        matches!(
            cursor.next().await,
            Err(Error::Corrupt {
                segment: 0,
                position: 0
            })
        ),
        "the batch doesn't decode"
    );
}

/// A cached chunk of the segment being written that holds less than was
/// durable when the cursor reads it: the cursor reads the chunk again.
async fn a_stale_chunk_is_read_again(builder: LogBuilder) {
    let log = builder.open().await.expect("opens");
    append_all(&log, 0..40).await;
    let key = ChunkKey::new(0, 0);
    let mut bytes = cached_bytes(&log, key);
    let written = usize::try_from(written(&log, 0)).expect("small");
    assert!(written < CHUNK, "the entries fit the first chunk");
    bytes.truncate(written / 2 + 3);
    let len = bytes.len();
    let stale = cache_only(&log, key, bytes, len);
    read_all(&log, 0, 40).await;
    let chunk = shared(&log).cache.borrow().get(key).expect("cached again");
    assert!(!Rc::ptr_eq(&chunk, &stale), "the stale chunk was dropped");
    assert!(chunk.len() >= written, "the durable bytes were read");
}

#[compio::test]
async fn a_stale_v2_chunk_is_read_again() {
    let dir = temp_dir();
    a_stale_chunk_is_read_again(builder(dir.path())).await;
}

#[compio::test]
async fn a_stale_v1_chunk_is_read_again() {
    let dir = temp_dir();
    a_stale_chunk_is_read_again(v1_builder(dir.path())).await;
}

#[compio::test]
async fn a_stale_chunk_in_a_v1_record_being_joined_is_read_again() {
    let dir = temp_dir();
    let log = v1_builder(dir.path()).open().await.expect("opens");
    let payloads = [payload(0, 35_000), payload(1, 100)];
    append_each(&log, &payloads).await;
    let disk = std::fs::read(crate::testing::v1_path(dir.path(), 0)).expect("reads");
    // The second chunk holds less than the rest of the first record.
    let stale = disk[CHUNK..CHUNK + 1000].to_vec();
    cache_only(&log, ChunkKey::new(0, 1), stale, 0);
    read_payloads(&log, &payloads).await;
}

#[compio::test]
async fn a_short_chunk_of_a_sealed_v1_segment_is_corrupt() {
    let dir = temp_dir();
    let log = v1_builder(dir.path()).open().await.expect("opens");
    let payloads: Vec<Vec<u8>> = (0..12).map(|offset| payload(offset, 15_000)).collect();
    append_each(&log, &payloads).await;
    assert!(
        !shared(&log).state.borrow().segments[&0].active,
        "segment 0 is sealed"
    );
    let disk = std::fs::read(crate::testing::v1_path(dir.path(), 0)).expect("reads");
    // Cut in the middle of the third record, which runs into chunk 1.
    cache_only(&log, ChunkKey::new(0, 0), disk[..31_000].to_vec(), 0);
    let mut cursor = log.cursor(0).expect("a cursor at the start");
    for (offset, payload) in payloads.iter().take(2).enumerate() {
        let read = cursor.next().await.expect("reads").expect("an entry");
        assert!(*read == **payload, "entry {offset} is whole");
    }
    assert!(
        matches!(cursor.next().await, Err(Error::Corrupt { segment: 0, .. })),
        "a sealed segment has no more bytes to come"
    );
}

#[compio::test]
async fn a_damaged_v1_record_joined_across_chunks_is_corrupt() {
    let dir = temp_dir();
    let log = v1_builder(dir.path()).open().await.expect("opens");
    append_each(&log, &[payload(0, 35_000), payload(1, 100)]).await;
    let disk = std::fs::read(crate::testing::v1_path(dir.path(), 0)).expect("reads");
    let mut damaged = disk[CHUNK..2 * CHUNK].to_vec();
    damaged[100] ^= 1;
    cache_only(&log, ChunkKey::new(0, 1), damaged, 0);
    let mut cursor = log.cursor(0).expect("a cursor at the start");
    assert!(
        matches!(
            cursor.next().await,
            Err(Error::Corrupt {
                segment: 0,
                position: 0
            })
        ),
        "the joined record's CRC doesn't match"
    );
}

#[compio::test]
async fn a_cursor_decodes_v1_records_in_runs() {
    let dir = temp_dir();
    let log = v1_builder(dir.path()).open().await.expect("opens");
    let count = V1_RUN + 44;
    let appends: Vec<_> = (0..count)
        .map(|at| log.append(log.next_offset(), &payload(at as u64, 10)))
        .collect();
    for append in appends {
        append.await.expect("appends");
    }
    assert!(
        written(&log, 0) < CHUNK as u64,
        "every record is in the first chunk"
    );
    let payloads: Vec<Vec<u8>> = (0..count).map(|at| payload(at as u64, 10)).collect();
    read_payloads(&log, &payloads).await;
    shared(&log).cache.borrow_mut().clear();
    read_payloads(&log, &payloads).await;
}

#[compio::test]
async fn a_joined_record_from_another_chain_is_not_shared() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    append_joined_record(&log, 1).await;
    let mut first = log.cursor(0).expect("a cursor");
    let mut second = log.cursor(0).expect("a cursor");
    let joined = first.next().await.expect("reads").expect("an entry");
    for joined in shared(&log).state.borrow_mut().joined.values_mut() {
        joined.start_crc ^= 1;
    }
    let read = second.next().await.expect("reads").expect("an entry");
    assert!(*read == *joined, "the same entry");
    assert_ne!(
        read.as_ptr(),
        joined.as_ptr(),
        "joined again: the shared one starts from another CRC"
    );
}

/// A cursor that holds a stale chunk another reader already dropped from
/// the cache reads the chunk again, and leaves the cache as it is.
async fn a_stale_chunk_no_longer_cached_is_read_again(builder: LogBuilder) {
    let log = builder.open().await.expect("opens");
    let payloads: Vec<Vec<u8>> = (0..10).map(|offset| payload(offset, 100)).collect();
    append_each(&log, &payloads[..1]).await;
    let record = usize::try_from(written(&log, 0)).expect("small");
    append_each(&log, &payloads[1..]).await;
    let key = ChunkKey::new(0, 0);
    let mut bytes = cached_bytes(&log, key);
    // Cut in the middle of the sixth record.
    bytes.truncate(5 * record + record / 2);
    cache_only(&log, key, bytes, 0);
    let mut cursor = log.cursor(0).expect("a cursor at the start");
    for offset in 0..5 {
        let read = cursor.next().await.expect("reads").expect("an entry");
        assert_eq!(read.offset(), offset, "in order");
    }
    shared(&log).cache.borrow_mut().clear();
    for (offset, payload) in (5..).zip(&payloads[5..]) {
        let read = cursor.next().await.expect("reads").expect("an entry");
        assert_eq!(read.offset(), offset, "in order");
        assert!(*read == **payload, "entry {offset} read again from disk");
    }
}

#[compio::test]
async fn a_stale_v2_chunk_no_longer_cached_is_read_again() {
    let dir = temp_dir();
    a_stale_chunk_no_longer_cached_is_read_again(builder(dir.path())).await;
}

#[compio::test]
async fn a_stale_v1_chunk_no_longer_cached_is_read_again() {
    let dir = temp_dir();
    a_stale_chunk_no_longer_cached_is_read_again(v1_builder(dir.path())).await;
}

#[compio::test]
async fn a_v1_record_across_three_chunks_reads_back() {
    let dir = temp_dir();
    let log = v1_builder(dir.path()).open().await.expect("opens");
    // The second record starts in chunk 0, fills chunk 1 and ends in 2.
    let sizes = [30_000, 40_000, 100];
    append_sizes(&log, &sizes).await;
    read_sizes(&log, &sizes, 0).await;
    shared(&log).cache.borrow_mut().clear();
    read_sizes(&log, &sizes, 0).await;
}

/// Reads `[from, to)` with `cursor`, checking each entry against `entry`.
async fn read_on(cursor: &mut Cursor, from: u64, to: u64) {
    for offset in from..to {
        let read = cursor
            .next()
            .await
            .expect("reading succeeds")
            .expect("the log is open");
        assert_eq!(read.offset(), offset, "entries come in offset order");
        assert!(*read == *entry(offset), "entry {offset} has its bytes");
    }
}

#[compio::test]
async fn an_ack_only_moves_forward() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..10).await;
    let mut cursor = log.cursor(2).expect("a cursor inside the log");
    assert_eq!(cursor.acked(), None, "nothing acked yet");
    cursor.ack(5);
    assert_eq!(cursor.acked(), Some(5), "the first ack");
    cursor.ack(3);
    assert_eq!(cursor.acked(), Some(5), "a lower ack does nothing");
    cursor.ack(5);
    assert_eq!(cursor.acked(), Some(5), "a repeated ack does nothing");
    cursor.ack(7);
    assert_eq!(cursor.acked(), Some(7), "a higher ack moves it");
    assert_eq!(cursor.offset(), 2, "an ack doesn't move the read position");
    read_on(&mut cursor, 2, 10).await;
}

#[compio::test]
async fn a_rewind_before_any_ack_goes_back_to_where_the_cursor_started() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..300).await;
    let mut cursor = log.cursor(3).expect("a cursor inside the log");
    read_on(&mut cursor, 3, 250).await;
    cursor.rewind();
    assert_eq!(cursor.offset(), 3, "back at the start");
    read_on(&mut cursor, 3, 300).await;
}

#[compio::test]
async fn an_ack_below_the_start_rewinds_below_it() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..20).await;
    let mut cursor = log.cursor(10).expect("a cursor inside the log");
    read_on(&mut cursor, 10, 15).await;
    cursor.ack(4);
    cursor.rewind();
    assert_eq!(cursor.offset(), 5, "just after the ack");
    read_on(&mut cursor, 5, 20).await;
}

/// Reads ahead, acks behind and rewinds, a few times, from the cache and
/// from disk.
async fn rewinds_read_back(builder: LogBuilder) {
    let log = builder.open().await.expect("opens");
    append_all(&log, 0..1000).await;
    let mut cursor = log.cursor(0).expect("a cursor at the start");
    read_on(&mut cursor, 0, 600).await;
    cursor.ack(99);
    cursor.rewind();
    assert_eq!(cursor.offset(), 100, "just after the ack");
    read_on(&mut cursor, 100, 700).await;
    cursor.ack(449);
    shared(&log).cache.borrow_mut().clear();
    cursor.rewind();
    read_on(&mut cursor, 450, 1000).await;
    cursor.rewind();
    read_on(&mut cursor, 450, 460).await;
    assert_eq!(cursor.acked(), Some(449), "a rewind keeps the ack");
}

#[compio::test]
async fn a_rewind_goes_to_just_after_the_last_ack() {
    let dir = temp_dir();
    rewinds_read_back(builder(dir.path())).await;
}

#[compio::test]
async fn a_v1_rewind_goes_to_just_after_the_last_ack() {
    let dir = temp_dir();
    rewinds_read_back(v1_builder(dir.path())).await;
}

#[compio::test]
async fn a_rewind_reads_back_with_buffered_io() {
    let dir = temp_dir();
    rewinds_read_back(builder(dir.path()).io_mode(IoMode::Buffered)).await;
    let dir = temp_dir();
    rewinds_read_back(v1_builder(dir.path()).io_mode(IoMode::Buffered)).await;
}

#[compio::test]
async fn a_rewind_reads_back_with_direct_io_where_there_is_some() {
    let dir = temp_dir();
    let Ok(probe) = builder(dir.path()).io_mode(IoMode::Direct).open().await else {
        // This file system has no direct I/O.
        return;
    };
    probe.close().await.expect("closes");
    rewinds_read_back(builder(dir.path()).io_mode(IoMode::Direct)).await;
}

#[compio::test]
async fn a_rewind_drops_the_cursors_refs() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..20).await;
    let mut cursor = log.cursor(0).expect("a cursor at the start");
    read_on(&mut cursor, 0, 5).await;
    assert!(cursor.slot.chunk().is_some(), "reading holds a chunk");
    cursor.rewind();
    assert!(cursor.slot.chunk().is_none(), "a rewind drops the chunk");
    assert!(cursor.slot.pending().is_none(), "and the decoded record");
    assert!(cursor.place.is_none(), "and where it was");
    read_on(&mut cursor, 0, 20).await;
}

#[compio::test]
async fn a_rewind_while_a_chunk_loads_reads_on() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..400).await;
    let mut cursor = log.cursor(0).expect("a cursor at the start");
    read_on(&mut cursor, 0, 300).await;
    cursor.ack(9);
    cursor.slot.release();
    shared(&log).cache.borrow_mut().clear();
    let (waker, _wakes) = WakeCount::waker();
    let mut cx = Context::from_waker(&waker);
    assert!(
        cursor.poll_entry(&mut cx).is_pending(),
        "the chunk is loaded from disk"
    );
    assert!(cursor.waiting.is_some(), "the cursor waits for a load");
    cursor.rewind();
    assert!(
        cursor.waiting.is_none(),
        "a rewind drops the load it waited for"
    );
    read_on(&mut cursor, 10, 400).await;
}

#[compio::test]
async fn a_rewind_after_the_refs_were_released_reads_on() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..100).await;
    let mut cursor = log.cursor(0).expect("a cursor at the start");
    read_on(&mut cursor, 0, 50).await;
    cursor.ack(19);
    // What the cache does to a cursor idle past its TTL.
    cursor.slot.release();
    cursor.rewind();
    read_on(&mut cursor, 20, 100).await;
}

#[compio::test]
async fn a_rewind_into_a_trimmed_range_is_trimmed_until_acked_past_it() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..1000).await;
    let mut cursor = log.cursor(0).expect("a cursor at the start");
    read_on(&mut cursor, 0, 100).await;
    cursor.ack(49);
    log.trim(600).await.expect("trims");
    let first = log.first_offset();
    assert!(first > 50, "the acked entries' segment is gone");
    cursor.rewind();
    assert!(
        matches!(cursor.next().await, Err(Error::Trimmed { first: got }) if got == first),
        "the entry after the ack was trimmed"
    );
    assert!(
        matches!(cursor.next().await, Err(Error::Trimmed { .. })),
        "and stays so"
    );
    // A snapshot up to the first offset is installed.
    cursor.ack(first - 1);
    cursor.rewind();
    read_on(&mut cursor, first, 1000).await;
}

#[compio::test]
async fn an_ack_past_the_read_position_skips_ahead_on_rewind() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..500).await;
    let mut cursor = log.cursor(0).expect("a cursor at the start");
    read_on(&mut cursor, 0, 10).await;
    cursor.ack(299);
    assert_eq!(cursor.offset(), 10, "the ack alone doesn't move it");
    cursor.rewind();
    read_on(&mut cursor, 300, 500).await;
}

#[compio::test]
async fn a_rewind_to_the_head_waits_and_past_it_is_out_of_range() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..10).await;
    let mut cursor = log.cursor(0).expect("a cursor at the start");
    let (waker, _wakes) = WakeCount::waker();
    let mut cx = Context::from_waker(&waker);

    cursor.ack(9);
    cursor.rewind();
    assert!(
        cursor.poll_entry(&mut cx).is_pending(),
        "at the head it waits, like a new cursor there"
    );
    cursor.ack(14);
    cursor.rewind();
    assert!(
        matches!(cursor.next().await, Err(Error::OutOfRange { head: 10 })),
        "past the head, where opening a cursor fails too"
    );
    assert!(
        matches!(log.cursor(15), Err(Error::OutOfRange { head: 10 })),
        "the same error as opening there"
    );
    append_all(&log, 10..20).await;
    read_on(&mut cursor, 15, 20).await;
}

#[compio::test]
async fn an_ack_at_the_last_offset_rewinds_past_the_head() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..3).await;
    let mut cursor = log.cursor(0).expect("a cursor at the start");
    cursor.ack(u64::MAX);
    cursor.rewind();
    assert_eq!(cursor.offset(), u64::MAX, "no overflow");
    assert!(
        matches!(cursor.next().await, Err(Error::OutOfRange { head: 3 })),
        "out of range"
    );
}

#[compio::test]
async fn a_rewind_after_a_truncate_reads_the_new_entries() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..40).await;
    let mut cursor = log.cursor(0).expect("a cursor at the start");
    read_on(&mut cursor, 0, 40).await;
    cursor.ack(9);
    log.truncate(20).await.expect("truncates");
    for offset in 20..40 {
        let appended = log.append(log.next_offset(), format!("new {offset}").as_bytes());
        assert_eq!(appended.await.expect("appends").offset, offset, "in order");
    }
    cursor.rewind();
    read_on(&mut cursor, 10, 20).await;
    for offset in 20..40 {
        let read = cursor.next().await.expect("reads").expect("an entry");
        assert_eq!(
            &*read,
            format!("new {offset}").as_bytes(),
            "the entry written after the truncate, not the one before"
        );
    }
}

#[compio::test]
async fn a_truncate_below_the_ack_puts_the_rewind_out_of_range() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..40).await;
    let mut cursor = log.cursor(0).expect("a cursor at the start");
    read_on(&mut cursor, 0, 35).await;
    cursor.ack(29);
    log.truncate(20).await.expect("truncates");
    cursor.rewind();
    assert_eq!(cursor.acked(), Some(29), "a truncate doesn't move the ack");
    assert!(
        matches!(cursor.next().await, Err(Error::OutOfRange { head: 20 })),
        "the acked entries are gone"
    );
    for offset in 20..40 {
        let appended = log.append(log.next_offset(), format!("new {offset}").as_bytes());
        assert_eq!(appended.await.expect("appends").offset, offset, "in order");
    }
    let read = cursor.next().await.expect("reads").expect("an entry");
    assert_eq!(
        (read.offset(), &*read),
        (30, &b"new 30"[..]),
        "it reads on once the head passes it"
    );
}

#[compio::test]
async fn a_rewound_stream_reads_again() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..50).await;
    let mut cursor = log.cursor(0).expect("a cursor at the start");
    let poll = async |cursor: &mut Cursor| {
        poll_fn(|cx| futures_core::Stream::poll_next(Pin::new(&mut *cursor), cx))
            .await
            .expect("a stream item")
            .expect("reading succeeds")
    };
    for offset in 0..30 {
        assert_eq!(poll(&mut cursor).await.offset(), offset, "in order");
    }
    cursor.ack(19);
    cursor.rewind();
    for offset in 20..50 {
        let read = poll(&mut cursor).await;
        assert_eq!(read.offset(), offset, "again from after the ack");
        assert!(*read == *entry(offset), "entry {offset} has its bytes");
    }
}
