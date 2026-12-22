use std::future::poll_fn;
use std::path::PathBuf;

use super::*;
use crate::testing::{
    CHUNK, WakeCount, append_all, builder, entry, read_all, shared, temp_dir, v1_builder,
};
use crate::{Log, LogBuilder};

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
            .append(&payload(offset, *size))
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
                read.checksum(),
                Some(v1::checksum(previous, &read)),
                "the CRC of {offset} chains from the record before"
            );
        }
        previous = read.checksum();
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
        let appended = log.append(&payload(offset, *size));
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
        let appended = log.append(format!("new {offset}").as_bytes());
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
        previous = read.checksum().expect("a V1 CRC");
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

    // After a reset, the first entry stores the checksum it was given.
    log.reset(1000, 0x1234_5678).await.expect("resets");
    for offset in 1000..1010 {
        log.append(&payload(offset, 100)).await.expect("appends");
    }
    read_chain(&log, 1000, 1010, 0x1234_5678).await;
}

#[compio::test]
async fn v2_entries_have_no_crcs() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    log.append(b"entry").await.expect("appends");
    let mut cursor = log.cursor(0).expect("a cursor at the start");
    let read = cursor.next().await.expect("reads").expect("an entry");
    assert_eq!(
        (read.checksum(), read.meta().previous_checksum),
        (None, None),
        "V2's CRC covers fragments"
    );
}

/// Appends four entries of 10 000 bytes of `fill` in one batch: one record
/// of more than a block, so a cursor joins it from fragments.
async fn append_joined_record(log: &Log, fill: u8) {
    let appends: Vec<_> = (0..4).map(|_| log.append(&[fill; 10_000])).collect();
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
        .memory_limit(16 * CHUNK)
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
