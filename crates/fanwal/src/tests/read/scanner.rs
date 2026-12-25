use std::path::Path;

use fanwal_codec::{BLOCK_SIZE, FragmentKind, HEADER_SIZE, RecordWriter, decode_batch};

use super::*;
use crate::testing::{
    CHUNK, SEGMENT, append_all, builder, entry, io_mode, shared, temp_dir, v2_path,
};

/// Writes `count` entries to a new log in `dir`, a batch of `batch` at a
/// time, closes it and returns whether it used direct I/O.
async fn write_log(dir: &Path, count: u64, batch: u64) -> bool {
    let log = builder(dir).open().await.expect("opens");
    let direct = shared(&log).direct;
    for start in (0..count).step_by(usize::try_from(batch).expect("small")) {
        append_all(&log, start..(start + batch).min(count)).await;
    }
    log.close().await.expect("closes");
    direct
}

/// A scanner of segment 0 in `dir`, from `from`.
async fn scanner(dir: &Path, direct: bool, from: IndexPoint, keep: usize) -> Scanner {
    let reader = SegmentReader::open(&v2_path(dir, 0), direct)
        .await
        .expect("the segment opens");
    Scanner::new(reader, 0, CHUNK, SEGMENT, from, keep)
}

/// Every batch the scanner reads, as (first offset, entries).
async fn scan_all(scanner: &mut Scanner) -> Vec<(IndexPoint, u64, Vec<Vec<u8>>)> {
    let mut batches = Vec::new();
    while let Some(record) = scanner.next_record().await.expect("reading succeeds") {
        let batch = decode_batch(&record.payload).expect("a record holds a batch");
        let entries = batch
            .entries
            .iter()
            .map(|range| record.payload[range.clone()].to_vec())
            .collect();
        batches.push((record.start, batch.first_offset, entries));
    }
    batches
}

#[compio::test]
async fn reads_every_record_of_a_segment_in_order() {
    let dir = temp_dir();
    let direct = write_log(dir.path(), 120, 7).await;
    let mut scanner = scanner(dir.path(), direct, IndexPoint::start(0), 0).await;
    let batches = scan_all(&mut scanner).await;
    assert!(batches.len() > 1, "the batches were written one by one");
    let mut next = 0;
    for (_, first, entries) in &batches {
        assert_eq!(*first, next, "records follow each other without a gap");
        for (offset, bytes) in (*first..).zip(entries) {
            assert!(*bytes == entry(offset), "entry {offset} has its bytes");
        }
        next += entries.len() as u64;
    }
    assert_eq!(
        batches[0].0,
        IndexPoint::start(0),
        "the first record starts where the segment does, at the seed"
    );
    assert!(
        batches
            .windows(2)
            .all(|pair| pair[0].0.position < pair[1].0.position),
        "each record starts after the one before"
    );
    assert!(
        scanner
            .next_record()
            .await
            .expect("reading succeeds")
            .is_none(),
        "the end of the data stays the end"
    );
}

#[compio::test]
async fn the_end_is_where_the_last_record_stops() {
    let dir = temp_dir();
    let direct = write_log(dir.path(), 40, 40).await;
    let mut scanner = scanner(dir.path(), direct, IndexPoint::start(0), 0).await;
    assert_eq!(
        scanner.end(),
        (0, IndexPoint::start(0).crc),
        "before reading, the end is the start"
    );
    let batches = scan_all(&mut scanner).await;
    assert_eq!(batches.len(), 1, "one batch, one record");

    // A scanner that starts at the end finds nothing more there.
    let (position, crc) = scanner.end();
    assert!(position > 0, "the record took room");
    let from = IndexPoint {
        first_offset: 40,
        position,
        crc,
    };
    let mut after = Scanner::new(
        SegmentReader::open(&v2_path(dir.path(), 0), direct)
            .await
            .expect("the segment opens"),
        0,
        CHUNK,
        SEGMENT,
        from,
        0,
    );
    assert!(
        after
            .next_record()
            .await
            .expect("reading succeeds")
            .is_none(),
        "nothing follows the last record"
    );
    assert_eq!(after.end(), (position, crc), "the end doesn't move");
}

#[compio::test]
async fn starting_at_a_record_reads_from_it() {
    let dir = temp_dir();
    let direct = write_log(dir.path(), 100, 10).await;
    let mut all = scanner(dir.path(), direct, IndexPoint::start(0), 0).await;
    let batches = scan_all(&mut all).await;
    let (start, first, _) = &batches[3];
    let mut from = *start;
    from.first_offset = *first;
    let mut later = scanner(dir.path(), direct, from, 0).await;
    let rest = scan_all(&mut later).await;
    assert_eq!(
        rest.len(),
        batches.len() - 3,
        "the records from the fourth on"
    );
    assert_eq!(rest[0].1, *first, "the first one is the record started at");
    assert_eq!(later.end(), all.end(), "both end at the same place");
}

#[compio::test]
async fn a_record_split_across_blocks_is_assembled() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    let direct = shared(&log).direct;
    let big: Vec<Vec<u8>> = (0..5u8).map(|byte| vec![byte; 14_000]).collect();
    let appends: Vec<_> = big
        .iter()
        .map(|bytes| log.append(log.next_offset(), bytes))
        .collect();
    for append in appends {
        append.await.expect("the append succeeds");
    }
    log.close().await.expect("closes");

    let mut scanner = scanner(dir.path(), direct, IndexPoint::start(0), 0).await;
    let batches = scan_all(&mut scanner).await;
    let entries: Vec<Vec<u8>> = batches.into_iter().flat_map(|batch| batch.2).collect();
    assert_eq!(
        entries, big,
        "a 70 KB batch spans three blocks and comes back"
    );
    assert!(
        scanner.end().0 > 2 * CHUNK as u64,
        "the record ran past two chunks"
    );
}

#[compio::test]
async fn damaged_data_ends_the_scan_before_it() {
    let dir = temp_dir();
    let direct = write_log(dir.path(), 60, 6).await;
    let mut clean = scanner(dir.path(), direct, IndexPoint::start(0), 0).await;
    let batches = scan_all(&mut clean).await;
    let damaged = batches[5].0.position;

    let path = v2_path(dir.path(), 0);
    let mut bytes = std::fs::read(&path).expect("the segment reads");
    let at = usize::try_from(damaged).expect("small") + 20;
    bytes[at] ^= 0x40;
    std::fs::write(&path, &bytes).expect("the segment writes");

    let mut scanner = scanner(dir.path(), direct, IndexPoint::start(0), 0).await;
    let read = scan_all(&mut scanner).await;
    assert_eq!(read.len(), 5, "the records before the damage, and no more");
    let end = scanner.end().0;
    assert!(
        end > batches[4].0.position && end <= damaged,
        "the data ends after the record before the damage, at {end}"
    );
}

#[compio::test]
async fn keeps_the_last_chunks_it_read_and_counts_its_reads() {
    let dir = temp_dir();
    let direct = write_log(dir.path(), 250, 20).await;
    let mut scanner = scanner(dir.path(), direct, IndexPoint::start(0), 2).await;
    scan_all(&mut scanner).await;
    let (reads, bytes) = scanner.reads();
    assert!(reads >= 3, "the data spans several chunks: {reads} reads");
    assert_eq!(bytes, reads * CHUNK as u64, "every read is a whole chunk");

    let kept = scanner.take_kept();
    let indexes: Vec<u64> = kept.iter().map(|(index, _)| *index).collect();
    let last = scanner.end().0 / CHUNK as u64;
    assert_eq!(
        indexes,
        [last - 1, last],
        "the two chunks read last, oldest first"
    );
    let file = std::fs::read(v2_path(dir.path(), 0)).expect("the segment reads");
    for (index, bytes) in &kept {
        let start = usize::try_from(*index).expect("small") * CHUNK;
        assert!(
            *bytes == file[start..start + CHUNK],
            "kept chunk {index} holds the file's bytes"
        );
    }
    assert!(scanner.take_kept().is_empty(), "taking them leaves none");
}

#[compio::test]
async fn an_unwritten_segment_has_no_records() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    let direct = shared(&log).direct;
    log.close().await.expect("closes");
    let mut scanner = scanner(dir.path(), direct, IndexPoint::start(0), 4).await;
    assert!(
        scanner
            .next_record()
            .await
            .expect("reading succeeds")
            .is_none(),
        "a fresh segment ends at once"
    );
    assert_eq!(scanner.end(), (0, IndexPoint::start(0).crc), "at its start");
}

/// Writes `payloads` as the records of segment 0 in `dir`, then zeros, and
/// returns whether to read it with direct I/O.
async fn write_records(dir: &Path, payloads: &[&[u8]]) -> bool {
    let mut writer = RecordWriter::new(log_number(0));
    let mut bytes = Vec::new();
    for payload in payloads {
        writer.write(payload, &mut bytes);
    }
    bytes.resize(usize::try_from(SEGMENT).expect("small"), 0);
    std::fs::write(v2_path(dir, 0), bytes).expect("writes");
    fanwal_segment::resolve_io_mode(dir, io_mode())
        .await
        .expect("the I/O mode resolves")
}

#[compio::test]
async fn padding_at_the_end_of_a_block_is_skipped() {
    let dir = temp_dir();
    // The first record leaves 5 bytes in its block: too few for a header.
    let first = vec![1; BLOCK_SIZE - HEADER_SIZE - 5];
    let second = vec![2; 100];
    let direct = write_records(dir.path(), &[&first, &second]).await;
    let mut scanner = scanner(dir.path(), direct, IndexPoint::start(0), 0).await;
    let read = scanner
        .next_record()
        .await
        .expect("reads")
        .expect("a record");
    assert!(read.payload == first, "the first record");
    let read = scanner
        .next_record()
        .await
        .expect("reads")
        .expect("a record");
    assert_eq!(
        read.start.position, BLOCK_SIZE as u64,
        "the second record starts in the next block"
    );
    assert!(read.payload == second, "the second record");
    assert!(
        scanner.next_record().await.expect("reads").is_none(),
        "then the data ends"
    );
}

#[compio::test]
async fn the_scan_stops_at_the_segment_size() {
    let dir = temp_dir();
    let direct = write_records(dir.path(), &[&[1; 100], &[2; 100]]).await;
    let mut scanner = scanner(dir.path(), direct, IndexPoint::start(0), 0).await;
    scanner
        .next_record()
        .await
        .expect("reads")
        .expect("a record");
    let end = scanner.end().0;
    let reader = SegmentReader::open(&v2_path(dir.path(), 0), direct)
        .await
        .expect("the segment opens");
    let mut scanner = Scanner::new(reader, 0, CHUNK, end, IndexPoint::start(0), 0);
    assert!(
        scanner.next_record().await.expect("reads").is_some(),
        "the record before the size"
    );
    assert!(
        scanner.next_record().await.expect("reads").is_none(),
        "nothing is read at or past the size"
    );
}

#[compio::test]
async fn a_scan_starting_inside_a_split_record_reads_nothing() {
    let dir = temp_dir();
    let split = vec![3; BLOCK_SIZE + 100];
    let direct = write_records(dir.path(), &[&split]).await;
    let bytes = std::fs::read(v2_path(dir.path(), 0)).expect("reads");
    let start = IndexPoint::start(0);
    let Step::Fragment(first) = next_fragment(&bytes, 0, start.crc, log_number(0)) else {
        panic!("the segment starts with a fragment");
    };
    assert_eq!(first.kind, FragmentKind::First, "the record is split");
    let from = IndexPoint {
        first_offset: 0,
        position: first.size as u64,
        crc: first.crc,
    };
    let mut scanner = scanner(dir.path(), direct, from, 0).await;
    assert!(
        scanner.next_record().await.expect("reads").is_none(),
        "a last fragment without its first ends the data"
    );
}
