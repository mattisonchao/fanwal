use std::path::Path;

use fanwal_segment::resolve_io_mode;

use super::*;
use crate::testing::{CHUNK, io_mode, temp_dir, v1_path};

/// A segment written by the Go codec: 17 records after a previous CRC of
/// `0x0a1b2c3d`, then a zeroed header; 6344 bytes, not a whole page.
const GOLDEN: &[u8] = include_bytes!("../../../../fanwal-codec/testdata/v1/0.txnx");
const GOLDEN_SEED: u32 = 0x0a1b_2c3d;
const GOLDEN_RECORDS: u64 = 17;

/// Writes `bytes` as V1 segment `base` in `dir` and opens a reader of it,
/// with direct I/O where the run asks for it and the file system has it.
async fn reader(dir: &Path, base: u64, bytes: &[u8]) -> SegmentReader {
    let path = v1_path(dir, base);
    std::fs::write(&path, bytes).expect("the segment writes");
    let direct = resolve_io_mode(dir, io_mode())
        .await
        .expect("the I/O mode resolves");
    SegmentReader::open(&path, direct)
        .await
        .expect("the segment opens")
}

/// Every record from the scanner's position, and what ended the scan.
async fn scan(scanner: &mut V1Scanner) -> (Vec<V1Scanned>, V1Scan) {
    let mut records = Vec::new();
    loop {
        match scanner.next().await.expect("reading succeeds") {
            V1Scan::Record(record) => records.push(record),
            other => return (records, other),
        }
    }
}

/// Records of `sizes` chained from `seed`, then a zeroed header.
fn segment(seed: u32, sizes: &[usize]) -> Vec<u8> {
    let mut bytes = Vec::new();
    let mut crc = seed;
    for (record, size) in sizes.iter().enumerate() {
        let payload = vec![u8::try_from(record % 256).expect("a byte"); *size];
        crc = v1::encode(crc, &payload, &mut bytes);
    }
    bytes.resize(bytes.len() + v1::HEADER_SIZE, 0);
    bytes
}

#[compio::test]
async fn reads_the_go_segment_record_by_record() {
    let dir = temp_dir();
    let reader = reader(dir.path(), 500, GOLDEN).await;
    let mut scanner = V1Scanner::new(reader, CHUNK, GOLDEN.len() as u64, 0, 500, 0);
    let (records, end) = scan(&mut scanner).await;
    assert!(matches!(end, V1Scan::End), "a zero size ends the data");
    assert_eq!(records.len() as u64, GOLDEN_RECORDS, "all of Go's records");
    let mut previous = GOLDEN_SEED;
    let mut position = 0;
    for (offset, record) in (500..).zip(&records) {
        assert_eq!(record.offset, offset, "offsets count from the base");
        assert_eq!(record.position, position, "records follow each other");
        assert_eq!(record.previous, previous, "each chains from the one before");
        previous = record.crc;
        position = record.end();
    }
    assert_eq!(scanner.position(), position, "the scanner stops at the end");
    assert_eq!(scanner.offset(), 500 + GOLDEN_RECORDS, "the next offset");
    assert_eq!(
        scanner.reads(),
        (1, GOLDEN.len() as u64),
        "a file shorter than a chunk takes one read, of what is there"
    );
}

#[compio::test]
async fn starts_at_a_record_inside_the_file() {
    let dir = temp_dir();
    let reader = reader(dir.path(), 0, GOLDEN).await;
    let mut all = V1Scanner::new(reader.clone(), CHUNK, GOLDEN.len() as u64, 0, 0, 0);
    let (records, _) = scan(&mut all).await;
    let from = records[9];
    let mut scanner = V1Scanner::new(reader, CHUNK, u64::MAX, from.position, 9, 0);
    let (rest, end) = scan(&mut scanner).await;
    assert!(matches!(end, V1Scan::End), "the same end");
    assert_eq!(rest.len(), 8, "the records from the tenth on");
    assert_eq!(rest[0].crc, from.crc, "the first is the record started at");
    assert_eq!(rest[0].offset, 9, "with the offset given");
}

#[compio::test]
async fn a_record_across_chunks_is_read_whole() {
    let dir = temp_dir();
    let sizes = [10_000, 30_000, 25_000, 40_000, 7];
    let bytes = segment(0, &sizes);
    let reader = reader(dir.path(), 0, &bytes).await;
    let mut scanner = V1Scanner::new(reader, CHUNK, bytes.len() as u64, 0, 0, 3);
    let (records, end) = scan(&mut scanner).await;
    assert!(
        matches!(end, V1Scan::End),
        "the data ends at the zeroed header"
    );
    let read: Vec<usize> = records
        .iter()
        .map(|record| usize::try_from(record.size).expect("small") - v1::HEADER_SIZE)
        .collect();
    assert_eq!(read, sizes, "records longer than a chunk come back whole");
    let (reads, read_bytes) = scanner.reads();
    assert_eq!(read_bytes, bytes.len() as u64, "each byte is read once");
    assert_eq!(
        reads,
        bytes.len().div_ceil(CHUNK) as u64,
        "a read per chunk"
    );
    let kept: Vec<u64> = scanner
        .take_kept()
        .iter()
        .map(|(index, _)| *index)
        .collect();
    assert_eq!(kept, [1, 2, 3], "the last three chunks read are kept");
}

#[compio::test]
async fn a_damaged_record_is_bad_and_stays_put() {
    let dir = temp_dir();
    let mut bytes = GOLDEN.to_vec();
    let clean = {
        let reader = reader(dir.path(), 0, GOLDEN).await;
        let mut scanner = V1Scanner::new(reader, CHUNK, u64::MAX, 0, 0, 0);
        scan(&mut scanner).await.0
    };
    let damaged = clean[6];
    bytes[usize::try_from(damaged.position).expect("small") + v1::HEADER_SIZE] ^= 1;
    let reader = reader(dir.path(), 0, &bytes).await;
    let mut scanner = V1Scanner::new(reader, CHUNK, u64::MAX, 0, 0, 0);
    let (records, end) = scan(&mut scanner).await;
    assert!(matches!(end, V1Scan::Bad), "a CRC that fails is bad data");
    assert_eq!(records.len(), 6, "the records before it are fine");
    assert_eq!(
        (scanner.position(), scanner.offset()),
        (damaged.position, 6),
        "the scanner stays at the damaged record"
    );
}

#[compio::test]
async fn the_limit_ends_the_data() {
    let dir = temp_dir();
    let reader = reader(dir.path(), 0, GOLDEN).await;
    let mut all = V1Scanner::new(reader.clone(), CHUNK, u64::MAX, 0, 0, 0);
    let records = scan(&mut all).await.0;
    let fifth = records[4];

    // No room for a header after the fifth record: the end.
    let limit = fifth.end() + v1::HEADER_SIZE as u64 - 1;
    let mut scanner = V1Scanner::new(reader, CHUNK, limit, 0, 0, 0);
    let (read, end) = scan(&mut scanner).await;
    assert!(
        matches!(end, V1Scan::End),
        "a header that can't fit is the end"
    );
    assert_eq!(read.len(), 5, "the records inside the limit");

    // A record that runs past the limit, read across chunks: bad.
    let bytes = segment(0, &[30_000, 10_000]);
    let reader = self::reader(dir.path(), 9, &bytes).await;
    let limit = (2 * v1::HEADER_SIZE + 40_000 - 1) as u64;
    let mut scanner = V1Scanner::new(reader, CHUNK, limit, 0, 9, 0);
    let (read, end) = scan(&mut scanner).await;
    assert!(matches!(end, V1Scan::Bad), "a record past the limit is bad");
    assert_eq!(read.len(), 1, "the record inside the limit");
}

#[compio::test]
async fn a_file_that_ends_inside_a_record_is_bad() {
    let dir = temp_dir();
    let cut = {
        let reader = reader(dir.path(), 0, GOLDEN).await;
        let mut scanner = V1Scanner::new(reader, CHUNK, u64::MAX, 0, 0, 0);
        let records = scan(&mut scanner).await.0;
        usize::try_from(records[16].position).expect("small") + 100
    };
    let reader = reader(dir.path(), 0, &GOLDEN[..cut]).await;
    let mut scanner = V1Scanner::new(reader, CHUNK, u64::MAX, 0, 0, 0);
    let (records, end) = scan(&mut scanner).await;
    assert!(matches!(end, V1Scan::Bad), "a record cut short by the file");
    assert_eq!(records.len(), 16, "the whole records before it");
}

#[compio::test]
async fn fill_returns_the_bytes_from_the_position() {
    let dir = temp_dir();
    let bytes = segment(7, &[50_000, 20_000]);
    let reader = reader(dir.path(), 0, &bytes).await;
    let mut scanner = V1Scanner::new(reader, CHUNK, u64::MAX, 0, 0, 0);
    let filled = scanner
        .fill(40_000)
        .await
        .expect("reading succeeds")
        .to_vec();
    assert!(filled.len() >= 40_000, "at least what was asked for");
    assert!(
        filled[..] == bytes[..filled.len()],
        "the file's bytes from position 0"
    );
    let all = scanner.fill(1 << 20).await.expect("reading succeeds");
    assert!(all == &bytes[..], "everything up to where the file ends");
}
