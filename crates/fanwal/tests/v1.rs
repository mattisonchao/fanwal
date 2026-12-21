//! Format V1 end to end, checked against the behaviour of the format's Go
//! implementation item by item. `FANWAL_IO_MODE=buffered` forces the
//! buffered fallback; otherwise the log uses direct I/O where the file
//! system has it.

#![allow(
    clippy::unwrap_used,
    reason = "a failed unwrap fails the test, in helpers too"
)]

use std::path::{Path, PathBuf};

use fanwal::{Error, Format, IoMode, Log, LogBuilder};
use fanwal_codec::v1;

const CHUNK: usize = 32 << 10;
const SEGMENT: u64 = 4 * CHUNK as u64;

fn temp_dir() -> tempfile::TempDir {
    tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).expect("a temporary directory")
}

fn io_mode() -> IoMode {
    match std::env::var("FANWAL_IO_MODE").as_deref() {
        Ok("buffered") => IoMode::Buffered,
        Ok("direct") => IoMode::Direct,
        _ => IoMode::Auto,
    }
}

/// A V1 log with small chunks and segments, so tests cross their
/// boundaries.
fn builder(dir: &Path) -> LogBuilder {
    Log::builder(dir)
        .format(Format::V1)
        .io_mode(io_mode())
        .chunk_size(CHUNK)
        .segment_size(SEGMENT)
        .memory_limit(4 * CHUNK)
        .max_entry_size(40 << 10)
}

/// The entry with `offset`: its size and bytes follow from the offset; some
/// are larger than a chunk.
fn entry(offset: u64) -> Vec<u8> {
    let len = if offset % 50 == 7 {
        usize::try_from(offset * 131 % 8000).unwrap() + CHUNK
    } else {
        usize::try_from(offset * 37 % 900 + 1).unwrap()
    };
    (0..len)
        .map(|i| u8::try_from((offset as usize * 7 + i) % 253).unwrap())
        .collect()
}

async fn append_all(log: &Log, offsets: std::ops::Range<u64>) {
    let appends: Vec<_> = offsets
        .clone()
        .map(|offset| log.append(&entry(offset)))
        .collect();
    for (append, offset) in appends.into_iter().zip(offsets) {
        assert_eq!(append.await.unwrap(), offset);
    }
}

/// Reads `[from, to)` and checks each entry, and that the checksums chain
/// from `previous` (the checksum before `from`).
async fn read_chain(log: &Log, from: u64, to: u64, mut previous: u32) -> u32 {
    let mut cursor = log.cursor(from).unwrap();
    for offset in from..to {
        let read = cursor.next().await.unwrap().expect("an entry");
        assert_eq!(read.offset(), offset);
        assert!(*read == *entry(offset), "entry {offset} differs");
        let checksum = v1::checksum(previous, &read);
        assert_eq!(read.checksum(), Some(checksum), "the chain at {offset}");
        previous = checksum;
    }
    previous
}

/// The checksum of the chain of `entry(from..to)` after `previous`.
fn chain(from: u64, to: u64, mut previous: u32) -> u32 {
    for offset in from..to {
        previous = v1::checksum(previous, &entry(offset));
    }
    previous
}

/// The base offsets of the V1 segments in `dir`, and of their indexes.
fn files(dir: &Path) -> (Vec<u64>, Vec<u64>) {
    let mut segments = Vec::new();
    let mut indexes = Vec::new();
    for name in std::fs::read_dir(dir).unwrap() {
        let name = name.unwrap().file_name().into_string().unwrap();
        if let Some(base) = name.strip_suffix(".txnx") {
            segments.push(base.parse().unwrap());
        } else if let Some(base) = name.strip_suffix(".idxx") {
            indexes.push(base.parse().unwrap());
        } else if !name.ends_with(".seg") && name != ".fanwal-probe" {
            panic!("unexpected file {name}");
        }
    }
    segments.sort_unstable();
    indexes.sort_unstable();
    (segments, indexes)
}

fn segment_file(dir: &Path, base: u64) -> PathBuf {
    dir.join(format!("{base}.txnx"))
}

fn index_file(dir: &Path, base: u64) -> PathBuf {
    dir.join(format!("{base}.idxx"))
}

/// The records of a V1 segment file: each one's position, previous CRC,
/// CRC and payload, up to the end of the data.
fn records(bytes: &[u8]) -> Vec<(usize, u32, u32, Vec<u8>)> {
    let mut at = 0;
    let mut out = Vec::new();
    while let v1::Step::Record(record) = next(bytes, at) {
        out.push((at, record.previous, record.crc, record.payload.to_vec()));
        at += record.size;
    }
    out
}

fn next(bytes: &[u8], at: usize) -> v1::Step<'_> {
    v1::next_record(bytes.get(at..).unwrap_or_default())
}

/// The index file Go would write for a segment's bytes.
fn expected_index(bytes: &[u8]) -> Vec<u8> {
    let positions: Vec<u8> = records(bytes)
        .iter()
        .flat_map(|(at, ..)| u32::try_from(*at).unwrap().to_be_bytes())
        .collect();
    v1::encode_index(&positions)
}

#[compio::test]
async fn v1_new_log_creates_segment_zero() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.unwrap();
    assert_eq!((log.first_offset(), log.head()), (0, 0));
    assert_eq!(files(dir.path()), (vec![0], vec![]));
    log.close().await.unwrap();
    // An empty segment never gets an index.
    assert_eq!(files(dir.path()), (vec![0], vec![]));
}

#[compio::test]
async fn v1_files_have_go_sizes() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.unwrap();
    append_all(&log, 0..400).await;
    log.close().await.unwrap();
    let (segments, _) = files(dir.path());
    assert!(segments.len() > 2, "the log rolled over: {segments:?}");
    for base in segments {
        let len = std::fs::metadata(segment_file(dir.path(), base))
            .unwrap()
            .len();
        assert_eq!(len, SEGMENT + 1, "a segment file is one byte past its size");
    }
}

#[compio::test]
async fn v1_chain_continues_across_roll_over_and_reopen() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.unwrap();
    append_all(&log, 0..300).await;
    assert_eq!(read_chain(&log, 0, 300, 0).await, chain(0, 300, 0));
    drop(log);

    let log = builder(dir.path()).open().await.unwrap();
    assert_eq!(log.head(), 300);
    append_all(&log, 300..500).await;
    assert_eq!(read_chain(&log, 0, 500, 0).await, chain(0, 500, 0));
    log.close().await.unwrap();

    // On disk: each segment's first record chains from the previous
    // segment's last.
    let (segments, _) = files(dir.path());
    let mut previous = 0;
    for base in segments {
        let bytes = std::fs::read(segment_file(dir.path(), base)).unwrap();
        for (_, stored, crc, _) in records(&bytes) {
            assert_eq!(stored, previous);
            previous = crc;
        }
    }
    assert_eq!(previous, chain(0, 500, 0));
}

#[compio::test]
async fn v1_roll_over_point_matches() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.unwrap();
    append_all(&log, 0..400).await;
    log.close().await.unwrap();
    let (segments, _) = files(dir.path());
    for pair in segments.windows(2) {
        let bytes = std::fs::read(segment_file(dir.path(), pair[0])).unwrap();
        let read = records(&bytes);
        assert_eq!(pair[0] + read.len() as u64, pair[1], "no gap");
        let end = read
            .last()
            .map(|(at, _, _, payload)| at + 12 + payload.len());
        let end = end.unwrap() as u64;
        let next = (12 + entry(pair[1]).len()) as u64;
        assert!(
            end + next > SEGMENT,
            "segment {} rolled over only when the next record didn't fit",
            pair[0]
        );
    }
}

#[compio::test]
async fn v1_index_written_at_seal_and_close() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.unwrap();
    append_all(&log, 0..400).await;
    let (segments, indexes) = files(dir.path());
    assert_eq!(indexes, segments[..segments.len() - 1], "sealed ones only");
    log.close().await.unwrap();
    let (segments, indexes) = files(dir.path());
    assert_eq!(indexes, segments, "close writes the last one");
    for base in segments {
        let bytes = std::fs::read(segment_file(dir.path(), base)).unwrap();
        let index = std::fs::read(index_file(dir.path(), base)).unwrap();
        assert_eq!(index, expected_index(&bytes), "the index of {base}");
    }
}

#[compio::test]
async fn v1_reopen_removes_the_index() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.unwrap();
    append_all(&log, 0..10).await;
    log.close().await.unwrap();
    assert_eq!(files(dir.path()), (vec![0], vec![0]));
    let log = builder(dir.path()).open().await.unwrap();
    assert_eq!(files(dir.path()), (vec![0], vec![]));
    append_all(&log, 10..20).await;
    drop(log);
    // Dropped, as in a crash: no index.
    assert_eq!(files(dir.path()), (vec![0], vec![]));
}

#[compio::test]
async fn v1_acknowledged_entries_survive_drop() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.unwrap();
    append_all(&log, 0..250).await;
    drop(log);
    let log = builder(dir.path()).open().await.unwrap();
    assert_eq!(log.head(), 250);
    read_chain(&log, 0, 250, 0).await;
}

#[compio::test]
async fn v1_missing_or_bad_index_is_rebuilt() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.unwrap();
    append_all(&log, 0..400).await;
    log.close().await.unwrap();
    let (segments, _) = files(dir.path());
    assert!(segments.len() >= 3);
    std::fs::remove_file(index_file(dir.path(), segments[0])).unwrap();
    let mut bad = std::fs::read(index_file(dir.path(), segments[1])).unwrap();
    bad[5] ^= 1;
    std::fs::write(index_file(dir.path(), segments[1]), &bad).unwrap();

    let log = builder(dir.path()).open().await.unwrap();
    read_chain(&log, 0, 400, 0).await;
    for base in &segments[..2] {
        let bytes = std::fs::read(segment_file(dir.path(), *base)).unwrap();
        let index = std::fs::read(index_file(dir.path(), *base)).unwrap();
        assert_eq!(index, expected_index(&bytes), "rebuilt and written back");
    }
}

/// Writes 0..10 in one segment, drops the log and damages the record of 9.
async fn damaged_tail(dir: &Path) -> usize {
    let log = builder(dir).open().await.unwrap();
    append_all(&log, 0..10).await;
    drop(log);
    let path = segment_file(dir, 0);
    let mut bytes = std::fs::read(&path).unwrap();
    let (at, ..) = records(&bytes)[9];
    bytes[at + 12] ^= 0xff;
    std::fs::write(&path, &bytes).unwrap();
    at
}

#[compio::test]
async fn v1_bad_tail_without_commit_offset_is_an_error() {
    let dir = temp_dir();
    damaged_tail(dir.path()).await;
    let opened = builder(dir.path()).open().await;
    assert!(matches!(opened, Err(Error::Corrupt { segment: 0, .. })));
    // At or below the commit offset it is an error too.
    let opened = builder(dir.path()).commit_offset(|| Some(9)).open().await;
    assert!(matches!(opened, Err(Error::Corrupt { segment: 0, .. })));
}

#[compio::test]
async fn v1_bad_tail_past_commit_offset_is_discarded_and_zeroed() {
    let dir = temp_dir();
    let end = damaged_tail(dir.path()).await;
    let log = builder(dir.path())
        .commit_offset(|| Some(8))
        .open()
        .await
        .unwrap();
    assert_eq!(log.head(), 9);
    let bytes = std::fs::read(segment_file(dir.path(), 0)).unwrap();
    assert!(
        bytes[end..].iter().all(|byte| *byte == 0),
        "the discarded tail is zeroed"
    );
    append_all(&log, 9..12).await;
    read_chain(&log, 0, 12, 0).await;
}

#[compio::test]
async fn v1_empty_segment_before_the_last_drops_the_last() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.unwrap();
    append_all(&log, 0..400).await;
    drop(log);
    let (segments, _) = files(dir.path());
    let n = segments.len();
    assert!(n >= 3);
    // The second-to-last segment lost its entries.
    let empty = segments[n - 2];
    std::fs::write(
        segment_file(dir.path(), empty),
        vec![0; SEGMENT as usize + 1],
    )
    .unwrap();
    std::fs::remove_file(index_file(dir.path(), empty)).unwrap();

    let log = builder(dir.path()).open().await.unwrap();
    assert_eq!(log.head(), empty);
    assert_eq!(files(dir.path()).0, segments[..n - 1]);
    read_chain(&log, 0, empty, 0).await;
    // The chain goes on from the last entry before the empty segment.
    append_all(&log, empty..empty + 5).await;
    read_chain(&log, 0, empty + 5, 0).await;
}

#[compio::test]
async fn v1_truncate_zeroes_and_reopens_like_go() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.unwrap();
    append_all(&log, 0..400).await;
    let (segments, _) = files(dir.path());
    assert!(segments.len() >= 3);
    let holder = segments[0];
    let cut = (segments[1] - holder) / 2;

    // Into a sealed segment: the later ones go, its index goes, and the
    // bytes after the kept record are zero.
    log.truncate(cut).await.unwrap();
    assert_eq!(log.head(), cut);
    assert_eq!(files(dir.path()), (vec![holder], vec![]));
    let bytes = std::fs::read(segment_file(dir.path(), holder)).unwrap();
    let kept = records(&bytes);
    assert_eq!(kept.len() as u64, cut);
    let (at, _, _, payload) = kept.last().unwrap();
    assert!(
        bytes[at + 12 + payload.len()..]
            .iter()
            .all(|byte| *byte == 0)
    );

    // The chain continues from the last kept record.
    append_all(&log, cut..cut + 3).await;
    read_chain(&log, 0, cut + 3, 0).await;

    // Inside the segment being written.
    log.truncate(cut + 1).await.unwrap();
    let bytes = std::fs::read(segment_file(dir.path(), holder)).unwrap();
    assert_eq!(records(&bytes).len() as u64, cut + 1);
    append_all(&log, cut + 1..400).await;
    read_chain(&log, 0, 400, 0).await;

    // To a segment's base: the segment before it is written again.
    let (segments, _) = files(dir.path());
    log.truncate(segments[1]).await.unwrap();
    assert_eq!(files(dir.path()), (vec![segments[0]], vec![]));
    append_all(&log, segments[1]..segments[1] + 2).await;
    read_chain(&log, 0, segments[1] + 2, 0).await;
    log.close().await.unwrap();

    let log = builder(dir.path()).open().await.unwrap();
    read_chain(&log, 0, log.head(), 0).await;

    // Below the first offset: the log starts over there.
    log.truncate(0).await.unwrap();
    assert_eq!(files(dir.path()), (vec![0], vec![]));
    append_all(&log, 0..5).await;
    read_chain(&log, 0, 5, 0).await;
}

#[compio::test]
async fn v1_reset_starts_at_an_offset_with_a_seed() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.unwrap();
    append_all(&log, 0..50).await;
    log.reset(1000, 0xdead_beef).await.unwrap();
    assert_eq!((log.first_offset(), log.head()), (1000, 1000));
    assert_eq!(files(dir.path()), (vec![1000], vec![]));
    append_all(&log, 1000..1010).await;
    read_chain(&log, 1000, 1010, 0xdead_beef).await;
    drop(log);
    let log = builder(dir.path()).open().await.unwrap();
    assert_eq!((log.first_offset(), log.head()), (1000, 1010));
    read_chain(&log, 1000, 1010, 0xdead_beef).await;
}

#[compio::test]
async fn v1_trim_removes_index_then_segment() {
    let dir = temp_dir();
    let log = builder(dir.path())
        .recycle_segments(2)
        .open()
        .await
        .unwrap();
    append_all(&log, 0..400).await;
    let (segments, _) = files(dir.path());
    // Inside the third segment: the first two go, never as spares.
    log.trim(segments[2] + 1).await.unwrap();
    assert_eq!(log.first_offset(), segments[2]);
    let (left, indexes) = files(dir.path());
    assert_eq!(left, segments[2..]);
    assert_eq!(indexes, segments[2..segments.len() - 1]);
    assert!(matches!(log.cursor(0), Err(Error::Trimmed { .. })));
    read_chain(&log, segments[2], 400, chain(0, segments[2], 0)).await;
}

#[compio::test]
async fn v1_corrupt_record_fails_the_read() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.unwrap();
    append_all(&log, 0..400).await;
    log.close().await.unwrap();
    let path = segment_file(dir.path(), 0);
    let mut bytes = std::fs::read(&path).unwrap();
    let (at, ..) = records(&bytes)[3];
    bytes[at + 13] ^= 1;
    std::fs::write(&path, &bytes).unwrap();

    let log = builder(dir.path()).open().await.unwrap();
    let mut cursor = log.cursor(0).unwrap();
    for _ in 0..3 {
        cursor.next().await.unwrap().unwrap();
    }
    assert!(matches!(
        cursor.next().await,
        Err(Error::Corrupt { segment: 0, .. })
    ));
}

#[compio::test]
async fn v1_older_txn_files_are_refused() {
    let dir = temp_dir();
    std::fs::write(dir.path().join("0.txn"), [0; 16]).unwrap();
    let opened = builder(dir.path()).open().await;
    assert!(
        matches!(opened, Err(Error::UnsupportedFormat { .. })),
        "{opened:?}"
    );
    let opened = builder(dir.path())
        .format(Format::V2)
        .max_entry_size(16 << 10)
        .open()
        .await;
    assert!(matches!(opened, Err(Error::UnsupportedFormat { .. })));
}

#[compio::test]
async fn v1_reads_the_go_golden_segment() {
    // Written by the Go codec: 17 records chained after 0x0a1b2c3d.
    let golden = include_bytes!("../../fanwal-codec/testdata/v1/0.txnx");
    let sizes = [
        1, 2, 3, 7, 8, 15, 16, 31, 32, 63, 64, 127, 128, 255, 256, 1024, 4096,
    ];
    let dir = temp_dir();
    std::fs::write(segment_file(dir.path(), 0), golden).unwrap();
    let log = builder(dir.path()).open().await.unwrap();
    assert_eq!(log.head(), 17);
    let mut cursor = log.cursor(0).unwrap();
    let mut previous = 0x0a1b_2c3d;
    for (record, size) in sizes.into_iter().enumerate() {
        let read = cursor.next().await.unwrap().unwrap();
        let expected: Vec<u8> = (0..size)
            .map(|at| u8::try_from((record * 31 + at) % 251).unwrap())
            .collect();
        assert_eq!(*read, *expected);
        previous = v1::checksum(previous, &expected);
        assert_eq!(read.checksum(), Some(previous));
    }
    // The chain continues from Go's last record.
    log.append(b"after go").await.unwrap();
    let read = cursor.next().await.unwrap().unwrap();
    assert_eq!(read.checksum(), Some(v1::checksum(previous, b"after go")));
}

#[compio::test]
async fn v1_migrates_to_v2_and_never_back() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.unwrap();
    append_all(&log, 0..300).await;
    drop(log);
    let (v1_segments, _) = files(dir.path());

    let v2 = |dir: &Path| {
        builder(dir)
            .format(Format::V2)
            .max_entry_size(16 << 10)
            .open()
    };
    // Entries of the V2 era stay below V2's limit.
    let small = |offset: u64| {
        let mut bytes = entry(offset);
        bytes.truncate(1000);
        bytes
    };
    let log = v2(dir.path()).await.unwrap();
    assert_eq!(log.head(), 300);
    // The V1 segment being written was sealed with its index.
    let last = *v1_segments.last().unwrap();
    assert!(index_file(dir.path(), last).exists());
    assert!(
        dir.path().join(format!("{:020}.seg", 300)).exists(),
        "new segments are V2"
    );
    for offset in 300..600 {
        log.append(&small(offset)).await.unwrap();
    }
    read_chain(&log, 0, 300, 0).await;
    let mut cursor = log.cursor(298).unwrap();
    assert!(cursor.next().await.unwrap().unwrap().checksum().is_some());
    cursor.next().await.unwrap().unwrap();
    let read = cursor.next().await.unwrap().unwrap();
    assert_eq!((read.offset(), read.checksum()), (300, None));
    assert!(*read == *small(300));
    drop(log);

    // V2 to V1 is refused.
    let refused = builder(dir.path()).open().await;
    assert!(matches!(
        refused,
        Err(Error::InvalidOption { name: "format", .. })
    ));

    // Reopened in V2, both formats read back; trimming drops the V1 files.
    let log = v2(dir.path()).await.unwrap();
    assert_eq!(log.head(), 600);
    read_chain(&log, 0, 300, 0).await;
    log.trim(300).await.unwrap();
    assert_eq!(log.first_offset(), 300);
    assert_eq!(files(dir.path()), (vec![], vec![]));

    // Truncating back into V1 keeps V2 for new segments.
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.unwrap();
    append_all(&log, 0..300).await;
    drop(log);
    let log = v2(dir.path()).await.unwrap();
    log.truncate(250).await.unwrap();
    for offset in 250..260 {
        log.append(&small(offset)).await.unwrap();
    }
    read_chain(&log, 0, 250, 0).await;
    assert!(dir.path().join(format!("{:020}.seg", 250)).exists());
}

#[compio::test]
async fn v1_options_are_checked() {
    let dir = temp_dir();
    let opened = builder(dir.path())
        .max_entry_size(SEGMENT as usize - 11)
        .open()
        .await;
    assert!(matches!(
        opened,
        Err(Error::InvalidOption {
            name: "max_entry_size",
            ..
        })
    ));
    let log = builder(dir.path())
        .max_entry_size(SEGMENT as usize - 12)
        .open()
        .await
        .unwrap();
    // The largest entry fills a segment by itself.
    let big = vec![7; SEGMENT as usize - 12];
    log.append(b"x").await.unwrap();
    log.append(&big).await.unwrap();
    assert_eq!(files(dir.path()).0, vec![0, 1]);
    let mut cursor = log.cursor(1).unwrap();
    assert!(*cursor.next().await.unwrap().unwrap() == *big);
}

#[compio::test]
async fn v1_empty_segment_is_dropped_when_migrating() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.unwrap();
    append_all(&log, 0..400).await;
    drop(log);
    let (segments, _) = files(dir.path());
    // A crash right after a roll-over leaves the last segment empty.
    let last = *segments.last().unwrap();
    std::fs::write(
        segment_file(dir.path(), last),
        vec![0; SEGMENT as usize + 1],
    )
    .unwrap();
    let log = builder(dir.path())
        .format(Format::V2)
        .max_entry_size(16 << 10)
        .open()
        .await
        .unwrap();
    assert_eq!(log.head(), last);
    assert_eq!(files(dir.path()).0, segments[..segments.len() - 1]);
    assert!(dir.path().join(format!("{last:020}.seg")).exists());
    read_chain(&log, 0, last, 0).await;
    log.append(b"v2").await.unwrap();
    log.close().await.unwrap();

    // A new, empty V1 log moves to V2 at offset 0.
    let dir = temp_dir();
    builder(dir.path())
        .open()
        .await
        .unwrap()
        .close()
        .await
        .unwrap();
    let log = builder(dir.path())
        .format(Format::V2)
        .max_entry_size(16 << 10)
        .open()
        .await
        .unwrap();
    assert_eq!(files(dir.path()), (vec![], vec![]));
    log.append(b"v2").await.unwrap();
}
