//! Format V1 end to end, checked against the behaviour of the format's Go
//! implementation item by item: file names and sizes, the CRC chain across
//! segments, index files, recovery of a damaged tail, truncation, trimming
//! and the one-way move to V2. The seed picks the I/O mode and sizes.
#![cfg(all(compio_sim, target_os = "linux"))]

mod common;

use std::ops::Range;
use std::path::{Path, PathBuf};

use fanwal::{Error, Format, Log, LogBuilder};
use fanwal_codec::v1;

use common::{CHUNK, Fixed, Settings, exists, file_names, read_file, remove_file, write_file};

const DIR: &str = "/wal";

/// Enough entries to fill at least three segments of the largest size the
/// seed picks.
const COUNT: u64 = 1000;

/// A V1 log with the seed's settings, whose entries may be larger than a
/// chunk.
fn builder(settings: &Settings, dir: &Path) -> LogBuilder {
    settings
        .builder(dir)
        .format(Format::V1)
        .memory_limit(4 * CHUNK)
        .max_entry_size(40 << 10)
}

/// A V2 builder for the same directory, for the move from V1.
fn v2_builder(settings: &Settings, dir: &Path) -> LogBuilder {
    settings
        .builder(dir)
        .format(Format::V2)
        .max_entry_size(16 << 10)
}

/// The entry with `offset`: its size and bytes follow from the offset; some
/// are larger than a chunk.
fn entry(offset: u64) -> Vec<u8> {
    let len = if offset % 50 == 7 {
        usize::try_from(offset * 131 % 8000).expect("small") + CHUNK
    } else {
        usize::try_from(offset * 37 % 900 + 1).expect("small")
    };
    let start = usize::try_from(offset * 7).expect("small");
    (0..len)
        .map(|at| u8::try_from((start + at) % 253).expect("a byte"))
        .collect()
}

async fn append_all(log: &Log, offsets: Range<u64>) {
    let appends: Vec<_> = offsets
        .clone()
        .map(|offset| log.append(&entry(offset)))
        .collect();
    for (append, offset) in appends.into_iter().zip(offsets) {
        assert_eq!(append.await.expect("appends").offset, offset, "in order");
    }
}

/// Reads `[from, to)` and checks each entry, and that the checksums chain
/// from `previous` (the checksum before `from`).
async fn read_chain(log: &Log, from: u64, to: u64, mut previous: u32) -> u32 {
    let mut cursor = log.cursor(from).expect("a cursor inside the log");
    for offset in from..to {
        let read = cursor.next().await.expect("reads").expect("an entry");
        assert_eq!(read.offset(), offset, "in order");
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
async fn files(dir: &Path) -> (Vec<u64>, Vec<u64>) {
    let mut segments = Vec::new();
    let mut indexes = Vec::new();
    for name in file_names(dir).await {
        if let Some(base) = name.strip_suffix(".txnx") {
            segments.push(base.parse().expect("a base offset"));
        } else if let Some(base) = name.strip_suffix(".idxx") {
            indexes.push(base.parse().expect("a base offset"));
        } else {
            assert!(
                name.ends_with(".seg") || name == ".fanwal-probe",
                "unexpected file {name}"
            );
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
    while let v1::Step::Record(record) = v1::next_record(bytes.get(at..).unwrap_or_default()) {
        out.push((at, record.previous, record.crc, record.payload.to_vec()));
        at += record.size;
    }
    out
}

/// The index file Go would write for a segment's bytes.
fn expected_index(bytes: &[u8]) -> Vec<u8> {
    let positions: Vec<u8> = records(bytes)
        .iter()
        .flat_map(|(at, ..)| u32::try_from(*at).expect("small").to_be_bytes())
        .collect();
    v1::encode_index(&positions)
}

#[compio_sim::test]
async fn v1_new_log_creates_segment_zero() {
    let dir = Path::new(DIR);
    let log = builder(&Settings::draw(), dir).open().await.expect("opens");
    assert_eq!((log.first_offset(), log.head()), (0, 0), "empty");
    assert_eq!(files(dir).await, (vec![0], vec![]), "segment 0, no index");
    log.close().await.expect("closes");
    assert_eq!(
        files(dir).await,
        (vec![0], vec![]),
        "an empty segment never gets an index"
    );
}

#[compio_sim::test]
async fn v1_files_have_go_sizes() {
    let dir = Path::new(DIR);
    let settings = Settings::draw();
    let log = builder(&settings, dir).open().await.expect("opens");
    append_all(&log, 0..COUNT).await;
    log.close().await.expect("closes");
    let (segments, _) = files(dir).await;
    assert!(segments.len() > 2, "the log rolled over: {segments:?}");
    for base in segments {
        let len = compio::fs::metadata(segment_file(dir, base))
            .await
            .expect("the segment's metadata")
            .len();
        assert_eq!(
            len,
            settings.segment_size() + 1,
            "a segment file is one byte past its size"
        );
    }
}

#[compio_sim::test]
async fn v1_chain_continues_across_roll_over_and_reopen() {
    let dir = Path::new(DIR);
    let settings = Settings::draw();
    let log = builder(&settings, dir).open().await.expect("opens");
    append_all(&log, 0..600).await;
    assert_eq!(
        read_chain(&log, 0, 600, 0).await,
        chain(0, 600, 0),
        "chained"
    );
    drop(log);

    let log = builder(&settings, dir).open().await.expect("reopens");
    assert_eq!(log.head(), 600, "every entry");
    append_all(&log, 600..COUNT).await;
    assert_eq!(
        read_chain(&log, 0, COUNT, 0).await,
        chain(0, COUNT, 0),
        "the chain goes on after reopening"
    );
    log.close().await.expect("closes");

    // On disk: each segment's first record chains from the previous
    // segment's last.
    let (segments, _) = files(dir).await;
    let mut previous = 0;
    for base in segments {
        let bytes = read_file(&segment_file(dir, base)).await;
        for (_, stored, crc, _) in records(&bytes) {
            assert_eq!(stored, previous, "segment {base} chains on");
            previous = crc;
        }
    }
    assert_eq!(previous, chain(0, COUNT, 0), "the same chain on disk");
}

#[compio_sim::test]
async fn v1_roll_over_point_matches() {
    let dir = Path::new(DIR);
    let settings = Settings::draw();
    let log = builder(&settings, dir).open().await.expect("opens");
    append_all(&log, 0..COUNT).await;
    log.close().await.expect("closes");
    let (segments, _) = files(dir).await;
    for pair in segments.windows(2) {
        let bytes = read_file(&segment_file(dir, pair[0])).await;
        let read = records(&bytes);
        assert_eq!(pair[0] + read.len() as u64, pair[1], "no gap");
        let (at, _, _, payload) = read.last().expect("a record");
        let end = (at + 12 + payload.len()) as u64;
        let next = (12 + entry(pair[1]).len()) as u64;
        assert!(
            end + next > settings.segment_size(),
            "segment {} rolled over only when the next record didn't fit",
            pair[0]
        );
    }
}

#[compio_sim::test]
async fn v1_index_written_at_seal_and_close() {
    let dir = Path::new(DIR);
    let log = builder(&Settings::draw(), dir).open().await.expect("opens");
    append_all(&log, 0..COUNT).await;
    let (segments, indexes) = files(dir).await;
    assert_eq!(indexes, segments[..segments.len() - 1], "sealed ones only");
    log.close().await.expect("closes");
    let (segments, indexes) = files(dir).await;
    assert_eq!(indexes, segments, "close writes the last one");
    for base in segments {
        let bytes = read_file(&segment_file(dir, base)).await;
        let index = read_file(&index_file(dir, base)).await;
        assert_eq!(index, expected_index(&bytes), "the index of {base}");
    }
}

#[compio_sim::test]
async fn v1_reopen_removes_the_index() {
    let dir = Path::new(DIR);
    let settings = Settings::draw();
    let log = builder(&settings, dir).open().await.expect("opens");
    append_all(&log, 0..10).await;
    log.close().await.expect("closes");
    assert_eq!(files(dir).await, (vec![0], vec![0]), "closed with an index");
    let log = builder(&settings, dir).open().await.expect("reopens");
    assert_eq!(
        files(dir).await,
        (vec![0], vec![]),
        "the segment being written has no index"
    );
    append_all(&log, 10..20).await;
    drop(log);
    // Dropped, as in a crash: no index.
    assert_eq!(files(dir).await, (vec![0], vec![]), "no index after a drop");
}

#[compio_sim::test]
async fn v1_acknowledged_entries_survive_drop() {
    let dir = Path::new(DIR);
    let settings = Settings::draw();
    let log = builder(&settings, dir).open().await.expect("opens");
    append_all(&log, 0..250).await;
    drop(log);
    let log = builder(&settings, dir).open().await.expect("reopens");
    assert_eq!(log.head(), 250, "every acknowledged entry");
    read_chain(&log, 0, 250, 0).await;
}

#[compio_sim::test]
async fn v1_missing_or_bad_index_is_rebuilt() {
    let dir = Path::new(DIR);
    let settings = Settings::draw();
    let log = builder(&settings, dir).open().await.expect("opens");
    append_all(&log, 0..COUNT).await;
    log.close().await.expect("closes");
    let (segments, _) = files(dir).await;
    assert!(segments.len() >= 3, "three segments: {segments:?}");
    remove_file(&index_file(dir, segments[0])).await;
    let mut bad = read_file(&index_file(dir, segments[1])).await;
    bad[5] ^= 1;
    write_file(&index_file(dir, segments[1]), bad).await;

    let log = builder(&settings, dir).open().await.expect("reopens");
    read_chain(&log, 0, COUNT, 0).await;
    for base in &segments[..2] {
        let bytes = read_file(&segment_file(dir, *base)).await;
        let index = read_file(&index_file(dir, *base)).await;
        assert_eq!(index, expected_index(&bytes), "rebuilt and written back");
    }
}

/// Writes 0..10 in one segment, drops the log and damages the record of 9.
async fn damaged_tail(settings: &Settings, dir: &Path) -> usize {
    let log = builder(settings, dir).open().await.expect("opens");
    append_all(&log, 0..10).await;
    drop(log);
    let path = segment_file(dir, 0);
    let mut bytes = read_file(&path).await;
    let (at, ..) = records(&bytes)[9];
    bytes[at + 12] ^= 0xff;
    write_file(&path, bytes).await;
    at
}

#[compio_sim::test]
async fn v1_bad_tail_without_commit_offset_is_an_error() {
    let dir = Path::new(DIR);
    let settings = Settings::draw();
    damaged_tail(&settings, dir).await;
    let opened = builder(&settings, dir).open().await;
    assert!(
        matches!(opened, Err(Error::Corrupt { segment: 0, .. })),
        "a damaged tail with nothing to say it wasn't committed"
    );
    // At or below the commit offset it is an error too.
    let opened = builder(&settings, dir).commit(Fixed(Some(9))).open().await;
    assert!(
        matches!(opened, Err(Error::Corrupt { segment: 0, .. })),
        "a damaged committed record"
    );
}

#[compio_sim::test]
async fn v1_bad_tail_past_commit_offset_is_discarded_and_zeroed() {
    let dir = Path::new(DIR);
    let settings = Settings::draw();
    let end = damaged_tail(&settings, dir).await;
    let log = builder(&settings, dir)
        .commit(Fixed(Some(8)))
        .open()
        .await
        .expect("opens, discarding the tail");
    assert_eq!(log.head(), 9, "the entries before the damaged one");
    let bytes = read_file(&segment_file(dir, 0)).await;
    assert!(
        bytes[end..].iter().all(|byte| *byte == 0),
        "the discarded tail is zeroed"
    );
    append_all(&log, 9..12).await;
    read_chain(&log, 0, 12, 0).await;
}

#[compio_sim::test]
async fn v1_empty_segment_before_the_last_drops_the_last() {
    let dir = Path::new(DIR);
    let settings = Settings::draw();
    let log = builder(&settings, dir).open().await.expect("opens");
    append_all(&log, 0..COUNT).await;
    drop(log);
    let (segments, _) = files(dir).await;
    let n = segments.len();
    assert!(n >= 3, "three segments: {segments:?}");
    // The second-to-last segment lost its entries.
    let empty = segments[n - 2];
    let size = usize::try_from(settings.segment_size()).expect("small") + 1;
    write_file(&segment_file(dir, empty), vec![0; size]).await;
    remove_file(&index_file(dir, empty)).await;

    let log = builder(&settings, dir).open().await.expect("reopens");
    assert_eq!(log.head(), empty, "the log ends before the empty segment");
    assert_eq!(
        files(dir).await.0,
        segments[..n - 1],
        "the last one is gone"
    );
    read_chain(&log, 0, empty, 0).await;
    // The chain goes on from the last entry before the empty segment.
    append_all(&log, empty..empty + 5).await;
    read_chain(&log, 0, empty + 5, 0).await;
}

#[compio_sim::test]
async fn v1_truncate_zeroes_and_reopens_like_go() {
    let dir = Path::new(DIR);
    let settings = Settings::draw();
    let log = builder(&settings, dir).open().await.expect("opens");
    append_all(&log, 0..COUNT).await;
    let (segments, _) = files(dir).await;
    assert!(segments.len() >= 3, "three segments: {segments:?}");
    let holder = segments[0];
    let cut = (segments[1] - holder) / 2;

    // Into a sealed segment: the later ones go, its index goes, and the
    // bytes after the kept record are zero.
    log.truncate(cut).await.expect("truncates");
    assert_eq!(log.head(), cut, "the new head");
    assert_eq!(files(dir).await, (vec![holder], vec![]), "one segment left");
    let bytes = read_file(&segment_file(dir, holder)).await;
    let kept = records(&bytes);
    assert_eq!(kept.len() as u64, cut, "the records before the cut");
    let (at, _, _, payload) = kept.last().expect("a record");
    assert!(
        bytes[at + 12 + payload.len()..]
            .iter()
            .all(|byte| *byte == 0),
        "zero after the kept record"
    );

    // The chain continues from the last kept record.
    append_all(&log, cut..cut + 3).await;
    read_chain(&log, 0, cut + 3, 0).await;

    // Inside the segment being written.
    log.truncate(cut + 1).await.expect("truncates");
    let bytes = read_file(&segment_file(dir, holder)).await;
    assert_eq!(records(&bytes).len() as u64, cut + 1, "one record after it");
    append_all(&log, cut + 1..COUNT).await;
    read_chain(&log, 0, COUNT, 0).await;

    // To a segment's base: the segment before it is written again.
    let (segments, _) = files(dir).await;
    log.truncate(segments[1]).await.expect("truncates");
    assert_eq!(files(dir).await, (vec![segments[0]], vec![]), "the first");
    append_all(&log, segments[1]..segments[1] + 2).await;
    read_chain(&log, 0, segments[1] + 2, 0).await;
    log.close().await.expect("closes");

    let log = builder(&settings, dir).open().await.expect("reopens");
    read_chain(&log, 0, log.head(), 0).await;

    // Below the first offset: the log starts over there.
    log.truncate(0).await.expect("truncates");
    assert_eq!(files(dir).await, (vec![0], vec![]), "segment 0 again");
    append_all(&log, 0..5).await;
    read_chain(&log, 0, 5, 0).await;
}

#[compio_sim::test]
async fn v1_reset_starts_at_an_offset_with_a_seed() {
    let dir = Path::new(DIR);
    let settings = Settings::draw();
    let log = builder(&settings, dir).open().await.expect("opens");
    append_all(&log, 0..50).await;
    log.reset(1000, 0xdead_beef).await.expect("resets");
    assert_eq!((log.first_offset(), log.head()), (1000, 1000), "at 1000");
    assert_eq!(files(dir).await, (vec![1000], vec![]), "one new segment");
    append_all(&log, 1000..1010).await;
    read_chain(&log, 1000, 1010, 0xdead_beef).await;
    drop(log);
    let log = builder(&settings, dir).open().await.expect("reopens");
    assert_eq!(
        (log.first_offset(), log.head()),
        (1000, 1010),
        "the reset survives reopening"
    );
    read_chain(&log, 1000, 1010, 0xdead_beef).await;
}

#[compio_sim::test]
async fn v1_trim_removes_index_then_segment() {
    let dir = Path::new(DIR);
    let log = builder(&Settings::draw(), dir)
        .recycle_segments(2)
        .open()
        .await
        .expect("opens");
    append_all(&log, 0..COUNT).await;
    let (segments, _) = files(dir).await;
    // Inside the third segment: the first two go, never as spares.
    log.trim(segments[2] + 1).await.expect("trims");
    assert_eq!(log.first_offset(), segments[2], "the third segment's base");
    let (left, indexes) = files(dir).await;
    assert_eq!(left, segments[2..], "the first two are gone");
    assert_eq!(
        indexes,
        segments[2..segments.len() - 1],
        "with their indexes, and nothing became a spare"
    );
    assert!(
        matches!(log.cursor(0), Err(Error::Trimmed { .. })),
        "below the first offset"
    );
    read_chain(&log, segments[2], COUNT, chain(0, segments[2], 0)).await;
}

#[compio_sim::test]
async fn v1_corrupt_record_fails_the_read() {
    let dir = Path::new(DIR);
    let settings = Settings::draw();
    let log = builder(&settings, dir).open().await.expect("opens");
    append_all(&log, 0..COUNT).await;
    log.close().await.expect("closes");
    let path = segment_file(dir, 0);
    let mut bytes = read_file(&path).await;
    let (at, ..) = records(&bytes)[3];
    bytes[at + 13] ^= 1;
    write_file(&path, bytes).await;

    let log = builder(&settings, dir).open().await.expect("reopens");
    let mut cursor = log.cursor(0).expect("a cursor at the start");
    for _ in 0..3 {
        cursor.next().await.expect("reads").expect("an entry");
    }
    assert!(
        matches!(cursor.next().await, Err(Error::Corrupt { segment: 0, .. })),
        "the damaged record fails the read"
    );
}

#[compio_sim::test]
async fn v1_older_txn_files_are_refused() {
    let dir = Path::new(DIR);
    let settings = Settings::draw();
    compio::fs::create_dir_all(dir)
        .await
        .expect("makes the directory");
    write_file(&dir.join("0.txn"), vec![0; 16]).await;
    let opened = builder(&settings, dir).open().await;
    assert!(
        matches!(opened, Err(Error::UnsupportedFormat { .. })),
        "{opened:?}"
    );
    let opened = v2_builder(&settings, dir).open().await;
    assert!(
        matches!(opened, Err(Error::UnsupportedFormat { .. })),
        "in V2 too: {opened:?}"
    );
}

#[compio_sim::test]
async fn v1_reads_the_go_golden_segment() {
    // Written by the Go codec: 17 records chained after 0x0a1b2c3d.
    let golden = include_bytes!("../../fanwal-codec/testdata/v1/0.txnx");
    let sizes = [
        1, 2, 3, 7, 8, 15, 16, 31, 32, 63, 64, 127, 128, 255, 256, 1024, 4096,
    ];
    let dir = Path::new(DIR);
    compio::fs::create_dir_all(dir)
        .await
        .expect("makes the directory");
    write_file(&segment_file(dir, 0), golden.to_vec()).await;
    let log = builder(&Settings::draw(), dir).open().await.expect("opens");
    assert_eq!(log.head(), 17, "Go's 17 records");
    let mut cursor = log.cursor(0).expect("a cursor at the start");
    let mut previous = 0x0a1b_2c3d;
    for (record, size) in sizes.into_iter().enumerate() {
        let read = cursor.next().await.expect("reads").expect("an entry");
        let expected: Vec<u8> = (0..size)
            .map(|at| u8::try_from((record * 31 + at) % 251).expect("a byte"))
            .collect();
        assert_eq!(*read, *expected, "record {record}");
        previous = v1::checksum(previous, &expected);
        assert_eq!(read.checksum(), Some(previous), "Go's chain");
    }
    // The chain continues from Go's last record.
    log.append(b"after go").await.expect("appends");
    let read = cursor.next().await.expect("reads").expect("an entry");
    assert_eq!(
        read.checksum(),
        Some(v1::checksum(previous, b"after go")),
        "chained from Go's last record"
    );
}

#[compio_sim::test]
async fn v1_migrates_to_v2_and_never_back() {
    let dir = Path::new(DIR);
    let settings = Settings::draw();
    let log = builder(&settings, dir).open().await.expect("opens");
    append_all(&log, 0..300).await;
    drop(log);
    let (v1_segments, _) = files(dir).await;

    // Entries of the V2 era stay below V2's limit.
    let small = |offset: u64| {
        let mut bytes = entry(offset);
        bytes.truncate(1000);
        bytes
    };
    let log = v2_builder(&settings, dir)
        .open()
        .await
        .expect("moves to V2");
    assert_eq!(log.head(), 300, "every V1 entry");
    // The V1 segment being written was sealed with its index.
    let last = *v1_segments.last().expect("a V1 segment");
    assert!(
        exists(&index_file(dir, last)).await,
        "sealed with its index"
    );
    assert!(
        exists(&dir.join(format!("{:020}.seg", 300))).await,
        "new segments are V2"
    );
    for offset in 300..600 {
        log.append(&small(offset)).await.expect("appends");
    }
    read_chain(&log, 0, 300, 0).await;
    let mut cursor = log.cursor(298).expect("a cursor in V1");
    let read = cursor.next().await.expect("reads").expect("an entry");
    assert!(read.checksum().is_some(), "V1 entries have checksums");
    cursor.next().await.expect("reads").expect("an entry");
    let read = cursor.next().await.expect("reads").expect("an entry");
    assert_eq!(
        (read.offset(), read.checksum()),
        (300, None),
        "the cursor crosses into V2"
    );
    assert!(*read == *small(300), "the first V2 entry");
    drop(log);

    // V2 to V1 is refused.
    let refused = builder(&settings, dir).open().await;
    assert!(
        matches!(refused, Err(Error::InvalidOption { name: "format", .. })),
        "{refused:?}"
    );

    // Reopened in V2, both formats read back; trimming drops the V1 files.
    let log = v2_builder(&settings, dir).open().await.expect("reopens");
    assert_eq!(log.head(), 600, "both eras");
    read_chain(&log, 0, 300, 0).await;
    log.trim(300).await.expect("trims");
    assert_eq!(log.first_offset(), 300, "the V2 segment's base");
    assert_eq!(files(dir).await, (vec![], vec![]), "no V1 file left");

    // Truncating back into V1 keeps V2 for new segments.
    let dir = Path::new("/other");
    let log = builder(&settings, dir).open().await.expect("opens");
    append_all(&log, 0..300).await;
    drop(log);
    let log = v2_builder(&settings, dir)
        .open()
        .await
        .expect("moves to V2");
    log.truncate(250).await.expect("truncates");
    for offset in 250..260 {
        log.append(&small(offset)).await.expect("appends");
    }
    read_chain(&log, 0, 250, 0).await;
    assert!(
        exists(&dir.join(format!("{:020}.seg", 250))).await,
        "a V2 segment at the new head"
    );
}

#[compio_sim::test]
async fn v1_options_are_checked() {
    let dir = Path::new(DIR);
    let settings = Settings::draw();
    let segment = usize::try_from(settings.segment_size()).expect("small");
    let opened = builder(&settings, dir)
        .max_entry_size(segment - 11)
        .open()
        .await;
    assert!(
        matches!(
            opened,
            Err(Error::InvalidOption {
                name: "max_entry_size",
                ..
            })
        ),
        "an entry and its header must fit a segment"
    );
    let log = builder(&settings, dir)
        .max_entry_size(segment - 12)
        .open()
        .await
        .expect("opens");
    // The largest entry fills a segment by itself.
    let big = vec![7; segment - 12];
    log.append(b"x").await.expect("appends");
    log.append(&big).await.expect("appends");
    assert_eq!(files(dir).await.0, vec![0, 1], "a segment of its own");
    let mut cursor = log.cursor(1).expect("a cursor at 1");
    let read = cursor.next().await.expect("reads").expect("an entry");
    assert!(*read == *big, "the largest entry reads back");
}

#[compio_sim::test]
async fn v1_empty_segment_is_dropped_when_migrating() {
    let dir = Path::new(DIR);
    let settings = Settings::draw();
    let log = builder(&settings, dir).open().await.expect("opens");
    append_all(&log, 0..COUNT).await;
    drop(log);
    let (segments, _) = files(dir).await;
    // A crash right after a roll-over leaves the last segment empty.
    let last = *segments.last().expect("a segment");
    let size = usize::try_from(settings.segment_size()).expect("small") + 1;
    write_file(&segment_file(dir, last), vec![0; size]).await;
    let log = v2_builder(&settings, dir)
        .open()
        .await
        .expect("moves to V2");
    assert_eq!(log.head(), last, "the log ends before the empty segment");
    assert_eq!(
        files(dir).await.0,
        segments[..segments.len() - 1],
        "the empty V1 segment is gone"
    );
    assert!(
        exists(&dir.join(format!("{last:020}.seg"))).await,
        "a V2 segment takes its place"
    );
    read_chain(&log, 0, last, 0).await;
    log.append(b"v2").await.expect("appends");
    log.close().await.expect("closes");

    // A new, empty V1 log moves to V2 at offset 0.
    let dir = Path::new("/other");
    builder(&settings, dir)
        .open()
        .await
        .expect("opens")
        .close()
        .await
        .expect("closes");
    let log = v2_builder(&settings, dir)
        .open()
        .await
        .expect("moves to V2");
    assert_eq!(files(dir).await, (vec![], vec![]), "no V1 file left");
    log.append(b"v2").await.expect("appends");
}

#[compio_sim::test]
async fn v1_appends_resolve_to_the_crcs_read_back_and_chained() {
    let dir = Path::new(DIR);
    let settings = Settings::draw();
    let log = builder(&settings, dir).open().await.expect("opens");
    let appender = common::Appender::new(&log);
    // Several tasks append at once, so batches are mixed and split across
    // segments.
    let tasks: Vec<_> = (0..compio_sim::rand::range(1..5))
        .map(|_| {
            let appender = appender.clone();
            compio::runtime::spawn(async move {
                let mut appended = Vec::new();
                for _ in 0..compio_sim::rand::range(50..300) {
                    let pending: Vec<_> = (0..compio_sim::rand::range(1..10))
                        .map(|_| appender.append())
                        .collect();
                    for append in pending {
                        appended.push(append.await.expect("appends"));
                    }
                    common::pause(3).await;
                }
                appended
            })
        })
        .collect();
    let mut appended = Vec::new();
    for task in tasks {
        appended.extend(task.await.expect("a task finishes"));
    }
    appended.sort_by_key(|appended| appended.offset);
    let mut cursor = log.cursor(0).expect("a cursor at the start");
    let mut previous = 0;
    for (offset, got) in (0..).zip(&appended) {
        let read = cursor.next().await.expect("reads").expect("an entry");
        assert_eq!(got.offset, offset, "every offset once");
        assert_eq!(got.checksum, read.checksum(), "entry {offset}");
        assert_eq!(
            read.previous_checksum(),
            Some(previous),
            "entry {offset} chains from the one before"
        );
        previous = got.checksum.expect("a V1 CRC");
    }
    log.close().await.expect("closes");
}
