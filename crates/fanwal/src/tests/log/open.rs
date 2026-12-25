use std::future::Future;
use std::path::Path;
use std::pin::pin;
use std::task::{Context, Poll, Waker};

use fanwal_codec::BLOCK_SIZE;
use fanwal_codec::v0;
use fanwal_codec::v1::Step as V1Step;

use super::*;
use crate::log::CommitWatch;
use crate::testing::{
    CHUNK, SEGMENT, append_all, builder, entry, file_names, read_all, shared, temp_dir, v1_builder,
    v1_path, v2_path,
};

/// The bases of the log's segments, with whether each is V1 and active.
fn segments(log: &Log) -> Vec<(u64, Format, bool)> {
    shared(log)
        .state
        .borrow()
        .segments
        .iter()
        .map(|(base, info)| (*base, info.format, info.active))
        .collect()
}

/// Writes 0..10 to a new V1 log in `dir`, drops it, and damages the record
/// of 9, the last.
async fn damaged_v1_tail(dir: &Path) {
    let log = v1_builder(dir).open().await.expect("opens");
    append_all(&log, 0..10).await;
    drop(log);
    let path = v1_path(dir, 0);
    let mut bytes = std::fs::read(&path).expect("reads");
    let mut at = 0;
    for _ in 0..9 {
        let V1Step::Record(record) = v1::next_record(&bytes[at..]) else {
            panic!("the first nine records are whole");
        };
        at += record.size;
    }
    bytes[at + v1::HEADER_SIZE] ^= 0xff;
    std::fs::write(&path, &bytes).expect("writes");
}

#[test]
fn opening_outside_compio_is_refused() {
    let dir = temp_dir();
    let mut open = pin!(builder(dir.path()).open());
    let mut cx = Context::from_waker(Waker::noop());
    assert!(
        matches!(
            open.as_mut().poll(&mut cx),
            Poll::Ready(Err(Error::NoRuntime))
        ),
        "a log lives on a compio thread"
    );
}

#[compio::test]
async fn invalid_options_are_refused_before_the_directory_is_made() {
    let dir = temp_dir();
    let path = dir.path().join("log");
    let opened = builder(&path).chunk_size(1000).open().await;
    assert!(
        matches!(
            opened,
            Err(Error::InvalidOption {
                name: "chunk_size",
                ..
            })
        ),
        "{opened:?}"
    );
    assert!(!path.exists(), "nothing was made for a log that can't open");
}

#[compio::test]
async fn a_new_log_has_one_empty_segment() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    assert_eq!(
        segments(&log),
        [(0, Format::V2, true)],
        "segment 0, written"
    );
    assert_eq!((log.first_offset(), log.head()), (0, 0), "empty");
    assert!(v2_path(dir.path(), 0).exists(), "its file is made");

    let dir = temp_dir();
    let log = v1_builder(dir.path()).open().await.expect("opens");
    assert_eq!(segments(&log), [(0, Format::V1, true)], "in V1 too");
    let file = std::fs::metadata(v1_path(dir.path(), 0)).expect("its file");
    assert_eq!(file.len(), SEGMENT + 1, "a V1 file's length");
}

#[compio::test]
async fn reopening_recovers_the_segments_and_the_head() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..1000).await;
    let before = segments(&log);
    let written = shared(&log)
        .state
        .borrow()
        .segments
        .values()
        .last()
        .expect("a segment")
        .written;
    drop(log);

    let log = builder(dir.path()).open().await.expect("reopens");
    assert_eq!(
        segments(&log),
        before,
        "the same segments, the last one written"
    );
    assert_eq!((log.first_offset(), log.head()), (0, 1000), "every entry");
    {
        let shared = shared(&log);
        let state = shared.state.borrow();
        let (base, tail) = state.segments.iter().next_back().expect("a segment");
        assert_eq!(tail.written, written, "the data ends where it did");
        assert!(!tail.index.is_empty(), "the scan indexed the last segment");
        assert!(
            state
                .segments
                .values()
                .rev()
                .skip(1)
                .all(|info| info.reader.is_none()),
            "the sealed segments are opened when first read"
        );
        if !written.is_multiple_of(CHUNK as u64) {
            let tail_chunk = ChunkKey::new(*base, written / CHUNK as u64);
            assert!(
                shared.cache.borrow().get(tail_chunk).is_some(),
                "the chunk the writer fills next is cached"
            );
        }
    }
    read_all(&log, 0, 1000).await;
}

#[compio::test]
async fn the_first_offset_is_the_first_segment() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..1000).await;
    let second = segments(&log)[1].0;
    log.trim(second).await.expect("trims");
    log.close().await.expect("closes");
    let log = builder(dir.path()).open().await.expect("reopens");
    assert_eq!(log.first_offset(), second, "the trimmed segments stay gone");
}

#[compio::test]
async fn spares_beyond_the_count_kept_are_removed() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..10).await;
    drop(log);
    for base in [100, 200, 300] {
        std::fs::write(spare_path(dir.path(), base), vec![0; SEGMENT as usize])
            .expect("the spare writes");
    }
    let log = builder(dir.path())
        .recycle_segments(1)
        .open()
        .await
        .expect("reopens");
    assert_eq!(
        shared(&log).state.borrow().spares,
        [100],
        "the lowest is kept"
    );
    let spares: Vec<String> = file_names(dir.path())
        .into_iter()
        .filter(|name| name.starts_with("free-"))
        .collect();
    assert_eq!(spares.len(), 1, "the others are removed: {spares:?}");
}

#[compio::test]
async fn a_segment_before_v1_after_a_newer_one_is_refused() {
    for v2 in [false, true] {
        let dir = temp_dir();
        let opened = if v2 {
            builder(dir.path()).format(Format::V2)
        } else {
            v1_builder(dir.path())
        };
        let log = opened.open().await.expect("opens");
        append_all(&log, 0..5).await;
        log.close().await.expect("closes");
        write_v0(dir.path(), 3, 3..4, false);
        let opened = if v2 {
            builder(dir.path()).format(Format::V2)
        } else {
            v1_builder(dir.path())
        };
        match opened.open().await {
            Err(Error::UnsupportedFormat { file }) => {
                assert_eq!(file, v0_segment_path(dir.path(), 3), "the file is named");
            }
            other => panic!("refused, got {other:?}"),
        }
    }
}

#[compio::test]
async fn an_index_before_v1_alone_is_left_alone() {
    let dir = temp_dir();
    std::fs::write(v0_index_path(dir.path(), 0), [0; 8]).expect("writes");
    let log = v1_builder(dir.path()).open().await.expect("opens");
    assert_eq!(log.head(), 0, "a new log");
    assert!(v0_index_path(dir.path(), 0).exists(), "not a log's file");
}

/// Writes the segment of the format before V1 with `base` holding
/// `entry(offsets)`, preallocated with zeros as the Go WAL does, and its
/// index when `index`. The positions written.
fn write_v0(dir: &Path, base: u64, offsets: std::ops::Range<u64>, index: bool) -> Vec<u8> {
    let mut segment = Vec::new();
    let mut positions = Vec::new();
    for offset in offsets {
        let position = u32::try_from(segment.len()).expect("small");
        positions.extend_from_slice(&position.to_be_bytes());
        let bytes = entry(offset);
        let size = u32::try_from(bytes.len()).expect("small");
        segment.extend_from_slice(&size.to_be_bytes());
        segment.extend_from_slice(&bytes);
    }
    segment.resize(segment.len() + 1000, 0);
    std::fs::write(v0_segment_path(dir, base), segment).expect("writes");
    if index {
        std::fs::write(v0_index_path(dir, base), v0::encode_index(&positions)).expect("writes");
    }
    positions
}

/// The bases of the log's segments, with whether each is before V1.
fn v0_segments(log: &Log) -> Vec<(u64, bool)> {
    shared(log)
        .state
        .borrow()
        .segments
        .iter()
        .map(|(base, info)| (*base, info.v0))
        .collect()
}

/// Reads `[from, to)` and checks the checksums: none before V1, then a V1
/// chain from 0 after it, from offset `v1` on.
async fn read_across(log: &Log, from: u64, to: u64, v1: u64) {
    read_all(log, from, to).await;
    let mut cursor = log.cursor(from).expect("a cursor inside the log");
    let mut previous = 0;
    for offset in from..to {
        let read = cursor.next().await.expect("reads").expect("an entry");
        if offset < v1 {
            assert_eq!(read.meta().checksum, None, "no CRC before V1, at {offset}");
            assert_eq!(read.meta().previous_checksum, None);
        } else {
            previous = v1::checksum(previous, &entry(offset));
            assert_eq!(
                read.meta().checksum,
                Some(previous),
                "the V1 chain at {offset}"
            );
        }
    }
}

#[compio::test]
async fn the_go_wal_golden_log_reads_and_goes_on() {
    // Written by the Go WAL: 0..=10 in the format before V1, from an empty
    // `0.txn`, then 11 in V1, chained from 0.
    let golden = Path::new(env!("CARGO_MANIFEST_DIR")).join("../fanwal-codec/testdata/v0/log");
    let dir = temp_dir();
    for name in ["0.txn", "0.idx", "11.txnx", "11.idxx"] {
        std::fs::copy(golden.join(name), dir.path().join(name)).expect("copies");
    }
    let raw = std::fs::read(golden.join("0.txn")).expect("reads");
    let mut expected = Vec::new();
    let mut at = 0;
    while let V1Step::Record(record) = v0::next_record(&raw[at..]) {
        expected.push(record.payload.to_vec());
        at += record.size;
    }
    assert_eq!(expected.len(), 11, "Go wrote 0..=10 before V1");
    let raw = std::fs::read(golden.join("11.txnx")).expect("reads");
    let V1Step::Record(last) = v1::next_record(&raw) else {
        panic!("Go's V1 record");
    };
    assert_eq!(last.previous, 0, "Go's V1 chain starts from 0");
    expected.push(last.payload.to_vec());

    let mut tail_crc = last.crc;
    for _ in 0..2 {
        let log = v1_builder(dir.path()).open().await.expect("opens");
        assert_eq!(log.first_offset(), 0);
        assert_eq!(v0_segments(&log)[0], (0, true), "0.txn is read only");
        let mut cursor = log.cursor(0).expect("a cursor at the start");
        for (offset, bytes) in (0..).zip(&expected) {
            let read = cursor.next().await.expect("reads").expect("an entry");
            assert_eq!(read.offset(), offset);
            assert_eq!(*read, **bytes, "entry {offset}");
            if offset == 11 {
                assert_eq!(read.meta().checksum, Some(last.crc), "Go's CRC");
            } else if offset < 11 {
                assert_eq!(read.meta().checksum, None, "no CRC before V1");
            }
        }
        let appended = log
            .append(log.next_offset(), b"fanwal")
            .await
            .expect("appends");
        assert_eq!(
            appended.previous_checksum,
            Some(tail_crc),
            "the chain goes on"
        );
        tail_crc = appended.checksum.expect("a V1 checksum");
        expected.push(b"fanwal".to_vec());
        log.close().await.expect("closes");
    }
    for name in ["0.txn", "0.idx"] {
        assert_eq!(
            std::fs::read(dir.path().join(name)).expect("reads"),
            std::fs::read(golden.join(name)).expect("reads"),
            "{name} is never written"
        );
    }
}

#[compio::test]
async fn a_last_segment_before_v1_is_sealed_and_rolled_over() {
    for v2 in [false, true] {
        let dir = temp_dir();
        write_v0(dir.path(), 0, 0..10, true);
        let positions = write_v0(dir.path(), 10, 10..30, false);
        // A stale index from an older run of the Go WAL.
        std::fs::write(v0_index_path(dir.path(), 10), [0, 0, 0, 0]).expect("writes");
        let opened = if v2 {
            builder(dir.path()).format(Format::V2)
        } else {
            v1_builder(dir.path())
        };
        let log = opened.open().await.expect("opens");
        assert_eq!((log.first_offset(), log.head()), (0, 30));
        assert_eq!(v0_segments(&log), [(0, true), (10, true), (30, false)]);
        let format = if v2 { Format::V2 } else { Format::V1 };
        assert_eq!(
            segments(&log)[2],
            (30, format, true),
            "written in the log's format"
        );
        assert_eq!(
            std::fs::read(v0_index_path(dir.path(), 10)).expect("reads"),
            positions,
            "the index is rebuilt from the segment"
        );
        append_all(&log, 30..40).await;
        if v2 {
            read_all(&log, 0, 40).await;
        } else {
            read_across(&log, 0, 40, 30).await;
        }
        log.close().await.expect("closes");

        let opened = if v2 {
            builder(dir.path())
        } else {
            v1_builder(dir.path())
        };
        let log = opened.open().await.expect("reopens");
        assert_eq!((log.first_offset(), log.head()), (0, 40));
        if v2 {
            read_all(&log, 0, 40).await;
        } else {
            read_across(&log, 0, 40, 30).await;
        }
    }
}

#[compio::test]
async fn an_empty_last_segment_before_v1_is_replaced() {
    let dir = temp_dir();
    write_v0(dir.path(), 0, 0..10, true);
    write_v0(dir.path(), 10, 10..10, false);
    let log = v1_builder(dir.path()).open().await.expect("opens");
    assert_eq!(log.head(), 10);
    assert_eq!(segments(&log)[1], (10, Format::V1, true));
    assert!(
        !v0_segment_path(dir.path(), 10).exists(),
        "the empty one is gone"
    );
    append_all(&log, 10..20).await;
    read_across(&log, 0, 20, 10).await;

    // Replacing one left beside the new segment by a crash is finished.
    drop(log);
    write_v0(dir.path(), 10, 10..10, false);
    let log = v1_builder(dir.path()).open().await.expect("opens");
    assert!(!v0_segment_path(dir.path(), 10).exists(), "removed again");
    read_across(&log, 0, 20, 10).await;
}

#[compio::test]
async fn a_v1_segment_after_an_empty_one_before_v1_is_removed() {
    let dir = temp_dir();
    write_v0(dir.path(), 0, 0..10, true);
    write_v0(dir.path(), 10, 10..10, false);
    // Never acknowledged: the segment before it holds nothing.
    std::fs::write(v1_path(dir.path(), 10), vec![0; 100]).expect("writes");
    let log = v1_builder(dir.path()).open().await.expect("opens");
    assert_eq!(log.head(), 10);
    assert_eq!(v0_segments(&log), [(0, true), (10, false)]);
    assert!(!v0_segment_path(dir.path(), 10).exists());
}

#[compio::test]
async fn an_empty_sealed_segment_before_v1_fails_only_its_reads() {
    let dir = temp_dir();
    write_v0(dir.path(), 0, 0..10, false);
    write_v0(dir.path(), 10, 10..10, false);
    write_v0(dir.path(), 20, 20..30, true);
    let log = v1_builder(dir.path()).open().await.expect("opens");
    assert_eq!(log.head(), 30);
    read_all(&log, 0, 10).await;
    read_all(&log, 20, 30).await;
    let mut cursor = log.cursor(10).expect("a cursor");
    assert!(matches!(
        cursor.next().await,
        Err(Error::Corrupt { segment: 10, .. })
    ));
}

#[compio::test]
async fn trimming_removes_segments_before_v1_and_their_indexes() {
    let dir = temp_dir();
    write_v0(dir.path(), 0, 0..10, true);
    write_v0(dir.path(), 10, 10..20, true);
    let log = v1_builder(dir.path()).open().await.expect("opens");
    append_all(&log, 20..25).await;
    log.trim(15).await.expect("trims");
    assert_eq!(log.first_offset(), 10);
    assert!(!v0_segment_path(dir.path(), 0).exists());
    assert!(!v0_index_path(dir.path(), 0).exists());
    log.trim(25).await.expect("trims");
    assert_eq!(log.first_offset(), 20);
    assert!(!v0_segment_path(dir.path(), 10).exists());
    assert!(!v0_index_path(dir.path(), 10).exists());
    read_across(&log, 20, 25, 20).await;
}

#[compio::test]
async fn truncating_into_a_segment_before_v1_cuts_it_and_starts_a_new_one() {
    for v2 in [false, true] {
        let dir = temp_dir();
        write_v0(dir.path(), 0, 0..10, true);
        let positions = write_v0(dir.path(), 10, 10..20, true);
        let opened = if v2 {
            builder(dir.path())
        } else {
            v1_builder(dir.path())
        };
        let log = opened.open().await.expect("opens");
        append_all(&log, 20..30).await;
        read_all(&log, 0, 30).await;

        log.truncate(15).await.expect("truncates");
        assert_eq!(log.head(), 15);
        assert_eq!(v0_segments(&log), [(0, true), (10, true), (15, false)]);
        assert_eq!(
            std::fs::read(v0_index_path(dir.path(), 10)).expect("reads"),
            positions[..20],
            "the index keeps 10..15"
        );
        let segment = std::fs::read(v0_segment_path(dir.path(), 10)).expect("reads");
        let cut =
            usize::try_from(u32::from_be_bytes(positions[20..24].try_into().unwrap())).unwrap();
        assert!(
            segment[cut..].iter().all(|byte| *byte == 0),
            "zeroed after 14"
        );
        append_all(&log, 15..25).await;
        read_all(&log, 0, 25).await;
        if !v2 {
            read_across(&log, 0, 25, 15).await;
        }
        log.close().await.expect("closes");
        let opened = if v2 {
            builder(dir.path())
        } else {
            v1_builder(dir.path())
        };
        let log = opened.open().await.expect("reopens");
        assert_eq!(log.head(), 25);
        read_all(&log, 0, 25).await;

        // At a segment's base: nothing to cut, the next one goes.
        log.truncate(10).await.expect("truncates");
        assert_eq!(v0_segments(&log), [(0, true), (10, false)]);
        assert!(!v0_segment_path(dir.path(), 10).exists());
        assert!(!v0_index_path(dir.path(), 10).exists());
        append_all(&log, 10..12).await;
        read_all(&log, 0, 12).await;

        // Before the first: a reset.
        log.truncate(0).await.expect("truncates");
        assert_eq!(v0_segments(&log), [(0, false)]);
        assert!(!v0_segment_path(dir.path(), 0).exists());
    }
}

#[compio::test]
async fn a_reset_cut_short_removes_segments_before_v1() {
    let dir = temp_dir();
    write_v0(dir.path(), 0, 0..10, true);
    std::fs::write(Format::V1.reset_path(dir.path(), 50), vec![0; 100]).expect("writes");
    let log = v1_builder(dir.path()).open().await.expect("opens");
    assert_eq!((log.first_offset(), log.head()), (50, 50));
    assert!(!v0_segment_path(dir.path(), 0).exists());
    assert!(!v0_index_path(dir.path(), 0).exists());
}

#[compio::test]
async fn a_v2_directory_never_goes_back_to_v1() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..5).await;
    drop(log);
    let opened = v1_builder(dir.path()).open().await;
    assert!(
        matches!(opened, Err(Error::InvalidOption { name: "format", .. })),
        "{opened:?}"
    );

    // A spare file is V2 as well.
    let dir = temp_dir();
    std::fs::write(spare_path(dir.path(), 9), vec![0; SEGMENT as usize]).expect("writes");
    let opened = v1_builder(dir.path()).open().await;
    assert!(
        matches!(opened, Err(Error::InvalidOption { name: "format", .. })),
        "{opened:?}"
    );
}

#[compio::test]
async fn a_v1_directory_moves_to_v2_at_the_head() {
    let dir = temp_dir();
    let log = v1_builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..600).await;
    let v1 = segments(&log);
    drop(log);

    let log = builder(dir.path())
        .format(Format::V2)
        .open()
        .await
        .expect("moves to V2");
    let after = segments(&log);
    let (tail, sealed) = after.split_last().expect("segments");
    assert_eq!(*tail, (600, Format::V2, true), "a V2 segment at the head");
    let expected: Vec<(u64, Format, bool)> = v1
        .iter()
        .map(|(base, format, _)| (*base, *format, false))
        .collect();
    assert_eq!(sealed, expected, "every V1 segment stays, sealed");
    let last_v1 = v1.last().expect("a V1 segment").0;
    assert!(
        v1_index_path(dir.path(), last_v1).exists(),
        "sealing the last V1 segment wrote its index"
    );
    read_all(&log, 0, 600).await;
}

#[compio::test]
async fn an_empty_v1_segment_is_removed_when_moving_to_v2() {
    let dir = temp_dir();
    v1_builder(dir.path())
        .open()
        .await
        .expect("opens")
        .close()
        .await
        .expect("closes");
    let log = builder(dir.path())
        .format(Format::V2)
        .open()
        .await
        .expect("moves to V2");
    assert_eq!(segments(&log), [(0, Format::V2, true)], "only V2 is left");
    assert!(
        !v1_path(dir.path(), 0).exists(),
        "the empty V1 file is gone"
    );
}

#[compio::test]
async fn an_empty_v1_segment_left_beside_the_v2_one_is_removed() {
    let dir = temp_dir();
    let log = v1_builder(dir.path())
        .initial_offset(50)
        .open()
        .await
        .expect("opens");
    log.close().await.expect("closes");
    let log = builder(dir.path())
        .format(Format::V2)
        .open()
        .await
        .expect("moves to V2");
    log.close().await.expect("closes");
    // What a crash leaves when it lands between making the V2 segment and
    // removing the empty V1 one.
    std::fs::write(v1_path(dir.path(), 50), vec![0; 4096]).expect("writes");
    let log = builder(dir.path()).open().await.expect("reopens");
    assert_eq!(log.head(), 50, "the head stays");
    assert_eq!(segments(&log), [(50, Format::V2, true)], "only V2 is left");
    assert!(
        !v1_path(dir.path(), 50).exists(),
        "the leftover V1 file is gone"
    );
}

#[compio::test]
async fn a_damaged_v1_tail_past_the_quorum_is_discarded() {
    let dir = temp_dir();
    let log = v1_builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..10).await;
    drop(log);
    let quorum = CommitWatch::new(Some(3));
    let log = v1_builder(dir.path())
        .quorum_commit_watch(&quorum)
        .open()
        .await
        .expect("reopens");
    assert_eq!(shared(&log).recovery.dropped_bytes, 0, "nothing dropped");
    drop(log);

    let dir = temp_dir();
    damaged_v1_tail(dir.path()).await;
    let log = v1_builder(dir.path())
        .quorum_commit_watch(&quorum)
        .open()
        .await
        .expect("a damaged record past the quorum offset is discarded");
    assert_eq!(log.head(), 9, "the damaged record and after are gone");
    let recovery = shared(&log).recovery;
    assert!(
        recovery.dropped_bytes > 0 && recovery.dropped_bytes < SEGMENT,
        "the tail after record 8 was dropped: {recovery:?}"
    );
    assert_eq!(
        (recovery.head, recovery.created),
        (9, false),
        "{recovery:?}"
    );
}

/// Writes 0..10 to a new V2 log in `dir`, 9 alone in the last record,
/// drops it, and damages that record.
async fn damaged_v2_tail(dir: &Path) {
    let log = builder(dir).open().await.expect("opens");
    append_all(&log, 0..9).await;
    append_all(&log, 9..10).await;
    let written = shared(&log).state.borrow().segments[&0].written;
    drop(log);
    let path = v2_path(dir, 0);
    let mut bytes = std::fs::read(&path).expect("reads");
    let at = usize::try_from(written - 2).expect("small");
    bytes[at] ^= 0xff;
    std::fs::write(&path, &bytes).expect("writes");
}

#[compio::test]
async fn a_damaged_tail_at_or_below_the_quorum_fails_the_open_in_both_formats() {
    for format in [Format::V1, Format::V2] {
        let dir = temp_dir();
        let make = || match format {
            Format::V1 => v1_builder(dir.path()),
            Format::V2 => builder(dir.path()),
        };
        match format {
            Format::V1 => damaged_v1_tail(dir.path()).await,
            Format::V2 => damaged_v2_tail(dir.path()).await,
        }
        let opened = make().open().await;
        assert!(
            matches!(opened, Err(Error::Corrupt { segment: 0, .. })),
            "{format:?}: without a quorum watch nothing may be discarded: {opened:?}"
        );
        for committed in [9, 10] {
            let quorum = CommitWatch::new(Some(committed));
            let opened = make().quorum_commit_watch(&quorum).open().await;
            assert!(
                matches!(opened, Err(Error::Corrupt { segment: 0, .. })),
                "{format:?}: record 9 is committed at {committed}: {opened:?}"
            );
        }
        let quorum = CommitWatch::new(None);
        let log = make()
            .quorum_commit_watch(&quorum)
            .open()
            .await
            .expect("with nothing committed the tail goes");
        assert_eq!(log.head(), 9, "{format:?}: up to the damaged record");
        log.close().await.expect("closes");
        let log = make().open().await.expect("zeroed: a clean tail now");
        assert_eq!(log.head(), 9, "{format:?}: it stays gone");
        append_all(&log, 9..12).await;
        read_all(&log, 0, 12).await;
    }
}

#[compio::test]
async fn a_watch_belongs_to_one_log_at_a_time() {
    let watch = CommitWatch::default();
    let first = temp_dir();
    let log = builder(first.path())
        .commit_watch(&watch)
        .open()
        .await
        .expect("opens");
    let second = temp_dir();
    for (case, builder) in [
        ("as applied", builder(second.path()).commit_watch(&watch)),
        (
            "as quorum",
            builder(second.path()).quorum_commit_watch(&watch),
        ),
    ] {
        let opened = builder.open().await;
        assert!(
            matches!(opened, Err(Error::InvalidOption { .. })),
            "{case}: held by the first log: {:?}",
            opened.map(|_| ())
        );
    }
    log.close().await.expect("closes");
    let log = builder(second.path())
        .quorum_commit_watch(&watch)
        .open()
        .await
        .expect("free once the first log closed");
    log.delete().await.expect("deletes");
    let log = builder(first.path())
        .commit_watch(&watch)
        .open()
        .await
        .expect("free once the second log was deleted");
    drop(log);
    let opened = builder(second.path())
        .commit_watch(&watch)
        .quorum_commit_watch(&watch)
        .open()
        .await;
    assert!(
        matches!(
            opened,
            Err(Error::InvalidOption {
                name: "quorum_commit_watch",
                ..
            })
        ),
        "free once the last handle dropped, but not both watches of a log: {:?}",
        opened.map(|_| ())
    );
    builder(second.path())
        .commit_watch(&watch)
        .open()
        .await
        .expect("a failed open lets go of it");
}

#[compio::test]
async fn a_sealed_v1_segment_that_cant_be_read_fails_only_its_reads() {
    let dir = temp_dir();
    let log = v1_builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..1200).await;
    let bases: Vec<u64> = segments(&log).iter().map(|(base, ..)| *base).collect();
    assert!(bases.len() >= 3, "three segments: {bases:?}");
    log.close().await.expect("closes");
    // The first segment loses its index, and its first record is damaged:
    // the index can't be rebuilt.
    std::fs::remove_file(v1_index_path(dir.path(), 0)).expect("removes");
    let path = v1_path(dir.path(), 0);
    let mut bytes = std::fs::read(&path).expect("reads");
    bytes[v1::HEADER_SIZE] ^= 1;
    std::fs::write(&path, &bytes).expect("writes");

    let log = v1_builder(dir.path())
        .open()
        .await
        .expect("opens all the same");
    assert!(
        shared(&log).state.borrow().segments[&0].damaged,
        "segment 0 is marked damaged"
    );
    let mut cursor = log.cursor(0).expect("a cursor at the start");
    assert!(
        matches!(cursor.next().await, Err(Error::Corrupt { segment: 0, .. })),
        "reading it fails"
    );
    read_all(&log, bases[1], 1200).await;
}

#[cfg(unix)]
#[compio::test]
async fn a_file_name_that_isnt_utf8_is_left_alone() {
    use std::ffi::OsStr;
    use std::os::unix::ffi::OsStrExt;

    let dir = temp_dir();
    let stranger = dir.path().join(OsStr::from_bytes(b"segment-\xff"));
    match std::fs::write(&stranger, b"not ours") {
        Ok(()) => {}
        // APFS keeps names in UTF-8 and refuses it (EILSEQ): no such name
        // can be met there.
        Err(_) if cfg!(target_os = "macos") => return,
        Err(error) => panic!("writes: {error}"),
    }
    let log = builder(dir.path()).open().await.expect("opens");
    assert_eq!(segments(&log), [(0, Format::V2, true)], "a new log");
    log.close().await.expect("closes");
    assert!(stranger.exists(), "the file is neither read nor removed");
}

#[compio::test]
async fn a_last_v1_segment_after_an_empty_one_is_removed() {
    let dir = temp_dir();
    let zeros = vec![0; usize::try_from(SEGMENT).expect("small") + 1];
    std::fs::write(v1_path(dir.path(), 0), &zeros).expect("writes");
    std::fs::write(v1_path(dir.path(), 100), &zeros).expect("writes");
    std::fs::write(v1_index_path(dir.path(), 100), b"stale").expect("writes");
    let log = v1_builder(dir.path()).open().await.expect("opens");
    assert_eq!(
        segments(&log),
        [(0, Format::V1, true)],
        "the empty segment is the one written"
    );
    assert_eq!(log.head(), 0, "and holds no entry");
    log.close().await.expect("closes");
    assert!(
        !v1_path(dir.path(), 100).exists() && !v1_index_path(dir.path(), 100).exists(),
        "the segment after it was never acknowledged, and goes with its index"
    );
}

#[compio::test]
async fn a_damaged_v1_segment_before_the_last_fails_the_open() {
    let dir = temp_dir();
    let log = v1_builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..10).await;
    drop(log);
    let path = v1_path(dir.path(), 0);
    let mut bytes = std::fs::read(&path).expect("reads");
    let V1Step::Record(first) = v1::next_record(&bytes) else {
        panic!("the first record is whole");
    };
    let first = first.size;
    bytes[first + v1::HEADER_SIZE] ^= 0xff;
    std::fs::write(&path, &bytes).expect("writes");
    let zeros = vec![0; usize::try_from(SEGMENT).expect("small") + 1];
    std::fs::write(v1_path(dir.path(), 10), &zeros).expect("writes");
    let opened = v1_builder(dir.path()).open().await;
    assert!(
        matches!(opened, Err(Error::Corrupt { segment: 0, position }) if position == first as u64),
        "the damaged record of the segment that seeds the last: {opened:?}"
    );
}

#[compio::test]
async fn a_tail_chunk_not_kept_by_recovery_is_read_into_the_cache() {
    let dir = temp_dir();
    let log = v1_builder(dir.path()).open().await.expect("opens");
    for _ in 0..30 {
        log.append(log.next_offset(), &[1; 1000])
            .await
            .expect("appends");
    }
    log.append(log.next_offset(), &[2; 40_000])
        .await
        .expect("appends");
    drop(log);
    // Damage the large record: recovery reads the three chunks it spans
    // before dropping it, and keeps the last two.
    let path = v1_path(dir.path(), 0);
    let mut bytes = std::fs::read(&path).expect("reads");
    let mut at = 0;
    for _ in 0..30 {
        let V1Step::Record(record) = v1::next_record(&bytes[at..]) else {
            panic!("the small records are whole");
        };
        at += record.size;
    }
    assert!(
        at < CHUNK && at + 40_000 > 2 * CHUNK,
        "the large record starts in chunk 0 and ends in chunk 2"
    );
    bytes[at + v1::HEADER_SIZE] ^= 0xff;
    std::fs::write(&path, &bytes).expect("writes");

    let quorum = CommitWatch::new(None);
    let log = v1_builder(dir.path())
        .buffer(&crate::testing::own_buffer(2 * CHUNK))
        .quorum_commit_watch(&quorum)
        .open()
        .await
        .expect("the damaged tail is discarded");
    assert_eq!(log.head(), 30, "up to the damaged record");
    let shared = shared(&log);
    let tail = shared
        .cache
        .borrow()
        .get(ChunkKey::new(0, 0))
        .expect("the tail chunk is cached");
    assert_eq!(tail.len(), at, "up to where the data ends");
    assert!(
        shared.cache.borrow().get(ChunkKey::new(0, 1)).is_none(),
        "chunks past the end are not cached"
    );
    let mut cursor = log.cursor(29).expect("a cursor");
    let entry = cursor.next().await.expect("reads").expect("an entry");
    assert!(*entry == [1; 1000], "the last entry left");
}

#[compio::test]
async fn a_reset_cut_short_is_finished_when_opening() {
    // V2, V1, and V1 under the name 0.6 and 0.7 gave its reset file.
    for (v1, old_name) in [(false, false), (true, false), (true, true)] {
        let dir = temp_dir();
        let make = |dir: &Path| if v1 { v1_builder(dir) } else { builder(dir) };
        let log = make(dir.path()).open().await.expect("opens");
        append_all(&log, 0..400).await;
        log.close().await.expect("closes");
        // What a crash leaves when it lands after a reset to 1000 made its
        // segment and before the old ones were all gone.
        let format = if v1 { Format::V1 } else { Format::V2 };
        let pending = if old_name {
            fanwal_segment::old_v1_reset_path(dir.path(), 1000)
        } else {
            format.reset_path(dir.path(), 1000)
        };
        std::fs::write(pending, vec![0; 4096]).expect("writes");
        let log = make(dir.path()).open().await.expect("reopens");
        assert_eq!(
            (log.first_offset(), log.head()),
            (1000, 1000),
            "the reset is finished"
        );
        assert_eq!(
            segments(&log),
            [(1000, format, true)],
            "only its segment is left"
        );
        log.close().await.expect("closes");
        let names = file_names(dir.path());
        assert!(
            !names.iter().any(|name| name.starts_with("reset-")),
            "{names:?}"
        );
    }
}

#[compio::test]
async fn a_cut_file_left_behind_is_removed() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..10).await;
    log.close().await.expect("closes");
    // The truncate that wrote it never took effect.
    std::fs::write(dir.path().join("cut.seg"), vec![1; 4096]).expect("writes");
    let log = builder(dir.path()).open().await.expect("reopens");
    assert_eq!(log.head(), 10, "the log is as it was");
    assert!(!dir.path().join("cut.seg").exists(), "the file is gone");
}

#[compio::test]
async fn records_before_v1_across_chunks_read_back() {
    // About 70 KiB: records, and headers, cross the 32 KiB chunks.
    let dir = temp_dir();
    write_v0(dir.path(), 0, 0..200, true);
    write_v0(dir.path(), 200, 200..400, false);
    let log = v1_builder(dir.path()).open().await.expect("opens");
    assert_eq!(log.head(), 400);
    for from in [0, 1, 57, 199, 200, 333] {
        read_across(&log, from, 400, 400).await;
    }
    append_all(&log, 400..410).await;
    read_across(&log, 150, 410, 400).await;
}

#[compio::test]
async fn a_new_log_starts_at_its_initial_offset_and_an_old_one_ignores_it() {
    let dir = temp_dir();
    let log = builder(dir.path())
        .initial_offset(70)
        .open()
        .await
        .expect("opens");
    assert_eq!((log.first_offset(), log.head()), (70, 70), "a new log");
    assert_eq!(
        shared(&log).recovery,
        Recovery {
            head: 70,
            dropped_bytes: 0,
            created: true,
        },
        "open made it"
    );
    append_all(&log, 70..73).await;
    log.close().await.expect("closes");
    let log = builder(dir.path())
        .initial_offset(5)
        .open()
        .await
        .expect("reopens");
    assert_eq!(
        (log.first_offset(), log.head()),
        (70, 73),
        "the log on disk wins"
    );
    assert_eq!(
        shared(&log).recovery,
        Recovery {
            head: 73,
            dropped_bytes: 0,
            created: false,
        },
        "open found it"
    );
}

#[compio::test]
async fn the_first_segment_is_durable_before_open_returns() {
    let dir = temp_dir();
    let log = builder(dir.path())
        .initial_offset(40)
        .open()
        .await
        .expect("opens");
    // Dropped without a close: what is on disk is what open made.
    drop(log);
    let log = builder(dir.path()).open().await.expect("reopens");
    assert_eq!(log.head(), 40, "the new log's segment is there");
    assert!(!shared(&log).recovery.created, "and found");
}

/// The previous CRC the first record of the V1 segment at `base` stores.
fn first_previous_crc(dir: &Path, base: u64) -> u32 {
    let bytes = std::fs::read(v1_path(dir, base)).expect("reads");
    let V1Step::Record(record) = v1::next_record(&bytes) else {
        panic!("a first record");
    };
    record.previous
}

#[compio::test]
async fn a_v1_log_with_no_entry_takes_its_initial_crc_again() {
    let dir = temp_dir();
    let log = v1_builder(dir.path())
        .initial_offset(10)
        .initial_crc(0xaaaa)
        .open()
        .await
        .expect("opens");
    log.close().await.expect("closes");
    // Nothing on disk holds the seed yet: given again, it counts.
    let log = v1_builder(dir.path())
        .initial_crc(0xbbbb)
        .open()
        .await
        .expect("reopens");
    assert!(!shared(&log).recovery.created, "the log exists");
    append_all(&log, 10..12).await;
    log.close().await.expect("closes");
    assert_eq!(first_previous_crc(dir.path(), 10), 0xbbbb, "the seed given");

    // Once the log holds an entry, its chain wins.
    let log = v1_builder(dir.path())
        .initial_crc(0xcccc)
        .open()
        .await
        .expect("reopens");
    append_all(&log, 12..13).await;
    log.close().await.expect("closes");
    let bytes = std::fs::read(v1_path(dir.path(), 10)).expect("reads");
    let mut at = 0;
    let mut records = Vec::new();
    while let V1Step::Record(record) = v1::next_record(&bytes[at..]) {
        records.push((record.previous, record.crc));
        at += record.size;
    }
    assert_eq!(records.len(), 3, "three entries");
    assert_eq!(
        records[2].0, records[1].1,
        "the chain goes on: {records:x?}"
    );

    // Not given, an empty log starts its chain from 0.
    let dir = temp_dir();
    let log = v1_builder(dir.path())
        .initial_crc(0xaaaa)
        .open()
        .await
        .expect("opens");
    log.close().await.expect("closes");
    let log = v1_builder(dir.path()).open().await.expect("reopens");
    append_all(&log, 0..1).await;
    log.close().await.expect("closes");
    assert_eq!(first_previous_crc(dir.path(), 0), 0, "from 0");
}

#[compio::test]
async fn an_unset_format_keeps_what_is_on_disk() {
    let dir = temp_dir();
    let log = v1_builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..5).await;
    log.close().await.expect("closes");
    let log = Log::builder(dir.path())
        .io_mode(crate::testing::io_mode())
        .chunk_size(CHUNK)
        .segment_size(SEGMENT)
        .buffer(&crate::testing::own_buffer(16 * CHUNK))
        .max_entry_size(40 << 10)
        .open()
        .await
        .expect("reopens");
    assert_eq!(segments(&log), [(0, Format::V1, true)], "still V1");
    assert_eq!(shared(&log).options.format, Format::V1, "and writes V1");
    append_all(&log, 5..8).await;
    log.close().await.expect("closes");
    let log = builder(dir.path())
        .format(Format::V2)
        .open()
        .await
        .expect("moves to V2 when asked");
    assert_eq!(
        segments(&log),
        [(0, Format::V1, false), (8, Format::V2, true)],
        "V2 from the head"
    );
    read_all(&log, 0, 8).await;
    log.close().await.expect("closes");
    let log = builder(dir.path()).open().await.expect("reopens");
    assert_eq!(shared(&log).options.format, Format::V2, "stays V2");

    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    assert_eq!(shared(&log).options.format, Format::V2, "a new log is V2");
}

/// A log in `format` whose segments are three blocks and whose chunks are
/// two: each segment's last chunk is half a chunk.
fn partial_chunks(dir: &Path, format: Format) -> crate::LogBuilder {
    Log::builder(dir)
        .format(format)
        .io_mode(crate::testing::io_mode())
        .chunk_size(2 * BLOCK_SIZE)
        .segment_size(3 * BLOCK_SIZE as u64)
        .buffer(&crate::testing::own_buffer(4 * BLOCK_SIZE))
        .max_entry_size(20 << 10)
}

#[compio::test]
async fn a_segments_last_chunk_may_be_partial() {
    for format in [Format::V1, Format::V2] {
        let dir = temp_dir();
        let log = partial_chunks(dir.path(), format)
            .open()
            .await
            .expect("opens");
        append_all(&log, 0..1500).await;
        assert!(segments(&log).len() > 4, "{format:?}: rolled over");
        read_all(&log, 0, 1500).await;
        let tail = shared(&log)
            .cache
            .borrow()
            .get(ChunkKey::new(0, 1))
            .map(|chunk| chunk.capacity());
        assert!(
            tail.is_none_or(|capacity| capacity <= BLOCK_SIZE + 1),
            "{format:?}: the last chunk holds one block: {tail:?}"
        );
        log.close().await.expect("closes");

        let log = partial_chunks(dir.path(), format)
            .open()
            .await
            .expect("reopens");
        assert_eq!(log.head(), 1500, "{format:?}");
        append_all(&log, 1500..1800).await;
        read_all(&log, 0, 1800).await;
        let cut = 1700;
        log.truncate(cut).await.expect("truncates");
        append_all(&log, cut..1900).await;
        read_all(&log, 0, 1900).await;
        log.close().await.expect("closes");
    }
}

#[compio::test]
async fn a_log_reopened_with_another_segment_size_reads_its_old_segments() {
    let small = 2 * BLOCK_SIZE as u64;
    let large = 24 * BLOCK_SIZE as u64;
    // Sealed segments of either size are read to their own end.
    for (first, second) in [(small, large), (large, large / 2), (large, small)] {
        let dir = temp_dir();
        let open = |segment_size: u64| {
            Log::builder(dir.path())
                .io_mode(crate::testing::io_mode())
                .segment_size(segment_size)
                .max_entry_size(16 << 10)
                .open()
        };
        let log = open(first).await.expect("opens");
        for start in (0..3000).step_by(100) {
            append_all(&log, start..start + 100).await;
        }
        log.close().await.expect("closes");
        let log = open(second).await.expect("reopens with another size");
        assert_eq!(
            log.head(),
            3000,
            "{first} then {second}: {:?}",
            segments(&log)
        );
        assert!(
            segments(&log).len() > 1,
            "sealed segments of the first size"
        );
        append_all(&log, 3000..3500).await;
        read_all(&log, 0, 3500).await;
        log.close().await.expect("closes");
    }
}

#[compio::test]
async fn reopening_with_a_smaller_segment_size_keeps_the_last_segments_entries() {
    let large = 24 * BLOCK_SIZE as u64;
    let small = 2 * BLOCK_SIZE as u64;
    for format in [Format::V1, Format::V2] {
        let dir = temp_dir();
        let open = |segment_size: u64| {
            let builder = match format {
                Format::V1 => v1_builder(dir.path()),
                Format::V2 => builder(dir.path()),
            };
            builder.segment_size(segment_size).open()
        };
        let log = open(large).await.expect("opens");
        for start in (0..1500).step_by(100) {
            append_all(&log, start..start + 100).await;
        }
        assert_eq!(segments(&log).len(), 1, "{format:?}: one large segment");
        log.close().await.expect("closes");

        let log = open(small).await.expect("reopens with a smaller size");
        assert_eq!(log.head(), 1500, "{format:?}: every acknowledged entry");
        read_all(&log, 0, 1500).await;
        append_all(&log, 1500..1700).await;
        assert!(segments(&log).len() > 1, "{format:?}: then rolls over");
        read_all(&log, 0, 1700).await;
        log.close().await.expect("closes");

        let log = open(small).await.expect("reopens");
        assert_eq!(log.head(), 1700, "{format:?}");
        log.truncate(1200)
            .await
            .expect("truncates inside the large one");
        append_all(&log, 1200..1300).await;
        read_all(&log, 0, 1300).await;
        log.close().await.expect("closes");
        let log = open(large).await.expect("reopens with the large size");
        assert_eq!(log.head(), 1300, "{format:?}");
        read_all(&log, 0, 1300).await;
        log.close().await.expect("closes");
    }
}
