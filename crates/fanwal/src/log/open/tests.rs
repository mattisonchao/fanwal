use std::cell::Cell;
use std::future::Future;
use std::path::Path;
use std::pin::pin;
use std::task::{Context, Poll, Waker};

use fanwal_codec::v1::Step as V1Step;

use super::*;
use crate::testing::{
    CHUNK, SEGMENT, append_all, builder, file_names, read_all, shared, temp_dir, v1_builder,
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
async fn files_of_the_format_before_v1_are_refused() {
    for name in ["0.txn", "0.idx"] {
        let dir = temp_dir();
        std::fs::write(dir.path().join(name), [0; 16]).expect("writes");
        for opened in [
            builder(dir.path()).open().await,
            v1_builder(dir.path()).open().await,
        ] {
            match opened {
                Err(Error::UnsupportedFormat { file }) => {
                    assert_eq!(file, dir.path().join(name), "the file is named");
                }
                other => panic!("{name} is refused, got {other:?}"),
            }
        }
    }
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

    let log = builder(dir.path()).open().await.expect("moves to V2");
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
    let log = builder(dir.path()).open().await.expect("moves to V2");
    assert_eq!(segments(&log), [(0, Format::V2, true)], "only V2 is left");
    assert!(
        !v1_path(dir.path(), 0).exists(),
        "the empty V1 file is gone"
    );
}

#[compio::test]
async fn the_commit_offset_is_asked_once_for_a_v1_tail() {
    let dir = temp_dir();
    let log = v1_builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..10).await;
    drop(log);
    let asked = Rc::new(Cell::new(0));
    let counted = asked.clone();
    let log = v1_builder(dir.path())
        .commit_offset(move || {
            counted.set(counted.get() + 1);
            Some(3)
        })
        .open()
        .await
        .expect("reopens");
    assert_eq!(asked.get(), 0, "a clean tail needs no answer");
    drop(log);

    let dir = temp_dir();
    damaged_v1_tail(dir.path()).await;
    let counted = asked.clone();
    let log = v1_builder(dir.path())
        .commit_offset(move || {
            counted.set(counted.get() + 1);
            Some(3)
        })
        .open()
        .await
        .expect("a damaged record past the commit offset is discarded");
    assert_eq!(asked.get(), 1, "asked once, at the damaged record");
    assert_eq!(log.head(), 9, "the damaged record and after are gone");
}

#[compio::test]
async fn a_damaged_v1_tail_at_or_below_the_commit_offset_fails_the_open() {
    let dir = temp_dir();
    damaged_v1_tail(dir.path()).await;
    let opened = v1_builder(dir.path()).open().await;
    assert!(
        matches!(opened, Err(Error::Corrupt { segment: 0, .. })),
        "without a commit offset nothing may be discarded: {opened:?}"
    );
    for committed in [9, 10] {
        let opened = v1_builder(dir.path())
            .commit_offset(move || Some(committed))
            .open()
            .await;
        assert!(
            matches!(opened, Err(Error::Corrupt { segment: 0, .. })),
            "record 9 is committed at {committed}: {opened:?}"
        );
    }
    let log = v1_builder(dir.path())
        .commit_offset(|| None)
        .open()
        .await
        .expect("with nothing committed the tail goes");
    assert_eq!(log.head(), 9, "up to the damaged record");
}

#[compio::test]
async fn a_v2_tail_is_recovered_without_asking() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    append_all(&log, 0..10).await;
    drop(log);
    let log = builder(dir.path())
        .commit_offset(|| panic!("V2 never asks for the commit offset"))
        .open()
        .await
        .expect("reopens");
    assert_eq!(log.head(), 10, "every entry");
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
