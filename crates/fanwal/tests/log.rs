//! The log end to end. `FANWAL_IO_MODE=buffered` forces the buffered
//! fallback; otherwise the log uses direct I/O where the file system has it.

#![allow(
    clippy::unwrap_used,
    reason = "a failed unwrap fails the test, in helpers too"
)]

use std::future::{Future, poll_fn};
use std::path::Path;
use std::pin::pin;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use fanwal::{Error, IoMode, Log, LogBuilder};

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

/// A log with small chunks and segments, so tests cross their boundaries.
fn builder(dir: &Path) -> LogBuilder {
    Log::builder(dir)
        .io_mode(io_mode())
        .chunk_size(CHUNK)
        .segment_size(SEGMENT)
        .memory_limit(16 * CHUNK)
        .max_entry_size(16 << 10)
}

/// The entry with `offset`: its size and bytes follow from the offset.
fn entry(offset: u64) -> Vec<u8> {
    let len = usize::try_from(offset * 37 % 700 + 1).unwrap();
    (0..len)
        .map(|i| u8::try_from((offset as usize + i) % 256).unwrap())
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

async fn read_all(log: &Log, from: u64, to: u64) {
    let mut cursor = log.cursor(from).unwrap();
    for offset in from..to {
        let read = cursor.next().await.unwrap().expect("an entry");
        assert_eq!(read.offset(), offset);
        assert!(*read == *entry(offset), "entry {offset} differs");
    }
    assert_eq!(cursor.offset(), to);
}

fn segment_files(dir: &Path) -> (usize, usize) {
    let mut segments = 0;
    let mut spares = 0;
    for entry in std::fs::read_dir(dir).unwrap() {
        let name = entry.unwrap().file_name().into_string().unwrap();
        if name.starts_with("free-") {
            spares += 1;
        } else if name.ends_with(".seg") {
            segments += 1;
        }
    }
    (segments, spares)
}

#[compio::test]
async fn appends_get_offsets_in_order_and_read_back() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.unwrap();
    assert_eq!((log.first_offset(), log.head()), (0, 0));
    append_all(&log, 0..1000).await;
    assert_eq!(log.head(), 1000);
    read_all(&log, 0, 1000).await;
    read_all(&log, 517, 1000).await;
    log.close().await.unwrap();
}

#[compio::test]
async fn reopening_recovers_every_entry() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.unwrap();
    append_all(&log, 0..1500).await;
    log.close().await.unwrap();

    let log = builder(dir.path()).open().await.unwrap();
    assert_eq!(log.head(), 1500);
    read_all(&log, 0, 1500).await;
    append_all(&log, 1500..1600).await;
    read_all(&log, 1400, 1600).await;
    drop(log);

    // Dropped without close: everything acknowledged is still there.
    let log = builder(dir.path()).open().await.unwrap();
    assert_eq!(log.head(), 1600);
    read_all(&log, 0, 1600).await;
}

#[compio::test]
async fn segments_roll_over_and_trim_keeps_spares() {
    let dir = temp_dir();
    let log = builder(dir.path())
        .recycle_segments(2)
        .open()
        .await
        .unwrap();
    append_all(&log, 0..3000).await;
    let (segments, _) = segment_files(dir.path());
    assert!(segments >= 5, "only {segments} segments");

    log.trim(2000).await.unwrap();
    let first = log.first_offset();
    assert!(first > 0 && first <= 2000, "first offset {first}");
    assert!(matches!(log.cursor(0), Err(Error::Trimmed { first: f }) if f == first));
    let (_, spares) = segment_files(dir.path());
    assert_eq!(spares, 2);
    read_all(&log, first, 3000).await;

    // New segments reuse the spares.
    append_all(&log, 3000..4500).await;
    let (_, spares) = segment_files(dir.path());
    assert!(spares < 2, "{spares} spares left");
    read_all(&log, first, 4500).await;
    log.close().await.unwrap();

    let log = builder(dir.path()).open().await.unwrap();
    assert_eq!((log.first_offset(), log.head()), (first, 4500));
    read_all(&log, first, 4500).await;
}

#[compio::test]
async fn a_cursor_below_a_trim_gets_trimmed() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.unwrap();
    append_all(&log, 0..2000).await;
    let mut cursor = log.cursor(0).unwrap();
    cursor.next().await.unwrap();
    log.trim(1500).await.unwrap();
    assert!(matches!(cursor.next().await, Err(Error::Trimmed { .. })));
}

#[compio::test]
async fn truncate_inside_a_batch_keeps_the_entries_before() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.unwrap();
    // One batch: all appended before any is awaited.
    append_all(&log, 0..40).await;
    log.truncate(25).await.unwrap();
    assert_eq!(log.head(), 25);
    read_all(&log, 0, 25).await;
    assert!(matches!(
        log.cursor(30),
        Err(Error::OutOfRange { head: 25 })
    ));
    append_all(&log, 25..60).await;
    read_all(&log, 0, 60).await;
    log.close().await.unwrap();

    let log = builder(dir.path()).open().await.unwrap();
    assert_eq!(log.head(), 60);
    read_all(&log, 0, 60).await;
}

#[compio::test]
async fn truncate_across_segments() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.unwrap();
    append_all(&log, 0..3000).await;
    let before = segment_files(dir.path()).0;
    log.truncate(700).await.unwrap();
    assert!(segment_files(dir.path()).0 < before);
    assert_eq!(log.head(), 700);
    read_all(&log, 0, 700).await;
    append_all(&log, 700..900).await;
    read_all(&log, 650, 900).await;
    drop(log);

    let log = builder(dir.path()).open().await.unwrap();
    assert_eq!(log.head(), 900);
    read_all(&log, 0, 900).await;
}

#[compio::test]
async fn truncate_below_the_first_offset_starts_over() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.unwrap();
    append_all(&log, 0..100).await;
    log.truncate(0).await.unwrap();
    assert_eq!((log.first_offset(), log.head()), (0, 0));
    assert!(matches!(
        log.truncate(5).await,
        Err(Error::OutOfRange { head: 0 })
    ));
    append_all(&log, 0..10).await;
    read_all(&log, 0, 10).await;
    log.close().await.unwrap();

    // Starting a log at an offset, as after a snapshot install.
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.unwrap();
    append_all(&log, 0..5).await;
    log.trim(5).await.unwrap();
    log.truncate(0).await.unwrap();
    drop(log);
    let log = builder(dir.path()).open().await.unwrap();
    assert_eq!(log.head(), 0);
}

#[compio::test]
async fn a_waiting_cursor_wakes_on_append_and_ends_on_close() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.unwrap();
    let mut cursor = log.cursor(0).unwrap();
    let reader = compio::runtime::spawn(async move {
        let first = cursor.next().await.unwrap().unwrap();
        let end = cursor.next().await.unwrap();
        (first.offset(), first.to_vec(), end.is_none())
    });
    compio::time::sleep(Duration::from_millis(10)).await;
    assert_eq!(log.append(b"hello").await.unwrap(), 0);
    compio::time::sleep(Duration::from_millis(10)).await;
    log.clone().close().await.unwrap();
    let (offset, bytes, ended) = reader.await.unwrap();
    assert_eq!((offset, bytes.as_slice(), ended), (0, &b"hello"[..], true));
    assert!(matches!(log.append(b"late").await, Err(Error::Closed)));
    assert!(matches!(log.cursor(0), Err(Error::Closed)));
}

#[compio::test]
async fn many_cursors_at_mixed_speeds_share_a_small_cache() {
    let dir = temp_dir();
    let log = builder(dir.path())
        .memory_limit(2 * CHUNK)
        .prefetch(1)
        .open()
        .await
        .unwrap();
    let total = 4000;
    let mut readers = Vec::new();
    for (index, from) in [0u64, 0, 1000, 2500].into_iter().enumerate() {
        let mut cursor = log.cursor(from.min(log.head())).unwrap();
        readers.push(compio::runtime::spawn(async move {
            let mut expected = cursor.offset();
            while expected < total {
                let read = cursor.next().await.unwrap().expect("an entry");
                assert_eq!(read.offset(), expected);
                assert!(
                    *read == *entry(expected),
                    "cursor {index}: entry {expected} differs"
                );
                expected += 1;
                if index % 2 == 1 && expected % 97 == 0 {
                    compio::time::sleep(Duration::from_millis(1)).await;
                }
            }
        }));
    }
    for start in (0..total).step_by(250) {
        append_all(&log, start..start + 250).await;
    }
    for reader in readers {
        reader.await.unwrap();
    }
    // A late cursor reads everything back from disk.
    read_all(&log, 0, total).await;
}

#[compio::test]
async fn an_idle_cursor_releases_its_chunk_and_reads_again() {
    let dir = temp_dir();
    let log = builder(dir.path())
        .memory_limit(2 * CHUNK)
        .cursor_ttl(Duration::from_millis(5))
        .open()
        .await
        .unwrap();
    append_all(&log, 0..3000).await;
    let mut idle = log.cursor(0).unwrap();
    for offset in 0..10 {
        assert_eq!(idle.next().await.unwrap().unwrap().offset(), offset);
    }
    compio::time::sleep(Duration::from_millis(20)).await;
    // Another cursor fills the cache, releasing the idle one's refs.
    read_all(&log, 1000, 3000).await;
    let mut offset = 10;
    while offset < 3000 {
        let read = idle.next().await.unwrap().unwrap();
        assert_eq!(read.offset(), offset);
        assert!(*read == *entry(offset));
        offset += 1;
    }
}

#[compio::test]
async fn entries_larger_than_a_block_are_read_whole() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.unwrap();
    let big: Vec<Vec<u8>> = (0..20u8)
        .map(|i| vec![i; 15_000 + usize::from(i) * 50])
        .collect();
    let appends: Vec<_> = big.iter().map(|entry| log.append(entry)).collect();
    for (offset, append) in appends.into_iter().enumerate() {
        assert_eq!(append.await.unwrap(), offset as u64);
    }
    let mut cursor = log.cursor(0).unwrap();
    for expected in &big {
        assert_eq!(&*cursor.next().await.unwrap().unwrap(), expected.as_slice());
    }
    drop(log);
    let log = builder(dir.path()).open().await.unwrap();
    let mut cursor = log.cursor(3).unwrap();
    assert_eq!(&*cursor.next().await.unwrap().unwrap(), big[3].as_slice());
}

#[compio::test]
async fn a_cursor_is_a_stream() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.unwrap();
    append_all(&log, 0..300).await;
    let mut cursor = log.cursor(0).unwrap();
    let mut seen = 0;
    while seen < 300 {
        let item =
            poll_fn(|cx| futures_core::Stream::poll_next(std::pin::Pin::new(&mut cursor), cx))
                .await;
        assert_eq!(item.unwrap().unwrap().offset(), seen);
        seen += 1;
    }
}

#[compio::test]
async fn bad_input_is_refused() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.unwrap();
    assert!(matches!(
        log.append(&vec![0; 20 << 10]).await,
        Err(Error::EntryTooLarge { max, .. }) if max == 16 << 10
    ));
    assert!(matches!(log.cursor(1), Err(Error::OutOfRange { head: 0 })));
    assert_eq!(log.append(b"still fine").await.unwrap(), 0);

    let other = temp_dir();
    for bad in [
        builder(other.path()).chunk_size(1000),
        builder(other.path()).segment_size(SEGMENT + 1),
        builder(other.path()).memory_limit(CHUNK),
        builder(other.path()).max_entry_size(SEGMENT as usize),
    ] {
        assert!(matches!(bad.open().await, Err(Error::InvalidOption { .. })));
    }
}

#[test]
fn opening_outside_compio_is_refused() {
    let dir = temp_dir();
    let mut open = pin!(builder(dir.path()).open());
    let mut cx = Context::from_waker(Waker::noop());
    assert!(matches!(
        open.as_mut().poll(&mut cx),
        Poll::Ready(Err(Error::NoRuntime))
    ));
}

#[compio::test]
async fn delete_removes_the_directory() {
    let dir = temp_dir();
    let path = dir.path().join("log");
    let log = builder(&path).open().await.unwrap();
    append_all(&log, 0..10).await;
    log.delete().await.unwrap();
    assert!(!path.exists());
}
