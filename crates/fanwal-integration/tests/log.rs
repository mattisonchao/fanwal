//! The log end to end through its public API: appends read back, reopening,
//! roll-over and trim with spares, truncation, waiting cursors and many
//! cursors sharing a small buffer. The seed picks the I/O mode and sizes.
#![cfg(all(compio_sim, target_os = "linux"))]

mod common;

use std::path::Path;
use std::time::Duration;

use fanwal::Error;

use common::{
    BLOCK, MAX_ENTRY, Settings, append_all, entry, exists, own_buffer, read_all, segment_files,
};

const DIR: &str = "/wal";

#[compio_sim::test]
async fn appends_get_offsets_in_order_and_read_back() {
    let dir = Path::new(DIR);
    let log = Settings::draw().builder(dir).open().await.expect("opens");
    assert_eq!(
        (log.first_offset(), log.head()),
        (0, 0),
        "a new log is empty"
    );
    append_all(&log, 0..1000).await;
    assert_eq!(log.head(), 1000, "every append is durable");
    read_all(&log, 0, 1000).await;
    read_all(&log, 517, 1000).await;
    log.close().await.expect("closes");
}

#[compio_sim::test]
async fn reopening_recovers_every_entry() {
    let dir = Path::new(DIR);
    let settings = Settings::draw();
    let log = settings.builder(dir).open().await.expect("opens");
    append_all(&log, 0..1500).await;
    log.close().await.expect("closes");

    let log = settings.builder(dir).open().await.expect("reopens");
    assert_eq!(log.head(), 1500, "every entry after a close");
    read_all(&log, 0, 1500).await;
    append_all(&log, 1500..1600).await;
    read_all(&log, 1400, 1600).await;
    drop(log);

    // Dropped without close: everything acknowledged is still there.
    let log = settings.builder(dir).open().await.expect("reopens");
    assert_eq!(log.head(), 1600, "every entry after a drop");
    read_all(&log, 0, 1600).await;
}

#[compio_sim::test]
async fn segments_roll_over_and_trim_keeps_spares() {
    let dir = Path::new(DIR);
    let settings = Settings::draw();
    let log = settings
        .builder(dir)
        .recycle_segments(2)
        .open()
        .await
        .expect("opens");
    append_all(&log, 0..3000).await;
    let (segments, _) = segment_files(dir).await;
    assert!(segments >= 5, "only {segments} segments");

    log.trim(2000).await.expect("trims");
    let first = log.first_offset();
    assert!(first > 0 && first <= 2000, "first offset {first}");
    assert!(
        matches!(log.cursor(0), Err(Error::Trimmed { first: f }) if f == first),
        "a cursor below the first offset is refused"
    );
    assert_eq!(free_files(dir).await, 2, "two trimmed files kept as spares");
    read_all(&log, first, 3000).await;

    // New segments reuse the spares.
    append_all(&log, 3000..4500).await;
    let spares = free_files(dir).await;
    assert!(spares < 2, "{spares} spares left");
    read_all(&log, first, 4500).await;
    log.close().await.expect("closes");

    let log = settings.builder(dir).open().await.expect("reopens");
    assert_eq!(
        (log.first_offset(), log.head()),
        (first, 4500),
        "the trim and the appends survive reopening"
    );
    read_all(&log, first, 4500).await;
}

#[compio_sim::test]
async fn a_cursor_below_a_trim_gets_trimmed() {
    let dir = Path::new(DIR);
    let log = Settings::draw().builder(dir).open().await.expect("opens");
    append_all(&log, 0..2000).await;
    let mut cursor = log.cursor(0).expect("a cursor at the start");
    cursor.next().await.expect("reads");
    log.trim(1500).await.expect("trims");
    assert!(
        matches!(cursor.next().await, Err(Error::Trimmed { .. })),
        "the cursor's offset was trimmed"
    );
}

#[compio_sim::test]
async fn truncate_inside_a_batch_keeps_the_entries_before() {
    let dir = Path::new(DIR);
    let settings = Settings::draw();
    let log = settings.builder(dir).open().await.expect("opens");
    // One batch: all appended before any is awaited.
    append_all(&log, 0..40).await;
    log.truncate(25).await.expect("truncates");
    assert_eq!(log.head(), 25, "the new head");
    read_all(&log, 0, 25).await;
    assert!(
        matches!(log.cursor(30), Err(Error::OutOfRange { head: 25 })),
        "the entries from the new head on are gone"
    );
    append_all(&log, 25..60).await;
    read_all(&log, 0, 60).await;
    log.close().await.expect("closes");

    let log = settings.builder(dir).open().await.expect("reopens");
    assert_eq!(log.head(), 60, "the truncate and the appends after it");
    read_all(&log, 0, 60).await;
}

#[compio_sim::test]
async fn truncate_across_segments() {
    let dir = Path::new(DIR);
    let settings = Settings::draw();
    let log = settings.builder(dir).open().await.expect("opens");
    append_all(&log, 0..3000).await;
    let (before, _) = segment_files(dir).await;
    log.truncate(700).await.expect("truncates");
    let (after, _) = segment_files(dir).await;
    assert!(
        after < before,
        "the later segments go: {before} then {after}"
    );
    assert_eq!(log.head(), 700, "the new head");
    read_all(&log, 0, 700).await;
    append_all(&log, 700..900).await;
    read_all(&log, 650, 900).await;
    drop(log);

    let log = settings.builder(dir).open().await.expect("reopens");
    assert_eq!(log.head(), 900, "the truncate and the appends after it");
    read_all(&log, 0, 900).await;
}

#[compio_sim::test]
async fn truncate_below_the_first_offset_starts_over() {
    let settings = Settings::draw();
    let log = settings
        .builder(Path::new(DIR))
        .open()
        .await
        .expect("opens");
    append_all(&log, 0..100).await;
    log.truncate(0).await.expect("truncates");
    assert_eq!(
        (log.first_offset(), log.head()),
        (0, 0),
        "an empty log at 0"
    );
    assert!(
        matches!(log.truncate(5).await, Err(Error::OutOfRange { head: 0 })),
        "past the head of an empty log"
    );
    append_all(&log, 0..10).await;
    read_all(&log, 0, 10).await;
    log.close().await.expect("closes");

    // Starting a log at an offset, as after a snapshot install.
    let dir = Path::new("/other");
    let log = settings.builder(dir).open().await.expect("opens");
    append_all(&log, 0..5).await;
    log.trim(5).await.expect("trims");
    log.truncate(0).await.expect("truncates");
    drop(log);
    let log = settings.builder(dir).open().await.expect("reopens");
    assert_eq!(log.head(), 0, "the log starts over at 0");
}

#[compio_sim::test]
async fn a_waiting_cursor_wakes_on_append_and_ends_on_close() {
    let log = Settings::draw()
        .builder(Path::new(DIR))
        .open()
        .await
        .expect("opens");
    let mut cursor = log.cursor(0).expect("a cursor at the head");
    let reader = compio::runtime::spawn(async move {
        let first = cursor.next().await.expect("reads").expect("an entry");
        let end = cursor.next().await.expect("reads");
        (first.offset(), first.to_vec(), end.is_none())
    });
    compio::time::sleep(Duration::from_millis(10)).await;
    assert_eq!(
        log.append(log.next_offset(), b"hello")
            .await
            .expect("appends")
            .offset,
        0,
        "offset 0"
    );
    compio::time::sleep(Duration::from_millis(10)).await;
    log.clone().close().await.expect("closes");
    let (offset, bytes, ended) = reader.await.expect("the reader finishes");
    assert_eq!(
        (offset, bytes.as_slice(), ended),
        (0, &b"hello"[..], true),
        "the cursor read the append, then the close"
    );
    assert!(
        matches!(
            log.append(log.next_offset(), b"late").await,
            Err(Error::Closed)
        ),
        "a closed log takes no appends"
    );
    assert!(
        matches!(log.cursor(0), Err(Error::Closed)),
        "nor opens cursors"
    );
}

#[compio_sim::test]
async fn many_cursors_at_mixed_speeds_share_a_small_buffer() {
    let log = Settings::draw()
        .builder(Path::new(DIR))
        .buffer(&own_buffer(2 * BLOCK))
        .prefetch(1)
        .open()
        .await
        .expect("opens");
    let total = 4000;
    let mut readers = Vec::new();
    for (index, from) in [0u64, 0, 1000, 2500].into_iter().enumerate() {
        let mut cursor = log.cursor(from.min(log.head())).expect("a cursor");
        readers.push(compio::runtime::spawn(async move {
            let mut expected = cursor.offset();
            while expected < total {
                let read = cursor.next().await.expect("reads").expect("an entry");
                assert_eq!(read.offset(), expected, "cursor {index} in order");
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
        reader.await.expect("a reader finishes");
    }
    // A late cursor reads everything back from disk.
    read_all(&log, 0, total).await;
}

#[compio_sim::test]
async fn an_idle_cursor_releases_its_chunk_and_reads_again() {
    let log = Settings::draw()
        .builder(Path::new(DIR))
        .buffer(&own_buffer(2 * BLOCK))
        .cursor_ttl(Duration::from_millis(5))
        .open()
        .await
        .expect("opens");
    append_all(&log, 0..3000).await;
    let mut idle = log.cursor(0).expect("a cursor at the start");
    for offset in 0..10 {
        let read = idle.next().await.expect("reads").expect("an entry");
        assert_eq!(read.offset(), offset, "in order");
    }
    compio::time::sleep(Duration::from_millis(20)).await;
    // Another cursor fills the cache, releasing the idle one's refs.
    read_all(&log, 1000, 3000).await;
    for offset in 10..3000 {
        let read = idle.next().await.expect("reads").expect("an entry");
        assert_eq!(read.offset(), offset, "the idle cursor goes on in order");
        assert!(*read == *entry(offset), "entry {offset} read again");
    }
}

#[compio_sim::test]
async fn entries_larger_than_a_block_are_read_whole() {
    let dir = Path::new(DIR);
    let settings = Settings::draw();
    let log = settings.builder(dir).open().await.expect("opens");
    let big: Vec<Vec<u8>> = (0..20u8)
        .map(|i| vec![i; 15_000 + usize::from(i) * 50])
        .collect();
    let appends: Vec<_> = big
        .iter()
        .map(|entry| log.append(log.next_offset(), entry))
        .collect();
    for (offset, append) in (0..).zip(appends) {
        assert_eq!(append.await.expect("appends").offset, offset, "in order");
    }
    let mut cursor = log.cursor(0).expect("a cursor at the start");
    for expected in &big {
        let read = cursor.next().await.expect("reads").expect("an entry");
        assert_eq!(&*read, expected.as_slice(), "a whole entry");
    }
    drop(log);
    let log = settings.builder(dir).open().await.expect("reopens");
    let mut cursor = log.cursor(3).expect("a cursor inside the log");
    let read = cursor.next().await.expect("reads").expect("an entry");
    assert_eq!(&*read, big[3].as_slice(), "whole after reopening");
}

#[compio_sim::test]
async fn bad_input_is_refused() {
    let settings = Settings::draw();
    let log = settings
        .builder(Path::new(DIR))
        .open()
        .await
        .expect("opens");
    assert!(
        matches!(
            log.append(log.next_offset(), &vec![0; MAX_ENTRY + 1]).await,
            Err(Error::EntryTooLarge { max, .. }) if max == MAX_ENTRY
        ),
        "an entry past the limit"
    );
    assert!(
        matches!(log.cursor(1), Err(Error::OutOfRange { head: 0 })),
        "a cursor past the head"
    );
    assert_eq!(
        log.append(log.next_offset(), b"still fine")
            .await
            .expect("appends")
            .offset,
        0,
        "the log goes on"
    );

    let other = Path::new("/other");
    let segment = settings.segment_size();
    for bad in [
        settings.builder(other).segment_size(segment + 1),
        settings.builder(other).segment_size(BLOCK as u64),
        settings
            .builder(other)
            .max_entry_size(usize::try_from(segment).expect("small")),
    ] {
        assert!(
            matches!(bad.open().await, Err(Error::InvalidOption { .. })),
            "settings that can't work are refused"
        );
    }
    assert!(
        matches!(
            fanwal::Buffer::builder(&fanwal::Permits::new(BLOCK))
                .min(BLOCK + 1)
                .build(),
            Err(Error::InvalidOption { name: "min", .. })
        ),
        "a buffer's minimum must be free"
    );
}

#[compio_sim::test]
async fn delete_removes_the_directory() {
    let dir = Path::new("/data/log");
    let log = Settings::draw().builder(dir).open().await.expect("opens");
    append_all(&log, 0..10).await;
    log.delete().await.expect("deletes");
    assert!(!exists(dir).await, "the directory is gone");
    assert!(exists(Path::new("/data")).await, "its parent stays");
}

/// The spare files in `dir` (not the next file the log may have made
/// ready).
async fn free_files(dir: &Path) -> usize {
    common::file_names(dir)
        .await
        .iter()
        .filter(|name| name.starts_with("free-"))
        .count()
}

#[compio_sim::test]
async fn a_smaller_segment_size_keeps_every_entry_of_the_last_segment() {
    let dir = Path::new(DIR);
    let settings = Settings::draw();
    let format = if compio_sim::rand::chance(0.5) {
        fanwal::Format::V1
    } else {
        fanwal::Format::V2
    };
    let large = 24 * BLOCK as u64;
    let small = 2 * BLOCK as u64;
    let log = settings
        .builder(dir)
        .format(format)
        .segment_size(large)
        .open()
        .await
        .expect("opens");
    let total = compio_sim::rand::range(50..400);
    for start in (0..total).step_by(25) {
        append_all(&log, start..(start + 25).min(total)).await;
    }
    // Dropped, not closed: the last segment stays as the writer left it.
    drop(log);
    let log = settings
        .builder(dir)
        .segment_size(small)
        .open()
        .await
        .expect("reopens with a smaller segment size");
    assert_eq!(log.head(), total, "{format:?}: every acknowledged entry");
    read_all(&log, 0, total).await;
    append_all(&log, total..total + 50).await;
    read_all(&log, 0, total + 50).await;
    if total > 10 {
        let cut = compio_sim::rand::range(1..total);
        log.truncate(cut).await.expect("truncates");
        append_all(&log, cut..cut + 10).await;
        read_all(&log, 0, cut + 10).await;
    }
}
