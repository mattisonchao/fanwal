use std::path::Path;

use super::*;
use crate::file::open_segment_file;
use crate::test_support::{SEGMENT_SIZE, pattern, temp_dir};

/// A buffered segment over a new file in `dir`. The buffered fallback writes
/// unaligned bytes, so its file is never opened with `O_DIRECT`, whatever
/// `FANWAL_IO_MODE` says.
async fn create(dir: &Path, base: u64) -> BufferedSegment {
    let file = open_segment_file(&dir.join("segment"), true, false, true)
        .await
        .unwrap();
    file.set_len(SEGMENT_SIZE).await.unwrap();
    BufferedSegment::new(file, base, true)
}

async fn contents(segment: &BufferedSegment, len: usize) -> Vec<u8> {
    segment.reader().read(0, len).await.unwrap()
}

#[compio::test]
async fn appends_follow_each_other() {
    let dir = temp_dir();
    let mut segment = create(dir.path(), 10).await;
    assert_eq!(segment.written(), 0);
    assert_eq!(segment.last_offset(), None);
    let mut expected = Vec::new();
    for (index, size) in [1, 4095, 3, 9000, 0, 7].into_iter().enumerate() {
        let piece = pattern(size, u8::try_from(index).unwrap());
        segment.append(&piece, 10 + index as u64).await.unwrap();
        expected.extend_from_slice(&piece);
        assert_eq!(
            segment.written(),
            expected.len() as u64,
            "after {size} bytes"
        );
    }
    assert_eq!(segment.last_offset(), Some(15));
    assert_eq!(contents(&segment, expected.len()).await, expected);
    segment.close().await.unwrap();
}

#[compio::test]
async fn restore_sets_where_appends_go() {
    let dir = temp_dir();
    let mut segment = create(dir.path(), 0).await;
    segment.append(&pattern(5000, 1), 0).await.unwrap();
    segment.restore(100, Some(3)).await.unwrap();
    assert_eq!(segment.written(), 100);
    assert_eq!(segment.last_offset(), Some(3));
    segment.append(b"here", 4).await.unwrap();
    let read = contents(&segment, 5000).await;
    let mut expected = pattern(5000, 1);
    expected[100..104].copy_from_slice(b"here");
    assert_eq!(read, expected, "only the appended bytes change");
    segment.close().await.unwrap();
}

#[compio::test]
async fn truncate_zeros_exactly_the_bytes_asked_for() {
    let dir = temp_dir();
    let mut segment = create(dir.path(), 0).await;
    let bytes = pattern(9000, 2);
    segment.append(&bytes, 0).await.unwrap();
    segment.truncate(3000, 100, None).await.unwrap();
    assert_eq!(segment.written(), 3000, "the segment ends at the position");
    assert_eq!(segment.last_offset(), None);
    let read = contents(&segment, bytes.len()).await;
    let mut expected = bytes.clone();
    expected[3000..3100].fill(0);
    assert_eq!(read, expected, "the zeros, and nothing else, are written");

    segment.append(b"new", 1).await.unwrap();
    assert_eq!(&contents(&segment, 3003).await[3000..], b"new");
    segment.close().await.unwrap();
}

#[compio::test]
async fn a_sealed_segment_takes_no_writes() {
    let dir = temp_dir();
    let mut segment = create(dir.path(), 42).await;
    segment.append(b"data", 42).await.unwrap();
    assert_eq!(segment.kind(), SegmentKind::ReadWrite);
    segment.seal();
    assert_eq!(segment.kind(), SegmentKind::ReadOnly);
    assert_eq!(segment.base_offset(), 42);
    assert_eq!(segment.last_offset(), Some(42));
    assert!(
        matches!(
            segment.append(b"more", 43).await,
            Err(SegmentError::ReadOnly { base: 42 })
        ),
        "an append to a sealed segment"
    );
    assert!(
        matches!(
            segment.truncate(0, 11, None).await,
            Err(SegmentError::ReadOnly { base: 42 })
        ),
        "a truncate of a sealed segment"
    );
    assert_eq!(contents(&segment, 4).await, b"data", "still readable");
    segment.close().await.unwrap();
}
