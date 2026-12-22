use std::path::Path;

use super::*;
use crate::file::open_segment_file;
use crate::test_support::{SEGMENT_SIZE, direct_io, pattern, temp_dir};

/// A direct segment over a new file in `dir`. The file is opened for direct
/// I/O (`O_DIRECT` on Linux, `F_NOCACHE` on macOS) unless
/// `FANWAL_IO_MODE=buffered` or the file system doesn't support it; the
/// segment writes whole aligned pages either way.
async fn create(dir: &Path, name: &str, base: u64) -> DirectSegment {
    let direct = direct_io(dir).await;
    let file = open_segment_file(&dir.join(name), true, direct, true)
        .await
        .unwrap();
    file.set_len(SEGMENT_SIZE).await.unwrap();
    DirectSegment::new(file, base, true)
}

/// Reopens the file `name` in `dir` as a direct segment.
async fn reopen(dir: &Path, name: &str, base: u64) -> DirectSegment {
    let direct = direct_io(dir).await;
    let file = open_segment_file(&dir.join(name), false, direct, true)
        .await
        .unwrap();
    DirectSegment::new(file, base, true)
}

/// The segment's first `len` bytes, read from the file.
async fn contents(segment: &DirectSegment, len: usize) -> Vec<u8> {
    let mut bytes = segment
        .reader()
        .read(0, len.div_ceil(PAGE_SIZE) * PAGE_SIZE)
        .await
        .unwrap();
    bytes.truncate(len);
    bytes
}

#[compio::test]
async fn appends_of_any_size_follow_each_other_across_pages() {
    let dir = temp_dir();
    let mut segment = create(dir.path(), "segment", 10).await;
    assert_eq!(segment.written(), 0);
    assert_eq!(segment.last_offset(), None);
    let mut expected = Vec::new();
    let sizes = [1, PAGE_SIZE - 2, 1, 1, PAGE_SIZE + 904, PAGE_SIZE, 3, 0];
    for (index, size) in sizes.into_iter().enumerate() {
        let piece = pattern(size, u8::try_from(index).unwrap());
        segment.append(&piece, 10 + index as u64).await.unwrap();
        expected.extend_from_slice(&piece);
        assert_eq!(
            segment.written(),
            expected.len() as u64,
            "after {size} bytes"
        );
        assert_eq!(
            segment.tail.as_slice(),
            &expected[expected.len() / PAGE_SIZE * PAGE_SIZE..],
            "the tail is the last partial page"
        );
    }
    assert_eq!(segment.last_offset(), Some(10 + sizes.len() as u64 - 1));
    assert_eq!(contents(&segment, expected.len()).await, expected);
    let after = contents(&segment, expected.len() + 64).await;
    assert!(
        after[expected.len()..].iter().all(|byte| *byte == 0),
        "the rest of the last page is zero"
    );
    segment.close().await.unwrap();
}

#[compio::test]
async fn an_append_that_ends_on_a_page_boundary_keeps_no_tail() {
    let dir = temp_dir();
    let mut segment = create(dir.path(), "segment", 0).await;
    segment.append(&pattern(PAGE_SIZE, 1), 0).await.unwrap();
    assert!(segment.tail.is_empty(), "the page is whole");
    segment.append(b"next", 1).await.unwrap();
    let mut expected = pattern(PAGE_SIZE, 1);
    expected.extend_from_slice(b"next");
    assert_eq!(contents(&segment, expected.len()).await, expected);
    segment.close().await.unwrap();
}

#[compio::test]
async fn restore_reads_the_partial_page_back() {
    let dir = temp_dir();
    let mut segment = create(dir.path(), "segment", 0).await;
    let first = pattern(PAGE_SIZE + 904, 4);
    segment.append(&first, 0).await.unwrap();
    segment.close().await.unwrap();

    let mut segment = reopen(dir.path(), "segment", 0).await;
    segment.restore(first.len() as u64, Some(0)).await.unwrap();
    assert_eq!(segment.written(), first.len() as u64);
    assert_eq!(segment.last_offset(), Some(0));
    assert_eq!(segment.tail.as_slice(), &first[PAGE_SIZE..]);
    segment.append(b"after", 1).await.unwrap();
    let mut expected = first.clone();
    expected.extend_from_slice(b"after");
    assert_eq!(
        contents(&segment, expected.len()).await,
        expected,
        "the bytes before the restored end are kept"
    );
    segment.close().await.unwrap();
}

#[compio::test]
async fn restore_on_a_page_boundary_keeps_no_tail() {
    let dir = temp_dir();
    let mut segment = create(dir.path(), "segment", 0).await;
    segment
        .append(&pattern(2 * PAGE_SIZE + 5, 4), 0)
        .await
        .unwrap();
    segment.restore(PAGE_SIZE as u64, None).await.unwrap();
    assert!(segment.tail.is_empty());
    assert_eq!(segment.last_offset(), None);
    segment.close().await.unwrap();
}

#[compio::test]
async fn truncate_zeros_from_the_position_and_ends_there() {
    let dir = temp_dir();
    let mut segment = create(dir.path(), "segment", 0).await;
    let bytes = pattern(3 * 3000, 5);
    for (index, record) in bytes.chunks(3000).enumerate() {
        segment.append(record, index as u64).await.unwrap();
    }
    segment.truncate(3000, 100, Some(0)).await.unwrap();
    assert_eq!(segment.written(), 3000, "the segment ends at the position");
    assert_eq!(segment.last_offset(), Some(0));
    let read = contents(&segment, bytes.len()).await;
    assert_eq!(&read[..3000], &bytes[..3000], "the bytes before are kept");
    assert!(
        read[3000..3100].iter().all(|byte| *byte == 0),
        "the zeros are written"
    );

    segment.append(b"new", 1).await.unwrap();
    let read = contents(&segment, 3003).await;
    assert_eq!(
        &read[3000..],
        b"new",
        "the next append goes at the position"
    );
    segment.close().await.unwrap();
}

#[compio::test]
async fn a_sealed_segment_takes_no_writes() {
    let dir = temp_dir();
    let mut segment = create(dir.path(), "segment", 42).await;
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

#[compio::test]
async fn a_failed_write_is_an_error_and_moves_nothing() {
    let dir = temp_dir();
    let path = dir.path().join("segment");
    std::fs::write(&path, vec![0; PAGE_SIZE]).unwrap();
    // Open for reading only: every write fails.
    let file = File::open(&path).await.unwrap();
    let mut segment = DirectSegment::new(file, 7, true);
    assert!(
        matches!(segment.append(b"data", 7).await, Err(SegmentError::Io(_))),
        "a write to a file opened read-only fails"
    );
    assert_eq!(segment.written(), 0, "a failed write writes nothing");
    assert_eq!(segment.last_offset(), None, "and appends no entry");
}
