use fanwal_codec::{BLOCK_SIZE, HEADER_SIZE, RecordWriter, log_number};

use super::*;
use crate::file::{segment_path, spare_path};
use crate::segment::end_marker_len;
use crate::test_support::{SEGMENT_SIZE, direct_io, frame, records, temp_dir};

async fn create(dir: &Path, base: u64, direct: bool) -> AnySegment {
    AnySegment::create(
        dir,
        &segment_path(dir, base),
        base,
        SEGMENT_SIZE,
        direct,
        true,
        None,
    )
    .await
    .unwrap()
}

/// Appends `records` as one framed append each, continuing `writer`.
async fn append_records(segment: &mut AnySegment, writer: &mut RecordWriter, records: &[&[u8]]) {
    for record in records {
        let mut framed = Vec::new();
        writer.write(record, &mut framed);
        let next = segment
            .last_offset()
            .map_or(segment.base_offset(), |last| last + 1);
        segment.append(&framed, next).await.unwrap();
    }
}

#[compio::test]
async fn create_picks_the_implementation_and_sizes_the_file() {
    let dir = temp_dir();
    let direct = direct_io(dir.path()).await;
    let segment = create(dir.path(), 7, direct).await;
    assert_eq!(
        matches!(segment, AnySegment::Direct(_)),
        direct,
        "direct I/O is {direct}"
    );
    assert_eq!(segment.kind(), SegmentKind::ReadWrite);
    assert_eq!(segment.base_offset(), 7);
    assert_eq!(segment.written(), 0);
    assert_eq!(segment.reader().file_len().await.unwrap(), SEGMENT_SIZE);
    segment.close().await.unwrap();
}

#[compio::test]
async fn appends_are_read_back_and_survive_reopening() {
    let dir = temp_dir();
    let direct = direct_io(dir.path()).await;
    let base = 100;
    let records_in: Vec<Vec<u8>> = (0..50u8)
        .map(|i| vec![i; 100 + usize::from(i) * 37])
        .collect();
    let mut segment = create(dir.path(), base, direct).await;
    let mut writer = RecordWriter::new(log_number(base));
    let slices: Vec<&[u8]> = records_in.iter().map(Vec::as_slice).collect();
    append_records(&mut segment, &mut writer, &slices).await;
    assert_eq!(segment.written(), writer.position());
    assert_eq!(segment.last_offset(), Some(base + 49));
    let bytes = segment.reader().read(0, 64 * 1024).await.unwrap();
    assert!(
        records(base, &bytes) == records_in,
        "every record reads back"
    );
    let written = segment.written();
    segment.close().await.unwrap();

    // Reopen, restore and keep appending after the partial page.
    let mut segment = AnySegment::open(
        &segment_path(dir.path(), base),
        base,
        SEGMENT_SIZE,
        direct,
        true,
    )
    .await
    .unwrap();
    segment.restore(written, Some(base + 49)).await.unwrap();
    let mut resumed = RecordWriter::resume(log_number(base), written, writer.crc());
    append_records(&mut segment, &mut resumed, &[b"after reopening".as_slice()]).await;
    assert_eq!(segment.last_offset(), Some(base + 50));
    let bytes = segment.reader().read(0, 64 * 1024).await.unwrap();
    let read = records(base, &bytes);
    assert_eq!(read.len(), 51, "the old records and the new one");
    assert_eq!(read[50], b"after reopening");
    segment.close().await.unwrap();
}

#[compio::test]
async fn open_extends_a_short_file_and_keeps_a_long_one() {
    let dir = temp_dir();
    let direct = direct_io(dir.path()).await;
    let path = segment_path(dir.path(), 0);
    std::fs::write(&path, vec![0; 4096]).unwrap();
    let segment = AnySegment::open(&path, 0, SEGMENT_SIZE, direct, true)
        .await
        .unwrap();
    assert_eq!(segment.reader().file_len().await.unwrap(), SEGMENT_SIZE);
    segment.close().await.unwrap();

    let segment = AnySegment::open(&path, 0, 8192, direct, true)
        .await
        .unwrap();
    assert_eq!(
        segment.reader().file_len().await.unwrap(),
        SEGMENT_SIZE,
        "a file is never shortened"
    );
    segment.close().await.unwrap();
}

#[compio::test]
async fn opening_a_missing_segment_fails() {
    let dir = temp_dir();
    let direct = direct_io(dir.path()).await;
    let result =
        AnySegment::open(&segment_path(dir.path(), 0), 0, SEGMENT_SIZE, direct, true).await;
    assert!(
        matches!(&result, Err(SegmentError::Io(error)) if error.kind() == std::io::ErrorKind::NotFound),
        "open never creates a file"
    );
}

#[compio::test]
async fn truncate_ends_the_data() {
    let dir = temp_dir();
    let direct = direct_io(dir.path()).await;
    let base = 1;
    let mut segment = create(dir.path(), base, direct).await;
    let mut writer = RecordWriter::new(log_number(base));
    let (kept, dropped): (&[u8], &[u8]) = (&[1; 300], &[2; 300]);
    append_records(&mut segment, &mut writer, &[kept; 6]).await;
    let cut = writer.position();
    append_records(&mut segment, &mut writer, &[dropped; 4]).await;
    segment
        .truncate(cut, end_marker_len(cut), Some(base + 5))
        .await
        .unwrap();
    assert_eq!(segment.written(), cut);
    assert_eq!(segment.last_offset(), Some(base + 5));
    let bytes = segment.reader().read(0, 64 * 1024).await.unwrap();
    assert_eq!(
        records(base, &bytes).len(),
        6,
        "the records after the cut are gone"
    );
    segment.seal();
    assert_eq!(segment.kind(), SegmentKind::ReadOnly);
    assert!(segment.append(b"x", base + 6).await.is_err());
    segment.close().await.unwrap();
}

#[compio::test]
async fn an_end_marker_in_a_block_tail_reaches_into_the_next_block() {
    let dir = temp_dir();
    let direct = direct_io(dir.path()).await;
    let base = 3;
    let mut segment = create(dir.path(), base, direct).await;
    let mut writer = RecordWriter::new(log_number(base));
    // The first record leaves five bytes in the block: the second starts
    // with padding.
    let first = vec![1; BLOCK_SIZE - HEADER_SIZE - 5];
    append_records(&mut segment, &mut writer, &[first.as_slice()]).await;
    let cut = writer.position();
    assert_eq!(cut, BLOCK_SIZE as u64 - 5);
    append_records(&mut segment, &mut writer, &[b"dropped".as_slice()]).await;
    segment
        .truncate(cut, end_marker_len(cut), Some(base))
        .await
        .unwrap();
    let bytes = segment.reader().read(0, 2 * BLOCK_SIZE).await.unwrap();
    assert_eq!(
        records(base, &bytes),
        [first],
        "the dropped record's header in the next block is zeroed"
    );
    segment.close().await.unwrap();
}

#[compio::test]
async fn a_spare_is_renamed_and_its_old_data_is_stale() {
    let dir = temp_dir();
    let direct = direct_io(dir.path()).await;
    let mut old = create(dir.path(), 5, direct).await;
    old.append(&frame(5, &[b"old one", b"old two"]), 6)
        .await
        .unwrap();
    old.close().await.unwrap();
    compio::fs::rename(segment_path(dir.path(), 5), spare_path(dir.path(), 5))
        .await
        .unwrap();

    let segment = AnySegment::create(
        dir.path(),
        &segment_path(dir.path(), 900),
        900,
        SEGMENT_SIZE,
        direct,
        true,
        Some(&spare_path(dir.path(), 5)),
    )
    .await
    .unwrap();
    assert!(segment_path(dir.path(), 900).exists());
    assert!(!spare_path(dir.path(), 5).exists(), "the spare was renamed");
    let bytes = segment.reader().read(0, 4096).await.unwrap();
    assert!(
        records(900, &bytes).is_empty(),
        "old records must not read as new ones"
    );
    segment.close().await.unwrap();
}

#[compio::test]
async fn a_spare_longer_than_asked_for_keeps_its_length() {
    let dir = temp_dir();
    let direct = direct_io(dir.path()).await;
    let spare = spare_path(dir.path(), 1);
    std::fs::write(&spare, vec![0; 2 * SEGMENT_SIZE as usize]).unwrap();
    let segment = AnySegment::create(
        dir.path(),
        &segment_path(dir.path(), 2),
        2,
        SEGMENT_SIZE,
        direct,
        true,
        Some(&spare),
    )
    .await
    .unwrap();
    assert_eq!(segment.reader().file_len().await.unwrap(), 2 * SEGMENT_SIZE);
    segment.close().await.unwrap();
}
