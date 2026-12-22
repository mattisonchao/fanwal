use fanwal_codec::{RecordWriter, log_number};

use super::*;
use crate::file::{segment_path, spare_path};
use crate::segment::Segment;
use crate::test_support::{SEGMENT_SIZE, direct_io, temp_dir};

#[compio::test]
async fn a_new_file_is_zeros_at_next_and_installs_by_rename() {
    let dir = temp_dir();
    let direct = direct_io(dir.path()).await;
    // A leftover next file with data in it.
    std::fs::write(next_path(dir.path()), vec![9u8; 8192]).unwrap();
    let prepared = PreparedFile::prepare(dir.path(), SEGMENT_SIZE, direct, true, None)
        .await
        .unwrap();
    assert_eq!(prepared.path(), next_path(dir.path()));
    assert!(!prepared.is_spare());
    let bytes = std::fs::read(next_path(dir.path())).unwrap();
    assert_eq!(bytes.len() as u64, SEGMENT_SIZE, "sized to the segment");
    assert!(bytes.iter().all(|byte| *byte == 0), "a new file is zeros");

    let path = segment_path(dir.path(), 40);
    let mut segment = prepared.install(&path, 40).await.unwrap();
    assert!(!next_path(dir.path()).exists(), "renamed away");
    assert_eq!(segment.base_offset(), 40);
    let mut framed = Vec::new();
    RecordWriter::new(log_number(40)).write(b"entry", &mut framed);
    segment.append(&framed, 40).await.unwrap();
    assert_eq!(segment.written(), framed.len() as u64);
    segment.close().await.unwrap();
    let bytes = std::fs::read(&path).unwrap();
    assert_eq!(
        &bytes[..framed.len()],
        framed.as_slice(),
        "written in place"
    );
}

#[compio::test]
async fn a_spare_is_opened_where_it_is_and_kept_when_discarded() {
    let dir = temp_dir();
    let direct = direct_io(dir.path()).await;
    let spare = spare_path(dir.path(), 3);
    std::fs::write(&spare, vec![5u8; usize::try_from(SEGMENT_SIZE).unwrap()]).unwrap();
    let prepared = PreparedFile::prepare(dir.path(), SEGMENT_SIZE, direct, true, Some(&spare))
        .await
        .unwrap();
    assert!(prepared.is_spare());
    assert_eq!(prepared.path(), spare);
    prepared.discard().await.unwrap();
    assert!(spare.exists(), "a discarded spare stays a spare");
    assert!(!next_path(dir.path()).exists());
}

#[compio::test]
async fn a_short_spare_is_extended_and_a_discarded_new_file_removed() {
    let dir = temp_dir();
    let direct = direct_io(dir.path()).await;
    let spare = spare_path(dir.path(), 3);
    std::fs::write(&spare, vec![5u8; 4096]).unwrap();
    let prepared = PreparedFile::prepare(dir.path(), SEGMENT_SIZE, direct, true, Some(&spare))
        .await
        .unwrap();
    prepared.discard().await.unwrap();
    assert_eq!(std::fs::metadata(&spare).unwrap().len(), SEGMENT_SIZE);

    let prepared = PreparedFile::prepare(dir.path(), SEGMENT_SIZE, direct, true, None)
        .await
        .unwrap();
    prepared.discard().await.unwrap();
    assert!(!next_path(dir.path()).exists(), "a new file goes");
}
