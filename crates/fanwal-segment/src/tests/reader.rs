use std::path::PathBuf;

use super::*;
use crate::test_support::{direct_io, pattern, temp_dir};

/// The length of the file the tests read: two pages and one byte.
const FILE_LEN: usize = 2 * PAGE_SIZE + 1;

/// A file of [`FILE_LEN`] patterned bytes in `dir`.
fn file(dir: &Path) -> (PathBuf, Vec<u8>) {
    let path = dir.join("segment");
    let bytes = pattern(FILE_LEN, 3);
    std::fs::write(&path, &bytes).unwrap();
    (path, bytes)
}

#[compio::test]
async fn reads_whole_pages() {
    let dir = temp_dir();
    let direct = direct_io(dir.path()).await;
    let (path, bytes) = file(dir.path());
    let reader = SegmentReader::open(&path, direct).await.unwrap();
    assert_eq!(reader.file_len().await.unwrap(), FILE_LEN as u64);
    assert_eq!(
        reader.read(0, PAGE_SIZE).await.unwrap(),
        &bytes[..PAGE_SIZE]
    );
    assert_eq!(
        reader.read(PAGE_SIZE as u64, PAGE_SIZE).await.unwrap(),
        &bytes[PAGE_SIZE..2 * PAGE_SIZE]
    );
    assert_eq!(reader.read(0, 0).await.unwrap(), Vec::<u8>::new());
}

#[compio::test]
async fn a_read_past_the_end_fails() {
    let dir = temp_dir();
    let direct = direct_io(dir.path()).await;
    let (path, _) = file(dir.path());
    let reader = SegmentReader::open(&path, direct).await.unwrap();
    let result = reader.read(2 * PAGE_SIZE as u64, PAGE_SIZE).await;
    assert!(
        matches!(&result, Err(SegmentError::Io(error)) if error.kind() == std::io::ErrorKind::UnexpectedEof),
        "one byte of the page is there: {result:?}"
    );
}

#[compio::test]
async fn read_available_stops_where_the_file_ends() {
    let dir = temp_dir();
    let direct = direct_io(dir.path()).await;
    let (path, bytes) = file(dir.path());
    let reader = SegmentReader::open(&path, direct).await.unwrap();
    let end = 2 * PAGE_SIZE as u64;
    assert_eq!(
        reader.read_available(0, PAGE_SIZE).await.unwrap(),
        &bytes[..PAGE_SIZE],
        "a whole page inside the file"
    );
    assert_eq!(
        reader.read_available(0, 100).await.unwrap(),
        &bytes[..100],
        "fewer bytes than a page"
    );
    assert_eq!(
        reader.read_available(end, PAGE_SIZE).await.unwrap(),
        &bytes[2 * PAGE_SIZE..],
        "a short read of the file's last byte"
    );
    assert_eq!(
        reader
            .read_available(PAGE_SIZE as u64, 3 * PAGE_SIZE)
            .await
            .unwrap(),
        &bytes[PAGE_SIZE..],
        "a read across pages that runs past the end"
    );
    assert!(
        reader
            .read_available(3 * PAGE_SIZE as u64, PAGE_SIZE)
            .await
            .unwrap()
            .is_empty(),
        "nothing past the end"
    );
}

#[compio::test]
async fn a_buffered_reader_reads_at_any_position() {
    let dir = temp_dir();
    let (path, bytes) = file(dir.path());
    let reader = SegmentReader::open(&path, false).await.unwrap();
    assert_eq!(reader.read(5, 10).await.unwrap(), &bytes[5..15]);
    assert_eq!(
        reader
            .read_available(2 * PAGE_SIZE as u64 - 3, 100)
            .await
            .unwrap(),
        &bytes[2 * PAGE_SIZE - 3..],
        "an unaligned short read"
    );
}

#[compio::test]
#[should_panic(expected = "a direct read of 100 bytes at 0 isn't page-aligned")]
async fn a_direct_read_must_be_page_aligned() {
    let dir = temp_dir();
    let (path, _) = file(dir.path());
    let buffered = SegmentReader::open(&path, false).await.unwrap();
    let reader = SegmentReader::new(buffered.file.clone(), true);
    let _ = reader.read(0, 100).await;
}

#[compio::test]
async fn opening_a_missing_file_fails() {
    let dir = temp_dir();
    let result = SegmentReader::open(&dir.path().join("missing"), false).await;
    assert!(
        matches!(&result, Err(SegmentError::Io(error)) if error.kind() == std::io::ErrorKind::NotFound),
        "{result:?}"
    );
}

#[compio::test]
async fn clones_share_the_file() {
    let dir = temp_dir();
    let direct = direct_io(dir.path()).await;
    let (path, bytes) = file(dir.path());
    let reader = SegmentReader::open(&path, direct).await.unwrap();
    let clone = reader.clone();
    drop(reader);
    assert_eq!(clone.read(0, PAGE_SIZE).await.unwrap(), &bytes[..PAGE_SIZE]);
}

/// A file whose length overstates what it holds: sysfs gives its files a
/// length of at least a page whatever they read as.
#[cfg(target_os = "linux")]
#[compio::test]
async fn a_file_that_reads_shorter_than_its_length_fails() {
    let path = Path::new("/sys/devices/system/cpu/online");
    let Ok(file) = compio::fs::File::open(path).await else {
        return;
    };
    let reader = SegmentReader::new(file, false);
    let len = reader.file_len().await.unwrap();
    let held = std::fs::read(path).unwrap().len();
    if usize::try_from(len).unwrap() <= held + 1 {
        return;
    }
    let result = reader.read_available(0, held + 1).await;
    assert!(
        matches!(&result, Err(SegmentError::Io(error)) if error.kind() == std::io::ErrorKind::UnexpectedEof),
        "fewer bytes than the length promises: {result:?}"
    );
}
