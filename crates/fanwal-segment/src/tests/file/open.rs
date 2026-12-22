use compio::BufResult;
use compio::io::AsyncWriteAtExt;

use super::*;
use crate::direct::{AlignedBuf, PAGE_SIZE};
use crate::test_support::{direct_io, temp_dir};

fn page(byte: u8) -> AlignedBuf {
    let mut page = AlignedBuf::with_capacity(PAGE_SIZE);
    page.extend_from_slice(&[byte; PAGE_SIZE]);
    page
}

#[compio::test]
async fn a_segment_file_is_created_only_when_asked() {
    let dir = temp_dir();
    let direct = direct_io(dir.path()).await;
    let path = dir.path().join("segment");
    let error = open_segment_file(&path, false, direct, true)
        .await
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::NotFound);
    let mut file = open_segment_file(&path, true, direct, true).await.unwrap();
    let BufResult(written, _) = file.write_all_at(page(7), 0).await;
    written.unwrap();
    file.close().await.unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), vec![7; PAGE_SIZE]);

    let file = open_segment_file(&path, false, direct, false)
        .await
        .unwrap();
    file.close().await.unwrap();
    assert_eq!(
        std::fs::read(&path).unwrap().len(),
        PAGE_SIZE,
        "opening an existing file keeps its bytes"
    );
}

#[compio::test]
async fn a_read_only_file_takes_no_writes() {
    let dir = temp_dir();
    let direct = direct_io(dir.path()).await;
    let path = dir.path().join("segment");
    std::fs::write(&path, vec![1; PAGE_SIZE]).unwrap();
    let mut file = open_read_only(&path, direct).await.unwrap();
    let BufResult(written, _) = file.write_all_at(page(2), 0).await;
    assert!(written.is_err(), "a write to a read-only file fails");
    file.close().await.unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), vec![1; PAGE_SIZE]);
}

#[compio::test]
async fn opening_a_missing_file_read_only_fails() {
    let dir = temp_dir();
    let error = open_read_only(&dir.path().join("missing"), false)
        .await
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::NotFound);
}

// On macOS direct I/O is `F_NOCACHE`, set after opening, and there is no
// getter for it: check that `IoMode::Direct` resolves and that a file opened
// for direct I/O round-trips a page.
#[cfg(target_os = "macos")]
#[compio::test]
async fn a_direct_file_round_trips_a_page_on_macos() {
    use compio::io::AsyncReadAtExt;

    use crate::io_mode::{IoMode, resolve_io_mode};

    let dir = temp_dir();
    assert!(
        resolve_io_mode(dir.path(), IoMode::Direct).await.unwrap(),
        "IoMode::Direct resolves on macOS"
    );
    let path = dir.path().join("segment");
    let mut file = open_segment_file(&path, true, true, true).await.unwrap();
    let BufResult(written, _) = file.write_all_at(page(9), 0).await;
    written.unwrap();
    file.close().await.unwrap();

    let file = open_read_only(&path, true).await.unwrap();
    let BufResult(read, buf) = file
        .read_exact_at(AlignedBuf::with_capacity(PAGE_SIZE), 0)
        .await;
    read.unwrap();
    assert_eq!(buf.as_slice(), &[9; PAGE_SIZE][..], "the page reads back");
    file.close().await.unwrap();
}
