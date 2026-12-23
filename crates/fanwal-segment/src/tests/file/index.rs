use fanwal_codec::v1::{IndexError, decode_index, encode_index};

use super::*;
use crate::file::v1_index_path;
use crate::test_support::temp_dir;

#[compio::test]
async fn a_missing_index_file_reads_as_none() {
    let dir = temp_dir();
    let path = v1_index_path(dir.path(), 3);
    assert_eq!(read_index_file(&path).await.unwrap(), None);
}

#[compio::test]
async fn index_files_are_written_whole_and_read_back() {
    let dir = temp_dir();
    let path = v1_index_path(dir.path(), 3);
    write_index_file(&path, vec![1, 2, 3]).await.unwrap();
    assert_eq!(read_index_file(&path).await.unwrap(), Some(vec![1, 2, 3]));
    write_index_file(&path, vec![4, 5]).await.unwrap();
    assert_eq!(
        read_index_file(&path).await.unwrap(),
        Some(vec![4, 5]),
        "a rewrite truncates the longer file it replaces"
    );
    write_index_file(&path, Vec::new()).await.unwrap();
    assert_eq!(read_index_file(&path).await.unwrap(), Some(Vec::new()));
}

#[compio::test]
async fn an_index_round_trips_through_its_file_with_its_crc() {
    let dir = temp_dir();
    let path = v1_index_path(dir.path(), 0);
    let positions: Vec<u8> = [0u32, 17, 40, 4100]
        .into_iter()
        .flat_map(u32::to_be_bytes)
        .collect();
    write_index_file(&path, encode_index(&positions))
        .await
        .unwrap();
    let file = read_index_file(&path).await.unwrap().unwrap();
    assert_eq!(decode_index(&file), Ok(positions.as_slice()));
}

#[compio::test]
async fn a_damaged_index_file_fails_its_crc() {
    let dir = temp_dir();
    let path = v1_index_path(dir.path(), 0);
    let mut index = encode_index(&[0, 0, 0, 0, 0, 0, 0, 30]);
    index[9] ^= 0x40;
    write_index_file(&path, index).await.unwrap();
    let file = read_index_file(&path).await.unwrap().unwrap();
    assert_eq!(
        decode_index(&file),
        Err(IndexError::Checksum),
        "a flipped bit on disk is caught"
    );
}

#[compio::test]
async fn removing_a_missing_file_is_fine() {
    let dir = temp_dir();
    let path = v1_index_path(dir.path(), 3);
    remove_file_if_exists(&path).await.unwrap();
    write_index_file(&path, vec![1]).await.unwrap();
    remove_file_if_exists(&path).await.unwrap();
    assert!(!path.exists(), "the file was removed");
    remove_file_if_exists(&path).await.unwrap();
}

#[compio::test]
async fn removing_a_directory_fails() {
    let dir = temp_dir();
    assert!(
        remove_file_if_exists(dir.path()).await.is_err(),
        "only a missing file is ignored"
    );
}

#[compio::test]
async fn an_index_file_that_cant_be_opened_fails() {
    let dir = temp_dir();
    let file = dir.path().join("file");
    std::fs::write(&file, b"").unwrap();
    let error = read_index_file(&file.join("index")).await.unwrap_err();
    assert_ne!(
        error.kind(),
        io::ErrorKind::NotFound,
        "a file in the way is no missing index: {error}"
    );
}

#[compio::test]
async fn a_directory_is_no_index_file() {
    let dir = temp_dir();
    assert!(
        read_index_file(dir.path()).await.is_err(),
        "a directory opens but can't be read as an index"
    );
}

#[compio::test]
async fn durable_index_files_are_written_whole_and_read_back() {
    let dir = temp_dir();
    let path = crate::file::v0_index_path(dir.path(), 3);
    write_index_file_durable(&path, vec![0, 0, 0, 1, 0, 0, 0, 9])
        .await
        .unwrap();
    write_index_file_durable(&path, vec![0, 0, 0, 1])
        .await
        .unwrap();
    assert_eq!(
        read_index_file(&path).await.unwrap(),
        Some(vec![0, 0, 0, 1]),
        "a rewrite truncates the longer file it replaces"
    );
    let missing = dir.path().join("missing").join("3.idx");
    assert!(write_index_file_durable(&missing, vec![1]).await.is_err());
}
