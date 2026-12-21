use super::*;
use crate::test_support::temp_dir;

#[compio::test]
async fn syncing_a_directory_works_and_a_missing_one_fails() {
    let dir = temp_dir();
    sync_dir(dir.path()).await.unwrap();
    let error = sync_dir(&dir.path().join("missing")).await.unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::NotFound);
}

#[compio::test]
async fn syncing_after_a_write_succeeds_with_and_without_sync() {
    let dir = temp_dir();
    let path = dir.path().join("file");
    std::fs::write(&path, b"data").unwrap();
    let file = File::open(&path).await.unwrap();
    sync_after_write(&file, true).await.unwrap();
    sync_after_write(&file, false).await.unwrap();
    file.close().await.unwrap();
}
