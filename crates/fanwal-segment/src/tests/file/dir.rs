use super::*;
use crate::test_support::temp_dir;

#[compio::test]
async fn list_dir_names_every_entry() {
    let dir = temp_dir();
    assert!(list_dir(dir.path()).await.unwrap().is_empty());
    for name in ["0.txnx", "00000000000000000000.seg", "other"] {
        std::fs::write(dir.path().join(name), b"").unwrap();
    }
    std::fs::create_dir(dir.path().join("sub")).unwrap();
    let mut names = list_dir(dir.path()).await.unwrap();
    names.sort();
    assert_eq!(
        names,
        ["0.txnx", "00000000000000000000.seg", "other", "sub"].map(OsString::from),
        "files and directories, without the path"
    );
}

#[compio::test]
async fn list_dir_of_a_missing_directory_fails() {
    let dir = temp_dir();
    let error = list_dir(&dir.path().join("missing")).await.unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::NotFound);
}

#[compio::test]
async fn remove_dir_all_removes_the_directory_and_its_files() {
    let dir = temp_dir();
    let log = dir.path().join("log");
    std::fs::create_dir(&log).unwrap();
    for name in ["a", "b", "c"] {
        std::fs::write(log.join(name), b"data").unwrap();
    }
    remove_dir_all(&log).await.unwrap();
    assert!(!log.exists(), "the directory is gone");
    assert!(
        remove_dir_all(&log).await.is_err(),
        "a missing directory can't be removed"
    );
}

#[compio::test]
async fn create_dir_durable_creates_missing_parents() {
    let dir = temp_dir();
    let log = dir.path().join("a").join("b").join("log");
    create_dir_durable(&log).await.unwrap();
    assert!(log.is_dir(), "the directory and its parents exist");
}

#[compio::test]
async fn create_dir_durable_accepts_an_existing_directory() {
    let dir = temp_dir();
    let log = dir.path().join("log");
    std::fs::create_dir(&log).unwrap();
    std::fs::write(log.join("keep"), b"kept").unwrap();
    create_dir_durable(&log).await.unwrap();
    assert_eq!(
        std::fs::read(log.join("keep")).unwrap(),
        b"kept",
        "the existing directory is left as it was"
    );
    create_dir_durable(&log).await.unwrap();
}

#[compio::test]
async fn create_dir_durable_fails_where_a_file_is_in_the_way() {
    let dir = temp_dir();
    let file = dir.path().join("file");
    std::fs::write(&file, b"").unwrap();
    assert!(
        create_dir_durable(&file.join("log")).await.is_err(),
        "a file can't hold a directory"
    );
}

#[compio::test]
async fn create_dir_durable_takes_a_relative_path() {
    // Relative to the working directory, the package's: its first component
    // is missing too, so the walk up ends at the empty path.
    let top = std::path::PathBuf::from(format!(".fanwal-test-relative-{}", std::process::id()));
    let log = top.join("a").join("log");
    let created = create_dir_durable(&log).await;
    let exists = log.is_dir();
    std::fs::remove_dir_all(&top).unwrap();
    created.unwrap();
    assert!(exists, "the directory and its parents exist");
}
