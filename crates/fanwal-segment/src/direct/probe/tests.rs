use super::*;
use crate::test_support::temp_dir;

#[compio::test]
async fn the_probe_leaves_no_file_behind() {
    let dir = temp_dir();
    probe(dir.path()).await.unwrap();
    assert!(
        !dir.path().join(".fanwal-probe").exists(),
        "the probe file is removed"
    );
    assert!(std::fs::read_dir(dir.path()).unwrap().next().is_none());
}

// Only Linux and macOS probe; elsewhere the answer is always no and the file
// system isn't touched.
#[cfg(any(target_os = "linux", target_os = "macos"))]
#[compio::test]
async fn a_probe_file_left_by_a_crash_is_reused_and_removed() {
    let dir = temp_dir();
    let leftover = dir.path().join(".fanwal-probe");
    std::fs::write(&leftover, b"left by a crash").unwrap();
    let first = probe(dir.path()).await.unwrap();
    assert!(!leftover.exists(), "the leftover is removed");
    assert_eq!(
        probe(dir.path()).await.unwrap(),
        first,
        "a leftover file doesn't change the answer"
    );
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[compio::test]
async fn probing_a_missing_directory_fails() {
    let dir = temp_dir();
    let result = probe(&dir.path().join("missing")).await;
    assert!(
        matches!(&result, Err(SegmentError::Io(error)) if error.kind() == std::io::ErrorKind::NotFound),
        "a missing directory is an error, not a file system without direct I/O: {result:?}"
    );
}

// APFS and HFS+ take `F_NOCACHE`, so the test directory supports direct I/O.
#[cfg(target_os = "macos")]
#[compio::test]
async fn macos_supports_direct_io_in_the_test_directory() {
    let dir = temp_dir();
    assert!(
        probe(dir.path()).await.unwrap(),
        "F_NOCACHE works on the test directory's file system"
    );
}
