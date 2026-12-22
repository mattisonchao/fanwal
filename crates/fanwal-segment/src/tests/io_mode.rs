use super::*;
use crate::test_support::temp_dir;

#[test]
fn the_default_is_auto() {
    assert_eq!(IoMode::default(), IoMode::Auto);
}

#[compio::test]
async fn direct_mode_fails_where_unsupported_or_works() {
    let dir = temp_dir();
    let auto = resolve_io_mode(dir.path(), IoMode::Auto).await.unwrap();
    let direct = resolve_io_mode(dir.path(), IoMode::Direct).await;
    match direct {
        Ok(direct) => assert!(direct && auto, "Direct works where Auto finds it"),
        Err(SegmentError::DirectUnsupported { dir: reported }) => {
            assert!(!auto, "Direct fails only where Auto falls back");
            assert_eq!(reported, dir.path(), "the error names the directory");
        }
        Err(error) => panic!("the probe ran: {error}"),
    }
    assert!(!dir.path().join(".fanwal-probe").exists());
}

#[compio::test]
async fn buffered_mode_never_probes() {
    let dir = temp_dir();
    let missing = dir.path().join("missing");
    assert!(
        !resolve_io_mode(&missing, IoMode::Buffered).await.unwrap(),
        "buffered needs no directory to probe"
    );
}

#[cfg(target_os = "linux")]
#[compio::test]
async fn a_probe_that_cant_run_is_an_io_error() {
    let dir = temp_dir();
    let missing = dir.path().join("missing");
    for mode in [IoMode::Auto, IoMode::Direct] {
        let result = resolve_io_mode(&missing, mode).await;
        assert!(
            matches!(result, Err(SegmentError::Io(_))),
            "{mode:?}: a missing directory is no answer about direct I/O: {result:?}"
        );
    }
}

/// Direct mode on a file system without direct I/O: a tmpfs before Linux
/// 6.6. Skipped where `/dev/shm` is missing or supports direct I/O.
#[cfg(target_os = "linux")]
#[compio::test]
async fn direct_mode_fails_on_a_file_system_without_direct_io() {
    let shm = Path::new("/dev/shm");
    if !shm.is_dir() {
        return;
    }
    let Ok(dir) = tempfile::tempdir_in(shm) else {
        return;
    };
    if resolve_io_mode(dir.path(), IoMode::Auto).await.unwrap() {
        return;
    }
    let result = resolve_io_mode(dir.path(), IoMode::Direct).await;
    assert!(
        matches!(&result, Err(SegmentError::DirectUnsupported { dir: reported }) if reported == dir.path()),
        "direct I/O is refused where the probe fails: {result:?}"
    );
}
