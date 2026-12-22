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
