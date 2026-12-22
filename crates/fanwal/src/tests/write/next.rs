use std::path::Path;
use std::time::Duration;

use fanwal_segment::next_path;

use super::*;
use crate::testing::{builder, shared, temp_dir, v1_builder};
use crate::{Log, LogBuilder};

/// The state of a log opened with `builder` and closed again, so that no
/// writer prepares files of its own beside the test.
async fn closed(builder: LogBuilder) -> Rc<Shared> {
    let log = builder.open().await.expect("opens");
    let shared = shared(&log);
    log.close().await.expect("closes");
    shared
}

/// Leaves a spare file of the segment with `base` in `dir`.
fn spare_file(dir: &Path, base: u64) {
    std::fs::write(spare_path(dir, base), vec![0; 4096]).expect("writes the spare");
}

#[compio::test]
async fn a_v2_log_takes_a_spare_and_a_v1_log_makes_a_new_file() {
    for v1 in [false, true] {
        let dir = temp_dir();
        let shared = closed(if v1 {
            v1_builder(dir.path())
        } else {
            builder(dir.path())
        })
        .await;
        spare_file(dir.path(), 5);
        shared.state.borrow_mut().spares.push(5);
        let file = take(&shared, prepare(&shared), 9)
            .await
            .expect("a file for the next segment");
        assert_eq!(file.is_spare(), !v1, "V1 {v1}: only V2 reuses a spare");
        assert_eq!(
            shared.state.borrow().spares,
            if v1 { vec![5] } else { Vec::new() },
            "V1 {v1}: the spare is taken by V2 only"
        );
        assert!(!shared.state.borrow().next_file, "taken: no next file");
        file.discard().await.expect("discards");
    }
}

#[compio::test]
async fn a_spare_with_the_log_number_of_the_new_base_is_not_reused() {
    let dir = temp_dir();
    let shared = closed(builder(dir.path())).await;
    spare_file(dir.path(), 5);
    shared.state.borrow_mut().spares.push(5);
    // The same low 32 bits: old fragments would pass for new ones.
    let base = 5 + (1 << 32);
    assert!(
        take(&shared, prepare(&shared), base).await.is_none(),
        "the spare can't serve the new base"
    );
    assert!(
        !spare_path(dir.path(), 5).exists(),
        "the spare is removed rather than kept"
    );
    assert!(shared.state.borrow().spares.is_empty(), "nor is it a spare");
    assert!(!shared.state.borrow().next_file, "no next file");
}

#[compio::test]
async fn a_spare_that_fails_to_open_stays_a_spare() {
    let dir = temp_dir();
    let shared = closed(builder(dir.path())).await;
    // A spare the log counts but whose file is gone.
    shared.state.borrow_mut().spares.push(5);
    assert!(
        take(&shared, prepare(&shared), 9).await.is_none(),
        "no file: the writer creates the segment itself"
    );
    assert_eq!(shared.state.borrow().spares, [5], "taken back by take");

    discard(&shared, prepare(&shared)).await;
    assert_eq!(shared.state.borrow().spares, [5], "and by discard");
    assert!(!shared.state.borrow().next_file, "no next file");
}

#[compio::test]
async fn a_new_file_that_fails_to_be_made_is_no_file() {
    let dir = temp_dir();
    let shared = closed(v1_builder(dir.path())).await;
    // A directory where the new file goes: it can't be replaced.
    std::fs::create_dir(next_path(dir.path())).expect("makes the directory");
    assert!(
        take(&shared, prepare(&shared), 9).await.is_none(),
        "no file: the writer creates the segment itself"
    );
    discard(&shared, prepare(&shared)).await;
    assert!(shared.state.borrow().spares.is_empty(), "no spare");
    assert!(!shared.state.borrow().next_file, "no next file");
    assert!(next_path(dir.path()).is_dir(), "left as it was");
}

#[compio::test]
async fn discarding_a_prepared_file_removes_a_new_one_and_keeps_a_spare() {
    let dir = temp_dir();
    let shared = closed(builder(dir.path())).await;
    discard(&shared, prepare(&shared)).await;
    assert!(!next_path(dir.path()).exists(), "the new file is removed");

    spare_file(dir.path(), 5);
    shared.state.borrow_mut().spares.push(5);
    discard(&shared, prepare(&shared)).await;
    assert_eq!(shared.state.borrow().spares, [5], "the spare is kept");
    assert!(spare_path(dir.path(), 5).exists(), "on disk");
    assert!(!shared.state.borrow().next_file, "no next file");
}

#[compio::test]
async fn a_file_made_ready_after_the_log_is_gone_counts_nowhere() {
    let dir = temp_dir();
    let log = Log::builder(dir.path())
        .io_mode(crate::testing::io_mode())
        .open()
        .await
        .expect("opens");
    let shared = shared(&log);
    log.close().await.expect("closes");
    for _ in 0..1000 {
        if Rc::strong_count(&shared) == 1 {
            break;
        }
        compio::time::sleep(Duration::from_millis(1)).await;
    }
    assert_eq!(Rc::strong_count(&shared), 1, "only the test holds the log");
    let preparing = prepare(&shared);
    drop(shared);
    let prepared = preparing
        .await
        .expect("the task runs")
        .expect("the file is made");
    assert_eq!(prepared.spare, None, "a new file");
    prepared.file.discard().await.expect("discards");
}
