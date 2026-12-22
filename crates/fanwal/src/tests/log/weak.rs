use super::*;
use crate::testing::{builder, temp_dir};

#[compio::test]
async fn a_weak_log_upgrades_while_a_handle_lives() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    let weak = log.downgrade();
    let other = weak.clone();
    assert!(format!("{weak:?}").contains("alive: true"), "{weak:?}");
    let upgraded = weak.upgrade().expect("the log is alive");
    upgraded.append(b"x").await.expect("appends through it");
    assert_eq!(log.head(), 1, "the same log");
    drop(upgraded);
    drop(log);
    assert!(
        weak.upgrade().is_none(),
        "the weak handle kept nothing alive"
    );
    assert!(other.upgrade().is_none(), "nor did its clone");
    assert!(format!("{other:?}").contains("alive: false"), "{other:?}");
}

#[compio::test]
async fn a_weak_log_upgrades_to_a_closed_log_while_a_handle_lives() {
    let dir = temp_dir();
    let log = builder(dir.path()).open().await.expect("opens");
    let weak = log.downgrade();
    log.clone().close().await.expect("closes");
    let upgraded = weak.upgrade().expect("a handle still lives");
    assert_eq!(
        upgraded.status(),
        crate::LogStatus::Closed,
        "but it is closed"
    );
}

#[test]
fn a_default_weak_log_upgrades_to_nothing() {
    assert!(WeakLog::default().upgrade().is_none(), "no log behind it");
}
