use std::cell::Cell;

use super::*;

/// Counts its calls; keeps the default `before_trim`.
#[derive(Default)]
struct Counted {
    asked: Cell<u64>,
}

impl Commit for Counted {
    async fn commit_offset(&self) -> Option<u64> {
        self.asked.set(self.asked.get() + 1);
        Some(self.asked.get())
    }
}

#[compio::test]
async fn the_source_asks_the_application_each_time() {
    let source = CommitSource::new(Counted::default());
    assert_eq!(source.offset().await, Some(1), "the first answer");
    assert_eq!(source.offset().await, Some(2), "asked again, not cached");
    assert_eq!(
        format!("{source:?}"),
        "Commit",
        "nothing of the application's"
    );
}

#[compio::test]
async fn before_trim_does_nothing_by_default() {
    let source = CommitSource::new(Counted::default());
    source.before_trim(7).await.expect("the default succeeds");
}

#[compio::test]
async fn an_rc_commits_through_what_it_points_to() {
    let shared = Rc::new(Counted::default());
    let source = CommitSource::new(shared.clone());
    assert_eq!(source.offset().await, Some(1), "through the Rc");
    assert_eq!(shared.asked.get(), 1, "the one value was asked");
    source.before_trim(1).await.expect("the default succeeds");
}

#[compio::test]
async fn a_released_source_drops_the_commit_and_asks_nothing() {
    let shared = Rc::new(Counted::default());
    let source = CommitSource::new(shared.clone());
    let clone = source.clone();
    assert!(!clone.is_released(), "held at first");
    source.release();
    assert!(clone.is_released(), "released for every clone");
    assert_eq!(Rc::strong_count(&shared), 1, "the Commit was dropped");
    assert_eq!(clone.offset().await, None, "nothing is asked");
    assert!(clone.before_trim(1).await.is_err(), "no hook runs");
    assert_eq!(shared.asked.get(), 0, "the application wasn't asked");
}
