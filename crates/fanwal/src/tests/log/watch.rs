use std::pin::pin;
use std::task::Context;

use super::*;
use crate::testing::WakeCount;

#[test]
fn a_watch_moves_only_forward() {
    let watch = CommitWatch::default();
    assert_eq!(watch.get(), None, "nothing committed");
    watch.set(5);
    assert_eq!(watch.get(), Some(5), "set");
    watch.set(3);
    assert_eq!(watch.get(), Some(5), "a lower offset is ignored");
    watch.set(5);
    assert_eq!(watch.get(), Some(5), "the same one too");
    let clone = watch.clone();
    clone.set(9);
    assert_eq!(watch.get(), Some(9), "clones share the offset");
    assert_eq!(CommitWatch::new(Some(0)).get(), Some(0), "made at 0");
    assert_eq!(format!("{watch:?}"), "CommitWatch(Some(9))");
}

#[test]
fn a_waiter_wakes_only_once_its_target_is_reached() {
    let watch = CommitWatch::new(Some(1));
    let (waker, wakes) = WakeCount::waker();
    let mut cx = Context::from_waker(&waker);
    let mut reached = pin!(watch.reached(10));
    assert!(reached.as_mut().poll(&mut cx).is_pending(), "1 < 10");
    watch.set(4);
    watch.set(9);
    assert_eq!(wakes.get(), 0, "below the target: no wake-up");
    watch.set(12);
    assert_eq!(wakes.get(), 1, "past it: one");
    watch.set(13);
    assert_eq!(wakes.get(), 1, "and no more");
    assert!(reached.as_mut().poll(&mut cx).is_ready(), "reached");

    let mut reached = pin!(watch.reached(13));
    assert!(
        reached.as_mut().poll(&mut cx).is_ready(),
        "already there: at once"
    );
    let empty = CommitWatch::default();
    let mut reached = pin!(empty.reached(0));
    assert!(
        reached.as_mut().poll(&mut cx).is_pending(),
        "nothing committed is below 0"
    );
    empty.set(0);
    assert_eq!(wakes.get(), 2, "0 reaches 0");
}

#[test]
fn one_log_holds_a_watch_at_a_time() {
    let watch = CommitWatch::default();
    let held = watch.hold().expect("free");
    assert!(watch.clone().hold().is_none(), "held by a log");
    watch.set(2);
    assert_eq!(held.watch().get(), Some(2), "the same watch");
    drop(held);
    let again = watch.hold();
    assert!(again.is_some(), "free once let go");
}

#[test]
fn letting_go_drops_the_waiter() {
    let watch = CommitWatch::default();
    let held = watch.hold().expect("free");
    let (waker, wakes) = WakeCount::waker();
    let mut cx = Context::from_waker(&waker);
    {
        let mut reached = pin!(held.watch().reached(5));
        assert!(reached.as_mut().poll(&mut cx).is_pending(), "waits");
    }
    drop(held);
    watch.set(5);
    assert_eq!(wakes.get(), 0, "nobody waits on a watch let go");
}
