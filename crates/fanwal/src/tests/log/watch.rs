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
    let subscription = watch.subscribe();
    assert_eq!(subscription.get(), Some(9), "a subscription reads it");
    assert_eq!(format!("{subscription:?}"), "CommitSubscription(Some(9))");
}

#[test]
fn a_wait_wakes_only_once_its_target_is_reached() {
    let watch = CommitWatch::new(Some(1));
    let mut subscription = watch.subscribe();
    let (waker, wakes) = WakeCount::waker();
    let mut cx = Context::from_waker(&waker);
    let mut wait = pin!(subscription.wait(10));
    assert!(wait.as_mut().poll(&mut cx).is_pending(), "1 < 10");
    watch.set(4);
    watch.set(9);
    assert_eq!(wakes.get(), 0, "below the target: no wake-up");
    watch.set(12);
    assert_eq!(wakes.get(), 1, "past it: one");
    watch.set(13);
    assert_eq!(wakes.get(), 1, "and no more");
    assert!(wait.as_mut().poll(&mut cx).is_ready(), "reached");

    let empty = CommitWatch::default();
    let mut subscription = empty.subscribe();
    let mut wait = pin!(subscription.wait(0));
    assert!(
        wait.as_mut().poll(&mut cx).is_pending(),
        "nothing committed is below 0"
    );
    empty.set(0);
    assert_eq!(wakes.get(), 2, "0 reaches 0");
    assert!(wait.as_mut().poll(&mut cx).is_ready(), "reached");
}

#[test]
fn a_late_subscriber_sees_a_commit_that_already_happened() {
    let watch = CommitWatch::default();
    watch.set(13);
    let mut subscription = watch.subscribe();
    let (waker, wakes) = WakeCount::waker();
    let mut cx = Context::from_waker(&waker);
    for target in [0, 13] {
        let mut wait = pin!(subscription.wait(target));
        assert!(wait.as_mut().poll(&mut cx).is_ready(), "already there");
    }
    assert_eq!(watch.waiting(), 0, "it never waited");
    assert_eq!(wakes.get(), 0, "nor was woken");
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
fn letting_go_leaves_the_subscriptions_waiting() {
    let watch = CommitWatch::default();
    let held = watch.hold().expect("free");
    let mut subscription = held.watch().subscribe();
    let (waker, wakes) = WakeCount::waker();
    let mut cx = Context::from_waker(&waker);
    let mut wait = pin!(subscription.wait(5));
    assert!(wait.as_mut().poll(&mut cx).is_pending(), "waits");
    drop(held);
    assert_eq!(watch.waiting(), 1, "a wait outlives the log's hold");
    watch.set(5);
    assert_eq!(wakes.get(), 1, "and is woken");
    assert!(wait.as_mut().poll(&mut cx).is_ready(), "reached");
    assert_eq!(watch.waiting(), 0, "none left");
}

#[test]
fn one_set_wakes_every_subscription_it_reaches_and_only_those() {
    let watch = CommitWatch::new(Some(0));
    let targets = [7, 3, 9, 3, 5, 12];
    let counts: Vec<_> = targets.iter().map(|_| WakeCount::waker()).collect();
    let mut subscriptions: Vec<_> = targets.iter().map(|_| watch.subscribe()).collect();
    assert_eq!(watch.subscriptions(), 6, "six subscribed");
    let mut waits: Vec<_> = subscriptions
        .iter_mut()
        .zip(targets)
        .map(|(subscription, target)| Box::pin(subscription.wait(target)))
        .collect();
    for (wait, (waker, _)) in waits.iter_mut().zip(&counts) {
        let mut cx = Context::from_waker(waker);
        assert!(wait.as_mut().poll(&mut cx).is_pending(), "0 reaches none");
    }
    assert_eq!(watch.waiting(), 6, "all wait");
    let woken = || -> Vec<usize> { counts.iter().map(|(_, wakes)| wakes.get()).collect() };
    watch.set(2);
    assert_eq!(woken(), [0, 0, 0, 0, 0, 0], "below the lowest: nobody");
    watch.set(7);
    assert_eq!(woken(), [1, 1, 0, 1, 1, 0], "3, 3, 5 and 7, in one set");
    assert_eq!(watch.waiting(), 2, "9 and 12 still wait");
    watch.set(8);
    assert_eq!(woken(), [1, 1, 0, 1, 1, 0], "no wake-up twice");
    watch.set(u64::MAX);
    assert_eq!(woken(), [1, 1, 1, 1, 1, 1], "the last offset reaches all");
    assert_eq!(watch.waiting(), 0, "none left");
    for (wait, (waker, _)) in waits.iter_mut().zip(&counts) {
        let mut cx = Context::from_waker(waker);
        assert!(wait.as_mut().poll(&mut cx).is_ready(), "each resolves");
    }
}

#[test]
fn a_set_at_or_below_the_watch_wakes_nobody() {
    let watch = CommitWatch::new(Some(10));
    let mut subscription = watch.subscribe();
    let (waker, wakes) = WakeCount::waker();
    let mut cx = Context::from_waker(&waker);
    let mut wait = pin!(subscription.wait(11));
    assert!(wait.as_mut().poll(&mut cx).is_pending(), "10 < 11");
    watch.set(4);
    watch.set(10);
    assert_eq!(wakes.get(), 0, "backwards and repeated sets are ignored");
    assert_eq!(watch.get(), Some(10), "the watch stays");
}

#[test]
fn a_wait_polled_again_keeps_its_slot_with_the_latest_waker() {
    let watch = CommitWatch::default();
    let mut subscription = watch.subscribe();
    let (first, first_wakes) = WakeCount::waker();
    let (second, second_wakes) = WakeCount::waker();
    let mut wait = pin!(subscription.wait(1));
    assert!(
        wait.as_mut()
            .poll(&mut Context::from_waker(&first))
            .is_pending()
    );
    assert!(
        wait.as_mut()
            .poll(&mut Context::from_waker(&first))
            .is_pending()
    );
    assert!(
        wait.as_mut()
            .poll(&mut Context::from_waker(&second))
            .is_pending()
    );
    assert_eq!(watch.waiting(), 1, "one wait");
    watch.set(1);
    assert_eq!(first_wakes.get(), 0, "the old waker is replaced");
    assert_eq!(second_wakes.get(), 1, "the latest one is woken");
}

#[test]
fn a_dropped_wait_leaves_nothing_behind() {
    let watch = CommitWatch::default();
    let mut low = watch.subscribe();
    let mut high = watch.subscribe();
    let (waker, wakes) = WakeCount::waker();
    let mut cx = Context::from_waker(&waker);
    // Never polled: never waits.
    drop(low.wait(3));
    assert_eq!(watch.waiting(), 0, "an unpolled wait doesn't wait");
    // Dropped before the set.
    let mut low_wait = Box::pin(low.wait(2));
    let mut high_wait = Box::pin(high.wait(4));
    assert!(low_wait.as_mut().poll(&mut cx).is_pending(), "waits");
    assert!(high_wait.as_mut().poll(&mut cx).is_pending(), "waits");
    assert_eq!(watch.waiting(), 2, "both wait");
    drop(low_wait);
    assert_eq!(watch.waiting(), 1, "the dropped one stopped");
    watch.set(3);
    assert_eq!(
        wakes.get(),
        0,
        "the dropped one was the lowest: nobody at 3"
    );
    // Dropped after the set that reached it, unpolled.
    watch.set(4);
    assert_eq!(wakes.get(), 1, "4 reached");
    drop(high_wait);
    assert_eq!(watch.waiting(), 0, "nothing waits");
    // Dropped pending, then a set that would have reached it.
    let mut gone = Box::pin(low.wait(6));
    assert!(gone.as_mut().poll(&mut cx).is_pending(), "waits");
    drop(gone);
    watch.set(9);
    assert_eq!(wakes.get(), 1, "a dropped wait isn't woken");
    assert_eq!(watch.waiting(), 0, "no leak");
    assert_eq!(watch.subscriptions(), 2, "the subscriptions stay");
}

#[test]
fn a_dropped_subscription_is_forgotten_and_its_slot_reused() {
    let watch = CommitWatch::default();
    let first = watch.subscribe();
    let mut second = watch.subscribe();
    let (waker, wakes) = WakeCount::waker();
    {
        let mut wait = pin!(second.wait(5));
        assert!(
            wait.as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
    }
    drop(second);
    drop(first);
    assert_eq!(watch.subscriptions(), 0, "both forgotten");
    assert_eq!(watch.waiting(), 0, "nothing waits");
    watch.set(5);
    assert_eq!(wakes.get(), 0, "nobody to wake");
    let slots = watch.inner.slots.borrow().slots.len();
    let _again = (watch.subscribe(), watch.subscribe());
    assert_eq!(
        watch.inner.slots.borrow().slots.len(),
        slots,
        "slots reused"
    );
    assert_eq!(watch.subscriptions(), 2, "two again");
}

/// A wait allocates nothing: the future is a borrow and two words on the
/// caller's stack, and it waits in the subscription's slot, made by
/// `subscribe`. The slot storage doesn't move or grow over many waits,
/// and the waker is cloned only when the task changes.
#[test]
fn waits_reuse_the_subscription_slot() {
    let watch = CommitWatch::new(Some(0));
    let mut subscription = watch.subscribe();
    let storage = |watch: &CommitWatch| {
        let slots = watch.inner.slots.borrow();
        (
            slots.slots.as_ptr(),
            slots.slots.capacity(),
            slots.free.capacity(),
        )
    };
    let before = storage(&watch);
    let (waker, wakes) = WakeCount::waker();
    let mut cx = Context::from_waker(&waker);
    for offset in 1..1_000 {
        let mut wait = pin!(subscription.wait(offset));
        assert!(wait.as_mut().poll(&mut cx).is_pending(), "waits");
        watch.set(offset);
        assert!(wait.as_mut().poll(&mut cx).is_ready(), "reached");
    }
    assert_eq!(wakes.get(), 999, "one wake-up per wait");
    assert_eq!(storage(&watch), before, "the same storage throughout");
    assert!(
        size_of_val(&subscription.wait(0)) <= 3 * size_of::<usize>(),
        "a small future"
    );
}

#[compio::test]
async fn a_wait_races_a_timer_and_stops_when_it_loses() {
    use std::future::poll_fn;
    use std::task::Poll;
    use std::time::Duration;

    /// Like `select!`: the first of the wait and a timer.
    async fn wait_or_time_out(subscription: &mut CommitSubscription, offset: u64) -> bool {
        let mut wait = pin!(subscription.wait(offset));
        let mut timer = pin!(compio::time::sleep(Duration::from_millis(5)));
        poll_fn(|cx| {
            if wait.as_mut().poll(cx).is_ready() {
                return Poll::Ready(true);
            }
            timer.as_mut().poll(cx).map(|()| false)
        })
        .await
    }

    let watch = CommitWatch::default();
    let mut subscription = watch.subscribe();
    assert!(
        !wait_or_time_out(&mut subscription, 3).await,
        "the timer wins"
    );
    assert_eq!(watch.waiting(), 0, "the losing wait stopped");
    let setter = watch.clone();
    let task = compio::runtime::spawn(async move {
        compio::time::sleep(Duration::from_millis(1)).await;
        setter.set(3);
    });
    subscription.wait(3).await;
    task.await.expect("the setter runs");
    assert!(
        wait_or_time_out(&mut subscription, 3).await,
        "reached: the wait wins"
    );
}
