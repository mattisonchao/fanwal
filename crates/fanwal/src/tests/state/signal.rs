use std::future::Future;
use std::pin::pin;
use std::task::Context;

use super::*;
use crate::testing::WakeCount;

#[test]
fn notify_counts_the_changes() {
    let signal = Signal::new();
    assert_eq!(signal.generation(), 0, "a new signal has seen no change");
    signal.notify();
    signal.notify();
    assert_eq!(signal.generation(), 2, "each notify is one change");
}

#[test]
fn changed_waits_for_a_change_after_the_one_seen() {
    let signal = Signal::new();
    let (waker, wakes) = WakeCount::waker();
    let mut cx = Context::from_waker(&waker);

    let mut changed = pin!(signal.changed(signal.generation()));
    assert!(
        changed.as_mut().poll(&mut cx).is_pending(),
        "no change since the generation seen"
    );
    assert_eq!(wakes.get(), 0, "waiting wakes nothing");
    signal.notify();
    assert_eq!(wakes.get(), 1, "a change wakes the waiting task");
    assert!(
        changed.as_mut().poll(&mut cx).is_ready(),
        "the change is seen once woken"
    );
}

#[test]
fn changed_returns_at_once_after_a_missed_change() {
    let signal = Signal::new();
    let seen = signal.generation();
    signal.notify();
    let (waker, wakes) = WakeCount::waker();
    let mut changed = pin!(signal.changed(seen));
    assert!(
        changed
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_ready(),
        "a change made before the wait still counts"
    );
    assert_eq!(wakes.get(), 0, "nothing had to be woken");
}

#[test]
fn a_waker_registered_twice_is_woken_once() {
    let signal = Signal::new();
    let (waker, wakes) = WakeCount::waker();
    signal.register(&waker);
    signal.register(&waker);
    signal.notify();
    assert_eq!(wakes.get(), 1, "a waker is kept once");
    signal.notify();
    assert_eq!(wakes.get(), 1, "a wake uses up the registration");
}

#[test]
fn notify_wakes_every_waiting_task() {
    let signal = Signal::new();
    let (first, first_wakes) = WakeCount::waker();
    let (second, second_wakes) = WakeCount::waker();
    signal.register(&first);
    signal.register(&second);
    signal.notify();
    assert_eq!(
        (first_wakes.get(), second_wakes.get()),
        (1, 1),
        "each waiting task is woken"
    );
}

#[test]
fn a_reply_sent_first_is_there_when_waited_for() {
    let reply = Reply::new();
    reply.send(7);
    let (waker, _) = WakeCount::waker();
    let mut wait = pin!(reply.wait());
    assert_eq!(
        wait.as_mut().poll(&mut Context::from_waker(&waker)),
        Poll::Ready(7),
        "the value sent"
    );
}

#[test]
fn a_reply_wakes_the_task_waiting_for_it() {
    let reply = Reply::new();
    let (waker, wakes) = WakeCount::waker();
    let mut cx = Context::from_waker(&waker);
    let mut wait = pin!(reply.wait());
    assert!(wait.as_mut().poll(&mut cx).is_pending(), "nothing sent yet");
    reply.send("done");
    assert_eq!(wakes.get(), 1, "sending wakes the waiting task");
    assert_eq!(
        wait.as_mut().poll(&mut cx),
        Poll::Ready("done"),
        "the woken task gets the value"
    );
}
