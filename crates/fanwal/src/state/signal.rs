use std::cell::{Cell, RefCell};
use std::future::poll_fn;
use std::task::{Poll, Waker};

/// Wakes the tasks waiting for something to change. Single-threaded.
#[derive(Debug, Default)]
pub(crate) struct Signal {
    generation: Cell<u64>,
    wakers: RefCell<Vec<Waker>>,
}

impl Signal {
    pub(crate) fn new() -> Signal {
        Signal::default()
    }

    /// Counts the changes so far.
    pub(crate) fn generation(&self) -> u64 {
        self.generation.get()
    }

    /// Wakes every waiting task.
    pub(crate) fn notify(&self) {
        self.generation.set(self.generation.get() + 1);
        let wakers = std::mem::take(&mut *self.wakers.borrow_mut());
        for waker in wakers {
            waker.wake();
        }
    }

    /// Wakes `waker` at the next change.
    pub(crate) fn register(&self, waker: &Waker) {
        let mut wakers = self.wakers.borrow_mut();
        if !wakers.iter().any(|known| known.will_wake(waker)) {
            wakers.push(waker.clone());
        }
    }

    /// Waits for a change after generation `seen`.
    pub(crate) async fn changed(&self, seen: u64) {
        poll_fn(|cx| {
            if self.generation.get() == seen {
                self.register(cx.waker());
                Poll::Pending
            } else {
                Poll::Ready(())
            }
        })
        .await;
    }
}

/// A value one task sends another, once.
#[derive(Debug)]
pub(crate) struct Reply<T> {
    value: RefCell<Option<T>>,
    signal: Signal,
}

impl<T> Reply<T> {
    pub(crate) fn new() -> Reply<T> {
        Reply {
            value: RefCell::new(None),
            signal: Signal::new(),
        }
    }

    pub(crate) fn send(&self, value: T) {
        *self.value.borrow_mut() = Some(value);
        self.signal.notify();
    }

    pub(crate) async fn wait(&self) -> T {
        poll_fn(|cx| match self.value.borrow_mut().take() {
            Some(value) => Poll::Ready(value),
            None => {
                self.signal.register(cx.waker());
                Poll::Pending
            }
        })
        .await
    }
}

#[cfg(test)]
#[path = "../tests/state/signal.rs"]
mod tests;
