use std::cell::{Cell, RefCell};
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use crate::error::Error;
use crate::log::Options;
use crate::log::recover::Barrier;

/// A commit offset the application sets and a log reads: how far the
/// application has applied the log ([`LogBuilder::commit_watch`]), or how
/// far a quorum has committed it ([`LogBuilder::quorum_commit_watch`]).
///
/// A watch lives on the log's thread (`!Send`); clones share one offset.
/// It only moves forward: [`set`](CommitWatch::set) ignores an offset at or
/// below the one it holds. To wait for it to reach an offset, take a
/// [`CommitSubscription`] with [`subscribe`](CommitWatch::subscribe): any
/// number of them, beside the log's own trimmer. Setting the watch costs a
/// comparison with the lowest offset a subscription waits for, plus waking
/// the subscriptions it reaches.
///
/// A watch belongs to one log at a time: opening a second log with a watch
/// an open log holds fails with
/// [`Error::InvalidOption`](crate::Error::InvalidOption). The log lets go
/// of it when it is closed or deleted, or its last handle is dropped.
///
/// ```no_run
/// # async fn example() -> Result<(), fanwal::Error> {
/// use fanwal::CommitWatch;
///
/// let applied = CommitWatch::new(None);
/// let quorum = CommitWatch::new(None);
/// let log = fanwal::Log::builder("/data/wal")
///     .commit_watch(&applied)
///     .quorum_commit_watch(&quorum)
///     .open()
///     .await?;
/// let offset = log.append(log.next_offset(), b"entry").await?.offset;
/// // A quorum has the entry, then the state machine applies it.
/// quorum.set(offset);
/// applied.set(offset);
/// # Ok(())
/// # }
/// ```
///
/// [`LogBuilder::commit_watch`]: crate::LogBuilder::commit_watch
/// [`LogBuilder::quorum_commit_watch`]: crate::LogBuilder::quorum_commit_watch
#[derive(Clone, Default)]
pub struct CommitWatch {
    inner: Rc<Inner>,
}

#[derive(Default)]
struct Inner {
    offset: Cell<Option<u64>>,
    /// At or below the lowest target a subscription waits for; `None`
    /// when none waits. A `set` below it wakes nobody.
    lowest: Cell<Option<u64>>,
    /// The subscriptions waiting now.
    waiting: Cell<usize>,
    /// One slot per subscription, made when it subscribes and reused by
    /// each of its waits.
    slots: RefCell<Slots>,
    /// An open log holds the watch.
    held: Cell<bool>,
}

#[derive(Default)]
struct Slots {
    slots: Vec<Slot>,
    /// Slots of dropped subscriptions, for the next ones.
    free: Vec<usize>,
}

#[derive(Default)]
struct Slot {
    /// The offset the subscription waits for, while it waits.
    target: Option<u64>,
    waker: Option<Waker>,
}

impl Inner {
    fn reached(&self, target: u64) -> bool {
        self.offset.get().is_some_and(|offset| offset >= target)
    }

    /// Wakes the waiting subscriptions whose target is at or below
    /// `offset`, and finds the lowest target left.
    fn wake_reached(&self, offset: u64) {
        let mut lowest = None;
        let count = self.slots.borrow().slots.len();
        for index in 0..count {
            let waker = {
                let mut slots = self.slots.borrow_mut();
                let slot = &mut slots.slots[index];
                match slot.target {
                    Some(target) if target <= offset => {
                        slot.target = None;
                        self.waiting.set(self.waiting.get() - 1);
                        slot.waker.take()
                    }
                    Some(target) => {
                        lowest = Some(lowest.map_or(target, |low: u64| low.min(target)));
                        None
                    }
                    None => None,
                }
            };
            // No borrow held: a waker may come back to the watch.
            if let Some(waker) = waker {
                waker.wake();
            }
        }
        self.lowest.set(lowest);
    }

    /// Makes the slot at `index` wait for `target` with `waker`.
    fn wait_in(&self, index: usize, target: u64, waker: &Waker) {
        let mut slots = self.slots.borrow_mut();
        let slot = &mut slots.slots[index];
        if slot.target.is_none() {
            self.waiting.set(self.waiting.get() + 1);
        }
        slot.target = Some(target);
        match &mut slot.waker {
            Some(known) => {
                if !known.will_wake(waker) {
                    known.clone_from(waker);
                }
            }
            empty => *empty = Some(waker.clone()),
        }
        if self.lowest.get().is_none_or(|lowest| target < lowest) {
            self.lowest.set(Some(target));
        }
    }

    /// Stops the slot at `index` waiting. `lowest` may stay below what
    /// is left: the next `set` that reaches it puts it right.
    fn stop_waiting(&self, index: usize) {
        let mut slots = self.slots.borrow_mut();
        let slot = &mut slots.slots[index];
        slot.waker = None;
        if slot.target.take().is_some() {
            self.waiting.set(self.waiting.get() - 1);
            if self.waiting.get() == 0 {
                self.lowest.set(None);
            }
        }
    }
}

impl CommitWatch {
    /// A watch at `offset`; `None` when nothing is committed yet.
    #[must_use]
    pub fn new(offset: Option<u64>) -> CommitWatch {
        let watch = CommitWatch::default();
        watch.inner.offset.set(offset);
        watch
    }

    /// Moves the watch to `offset`; an offset at or below the one it holds
    /// is ignored. Wakes the subscriptions waiting for `offset` or below.
    pub fn set(&self, offset: u64) {
        let inner = &self.inner;
        if inner.offset.get().is_some_and(|old| offset <= old) {
            return;
        }
        inner.offset.set(Some(offset));
        if inner.lowest.get().is_some_and(|lowest| offset >= lowest) {
            inner.wake_reached(offset);
        }
    }

    /// The offset the watch holds; `None` when nothing is committed yet.
    #[must_use]
    pub fn get(&self) -> Option<u64> {
        self.inner.offset.get()
    }

    /// A subscription to the watch: it reads the offset and waits for it,
    /// but can't set it. Its one waiting slot is made here, so its waits
    /// allocate nothing.
    #[must_use]
    pub fn subscribe(&self) -> CommitSubscription {
        let mut slots = self.inner.slots.borrow_mut();
        let index = match slots.free.pop() {
            Some(index) => index,
            None => {
                slots.slots.push(Slot::default());
                slots.slots.len() - 1
            }
        };
        CommitSubscription {
            inner: self.inner.clone(),
            index,
        }
    }

    /// The subscriptions waiting now.
    #[cfg(test)]
    pub(crate) fn waiting(&self) -> usize {
        self.inner.waiting.get()
    }

    /// The subscriptions alive.
    #[cfg(test)]
    pub(crate) fn subscriptions(&self) -> usize {
        let slots = self.inner.slots.borrow();
        slots.slots.len() - slots.free.len()
    }

    /// Takes the watch for a log: `None` when an open log holds it already.
    pub(crate) fn hold(&self) -> Option<HeldWatch> {
        if self.inner.held.replace(true) {
            return None;
        }
        Some(HeldWatch(self.clone()))
    }
}

/// Reads a [`CommitWatch`]'s offset and waits for it; can't set it.
///
/// Made by [`CommitWatch::subscribe`]. Any number of subscriptions may
/// wait at once, at any offsets; one subscription waits for one offset at
/// a time. Like the watch it is `!Send`: use it on the watch's thread.
/// Dropping it forgets it.
///
/// An applier that follows the quorum watch, applying each offset once:
///
/// ```no_run
/// # async fn example(quorum: fanwal::CommitWatch) {
/// let mut committed = quorum.subscribe();
/// let mut next = 0;
/// loop {
///     committed.wait(next).await;
///     let upto = committed.get().expect("reached, so set");
///     for offset in next..=upto {
///         // Apply the entry at `offset`.
/// #       let _ = offset;
///     }
///     next = upto + 1;
/// }
/// # }
/// ```
pub struct CommitSubscription {
    inner: Rc<Inner>,
    /// Its slot in the watch.
    index: usize,
}

impl CommitSubscription {
    /// The offset the watch holds; `None` when nothing is committed yet.
    #[must_use]
    pub fn get(&self) -> Option<u64> {
        self.inner.offset.get()
    }

    /// Waits until the watch is at `offset` or past it.
    ///
    /// It looks at the offset first, so it resolves at once when the watch
    /// is already there, however long ago it got there. While the watch is
    /// `None` nothing is reached, so it waits, for offset 0 too.
    ///
    /// The future is cancellation-safe: dropping it, in a `select!` say,
    /// stops the wait. It allocates nothing: it waits in the slot the
    /// subscription got from [`CommitWatch::subscribe`]. The subscription
    /// holds the watch, so if every [`CommitWatch`] clone is dropped,
    /// nobody can set it any more and the wait stays pending.
    pub fn wait(&mut self, offset: u64) -> impl Future<Output = ()> + use<'_> {
        Wait {
            subscription: self,
            target: offset,
            waiting: false,
        }
    }
}

impl Drop for CommitSubscription {
    fn drop(&mut self) {
        let mut slots = self.inner.slots.borrow_mut();
        slots.slots[self.index] = Slot::default();
        slots.free.push(self.index);
    }
}

impl fmt::Debug for CommitSubscription {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("CommitSubscription")
            .field(&self.inner.offset.get())
            .finish()
    }
}

/// The future of [`CommitSubscription::wait`].
struct Wait<'a> {
    subscription: &'a mut CommitSubscription,
    target: u64,
    /// Its slot waits for `target`.
    waiting: bool,
}

impl Future for Wait<'_> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let wait = self.get_mut();
        let inner = &wait.subscription.inner;
        if inner.reached(wait.target) {
            if wait.waiting {
                inner.stop_waiting(wait.subscription.index);
                wait.waiting = false;
            }
            return Poll::Ready(());
        }
        inner.wait_in(wait.subscription.index, wait.target, cx.waker());
        wait.waiting = true;
        Poll::Pending
    }
}

impl Drop for Wait<'_> {
    fn drop(&mut self) {
        if self.waiting {
            self.subscription
                .inner
                .stop_waiting(self.subscription.index);
        }
    }
}

impl fmt::Debug for CommitWatch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("CommitWatch")
            .field(&self.inner.offset.get())
            .finish()
    }
}

/// A watch a log holds; dropping it lets go of the watch.
#[derive(Debug)]
pub(crate) struct HeldWatch(CommitWatch);

impl HeldWatch {
    pub(crate) fn watch(&self) -> &CommitWatch {
        &self.0
    }
}

impl Drop for HeldWatch {
    fn drop(&mut self) {
        // The trimmer's wait goes with its task, not with the hold.
        self.0.inner.held.set(false);
    }
}

/// The watches an open log holds.
#[derive(Debug, Default)]
pub(crate) struct Watches {
    /// The applied offset: the trim limit.
    pub(crate) applied: Option<HeldWatch>,
    /// The quorum commit offset: the barrier.
    pub(crate) quorum: Option<HeldWatch>,
}

impl Watches {
    /// Takes the watches `options` names for a log.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidOption`] when another open log holds one, or both are
    /// the same watch.
    pub(crate) fn hold(options: &mut Options) -> Result<Watches, Error> {
        fn take(
            watch: Option<CommitWatch>,
            name: &'static str,
        ) -> Result<Option<HeldWatch>, Error> {
            let Some(watch) = watch else {
                return Ok(None);
            };
            match watch.hold() {
                Some(held) => Ok(Some(held)),
                None => Err(Error::InvalidOption {
                    name,
                    reason: "the watch belongs to another open log, or is this log's other watch"
                        .to_owned(),
                }),
            }
        }
        let applied = take(options.commit_watch.take(), "commit_watch")?;
        let quorum = take(options.quorum_commit_watch.take(), "quorum_commit_watch")?;
        Ok(Watches { applied, quorum })
    }

    /// What recovery may discard: the barrier at the quorum commit offset
    /// as it is now, or none without a quorum watch.
    pub(crate) fn barrier(&self) -> Barrier {
        self.quorum
            .as_ref()
            .map_or(Barrier::default(), |held| Barrier::at(held.watch().get()))
    }

    /// The quorum commit offset, `None` without a quorum watch or before
    /// anything is committed.
    pub(crate) fn quorum(&self) -> Option<u64> {
        self.quorum.as_ref().and_then(|held| held.watch().get())
    }

    /// How far a trim may go: below this offset. `None` without an applied
    /// watch, when trims aren't limited.
    pub(crate) fn trim_limit(&self) -> Option<u64> {
        let held = self.applied.as_ref()?;
        Some(
            held.watch()
                .get()
                .map_or(0, |applied| applied.saturating_add(1)),
        )
    }
}

#[cfg(test)]
#[path = "../tests/log/watch.rs"]
mod tests;
