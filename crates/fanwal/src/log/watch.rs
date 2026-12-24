use std::cell::{Cell, RefCell};
use std::fmt;
use std::future::poll_fn;
use std::rc::Rc;
use std::task::{Poll, Waker};

use crate::error::Error;
use crate::log::Options;
use crate::log::recover::Barrier;

/// A commit offset the application sets and a log reads: how far the
/// application has applied the log ([`LogBuilder::commit_watch`]), or how
/// far a quorum has committed it ([`LogBuilder::quorum_commit_watch`]).
///
/// A watch lives on the log's thread (`!Send`); clones share one offset.
/// It only moves forward: [`set`](CommitWatch::set) ignores an offset at or
/// below the one it holds. Setting it costs a comparison, plus a wake-up
/// only when the log waits for the offset to reach a point it now reaches.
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
/// let offset = log.append(b"entry").await?.offset;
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
    /// The offset the one waiter waits for the watch to reach.
    target: Cell<Option<u64>>,
    waker: RefCell<Option<Waker>>,
    /// An open log holds the watch.
    held: Cell<bool>,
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
    /// is ignored.
    pub fn set(&self, offset: u64) {
        let inner = &self.inner;
        if inner.offset.get().is_some_and(|old| offset <= old) {
            return;
        }
        inner.offset.set(Some(offset));
        if inner.target.get().is_some_and(|target| offset >= target) {
            inner.target.set(None);
            let waker = inner.waker.borrow_mut().take();
            if let Some(waker) = waker {
                waker.wake();
            }
        }
    }

    /// The offset the watch holds; `None` when nothing is committed yet.
    #[must_use]
    pub fn get(&self) -> Option<u64> {
        self.inner.offset.get()
    }

    /// Takes the watch for a log: `None` when an open log holds it already.
    pub(crate) fn hold(&self) -> Option<HeldWatch> {
        if self.inner.held.replace(true) {
            return None;
        }
        Some(HeldWatch(self.clone()))
    }

    /// Waits until the watch is at `target` or past it. One waiter at a
    /// time: a later call replaces an earlier one's waker.
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "the trimmer waits on it in a later change")
    )]
    pub(crate) async fn reached(&self, target: u64) {
        poll_fn(|cx| {
            let inner = &self.inner;
            if inner.offset.get().is_some_and(|offset| offset >= target) {
                inner.target.set(None);
                return Poll::Ready(());
            }
            inner.target.set(Some(target));
            let mut waker = inner.waker.borrow_mut();
            if !waker
                .as_ref()
                .is_some_and(|known| known.will_wake(cx.waker()))
            {
                *waker = Some(cx.waker().clone());
            }
            Poll::Pending
        })
        .await;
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
        let inner = &self.0.inner;
        inner.held.set(false);
        inner.target.set(None);
        inner.waker.borrow_mut().take();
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
