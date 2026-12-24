use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::fmt;
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;

use crate::log::Recovery;
use crate::state::Signal;

/// What the application does when things happen to its log: given to
/// [`LogBuilder::hooks`](crate::LogBuilder::hooks). Every method is async
/// and does nothing by default.
///
/// [`before_trim`](Hooks::before_trim) runs beside the writer, in the
/// log's trimmer. The others run in order, one at a time, from one queue
/// on the log's thread, never on the writer's path: appends go on while a
/// hook runs. [`Log::close`](crate::Log::close) and
/// [`Log::delete`](crate::Log::delete) run what is queued, then drop the
/// hooks before they return.
///
/// Hooks live on the log's thread, so they and their futures needn't be
/// `Send`:
///
/// ```no_run
/// use std::rc::Rc;
///
/// struct Db;
///
/// impl Db {
///     async fn flush(&self) -> std::io::Result<()> {
///         Ok(())
///     }
/// }
///
/// struct Flush(Rc<Db>);
///
/// impl fanwal::Hooks for Flush {
///     async fn before_trim(&self, _offset: u64) -> std::io::Result<()> {
///         // Entries up to `_offset` are about to leave the log.
///         self.0.flush().await
///     }
/// }
///
/// # async fn example() -> Result<(), fanwal::Error> {
/// let applied = fanwal::CommitWatch::new(None);
/// let log = fanwal::Log::builder("/data/wal")
///     .commit_watch(&applied)
///     .hooks(Flush(Rc::new(Db)))
///     .open()
///     .await?;
/// # Ok(())
/// # }
/// ```
// `async fn` in a public trait can't promise a `Send` future, which is what
// the lint warns about; a log is `!Send` and runs these futures on its own
// thread, so no `Send` bound is wanted.
#[allow(async_fn_in_trait)]
pub trait Hooks {
    /// Runs before an automatic trim removes the sealed segments whose
    /// entries are all at or below `offset` (the applied offset at most):
    /// make durable what applying them did, for example by flushing a
    /// database. The segments go once it resolves.
    ///
    /// An error skips this trim: it is counted in `fanwal.trim.errors`,
    /// and the trimmer waits for the next seal or move of the applied
    /// offset before it tries again.
    ///
    /// # Errors
    ///
    /// Whatever should stop this trim.
    async fn before_trim(&self, offset: u64) -> io::Result<()> {
        let _ = offset;
        Ok(())
    }

    /// An automatic trim is done: the log now starts at `first_offset`.
    async fn after_trim(&self, first_offset: u64) {
        let _ = first_offset;
    }

    /// A segment was sealed: the log writes the next one.
    async fn on_seal(&self, segment: SealedSegment) {
        let _ = segment;
    }

    /// The log was opened: what recovery found and did. The first hook
    /// called.
    async fn on_recover(&self, recovery: Recovery) {
        let _ = recovery;
    }

    /// The disk had no room for the next segment: the appends waiting for
    /// it failed with [`Error::DiskFull`](crate::Error::DiskFull), and the
    /// log goes on. Free some space (trim, say).
    async fn on_disk_full(&self) {}

    /// A write or sync of the log's files failed, with `error` as the
    /// cause, and the log recovers: the appends it dropped failed with
    /// [`Error::WriteFailed`](crate::Error::WriteFailed). Called for each
    /// failed write, and for each failed try to recover; the log takes
    /// appends again once one succeeds, counted in
    /// `fanwal.write.recoveries`. A failure the log can't recover from
    /// calls [`on_failed`](Hooks::on_failed) instead.
    async fn on_write_error(&self, error: Arc<io::Error>) {
        let _ = error;
    }

    /// The log stopped for good (a writer panic, a broken invariant, or
    /// corruption found while writing): every later call fails with
    /// [`Error::Failed`](crate::Error::Failed) and this cause. Called once.
    async fn on_failed(&self, error: Arc<io::Error>) {
        let _ = error;
    }
}

/// A segment that was sealed: [`Hooks::on_seal`].
#[non_exhaustive]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SealedSegment {
    /// The offset of its first entry.
    pub first_offset: u64,
    /// The offset of its last entry.
    pub last_offset: u64,
    /// The bytes written to it.
    pub bytes: u64,
}

/// A future [`DynHooks`] returns.
type Boxed<'a, T> = Pin<Box<dyn Future<Output = T> + 'a>>;

/// [`Hooks`] with its futures boxed, so the log can hold any one.
trait DynHooks {
    fn before_trim(&self, offset: u64) -> Boxed<'_, io::Result<()>>;
    fn after_trim(&self, first_offset: u64) -> Boxed<'_, ()>;
    fn on_seal(&self, segment: SealedSegment) -> Boxed<'_, ()>;
    fn on_recover(&self, recovery: Recovery) -> Boxed<'_, ()>;
    fn on_disk_full(&self) -> Boxed<'_, ()>;
    fn on_write_error(&self, error: Arc<io::Error>) -> Boxed<'_, ()>;
    fn on_failed(&self, error: Arc<io::Error>) -> Boxed<'_, ()>;
}

impl<H: Hooks> DynHooks for H {
    fn before_trim(&self, offset: u64) -> Boxed<'_, io::Result<()>> {
        Box::pin(Hooks::before_trim(self, offset))
    }

    fn after_trim(&self, first_offset: u64) -> Boxed<'_, ()> {
        Box::pin(Hooks::after_trim(self, first_offset))
    }

    fn on_seal(&self, segment: SealedSegment) -> Boxed<'_, ()> {
        Box::pin(Hooks::on_seal(self, segment))
    }

    fn on_recover(&self, recovery: Recovery) -> Boxed<'_, ()> {
        Box::pin(Hooks::on_recover(self, recovery))
    }

    fn on_disk_full(&self) -> Boxed<'_, ()> {
        Box::pin(Hooks::on_disk_full(self))
    }

    fn on_write_error(&self, error: Arc<io::Error>) -> Boxed<'_, ()> {
        Box::pin(Hooks::on_write_error(self, error))
    }

    fn on_failed(&self, error: Arc<io::Error>) -> Boxed<'_, ()> {
        Box::pin(Hooks::on_failed(self, error))
    }
}

/// The application's hooks as a builder holds them.
#[derive(Clone)]
pub(crate) struct HooksSource(Rc<dyn DynHooks>);

impl HooksSource {
    pub(crate) fn new(hooks: impl Hooks + 'static) -> HooksSource {
        HooksSource(Rc::new(hooks))
    }
}

impl fmt::Debug for HooksSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Hooks")
    }
}

/// Something that happened, for a hook on the queue.
#[derive(Debug)]
pub(crate) enum HookEvent {
    AfterTrim(u64),
    Seal(SealedSegment),
    Recover(Recovery),
    DiskFull,
    WriteError(Arc<io::Error>),
    Failed(Arc<io::Error>),
}

/// A log's hooks and their queue: the events the hook task runs in order.
/// The log lets go of the hooks when it closes.
pub(crate) struct HookQueue {
    hooks: RefCell<Option<Rc<dyn DynHooks>>>,
    events: RefCell<VecDeque<HookEvent>>,
    /// Wakes the hook task: an event was queued, or the log closes.
    wake: Signal,
    /// The log closes: the hook task runs what is queued and stops.
    closing: Cell<bool>,
}

impl HookQueue {
    pub(crate) fn new(hooks: Option<HooksSource>) -> HookQueue {
        HookQueue {
            hooks: RefCell::new(hooks.map(|source| source.0)),
            events: RefCell::new(VecDeque::new()),
            wake: Signal::new(),
            closing: Cell::new(false),
        }
    }

    /// Whether the log has hooks.
    pub(crate) fn has_hooks(&self) -> bool {
        self.hooks.borrow().is_some()
    }

    /// Queues `event` for the hook task; nothing without hooks.
    pub(crate) fn push(&self, event: HookEvent) {
        if !self.has_hooks() {
            return;
        }
        self.events.borrow_mut().push_back(event);
        self.wake.notify();
    }

    /// Runs the application's `before_trim`; `Ok` without hooks.
    pub(crate) async fn before_trim(&self, offset: u64) -> io::Result<()> {
        let hooks = self.hooks.borrow().clone();
        match hooks {
            Some(hooks) => hooks.before_trim(offset).await,
            None => Ok(()),
        }
    }

    /// Tells the hook task to run what is queued and stop.
    pub(crate) fn close(&self) {
        self.closing.set(true);
        self.wake.notify();
    }

    /// Lets go of the hooks.
    pub(crate) fn drop_hooks(&self) {
        let hooks = self.hooks.borrow_mut().take();
        drop(hooks);
        self.events.borrow_mut().clear();
    }

    /// The hook task: runs each queued event's hook, in order, until the
    /// log closes and the queue is empty.
    pub(crate) async fn run(queue: Rc<HookQueue>) {
        loop {
            let seen = queue.wake.generation();
            let event = queue.events.borrow_mut().pop_front();
            let Some(event) = event else {
                if queue.closing.get() {
                    return;
                }
                queue.wake.changed(seen).await;
                continue;
            };
            let Some(hooks) = queue.hooks.borrow().clone() else {
                return;
            };
            match event {
                HookEvent::AfterTrim(first) => hooks.after_trim(first).await,
                HookEvent::Seal(segment) => hooks.on_seal(segment).await,
                HookEvent::Recover(recovery) => hooks.on_recover(recovery).await,
                HookEvent::DiskFull => hooks.on_disk_full().await,
                HookEvent::WriteError(error) => hooks.on_write_error(error).await,
                HookEvent::Failed(error) => hooks.on_failed(error).await,
            }
        }
    }
}

#[cfg(test)]
#[path = "../tests/log/hooks.rs"]
mod tests;
