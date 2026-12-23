use std::cell::RefCell;
use std::fmt;
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::rc::Rc;

/// How far the application has committed the log, and what it does before
/// committed entries leave it. Given to [`LogBuilder::commit`].
///
/// With a `Commit`, the log trims itself: each time the segment being
/// written fills and a new one starts, the log asks
/// [`commit_offset`](Commit::commit_offset) and deletes every sealed segment
/// whose entries are all at or below it, once
/// [`before_trim`](Commit::before_trim) succeeds. Both run in a short task
/// of their own, never on the writer, so appends go on meanwhile; at most
/// one such trim is in flight. Without a `Commit`, the log trims only when
/// [`Log::trim`] is called, which works with one too.
///
/// Trimming is by whole segments, and the commit offset is asked only when
/// a segment is sealed: a segment not yet committed then waits for the next
/// one to be sealed, so the log may hold about one segment more than the
/// commit offset needs.
///
/// The commit offset also decides, when a V1 log is opened, whether a
/// damaged record at the end of the segment being written may be discarded
/// (see [`LogBuilder::commit`]).
///
/// A `Commit` that needs the log holds a [`WeakLog`](crate::WeakLog)
/// ([`Log::downgrade`](crate::Log::downgrade)), not a `Log`: the log holds
/// its `Commit`, so a `Log` in it would keep the log alive. While `open`
/// recovers a V1 log no `Log` exists yet, so
/// [`commit_offset`](Commit::commit_offset) can't use one then.
///
/// Closing ends the automatic trims: [`Log::close`] and [`Log::delete`]
/// wait for one in flight (its `commit_offset` or `before_trim` call),
/// start none after, and drop the log's `Commit` before they return, even
/// while other `Log` handles live.
///
/// A `Commit` lives on the log's thread, so it and its futures needn't be
/// `Send`:
///
/// ```no_run
/// use std::cell::Cell;
/// use std::rc::Rc;
///
/// struct Db {
///     applied: Cell<Option<u64>>,
/// }
///
/// impl Db {
///     async fn flush(&self) -> std::io::Result<()> {
///         // Makes what the applied entries did durable.
///         Ok(())
///     }
/// }
///
/// struct Applied(Rc<Db>);
///
/// impl fanwal::Commit for Applied {
///     async fn commit_offset(&self) -> Option<u64> {
///         self.0.applied.get()
///     }
///
///     async fn before_trim(&self, _offset: u64) -> std::io::Result<()> {
///         // Entries up to `_offset` are about to leave the log.
///         self.0.flush().await
///     }
/// }
///
/// # async fn example() -> Result<(), fanwal::Error> {
/// let db = Rc::new(Db { applied: Cell::new(None) });
/// let log = fanwal::Log::builder("/data/wal")
///     .commit(Applied(db.clone()))
///     .open()
///     .await?;
/// # Ok(())
/// # }
/// ```
///
/// The hook's error is an [`io::Error`](std::io::Error): what usually stops
/// it is the application's own I/O (a flush), any other error converts with
/// `io::Error::other`, and the log only counts it, so a richer type would
/// buy nothing.
///
/// [`LogBuilder::commit`]: crate::LogBuilder::commit
/// [`Log::trim`]: crate::Log::trim
/// [`Log::close`]: crate::Log::close
/// [`Log::delete`]: crate::Log::delete
// `async fn` in a public trait can't promise a `Send` future, which is what
// the lint warns about; a log is `!Send` and runs these futures on its own
// thread, so no `Send` bound is wanted.
#[allow(async_fn_in_trait)]
pub trait Commit {
    /// The highest committed offset, `None` when nothing is committed.
    async fn commit_offset(&self) -> Option<u64>;

    /// Runs before an automatic trim deletes segments: the entries up to
    /// `offset` (at most the commit offset) are about to leave the log, so
    /// make durable what applying them did, for example by flushing a
    /// database. The segments are deleted once it resolves. Does nothing by
    /// default.
    ///
    /// An error skips this trim: the log goes on, the error is counted in
    /// `fanwal.trim.errors`, and the next sealed segment tries again. The
    /// trim is also skipped if the log is truncated, reset or closed
    /// meanwhile. [`Log::close`](crate::Log::close) and
    /// [`Log::delete`](crate::Log::delete) wait for a call in flight to
    /// return; if the log is dropped instead, the future is dropped with it.
    ///
    /// # Errors
    ///
    /// Whatever should stop this trim.
    async fn before_trim(&self, offset: u64) -> io::Result<()> {
        let _ = offset;
        Ok(())
    }
}

impl<C: Commit> Commit for Rc<C> {
    async fn commit_offset(&self) -> Option<u64> {
        (**self).commit_offset().await
    }

    async fn before_trim(&self, offset: u64) -> io::Result<()> {
        (**self).before_trim(offset).await
    }
}

/// A future [`DynCommit`] returns.
type Boxed<'a, T> = Pin<Box<dyn Future<Output = T> + 'a>>;

/// [`Commit`] with its futures boxed, so the log can hold any one.
trait DynCommit {
    fn commit_offset(&self) -> Boxed<'_, Option<u64>>;
    fn before_trim(&self, offset: u64) -> Boxed<'_, io::Result<()>>;
}

impl<C: Commit> DynCommit for C {
    fn commit_offset(&self) -> Boxed<'_, Option<u64>> {
        Box::pin(Commit::commit_offset(self))
    }

    fn before_trim(&self, offset: u64) -> Boxed<'_, io::Result<()>> {
        Box::pin(Commit::before_trim(self, offset))
    }
}

/// The application's [`Commit`], as the log holds it.
/// The log's [`Commit`], shared by its clones until the log closes and
/// lets go of it.
#[derive(Clone)]
pub(crate) struct CommitSource(Rc<RefCell<Option<Rc<dyn DynCommit>>>>);

impl CommitSource {
    pub(crate) fn new(commit: impl Commit + 'static) -> CommitSource {
        CommitSource(Rc::new(RefCell::new(Some(Rc::new(commit)))))
    }

    /// The commit offset; `None` when nothing is committed, or once the
    /// log let go of its `Commit`.
    pub(crate) async fn offset(&self) -> Option<u64> {
        let commit = self.commit()?;
        commit.commit_offset().await
    }

    /// Runs the application's hook before entries up to `offset` are
    /// trimmed. Fails once the log let go of its `Commit`.
    pub(crate) async fn before_trim(&self, offset: u64) -> io::Result<()> {
        let Some(commit) = self.commit() else {
            return Err(io::Error::other("the log is closed"));
        };
        commit.before_trim(offset).await
    }

    /// Drops the log's `Commit`: a closed log asks it nothing more.
    pub(crate) fn release(&self) {
        let commit = self.0.borrow_mut().take();
        drop(commit);
    }

    pub(crate) fn is_released(&self) -> bool {
        self.0.borrow().is_none()
    }

    fn commit(&self) -> Option<Rc<dyn DynCommit>> {
        self.0.borrow().clone()
    }
}

impl fmt::Debug for CommitSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Commit")
    }
}

#[cfg(test)]
#[path = "../tests/log/commit.rs"]
mod tests;
