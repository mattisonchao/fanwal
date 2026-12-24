use std::fmt;
use std::future::{Future, poll_fn};
use std::path::PathBuf;
use std::rc::Rc;
use std::task::Poll;

use fanwal_cache::CursorSlot;
use fanwal_codec::BatchBuilder;

use crate::error::Error;
use crate::log::Append;
use crate::log::{Format, LogBuilder, LogStatus, WeakLog};
use crate::read::Cursor;
use crate::state::Reply;
use crate::state::{Checksums, Command, Shared, Status};

/// A log on one compio thread. Cheap to clone (a handle); `!Send`.
///
/// One writer coroutine owns the files: appends are batched and written by
/// it, and `truncate`, `trim` and `close` are run by it in order.
#[derive(Clone)]
pub struct Log {
    shared: Rc<Shared>,
}

impl Log {
    pub(crate) fn new(shared: Rc<Shared>) -> Log {
        Log { shared }
    }

    /// The state every handle shares, for unit tests to look into.
    #[cfg(test)]
    pub(crate) fn shared(&self) -> &Rc<Shared> {
        &self.shared
    }

    /// Starts building the log in `dir`; [`LogBuilder::open`] opens or
    /// creates it.
    pub fn builder(dir: impl Into<PathBuf>) -> LogBuilder {
        LogBuilder::new(dir.into())
    }

    /// Copies `entry` into the open batch at once and returns a future that
    /// resolves, when the batch is durable, to the entry's
    /// [`EntryMeta`](crate::EntryMeta): its offset and, in V1, its record's CRCs.
    /// The future borrows nothing, and dropping it doesn't cancel the write.
    /// Entries get offsets in the order `append` is called.
    ///
    /// The future fails with [`Error::Io`] of kind
    /// [`InvalidInput`](std::io::ErrorKind::InvalidInput) for an empty entry
    /// (nothing written: a V1 record of size 0 reads as the end of a segment),
    /// [`Error::EntryTooLarge`] (nothing written),
    /// [`Error::OutOfRange`] when a truncate or reset called before it drops
    /// it, [`Error::DiskFull`] when the disk had no room for the next segment
    /// (nothing written; the log goes on), [`Error::Failed`] once the log
    /// stopped, or [`Error::Closed`].
    pub fn append(&self, entry: &[u8]) -> Append {
        if entry.is_empty() {
            return self.failed(Error::Io(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "an empty entry",
            )));
        }
        let max = self.shared.options.max_entry_size;
        if entry.len() > max {
            return self.failed(Error::EntryTooLarge {
                size: entry.len(),
                max,
            });
        }
        let started = self.shared.metrics.append_duration.start();
        let mut state = self.shared.state.borrow_mut();
        match state.status {
            Status::Open => {}
            Status::Failed => {
                let error = state.failed();
                drop(state);
                return self.failed(error);
            }
            Status::Closed => return self.failed(Error::Closed),
        }
        if state.rewinds > 0 {
            // A truncate or reset called before this append drops it.
            let head = state.head;
            drop(state);
            return self.failed(Error::OutOfRange { head });
        }
        let offset = state.next_offset;
        state.next_offset += 1;
        state
            .open_batch
            .get_or_insert_with(|| BatchBuilder::new(offset))
            .push(entry);
        let checksums = (self.shared.options.format == Format::V1).then(|| {
            state
                .open_checksums
                .get_or_insert_with(|| Rc::new(Checksums::new(offset)))
                .clone()
        });
        let generation = state.generation;
        drop(state);
        self.shared.work.notify();
        Append::waiting(self.shared.clone(), offset, generation, checksums, started)
    }

    /// An append that failed with `error` before it was taken, counted.
    fn failed(&self, error: Error) -> Append {
        self.shared.metrics.append_failed(&error);
        Append::failed(error)
    }

    /// Opens a cursor at `from`. At the head it waits for appends.
    ///
    /// # Errors
    ///
    /// [`Error::Trimmed`] below the first offset, [`Error::OutOfRange`] past
    /// the head, [`Error::Closed`] on a closed log.
    pub fn cursor(&self, from: u64) -> Result<Cursor, Error> {
        let state = self.shared.state.borrow();
        if state.status == Status::Closed {
            return Err(Error::Closed);
        }
        if from < state.first_offset {
            return Err(Error::Trimmed {
                first: state.first_offset,
            });
        }
        if from > state.head {
            return Err(Error::OutOfRange { head: state.head });
        }
        let generation = state.generation;
        drop(state);
        let slot = Rc::new(CursorSlot::new(crate::state::now()));
        self.shared.cache.borrow_mut().register(&slot);
        self.shared.metrics.cursor_opened();
        Ok(Cursor::new(self.shared.clone(), from, slot, generation))
    }

    /// Makes `head` the next offset: drops the entries at and after it.
    /// At or below the first offset it empties the log, which continues at
    /// `head` (for example after a snapshot is installed). Appends made
    /// before the call are written first; cursors past the new head get
    /// [`Error::OutOfRange`]. Appends made after the call fail with
    /// [`Error::OutOfRange`] until the truncate is done: it would drop them.
    ///
    /// # Errors
    ///
    /// [`Error::OutOfRange`] when `head` is past the head; [`Error::Failed`]
    /// when the log stopped, or when the file system fails, which stops it;
    /// [`Error::Closed`].
    pub async fn truncate(&self, head: u64) -> Result<(), Error> {
        self.command(|reply| Command::Truncate {
            head,
            reset: None,
            reply,
        })
        .await
    }

    /// Empties the log, which continues at `head`, before or after its
    /// current head (for example once a snapshot is installed). In a V1
    /// segment the CRC chain starts from `checksum`: the first entry's record
    /// stores it as its previous CRC; V2 ignores it. Appends made before the
    /// call are written first; cursors get [`Error::Trimmed`] or
    /// [`Error::OutOfRange`]. Appends made after the call fail with
    /// [`Error::OutOfRange`] until the reset is done.
    ///
    /// # Errors
    ///
    /// [`Error::Failed`] when the log stopped, or when the file system
    /// fails, which stops it; [`Error::Closed`].
    pub async fn reset(&self, head: u64, checksum: u32) -> Result<(), Error> {
        self.command(|reply| Command::Truncate {
            head,
            reset: Some(checksum),
            reply,
        })
        .await
    }

    /// Deletes whole segments below `before`; the segment being written is
    /// never deleted. Cursors below the new first offset get
    /// [`Error::Trimmed`] on their next read.
    ///
    /// The log trims only when asked, unless it was given a
    /// [`Commit`](crate::Commit) ([`LogBuilder::commit`]): then it also
    /// trims itself up to the commit offset each time a segment is sealed.
    /// Calling `trim` works either way.
    ///
    /// # Errors
    ///
    /// [`Error::Failed`], [`Error::Closed`], or [`Error::Io`]; a segment
    /// whose file can't be removed stays in the log, with the ones after it.
    pub async fn trim(&self, before: u64) -> Result<(), Error> {
        self.command(|reply| Command::Trim(before, reply)).await
    }

    /// The first offset still on disk.
    #[must_use]
    pub fn first_offset(&self) -> u64 {
        self.shared.state.borrow().first_offset
    }

    /// The offset the next durable entry will get; cursors read
    /// `[first_offset, head)`.
    #[must_use]
    pub fn head(&self) -> u64 {
        self.shared.state.borrow().head
    }

    /// The offset the next [`append`](Log::append) will get: the head plus
    /// the entries appended and not yet durable.
    #[must_use]
    pub fn next_offset(&self) -> u64 {
        self.shared.state.borrow().next_offset
    }

    /// Whether the log takes appends: open, stopped by a failed write
    /// ([`LogStatus::Failed`]), or closed.
    #[must_use]
    pub fn status(&self) -> LogStatus {
        self.shared.state.borrow().status.into()
    }

    /// A future that resolves once the entry at `offset` is durable: once
    /// [`head`](Log::head) is past it. Like [`Append`], it borrows nothing,
    /// and it waits for appends made by any handle. An offset already below
    /// the head resolves at once, even when it was trimmed since: it was
    /// durable. An offset not appended yet waits until it is appended and
    /// durable.
    ///
    /// The future fails with [`Error::Failed`] or [`Error::Closed`] when the
    /// log fails or closes before `offset` is durable. A
    /// [`truncate`](Log::truncate) or [`reset`](Log::reset) done after the
    /// call drops what isn't durable yet, so `offset` then never becomes
    /// durable: the future fails with [`Error::Trimmed`] when a reset moved
    /// the log past `offset`, else with [`Error::OutOfRange`]. An `offset`
    /// that was durable before the truncate or reset resolves `Ok`, even
    /// though the entry is gone.
    pub fn wait_durable(&self, offset: u64) -> impl Future<Output = Result<(), Error>> + use<> {
        let shared = self.shared.clone();
        let generation = shared.state.borrow().generation;
        poll_fn(move |cx| {
            let state = shared.state.borrow();
            let durable = if generation == state.generation {
                offset < state.head
            } else {
                usize::try_from(generation)
                    .ok()
                    .and_then(|generation| state.ended_heads.get(generation))
                    .is_some_and(|head| offset < *head)
            };
            Poll::Ready(if durable {
                Ok(())
            } else if generation != state.generation {
                if offset < state.first_offset {
                    Err(Error::Trimmed {
                        first: state.first_offset,
                    })
                } else {
                    Err(state.dropped(generation))
                }
            } else {
                match state.status {
                    Status::Failed => Err(state.failed()),
                    Status::Closed => Err(Error::Closed),
                    Status::Open => {
                        shared.head.register(cx.waker());
                        return Poll::Pending;
                    }
                }
            })
        })
    }

    /// A handle that doesn't keep the log alive, for a
    /// [`Commit`](crate::Commit) or anything else the log holds: see
    /// [`WeakLog`].
    #[must_use]
    pub fn downgrade(&self) -> WeakLog {
        WeakLog::new(Rc::downgrade(&self.shared))
    }

    /// Writes the open batch, waits for it, and closes the log for every
    /// handle. Waiting cursors get `None`.
    ///
    /// With a [`Commit`](crate::Commit), an automatic trim in flight ends
    /// first: `close` waits for its `commit_offset` or `before_trim` call
    /// to return and skips the trim. No automatic trim starts once `close`
    /// is called, even if writing the open batch fills a segment, and the
    /// log drops its `Commit` before `close` returns, even while other
    /// handles live.
    ///
    /// # Errors
    ///
    /// When the last write fails, which stops the log; [`Error::Failed`]
    /// when its writer task panicked: the log stays failed.
    pub async fn close(self) -> Result<(), Error> {
        self.command(|reply| Command::Close {
            delete: false,
            reply,
        })
        .await
    }

    /// Closes the log, as [`close`](Log::close) does (waiting for an
    /// automatic trim in flight and dropping the `Commit`), then removes its
    /// directory: once it returns, no automatic trim runs or touches it.
    ///
    /// The directory is first renamed to `<dir>.deleting-<n>` and the
    /// parent synced, so a crash leaves either the whole log or none of it;
    /// the files are then removed without blocking the thread. Appends not
    /// yet written are written first, but their failure doesn't stop the
    /// delete.
    ///
    /// When it fails, calling `delete` again on another handle, or
    /// [`remove`](crate::remove), finishes it. Opening the log again does
    /// too once the rename is done (and starts an empty log); before it, the
    /// log is still whole. On a log another handle closed without deleting
    /// it, `delete` fails with [`Error::Closed`].
    ///
    /// # Errors
    ///
    /// When the directory can't be renamed, synced or removed;
    /// [`Error::Failed`] when the log's writer task panicked: nothing is
    /// removed (use [`remove`](crate::remove)).
    pub async fn delete(self) -> Result<(), Error> {
        let dir = self.shared.dir.clone();
        let result = self
            .command(|reply| Command::Close {
                delete: true,
                reply,
            })
            .await;
        match result {
            Err(Error::Closed) if self.shared.state.borrow().deleting => {
                crate::log::remove(&dir).await
            }
            result => result,
        }
    }

    /// Makes the log's writer task panic, for tests of what a panic in it
    /// does. Only under `--cfg compio_sim` (and in unit tests).
    #[cfg(any(test, compio_sim))]
    #[doc(hidden)]
    pub fn inject_writer_panic(&self) {
        let _ = self.send(Command::Panic);
    }

    async fn command(
        &self,
        make: impl FnOnce(Rc<Reply<Result<(), Error>>>) -> Command,
    ) -> Result<(), Error> {
        let reply = Rc::new(Reply::new());
        self.send(make(reply.clone()))?;
        reply.wait().await
    }

    /// Queues `command` for the writer, unless the log is closed.
    fn send(&self, command: Command) -> Result<(), Error> {
        {
            let mut state = self.shared.state.borrow_mut();
            if state.status == Status::Closed {
                return Err(Error::Closed);
            }
            if state.writer_stopped {
                // No one would run the command: the writer panicked.
                return Err(state.failed());
            }
            let closing = matches!(command, Command::Close { .. });
            if matches!(command, Command::Truncate { .. }) {
                state.rewinds += 1;
            }
            state.commands.push_back(command);
            drop(state);
            if closing && let Some(commit) = &self.shared.options.commit {
                // Closing starts no automatic trim from here on, and one in
                // flight calls no further hook; the writer waits for it.
                commit.release();
            }
        }
        self.shared.work.notify();
        Ok(())
    }
}

impl fmt::Debug for Log {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self.shared.state.borrow();
        f.debug_struct("Log")
            .field("dir", &self.shared.dir)
            .field("direct", &self.shared.direct)
            .field("first_offset", &state.first_offset)
            .field("head", &state.head)
            .finish()
    }
}

#[cfg(test)]
#[path = "../tests/log/handle.rs"]
mod tests;
