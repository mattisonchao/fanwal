use std::fmt;
use std::path::PathBuf;
use std::rc::Rc;

use fanwal_cache::CursorSlot;
use fanwal_codec::BatchBuilder;

use crate::error::Error;
use crate::log::Append;
use crate::log::{Format, LogBuilder};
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

    /// Appends `entry` at `offset`, which must be the log's
    /// [next offset](Log::next_offset): copies it into the open batch at
    /// once and returns a future that resolves, when the batch is durable,
    /// to the entry's [`EntryMeta`](crate::EntryMeta): its offset (always
    /// `offset`) and, in V1, its record's CRCs. The future borrows nothing,
    /// and dropping it doesn't cancel the write.
    ///
    /// The offset is checked at the call. When it isn't the next offset,
    /// the future resolves at once to [`Error::OutOfOrder`]: nothing is
    /// written, no offset is taken, and no other append, made before or
    /// after, is affected. `log.append(log.next_offset(), entry)` with no
    /// `.await` in between is never refused for its order. After a failed
    /// write, a full disk or a truncate, the next offset goes back to the
    /// head, so appends that still carry the offsets given before are
    /// refused rather than written at offsets that aren't theirs.
    ///
    /// The future fails with [`Error::OutOfOrder`] (nothing written),
    /// [`Error::Io`] of kind
    /// [`InvalidInput`](std::io::ErrorKind::InvalidInput) for an empty entry
    /// (nothing written: a V1 record of size 0 reads as the end of a segment),
    /// [`Error::EntryTooLarge`] (nothing written),
    /// [`Error::OutOfRange`] when a truncate called before it drops it,
    /// [`Error::DiskFull`] when the disk had no room for the next segment
    /// (nothing written; the log goes on), [`Error::WriteFailed`] when a
    /// write or sync failed (never read; the log recovers, retry),
    /// [`Error::Failed`] once the log stopped for good, or
    /// [`Error::Closed`].
    pub fn append(&self, offset: u64, entry: &[u8]) -> Append {
        if entry.is_empty() {
            return self.failed(Error::Io(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "an empty entry",
            )));
        }
        let max = self.shared.max_entry;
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
            // A truncate called before this append drops it.
            let head = state.head;
            drop(state);
            return self.failed(Error::OutOfRange { head });
        }
        let expected = state.next_offset;
        if offset != expected {
            drop(state);
            return self.failed(Error::OutOfOrder { offset, expected });
        }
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
    /// `head`, its V1 chain from 0 ([`reset`](Log::reset) empties it at any
    /// offset, with a chain seed). Appends made
    /// before the call are written first; cursors past the new head get
    /// [`Error::OutOfRange`]. Appends made after the call fail with
    /// [`Error::OutOfRange`] until the truncate is done: it would drop them.
    ///
    /// With a [quorum commit watch](LogBuilder::quorum_commit_watch), a
    /// truncate never drops a committed entry: `head` must be past the
    /// quorum commit offset.
    ///
    /// # Errors
    ///
    /// [`Error::BelowCommit`] when `head` is at or below the quorum commit
    /// offset; nothing changes. [`Error::OutOfRange`] when `head` is past
    /// the head; [`Error::Io`] when a read fails (nothing changes);
    /// [`Error::WriteFailed`] when a write fails and the log couldn't redo
    /// it at once: the log ends anywhere between `head` and the old head
    /// until its recovery, on the next call that writes, finishes the
    /// truncate (appends made meanwhile get [`Error::OutOfRange`]);
    /// [`Error::Corrupt`] for a damaged segment, which stops the log;
    /// [`Error::Failed`] once the log stopped; [`Error::Closed`].
    pub async fn truncate(&self, head: u64) -> Result<(), Error> {
        if let Some(commit) = self.shared.quorum().filter(|commit| head <= *commit) {
            return Err(Error::BelowCommit { commit });
        }
        self.command(|reply| Command::Truncate {
            head,
            reset: None,
            reply,
        })
        .await
    }

    /// Empties the log, which goes on at `offset`, its V1 CRC chain seeded
    /// with `previous_crc` (ignored for V2): the first entry appended after
    /// it gets `offset`, and in V1 its record's previous CRC is
    /// `previous_crc`. Every handle stays valid. For a follower that
    /// installed a snapshot: `offset` is the snapshot's offset plus one, and
    /// `previous_crc` the CRC of the entry at the snapshot's offset.
    ///
    /// `offset` may be below the head, at it, or past it; the log is
    /// emptied in every case, an empty log too. It works as a truncate to
    /// empty does: appends made before the call are written first (they
    /// resolve, then go with the rest); appends made after the call fail
    /// with [`Error::OutOfRange`] until the reset is done; a cursor below
    /// `offset` gets [`Error::Trimmed`], one past it
    /// [`Error::OutOfRange`], and one at it waits for the new entries. No
    /// segment is sealed and no [`after_trim`](crate::Hooks::after_trim)
    /// runs for the segments it removes.
    ///
    /// A crash leaves the old log or the new empty one at `offset`, never a
    /// mix of the two and never neither. The new log's first segment is
    /// made under a temporary name first, the old segments are removed
    /// newest first, and the new one is renamed last; opening the log
    /// finishes a reset a crash cut short. `previous_crc` is not on disk
    /// until an entry is: to reopen a V1 log that holds no entry since a
    /// reset, pass the same CRC to
    /// [`initial_crc`](LogBuilder::initial_crc), or the chain starts from 0.
    ///
    /// With a [quorum commit watch](LogBuilder::quorum_commit_watch),
    /// `offset` must be past the quorum commit offset, as for
    /// [`truncate`](Log::truncate). An [applied watch](LogBuilder::commit_watch)
    /// isn't checked: it only moves forward, so after a reset below it, the
    /// segments of the new log whose entries are all at or below it count as
    /// applied and are trimmed (after [`before_trim`](crate::Hooks::before_trim))
    /// once sealed. A reset past it holds no segment the trimmer could take
    /// until the application sets it to the new entries.
    ///
    /// # Errors
    ///
    /// [`Error::BelowCommit`] when `offset` is at or below the quorum
    /// commit offset; nothing changes. [`Error::WriteFailed`] when a write
    /// fails and the log couldn't redo it at once: the reset is finished by
    /// the log's recovery, on the next call that writes (appends made
    /// meanwhile get [`Error::OutOfRange`]); [`Error::Failed`] once the log
    /// stopped; [`Error::Closed`].
    pub async fn reset(&self, offset: u64, previous_crc: u32) -> Result<(), Error> {
        if let Some(commit) = self.shared.quorum().filter(|commit| offset <= *commit) {
            return Err(Error::BelowCommit { commit });
        }
        self.command(|reply| Command::Truncate {
            head: offset,
            reset: Some(previous_crc),
            reply,
        })
        .await
    }

    /// Deletes whole segments below `before`; the segment being written is
    /// never deleted. Cursors below the new first offset get
    /// [`Error::Trimmed`] on their next read.
    ///
    /// The log trims only when asked, unless it was given an
    /// [applied watch](LogBuilder::commit_watch): then it also trims itself
    /// up to the applied offset. Calling `trim` works either way.
    ///
    /// With an [applied watch](LogBuilder::commit_watch), a trim goes no
    /// further than the applied offset: it deletes only segments whose
    /// entries are all at or below it, and none while nothing is applied.
    ///
    /// # Errors
    ///
    /// [`Error::Failed`], [`Error::Closed`], or [`Error::Io`]; a segment
    /// whose file can't be removed stays in the log, with the ones after it.
    /// [`Error::WriteFailed`] while a failed truncate can't be finished yet.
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

    /// The offset the next [`append`](Log::append) must carry: the head
    /// plus the appends taken and not yet durable or dropped. After a
    /// failed write ([`Error::WriteFailed`]), a full disk
    /// ([`Error::DiskFull`]) or a truncate, it is the head again.
    #[must_use]
    pub fn next_offset(&self) -> u64 {
        self.shared.state.borrow().next_offset
    }

    /// Writes the open batch, waits for it, and closes the log for every
    /// handle. Waiting cursors get `None`.
    ///
    /// The log's trimmer stops first: `close` waits for it, and no
    /// automatic trim starts once `close` is called, even if writing the
    /// open batch fills a segment. The log lets go of its watches before
    /// `close` returns, even while other handles live.
    ///
    /// # Errors
    ///
    /// [`Error::WriteFailed`] when the log couldn't recover from a failed
    /// write (it tries once more first); it closes anyway, and reopening
    /// finds every entry acknowledged. [`Error::Failed`] when its writer
    /// task panicked: the log stays failed.
    pub async fn close(self) -> Result<(), Error> {
        self.command(|reply| Command::Close {
            delete: false,
            reply,
        })
        .await
    }

    /// Closes the log, as [`close`](Log::close) does (stopping the trimmer
    /// and letting go of the watches), then removes its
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
            if closing {
                // Closing starts no automatic trim from here on; the writer
                // waits for the trimmer to stop.
                self.shared.trimmer_stop.set(true);
                self.shared.trimmer_wake.notify();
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
