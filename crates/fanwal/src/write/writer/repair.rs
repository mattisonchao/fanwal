use std::io;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};

use fanwal_codec::{RecordWriter, log_number};
use fanwal_segment::{AnySegment, Segment, SegmentError, end_marker_len, remove_file_if_exists};

use crate::error::Error;
use crate::log::{Format, HookEvent};
use crate::state::{Dropped, Shared};
use crate::write::writer::{Plan, Writer, end_generation};

/// How long the log waits after its first failed try to recover before it
/// tries again; each failed try doubles it.
pub(crate) const FIRST_BACKOFF: Duration = Duration::from_millis(10);
/// The longest the log waits between tries to recover.
pub(crate) const MAX_BACKOFF: Duration = Duration::from_secs(1);

/// What a failed write or sync left to set right before the log takes
/// appends again, and when to try next.
pub(crate) struct Damage {
    pub(crate) repair: Repair,
    /// The last failure: what the appends dropped meanwhile fail with.
    pub(crate) cause: Arc<io::Error>,
    /// No try before this.
    retry_at: Instant,
    /// The wait after the next failed try.
    backoff: Duration,
}

/// What a recovery does.
pub(crate) enum Repair {
    /// The segment being written failed a write or sync: cut it back to
    /// where its last durable entry ends.
    Tail(Tail),
    /// A truncate failed part way: finish it.
    Truncate(Plan),
    /// A roll-over failed and couldn't remove the file it started: remove
    /// it, durably, so that no later crash finds it beside the entries the
    /// segment before goes on taking.
    Remove(PathBuf),
}

/// Where the segment being written ends durably, taken before a write.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Tail {
    pub(crate) base: u64,
    pub(crate) format: Format,
    /// Where the last durable entry ends.
    pub(crate) position: u64,
    /// How far the failed writes may have reached.
    pub(crate) end: u64,
    /// The last durable entry in the segment, if any.
    pub(crate) last: Option<u64>,
    /// V2: the CRC chain at `position`.
    pub(crate) crc: u32,
}

impl Tail {
    /// The same tail, after a failed write of `len` bytes at its end.
    pub(crate) fn reaching(self, len: usize) -> Tail {
        Tail {
            end: self.end.max(self.position + len as u64),
            ..self
        }
    }
}

impl Writer {
    /// Where the segment being written ends durably, before the next write.
    pub(crate) fn durable_tail(&self) -> Option<Tail> {
        let active = self.active.as_ref()?;
        let position = active.written();
        Some(Tail {
            base: active.base_offset(),
            format: self.format,
            position,
            end: position,
            last: active.last_offset(),
            crc: self.record.crc(),
        })
    }

    /// Whether the log has something to recover from.
    pub(crate) fn damaged(&self) -> bool {
        self.damage.is_some()
    }

    /// Whether the log has a failed truncate to finish.
    pub(crate) fn truncate_pending(&self) -> bool {
        matches!(
            self.damage,
            Some(Damage {
                repair: Repair::Truncate(_),
                ..
            })
        )
    }

    /// The error a call gets while the log recovers.
    pub(crate) fn recovering(&self) -> Error {
        Error::WriteFailed(self.recovering_cause())
    }

    /// The last failure of a log that recovers.
    pub(crate) fn recovering_cause(&self) -> Arc<io::Error> {
        self.damage
            .as_ref()
            .expect("a log recovering has a failure")
            .cause
            .clone()
    }

    /// A write or sync failed with `cause`, leaving `repair` to do: the
    /// appends not yet durable fail with [`Error::WriteFailed`], the hooks
    /// hear of it, and the log tries to recover at once. `Err` only for a
    /// failure the log can't recover from.
    pub(crate) async fn write_failed(
        &mut self,
        shared: &Rc<Shared>,
        cause: Arc<io::Error>,
        repair: Repair,
    ) -> Result<(), Error> {
        self.drop_appends(shared, Dropped::WriteFailed(cause.clone()));
        self.damaged_by(shared, cause, repair);
        self.recover(shared, Retry::AfterBackoff).await.map(|_| ())
    }

    /// Notes what a failure with `cause` left to recover from, to try at
    /// once.
    pub(crate) fn damaged_by(
        &mut self,
        shared: &Rc<Shared>,
        cause: Arc<io::Error>,
        repair: Repair,
    ) {
        shared.hooks.push(HookEvent::WriteError(cause.clone()));
        self.damage = Some(Damage {
            repair,
            cause,
            retry_at: crate::state::now(),
            backoff: FIRST_BACKOFF,
        });
    }

    /// The appends not yet durable fail with `reason`, and the log goes on
    /// at its head.
    pub(crate) fn drop_appends(&mut self, shared: &Rc<Shared>, reason: Dropped) {
        let head = {
            let mut state = shared.state.borrow_mut();
            let generation = state.generation;
            state.dropped_generations.push((generation, reason));
            state.head
        };
        end_generation(shared, head, head);
        shared.head.notify();
    }

    /// Sets right what a failed write left, if anything, unless the last
    /// try was too recent (with [`Retry::AfterBackoff`]). `Ok(true)` when the
    /// log is whole and takes appends; `Ok(false)` while it still
    /// recovers; `Err` for a failure it can't recover from.
    pub(crate) async fn recover(
        &mut self,
        shared: &Rc<Shared>,
        retry: Retry,
    ) -> Result<bool, Error> {
        let Some(damage) = self.damage.take() else {
            return Ok(true);
        };
        if retry == Retry::AfterBackoff && crate::state::now() < damage.retry_at {
            self.damage = Some(damage);
            return Ok(false);
        }
        // Cursors wait, and no chunk read meanwhile is cached: what the
        // failed write left may be read until it is cut back.
        let truncating = std::mem::replace(&mut shared.state.borrow_mut().truncating, true);
        #[cfg(test)]
        let forced = meet(&[Fault::Repair]).map(|_| Err(Error::Io(injected())));
        #[cfg(not(test))]
        let forced = None;
        let result = match (forced, &damage.repair) {
            (Some(result), _) => result,
            (None, Repair::Tail(tail)) => self.repair_tail(shared, tail).await,
            (None, Repair::Truncate(plan)) => self.finish_truncate(shared, plan).await,
            (None, Repair::Remove(path)) => self.remove_durably(shared, path).await,
        };
        shared.state.borrow_mut().truncating = truncating;
        shared.head.notify();
        match result.map_err(write_cause) {
            Ok(()) => {
                shared.metrics.write_recovered();
                Ok(true)
            }
            Err(Ok(cause)) => {
                shared.hooks.push(HookEvent::WriteError(cause.clone()));
                self.damage = Some(Damage {
                    repair: damage.repair,
                    cause,
                    retry_at: crate::state::now() + damage.backoff,
                    backoff: (damage.backoff * 2).min(MAX_BACKOFF),
                });
                Ok(false)
            }
            Err(Err(error)) => Err(error),
        }
    }

    /// Cuts the segment being written back to where its last durable entry
    /// ends. Its file is opened again, since the handle that failed may see
    /// what the page cache kept of the failed write; the bytes the write
    /// may have reached are zeroed, durably, and so is the directory (a
    /// roll-over's name may not be). The chunks from the cut on are dropped
    /// and the one it falls in read back.
    async fn repair_tail(&mut self, shared: &Rc<Shared>, tail: &Tail) -> Result<(), Error> {
        if self
            .active
            .as_ref()
            .is_some_and(|active| active.base_offset() == tail.base)
        {
            self.active = None;
            self.tail = None;
        }
        let path = tail.format.segment_path(&shared.dir, tail.base);
        let mut segment = AnySegment::open(
            &path,
            tail.base,
            tail.format.file_len(shared.options.segment_size),
            shared.direct,
        )
        .await?;
        let zeros = usize::try_from(tail.end - tail.position).expect("inside a segment");
        let zeros = match tail.format {
            Format::V1 => zeros,
            Format::V2 => zeros.max(end_marker_len(tail.position)),
        };
        segment
            .truncate(tail.position, zeros, tail.last)
            .await
            .map_err(segment_write_error)?;
        self.sync_dir(shared).await?;
        if tail.format == Format::V2 {
            self.record = RecordWriter::resume(log_number(tail.base), tail.position, tail.crc);
        }
        self.format = tail.format;
        self.reopen_at(shared, &segment, tail.base, tail.position)
            .await?;
        self.active = Some(segment);
        Ok(())
    }

    /// Finishes the truncate `plan` a failure stopped part way.
    async fn finish_truncate(&mut self, shared: &Rc<Shared>, plan: &Plan) -> Result<(), Error> {
        self.apply(shared, plan).await?;
        let head = shared.state.borrow().head;
        end_generation(shared, head, plan.new_head);
        shared.trimmer_wake.notify();
        shared.files_changed();
        shared.metrics.truncated();
        Ok(())
    }

    /// Removes the file at `path`, durably.
    async fn remove_durably(&mut self, shared: &Rc<Shared>, path: &Path) -> Result<(), Error> {
        remove_file_if_exists(path).await?;
        self.sync_dir(shared).await
    }
}

/// A failure a unit test injects into the writer.
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Fault {
    /// A segment write fails, and nothing of it lands.
    Write,
    /// A segment write lands, and then its sync fails.
    Sync,
    /// A try to recover fails before it does anything.
    Repair,
    /// A truncate fails before it changes anything, after its reads.
    Truncate,
    /// A roll-over fails once its new file is made.
    RollOver,
    /// A roll-over finds no room for its new file, once it is made.
    DiskFull,
    /// Removing the file of a roll-over that failed fails.
    Cleanup,
}

#[cfg(test)]
thread_local! {
    /// The failures injected and not met yet, in order.
    static FAULTS: std::cell::RefCell<std::collections::VecDeque<Fault>> =
        const { std::cell::RefCell::new(std::collections::VecDeque::new()) };
}

/// Makes the writer on this thread meet `faults`, in order.
#[cfg(test)]
pub(crate) fn inject(faults: &[Fault]) {
    FAULTS.with_borrow_mut(|queue| queue.extend(faults));
}

/// The failures injected and not met yet.
#[cfg(test)]
pub(crate) fn faults_left() -> usize {
    FAULTS.with_borrow(std::collections::VecDeque::len)
}

/// The next injected failure, if it is one of `kinds`.
#[cfg(test)]
pub(crate) fn meet(kinds: &[Fault]) -> Option<Fault> {
    FAULTS.with_borrow_mut(|queue| {
        let next = *queue.front()?;
        kinds.contains(&next).then(|| queue.pop_front()).flatten()
    })
}

/// The error an injected failure gives.
#[cfg(test)]
pub(crate) fn injected() -> io::Error {
    io::Error::other("a failure a test injected")
}

/// When [`Writer::recover`] tries.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Retry {
    /// Only once the wait after the last failed try is over.
    AfterBackoff,
    /// Now.
    Now,
}

/// The cause of a failure the log recovers from: a failed write or sync.
/// Any other error is given back.
pub(crate) fn write_cause(error: Error) -> Result<Arc<io::Error>, Error> {
    match error {
        Error::WriteFailed(cause) => Ok(cause),
        Error::Io(error) => Ok(Arc::new(error)),
        other => Err(other),
    }
}

/// A segment's failed write: [`Error::WriteFailed`] when the file system
/// failed; anything else (a write to a sealed segment) is a broken
/// invariant, which stops the log: [`Error::Failed`].
pub(crate) fn segment_write_error(error: SegmentError) -> Error {
    match error {
        SegmentError::Io(error) => Error::WriteFailed(Arc::new(error)),
        other => Error::Failed(Arc::new(io::Error::other(other))),
    }
}

#[cfg(test)]
#[path = "../../tests/write/writer/repair.rs"]
mod tests;
