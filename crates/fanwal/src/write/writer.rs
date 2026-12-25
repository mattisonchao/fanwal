use std::io;
use std::path::PathBuf;
use std::rc::{Rc, Weak};
use std::sync::Arc;
use std::time::Instant;

use compio::runtime::JoinHandle;
use fanwal_cache::{Chunk, ChunkKey};
use fanwal_codec::v0;
use fanwal_codec::v1;
use fanwal_codec::{BatchBuilder, RecordWriter, decode_batch, log_number};
use fanwal_segment::{
    AnySegment, Segment, SegmentReader, cut_path, end_marker_len, remove_file_if_exists,
    segment_path, spare_path, sync_dir, v0_index_path, v0_segment_path, v1_index_path,
    write_index_file, write_index_file_durable,
};

use crate::error::Error;
use crate::log::{Format, HookEvent, SealedSegment};
use crate::metrics::Trigger;
use crate::read::{Scanner, V1Scan, V1Scanner};
use crate::state::{Checksums, Command, Dropped, IndexPoint, SegmentInfo, Shared, Status};
use crate::state::{Reply, Signal};
use crate::write::next::{self, Preparing};

mod repair;

use repair::{Damage, Repair, Retry, Tail, segment_write_error, write_cause};

/// The log's one writer: it owns the segment being written and runs every
/// change to the files, in order.
pub(crate) struct Writer {
    shared: Weak<Shared>,
    work: Rc<Signal>,
    active: Option<AnySegment>,
    /// The format of the segment being written.
    format: Format,
    /// V2: frames records in the segment being written.
    record: RecordWriter,
    /// V1: the CRC of the last record, which the next one chains from, in
    /// this segment or the next.
    chain: u32,
    /// V1: each entry's position in the segment being written, as its index
    /// file holds them.
    positions: Vec<u8>,
    /// The chunk being filled, pinned so it is never evicted.
    tail: Option<Rc<Chunk>>,
    framed: Vec<u8>,
    /// The next segment file, made ready once the segment being written is
    /// half full, so that a roll-over only renames it.
    next: Option<Preparing>,
    /// The directory sync that makes a roll-over's rename durable, running
    /// beside the first write in the new segment.
    dir_sync: Option<JoinHandle<std::io::Result<()>>>,
    /// V1: writes the index of the segment sealed last.
    index_write: Option<JoinHandle<std::io::Result<()>>>,
    /// What a failed write or sync left to set right before the log takes
    /// appends again.
    damage: Option<Damage>,
    /// Where the caller of the command being run waits, answered when the
    /// writer is dropped before it answers.
    in_flight: Option<Rc<Reply<Result<(), Error>>>>,
    /// The log was closed and the writer returned: dropping it is no
    /// failure.
    finished: bool,
}

/// What a truncate does, read from the log and its files before it
/// changes anything, so that it can be done again after a failure.
#[derive(Clone, Debug)]
pub(crate) struct Plan {
    pub(crate) new_head: u64,
    cut: Cut,
}

/// Where a truncate cuts the log.
#[derive(Clone, Debug)]
enum Cut {
    /// Empties the log at the new head, its V1 chain starting from
    /// `chain`.
    Clear { chain: u32 },
    /// Cuts the segment with `base`, of the format before V1, at `cut`,
    /// after the record of the entry before the new head; its data ended at
    /// `old_end`, and `positions` is its index up to the cut.
    V0 {
        base: u64,
        cut: u64,
        positions: Vec<u8>,
        old_end: u64,
    },
    /// Cuts the V1 segment with `base` at `cut`, after the record of the
    /// entry before the new head, whose CRC is `crc`; its data ended at
    /// `old_end`, and `positions` is its index up to the cut.
    V1 {
        base: u64,
        cut: u64,
        crc: u32,
        positions: Vec<u8>,
        old_end: u64,
    },
    /// Removes the V2 segments from `base`, the new head, on, and starts one
    /// there.
    Restart { base: u64 },
    /// Cuts the V2 segment with `base` at the record at `cut`, keeping
    /// `kept`, its entries before the new head; its data ends at `end`.
    Segment {
        base: u64,
        cut: IndexPoint,
        kept: Vec<Vec<u8>>,
        end: u64,
    },
}

/// Where the segment being written stands when the writer takes it over.
pub(crate) struct Resume {
    pub(crate) format: Format,
    pub(crate) record: RecordWriter,
    pub(crate) chain: u32,
    pub(crate) positions: Vec<u8>,
}

impl Writer {
    pub(crate) fn new(
        shared: &Rc<Shared>,
        active: AnySegment,
        resume: Resume,
        tail: Option<Rc<Chunk>>,
    ) -> Writer {
        Writer {
            shared: Rc::downgrade(shared),
            work: shared.work.clone(),
            active: Some(active),
            format: resume.format,
            record: resume.record,
            chain: resume.chain,
            positions: resume.positions,
            tail,
            framed: Vec::new(),
            next: None,
            dir_sync: None,
            index_write: None,
            damage: None,
            in_flight: None,
            finished: false,
        }
    }

    /// Runs until the log is closed or every handle is dropped.
    ///
    /// The writer is dropped without returning when it panics (the runtime
    /// catches the panic and drops the task): its `Drop` then stops the log.
    pub(crate) async fn run(mut self) {
        loop {
            let seen = self.work.generation();
            let Some(shared) = self.shared.upgrade() else {
                self.finished = true;
                return;
            };
            let command = shared.state.borrow_mut().commands.pop_front();
            if let Some(command) = command {
                self.in_flight = command.reply().cloned();
                let closed = self.handle(&shared, command).await;
                self.in_flight = None;
                if closed {
                    self.finished = true;
                    return;
                }
                continue;
            }
            let writable = {
                let state = shared.state.borrow();
                state.status == Status::Open && state.open_batch.is_some()
            };
            if writable {
                if let Err(error) = self.write_next(&shared).await {
                    let _ = self.fail(&shared, error);
                }
                continue;
            }
            self.prepare_next(&shared);
            drop(shared);
            self.work.changed(seen).await;
        }
    }

    /// Runs a command; `true` once the log is closed.
    async fn handle(&mut self, shared: &Rc<Shared>, command: Command) -> bool {
        // What the last roll-over left running beside the writer ends
        // before a command: the first write after it waits for its
        // directory sync, and a V1 index is on disk before its segment is
        // trimmed or cut, or the log closes.
        self.index_written(shared).await;
        let settled = match self.dir_synced().await {
            Ok(()) => Ok(()),
            Err(error) => {
                // The new segment's name may not be durable: the recovery
                // syncs the directory again.
                let tail = self.durable_tail();
                match self.failed_write(shared, error, tail).await {
                    Ok(()) => Ok(()),
                    Err(error) => Err(self.fail(shared, error)),
                }
            }
        };
        match command {
            #[cfg(any(test, compio_sim))]
            Command::Panic => panic!("a writer panic, injected by a test"),
            Command::Close { delete, reply } => {
                // The trimmer stops first: no automatic trim starts now, not
                // even at a roll-over while closing.
                shared.trimmer_stop.set(true);
                shared.trimmer_wake.notify();
                let trimmer = shared.trimmer.borrow_mut().take();
                if let Some(trimmer) = trimmer {
                    let _ = trimmer.await;
                }
                let mut result = if let Err(error) = settled {
                    Err(error)
                } else if shared.state.borrow().status == Status::Open {
                    // A log still recovering tries once more, however soon;
                    // writing the open batch may roll over once more.
                    let flushed = match self.recover(shared, Retry::Now).await {
                        Ok(_) => self.flush(shared).await,
                        Err(error) => Err(self.fail(shared, error)),
                    };
                    let flushed = match flushed {
                        Ok(()) if self.damaged() => Err(self.recovering()),
                        other => other,
                    };
                    if flushed.is_ok() {
                        self.index_written(shared).await;
                        self.write_index(shared).await;
                    }
                    flushed
                } else {
                    Ok(())
                };
                if let Some(preparing) = self.next.take() {
                    next::discard(shared, preparing).await;
                }
                self.active = None;
                self.tail = None;
                {
                    let mut state = shared.state.borrow_mut();
                    state.status = Status::Closed;
                    state.open_batch = None;
                    state.open_checksums = None;
                    for command in state.commands.drain(..) {
                        match command {
                            Command::Truncate { reply, .. } | Command::Trim(_, reply) => {
                                reply.send(Err(Error::Closed));
                            }
                            Command::Close { reply, .. } => reply.send(Err(Error::Closed)),
                            Command::AutoTrim { .. } => {}
                            #[cfg(any(test, compio_sim))]
                            Command::Panic => {}
                        }
                    }
                }
                shared.cache.borrow_mut().clear();
                shared.metrics.closed();
                shared.head.notify();
                // The hooks queued run, then the log lets go of them.
                shared.hooks.close();
                let hook_task = shared.hook_task.borrow_mut().take();
                if let Some(hook_task) = hook_task {
                    let _ = hook_task.await;
                }
                shared.hooks.drop_hooks();
                // The application's watches are free for another log.
                let watches = shared.watches.borrow_mut().take();
                drop(watches);
                if delete {
                    // Whatever the last write did, the log is not wanted.
                    shared.state.borrow_mut().deleting = true;
                    result = crate::log::remove(&shared.dir).await;
                }
                reply.send(result);
                true
            }
            Command::Truncate { head, reset, reply } => {
                let result = match shared.state.borrow().status {
                    Status::Open => None,
                    Status::Failed => Some(Err(shared.state.borrow().failed())),
                    Status::Closed => Some(Err(Error::Closed)),
                };
                let result = match result {
                    Some(result) => result,
                    None => {
                        shared.state.borrow_mut().truncating = true;
                        let result = self.truncate(shared, head, reset).await;
                        shared.state.borrow_mut().truncating = false;
                        let result = result.map_err(|error| match error {
                            // A failed read changed nothing; a failed write
                            // is finished by the recovery.
                            Error::OutOfRange { .. }
                            | Error::BelowCommit { .. }
                            | Error::WriteFailed(_)
                            | Error::Io(_) => error,
                            error => self.fail(shared, error),
                        });
                        shared.head.notify();
                        shared.trimmer_wake.notify();
                        shared.files_changed();
                        if result.is_ok() {
                            shared.metrics.truncated();
                        }
                        result
                    }
                };
                shared.state.borrow_mut().rewinds -= 1;
                reply.send(result);
                false
            }
            Command::Trim(before, reply) => {
                let result = match shared.state.borrow().status {
                    Status::Open => None,
                    Status::Failed => Some(Err(shared.state.borrow().failed())),
                    Status::Closed => Some(Err(Error::Closed)),
                };
                // A failed truncate is finished first: it may still need
                // the segments a trim would remove.
                let result = match result {
                    None if self.truncate_pending() => {
                        match self.recover(shared, Retry::AfterBackoff).await {
                            Ok(true) => None,
                            Ok(false) => Some(Err(self.recovering())),
                            Err(error) => Some(Err(self.fail(shared, error))),
                        }
                    }
                    other => other,
                };
                let result = match result {
                    Some(result) => result,
                    None => {
                        // No further than the applied offset.
                        let before = shared
                            .trim_limit()
                            .map_or(before, |limit| before.min(limit));
                        let result = self.trim(shared, before).await;
                        shared.trimmer_wake.notify();
                        shared.files_changed();
                        if result.is_ok() {
                            shared.metrics.trimmed(Trigger::Manual);
                        }
                        result
                    }
                };
                reply.send(result);
                false
            }
            Command::AutoTrim { before, generation } => {
                let current = {
                    let state = shared.state.borrow();
                    state.status == Status::Open && state.generation == generation
                };
                // Not while a failed truncate waits to be finished.
                let current = current && !self.truncate_pending();
                // The sealed segments the hook ran for, never past the
                // applied offset.
                if current && let Some(limit) = shared.trim_limit() {
                    let first = shared.state.borrow().first_offset;
                    let result = self.trim(shared, before.min(limit)).await;
                    shared.files_changed();
                    match result {
                        Ok(()) => {
                            shared.metrics.trimmed(Trigger::Auto);
                            let now = shared.state.borrow().first_offset;
                            if now != first {
                                shared.hooks.push(HookEvent::AfterTrim(now));
                            }
                        }
                        Err(error) => shared.metrics.auto_trim_failed(&error),
                    }
                }
                shared.trimmer_wake.notify();
                false
            }
        }
    }

    /// Stops the log for good with `error` as its cause (unless it stopped
    /// already): no more appends, and appends not yet durable fail. Returns
    /// the error the caller gets: an I/O error as [`Error::Failed`] with the
    /// log's cause, any other error (a segment found [`Error::Corrupt`]) as
    /// it is.
    fn fail(&mut self, shared: &Rc<Shared>, error: Error) -> Error {
        let (cause, returned) = match error {
            Error::Io(_) | Error::Failed(_) | Error::WriteFailed(_) => (error.into_cause(), None),
            other => (other.duplicate().into_cause(), Some(other)),
        };
        let mut state = shared.state.borrow_mut();
        let stopped = state.fail(cause);
        let failed = state.failed();
        drop(state);
        shared.head.notify();
        if let Some(cause) = stopped {
            shared.hooks.push(HookEvent::Failed(cause));
        }
        returned.unwrap_or(failed)
    }

    /// The disk had no room for the next segment, and nothing of the open
    /// batch was written: its appends, and every append after them not yet
    /// durable, fail with [`Error::DiskFull`]. The log goes on at its head,
    /// and the next append tries the roll-over again.
    fn disk_full(&mut self, shared: &Rc<Shared>) {
        self.drop_appends(shared, Dropped::DiskFull);
        shared.hooks.push(HookEvent::DiskFull);
    }

    /// A write or sync failed with `error`, after which the segment being
    /// written ends durably at `tail`: recovers from it, unless the log
    /// can't (`Err`).
    async fn failed_write(
        &mut self,
        shared: &Rc<Shared>,
        error: Error,
        tail: Option<Tail>,
    ) -> Result<(), Error> {
        match (write_cause(error), tail) {
            (Ok(cause), Some(tail)) => self.write_failed(shared, cause, Repair::Tail(tail)).await,
            (Ok(cause), None) => Err(Error::Failed(cause)),
            (Err(error), _) => Err(error),
        }
    }

    /// Writes every open batch. Appends that fail for a full disk or a
    /// failed write are dropped (see [`Writer::disk_full`] and
    /// [`Writer::write_failed`]); that is no error here.
    async fn flush(&mut self, shared: &Rc<Shared>) -> Result<(), Error> {
        while shared.state.borrow().open_batch.is_some() {
            if let Err(error) = self.write_next(shared).await {
                return Err(self.fail(shared, error));
            }
        }
        Ok(())
    }

    /// Syncs the log's directory, timed for `fanwal.disk.sync.duration`.
    async fn sync_dir(&self, shared: &Rc<Shared>) -> Result<(), Error> {
        let started = shared.metrics.disk_sync_duration.start();
        sync_dir(&shared.dir).await?;
        shared.metrics.disk_sync_duration.finish(started);
        Ok(())
    }

    /// Waits for the directory sync of the last roll-over, if it is still
    /// running.
    async fn dir_synced(&mut self) -> Result<(), Error> {
        let Some(sync) = self.dir_sync.take() else {
            return Ok(());
        };
        match sync.await {
            Ok(result) => Ok(result?),
            Err(_) => Err(Error::Io(std::io::Error::other(
                "the directory sync stopped",
            ))),
        }
    }

    /// Waits for the index of the V1 segment sealed last, if it is still
    /// being written. A failed write is counted, not fatal: an open
    /// rebuilds a missing or bad index from its segment, as the Go WAL does.
    async fn index_written(&mut self, shared: &Shared) {
        let Some(write) = self.index_write.take() else {
            return;
        };
        if !matches!(write.await, Ok(Ok(()))) {
            shared.metrics.index_write_failed();
        }
    }

    /// The result of a write, once the directory sync it ran beside (after
    /// a roll-over) is done too: an entry in a new segment is acknowledged
    /// only once the segment's name is durable. A failed write or sync is
    /// [`Error::WriteFailed`].
    async fn after_write(
        &mut self,
        written: Result<(), fanwal_segment::SegmentError>,
    ) -> Result<(), Error> {
        let synced = self
            .dir_synced()
            .await
            .map_err(|error| write_cause(error).map_or_else(|error| error, Error::WriteFailed));
        written.map_err(segment_write_error).and(synced)
    }

    fn active(&mut self) -> &mut AnySegment {
        self.active
            .as_mut()
            .expect("an open log always has a segment being written")
    }

    /// Writes the open batch, or as much of it as fits in the segment.
    async fn write_next(&mut self, shared: &Rc<Shared>) -> Result<(), Error> {
        // A log recovering from a failed write tries again first; while it
        // can't, the open appends fail.
        if !self.recover(shared, Retry::AfterBackoff).await? {
            let cause = self.recovering_cause();
            self.drop_appends(shared, Dropped::WriteFailed(cause));
            return Ok(());
        }
        if self.format == Format::V1 {
            return self.write_next_v1(shared).await;
        }
        let size = shared.options.segment_size;
        let fits = |record: &RecordWriter, written: u64, batch: &BatchBuilder, count: usize| {
            written + record.encoded_len(batch.payload_len(count)) as u64 <= size
        };
        // The batch stays open across a roll-over: the appends made
        // meanwhile join it, after its entries.
        let written = self.active().written();
        let roll_over = {
            let state = shared.state.borrow();
            let Some(batch) = state.open_batch.as_ref() else {
                return Ok(());
            };
            (!fits(&self.record, written, batch, 1)).then(|| batch.first_offset())
        };
        if let Some(base) = roll_over
            && !self.roll_over_for(shared, base).await?
        {
            return Ok(());
        }
        // From here to putting back what doesn't fit, nothing awaits.
        let Some(mut batch) = shared.state.borrow_mut().open_batch.take() else {
            return Ok(());
        };
        let written = self.active().written();
        let total = batch.len();
        let count = if fits(&self.record, written, &batch, total) {
            total
        } else {
            // The largest prefix that fits; at least one entry does in a
            // fresh segment, as the builder checked.
            let (mut fitting, mut too_many) = (1, total);
            while too_many - fitting > 1 {
                let middle = fitting + (too_many - fitting) / 2;
                if fits(&self.record, written, &batch, middle) {
                    fitting = middle;
                } else {
                    too_many = middle;
                }
            }
            fitting
        };
        if count < total {
            let rest = batch.split_off(count);
            shared.state.borrow_mut().open_batch = Some(rest);
        }
        let tail = self.durable_tail();
        if let Err(error) = self.write_batch(shared, &mut batch).await {
            let tail = tail.map(|tail| tail.reaching(self.framed.len()));
            return self.failed_write(shared, error, tail).await;
        }
        self.prepare_next(shared);
        shared.metrics.appended(batch.len(), batch.entry_bytes());
        Ok(())
    }

    /// Writes the open batch's entries that fit in the V1 segment, one record
    /// each. An entry whose record doesn't fit starts the next segment.
    async fn write_next_v1(&mut self, shared: &Rc<Shared>) -> Result<(), Error> {
        // The batch stays open across a roll-over: the appends made
        // meanwhile join it (and its CRCs), after its entries.
        let roll_over = {
            let state = shared.state.borrow();
            let Some(batch) = state.open_batch.as_ref() else {
                return Ok(());
            };
            (self.v1_fitting(shared, batch) == 0).then(|| batch.first_offset())
        };
        if let Some(base) = roll_over
            && !self.roll_over_for(shared, base).await?
        {
            return Ok(());
        }
        // From here to putting back what doesn't fit, nothing awaits.
        let (mut batch, checksums) = {
            let mut state = shared.state.borrow_mut();
            let Some(batch) = state.open_batch.take() else {
                return Ok(());
            };
            (batch, state.open_checksums.take())
        };
        let count = self.v1_fitting(shared, &batch);
        if count < batch.len() {
            let rest = batch.split_off(count);
            let mut state = shared.state.borrow_mut();
            state.open_batch = Some(rest);
            state.open_checksums.clone_from(&checksums);
        }
        let tail = self.durable_tail();
        if let Err(error) = self
            .write_batch_v1(shared, &batch, checksums.as_deref())
            .await
        {
            let tail = tail.map(|tail| tail.reaching(self.framed.len()));
            return self.failed_write(shared, error, tail).await;
        }
        self.prepare_next(shared);
        shared.metrics.appended(batch.len(), batch.entry_bytes());
        Ok(())
    }

    /// How many of the batch's first entries fit in the V1 segment, each
    /// record ending by the segment size. At least one does in a fresh
    /// segment, as the builder checked.
    fn v1_fitting(&mut self, shared: &Rc<Shared>, batch: &BatchBuilder) -> usize {
        let size = shared.options.segment_size;
        let mut end = self.active().written();
        let mut count = 0;
        for entry in batch.entries() {
            end += (v1::HEADER_SIZE + entry.len()) as u64;
            if end > size {
                break;
            }
            count += 1;
        }
        count
    }

    /// Frames `batch` as one V1 record per entry and writes them at the end
    /// of the segment, in one write; once written, each record's CRC goes to
    /// `checksums`, for the batch's appends.
    async fn write_batch_v1(
        &mut self,
        shared: &Rc<Shared>,
        batch: &BatchBuilder,
        checksums: Option<&Checksums>,
    ) -> Result<(), Error> {
        let first = batch.first_offset();
        at_head(shared, first);
        let last = batch
            .last_offset()
            .expect("a batch being written has entries");
        let start = self.active().written();
        let mut framed = std::mem::take(&mut self.framed);
        framed.clear();
        let mut crc = self.chain;
        let mut positions = Vec::with_capacity(4 * batch.len());
        let mut points = Vec::new();
        let mut crcs = Vec::with_capacity(batch.len());
        for (entry_offset, entry) in (first..).zip(batch.entries()) {
            let position = start + framed.len() as u64;
            let index = u32::try_from(position).expect("a V1 segment is smaller than 4 GiB");
            positions.extend_from_slice(&index.to_be_bytes());
            points.push(IndexPoint {
                first_offset: entry_offset,
                position,
                crc,
            });
            let previous = crc;
            crc = v1::encode(crc, entry, &mut framed);
            crcs.push((previous, crc));
        }
        let started = shared.metrics.disk_write_duration.start();
        let result = self.append_framed(&framed, last).await;
        if result.is_ok() {
            shared.metrics.disk_write_duration.finish(started);
        }
        let result = self.after_write(result).await;
        if result.is_ok() {
            shared.metrics.disk_written(framed.len());
            self.chain = crc;
            self.positions.extend_from_slice(&positions);
            if let Some(checksums) = checksums {
                checksums.extend(&crcs);
            }
            let base = self.active().base_offset();
            let written = self.active().written();
            self.cache_bytes(shared, base, start, &framed);
            let mut state = shared.state.borrow_mut();
            if let Some(info) = state.segments.get_mut(&base) {
                info.written = written;
                for point in points {
                    info.add_point(point);
                }
            }
            state.head = last + 1;
            drop(state);
            shared.head.notify();
        }
        self.framed = framed;
        result
    }

    /// Frames `batch` as one record and writes it at the end of the segment.
    async fn write_batch(
        &mut self,
        shared: &Rc<Shared>,
        batch: &mut BatchBuilder,
    ) -> Result<(), Error> {
        let first = batch.first_offset();
        at_head(shared, first);
        let last = batch
            .last_offset()
            .expect("a batch being written has entries");
        let start = IndexPoint {
            first_offset: first,
            position: self.record.position(),
            crc: self.record.crc(),
        };
        let mut framed = std::mem::take(&mut self.framed);
        framed.clear();
        self.record.write(batch.finish(), &mut framed);
        let started = shared.metrics.disk_write_duration.start();
        let result = self.append_framed(&framed, last).await;
        if result.is_ok() {
            shared.metrics.disk_write_duration.finish(started);
        }
        let result = self.after_write(result).await;
        if result.is_ok() {
            shared.metrics.disk_written(framed.len());
            let base = self.active().base_offset();
            let written = self.active().written();
            self.cache_bytes(shared, base, start.position, &framed);
            let mut state = shared.state.borrow_mut();
            if let Some(info) = state.segments.get_mut(&base) {
                info.written = written;
                info.add_point(start);
            }
            state.head = last + 1;
            drop(state);
            shared.head.notify();
        }
        self.framed = framed;
        result
    }

    /// Appends `framed`, holding entries up to `last`, to the segment being
    /// written, durably.
    async fn append_framed(
        &mut self,
        framed: &[u8],
        last: u64,
    ) -> Result<(), fanwal_segment::SegmentError> {
        #[cfg(test)]
        match repair::meet(&[repair::Fault::Write, repair::Fault::Sync]) {
            Some(repair::Fault::Write) => return Err(repair::injected().into()),
            Some(_) => {
                self.active().append(framed, last).await?;
                return Err(repair::injected().into());
            }
            None => {}
        }
        self.active().append(framed, last).await
    }

    /// Copies written bytes into the cache, into the chunk being filled.
    fn cache_bytes(&mut self, shared: &Rc<Shared>, base: u64, start: u64, mut bytes: &[u8]) {
        let chunk_size = shared.options.chunk_size;
        let mut position = start;
        let now = crate::state::now();
        while !bytes.is_empty() {
            let index = position / chunk_size as u64;
            let in_chunk = usize::try_from(position % chunk_size as u64).expect("inside a chunk");
            let chunk_len = shared.options.chunk_len(index);
            let take = (chunk_len - in_chunk).min(bytes.len());
            let key = ChunkKey::new(base, index);
            let chunk = self.tail_chunk(shared, key, in_chunk, now);
            if let Some(chunk) = &chunk {
                // The writer encoded these bytes: readers needn't check them.
                let from = chunk.len();
                chunk.append(&bytes[..take]);
                chunk.mark_verified(from, chunk.len());
                if chunk.len() == chunk_len {
                    self.tail = None;
                }
            }
            position += take as u64;
            bytes = &bytes[take..];
        }
    }

    /// The chunk to append to at `in_chunk` bytes into chunk `key`: the tail,
    /// a cached copy that ends right there, or a new chunk at a chunk start.
    /// `None` when no chunk fits; the bytes are then read from disk when a
    /// cursor needs them.
    fn tail_chunk(
        &mut self,
        shared: &Rc<Shared>,
        key: ChunkKey,
        in_chunk: usize,
        now: Instant,
    ) -> Option<Rc<Chunk>> {
        let chunk_len = shared.options.chunk_len(key.index());
        if let Some(tail) = &self.tail
            && tail.key() == key
            && tail.len() == in_chunk
        {
            return Some(tail.clone());
        }
        self.tail = None;
        let mut cache = shared.cache.borrow_mut();
        let chunk = match cache.get(key) {
            Some(cached) if cached.len() == in_chunk && cached.capacity() >= chunk_len => cached,
            Some(_) => {
                cache.remove(key);
                if in_chunk != 0 {
                    return None;
                }
                cache.insert(Rc::new(Chunk::with_capacity(key, chunk_len)), now)
            }
            None if in_chunk == 0 => {
                cache.insert(Rc::new(Chunk::with_capacity(key, chunk_len)), now)
            }
            None => return None,
        };
        self.tail = Some(chunk.clone());
        Some(chunk)
    }

    /// Writes the index file of the V1 segment being written, if it holds
    /// entries. Not synced: a lost index is rebuilt from the segment, so a
    /// failed write is only counted.
    async fn write_index(&mut self, shared: &Rc<Shared>) {
        if self.format != Format::V1 || self.positions.is_empty() {
            return;
        }
        let Some(base) = self.active.as_ref().map(Segment::base_offset) else {
            return;
        };
        let file = v1::encode_index(&self.positions);
        if write_v1_index(v1_index_path(&shared.dir, base), file)
            .await
            .is_err()
        {
            shared.metrics.index_write_failed();
        }
    }

    /// Seals the segment being written. A V1 segment's index is written
    /// beside the writer (once the one before is done): readers and recovery
    /// don't need it, and commands wait for it.
    async fn seal_active(&mut self, shared: &Rc<Shared>) -> Result<(), Error> {
        self.start_index(shared).await;
        self.mark_sealed(shared);
        Ok(())
    }

    /// Starts writing the index of the V1 segment being written, beside the
    /// writer, once the index before it is on disk.
    async fn start_index(&mut self, shared: &Rc<Shared>) {
        self.index_written(shared).await;
        if self.format == Format::V1
            && !self.positions.is_empty()
            && let Some(base) = self.active.as_ref().map(Segment::base_offset)
        {
            let file = v1::encode_index(&self.positions);
            let path = v1_index_path(&shared.dir, base);
            self.index_write = Some(compio::runtime::spawn(write_v1_index(path, file)));
        }
    }

    /// Takes back the index [`start_index`](Writer::start_index) wrote for
    /// the segment being written, which goes on: the segment being written
    /// has no index.
    async fn take_back_index(&mut self, shared: &Rc<Shared>) {
        let Some(write) = self.index_write.take() else {
            return;
        };
        let _ = write.await;
        if let Some(base) = self.active.as_ref().map(Segment::base_offset) {
            // One left behind is removed on the next open, which finds it
            // beside the last segment.
            let _ = remove_file_if_exists(&v1_index_path(&shared.dir, base)).await;
        }
    }

    /// Marks the segment being written sealed, its index started.
    fn mark_sealed(&mut self, shared: &Rc<Shared>) {
        let mut old = self.active.take().expect("a segment being written");
        old.seal();
        if let Some(info) = shared
            .state
            .borrow_mut()
            .segments
            .get_mut(&old.base_offset())
        {
            info.active = false;
        }
        // Readers share the file; dropping our handle closes it once they
        // are done.
        drop(old);
        self.positions.clear();
        self.tail = None;
    }

    /// Rolls over to a new segment at `base` for the batch being written.
    /// `false` when the disk had no room for the segment, or making it
    /// failed: the appends not durable are dropped, and the log goes on in
    /// the segment it was writing.
    async fn roll_over_for(&mut self, shared: &Rc<Shared>, base: u64) -> Result<bool, Error> {
        match self.roll_over(shared, base).await {
            Ok(()) => Ok(true),
            Err(Error::DiskFull) => {
                self.disk_full(shared);
                Ok(false)
            }
            Err(Error::WriteFailed(cause)) => {
                self.drop_appends(shared, Dropped::WriteFailed(cause.clone()));
                if !self.damaged() {
                    shared.hooks.push(HookEvent::WriteError(cause));
                }
                Ok(false)
            }
            Err(error) => Err(error),
        }
    }

    /// Makes the file of a new segment at `base` ready, then seals the
    /// segment being written and starts the new one, and wakes the trimmer.
    ///
    /// When the disk has no room for the new file, it fails with
    /// [`Error::DiskFull`] before anything changed, and when making it
    /// fails otherwise with [`Error::WriteFailed`]: the segment being
    /// written stays as it was, and a later roll-over tries again.
    async fn roll_over(&mut self, shared: &Rc<Shared>, base: u64) -> Result<(), Error> {
        // A V1 index is written beside the rest of the roll-over.
        self.start_index(shared).await;
        // A preparation still running is awaited: it has done part of what
        // creating the segment here would do.
        let prepared = match self.next.take() {
            Some(preparing) => next::take(shared, preparing, base).await,
            None => None,
        };
        let path = shared.options.format.segment_path(&shared.dir, base);
        let segment = match prepared {
            Some(file) => self.install(shared, base, file, &path).await,
            None => self.create_segment(shared, base, &path).await,
        };
        #[cfg(test)]
        let segment = match repair::meet(&[repair::Fault::RollOver, repair::Fault::DiskFull]) {
            Some(repair::Fault::DiskFull) => segment.and(Err(Error::Io(io::Error::new(
                io::ErrorKind::StorageFull,
                repair::injected(),
            )))),
            Some(_) => segment.and(Err(Error::Io(repair::injected()))),
            None => segment,
        };
        let segment = match segment {
            Ok(segment) => segment,
            Err(error) => {
                let full = error.is_storage_full();
                let cause = match write_cause(error) {
                    Ok(cause) => cause,
                    Err(error) => {
                        shared.files_changed();
                        return Err(error);
                    }
                };
                // Whatever part of the file was made goes, durably: the
                // segment being written goes on, with no index, and takes
                // the entries the new one would have, so no crash may find
                // the new file beside them. Until it is gone the log takes
                // no appends.
                let removed = match remove_file_if_exists(&path).await {
                    Ok(()) => self.sync_dir(shared).await,
                    Err(error) => Err(Error::Io(error)),
                };
                #[cfg(test)]
                let removed = match repair::meet(&[repair::Fault::Cleanup]) {
                    Some(_) => Err(Error::Io(repair::injected())),
                    None => removed,
                };
                self.take_back_index(shared).await;
                shared.files_changed();
                if let Err(error) = removed {
                    let failure = write_cause(error)
                        .unwrap_or_else(|error| Arc::new(io::Error::other(error)));
                    self.damaged_by(shared, failure, Repair::Remove(path));
                }
                return Err(if full {
                    Error::DiskFull
                } else {
                    Error::WriteFailed(cause)
                });
            }
        };
        let sealed = self.active.as_ref().map(Segment::base_offset);
        self.mark_sealed(shared);
        self.adopt(shared, base, segment);
        shared.files_changed();
        // The trimmer looks at the segment sealed.
        shared.trimmer_wake.notify();
        if let Some(first) = sealed.filter(|first| *first < base) {
            let bytes = shared
                .state
                .borrow()
                .segments
                .get(&first)
                .map_or(0, |info| info.written);
            shared.hooks.push(HookEvent::Seal(SealedSegment {
                first_offset: first,
                last_offset: base - 1,
                bytes,
            }));
        }
        Ok(())
    }

    /// Creates the segment being written at `base`, in the log's format,
    /// reusing a V2 spare file when one is kept. A V1 segment chains from
    /// `chain`.
    async fn start_segment(&mut self, shared: &Rc<Shared>, base: u64) -> Result<(), Error> {
        let path = shared.options.format.segment_path(&shared.dir, base);
        let segment = self.create_segment(shared, base, &path).await?;
        self.adopt(shared, base, segment);
        Ok(())
    }

    /// Creates a segment file with `base` offset at `path`, reusing a V2
    /// spare file when one is kept; its name is durable.
    async fn create_segment(
        &mut self,
        shared: &Rc<Shared>,
        base: u64,
        path: &std::path::Path,
    ) -> Result<AnySegment, Error> {
        let dir = shared.dir.clone();
        let format = shared.options.format;
        let mut spare = None;
        loop {
            let candidate = match format {
                Format::V1 => None,
                Format::V2 => shared.state.borrow_mut().spares.pop(),
            };
            let Some(candidate) = candidate else {
                break;
            };
            // Old fragments carry the old base's log number; a spare with the
            // same one could pass for new data, so it isn't reused.
            if log_number(candidate) == log_number(base) {
                compio::fs::remove_file(spare_path(&dir, candidate)).await?;
                continue;
            }
            spare = Some(spare_path(&dir, candidate));
            break;
        }
        Ok(AnySegment::create(
            &dir,
            path,
            base,
            format.file_len(shared.options.segment_size),
            shared.direct,
            spare.as_deref(),
        )
        .await?)
    }

    /// The segment at `base` in the file made ready for it: renames it to
    /// `path`, and syncs the directory beside the first write.
    async fn install(
        &mut self,
        shared: &Rc<Shared>,
        base: u64,
        file: fanwal_segment::PreparedFile,
        path: &std::path::Path,
    ) -> Result<AnySegment, Error> {
        let segment = file.install(path, base).await?;
        // Runs beside the new segment's first write, which waits for it
        // before anything in the segment is acknowledged.
        let dir = shared.dir.clone();
        self.dir_sync = Some(compio::runtime::spawn(async move { sync_dir(&dir).await }));
        Ok(segment)
    }

    /// Makes `segment`, new at `base` in the log's format, the one being
    /// written.
    fn adopt(&mut self, shared: &Rc<Shared>, base: u64, segment: AnySegment) {
        let format = shared.options.format;
        let mut info = SegmentInfo::sealed(format);
        info.reader = Some(segment.reader());
        info.active = true;
        shared.state.borrow_mut().segments.insert(base, info);
        self.record = RecordWriter::new(log_number(base));
        self.format = format;
        self.positions.clear();
        self.active = Some(segment);
        self.tail = None;
    }

    /// Starts making the next segment file ready once the segment being
    /// written is half full: late enough that the automatic trim of the
    /// last roll-over has left its spare, early enough to be done by the
    /// next roll-over.
    fn prepare_next(&mut self, shared: &Rc<Shared>) {
        if self.next.is_some() || shared.state.borrow().status != Status::Open {
            return;
        }
        let Some(active) = &self.active else {
            return;
        };
        if active.written() >= shared.options.segment_size / 2 {
            self.next = Some(next::prepare(shared));
        }
    }

    /// Removes the segments from `base` on (or after it, without
    /// `including`), with their cached chunks. A V1 segment's index goes
    /// first. The newest goes first: a crash part way through leaves the
    /// older segments, never a hole between segments.
    async fn remove_segments(
        &mut self,
        shared: &Rc<Shared>,
        base: u64,
        including: bool,
    ) -> Result<(), Error> {
        // A V1 index being written goes on disk before its segment goes.
        self.index_written(shared).await;
        let bases: Vec<(u64, PathBuf, Option<PathBuf>)> = {
            let state = shared.state.borrow();
            state
                .segments
                .range(base..)
                .filter(|(candidate, _)| including || **candidate != base)
                .map(|(base, info)| {
                    let segment = info.segment_path(&shared.dir, *base);
                    (*base, segment, info.index_path(&shared.dir, *base))
                })
                .collect()
        };
        for (base, segment, index) in bases.iter().rev() {
            if let Some(index) = index {
                remove_file_if_exists(index).await?;
            }
            // Gone already when a truncate done again after a failure
            // removes the segment it was making, whose file never took its
            // name.
            remove_file_if_exists(segment).await?;
            // Only once its file is gone: a segment whose removal fails
            // stays in the log, readable.
            if self.active.as_ref().map(Segment::base_offset) == Some(*base) {
                self.active = None;
                self.tail = None;
                self.positions.clear();
            }
            shared.state.borrow_mut().segments.remove(base);
            shared.cache.borrow_mut().remove_segment(*base);
        }
        if !bases.is_empty() {
            self.sync_dir(shared).await?;
        }
        Ok(())
    }

    /// Makes `new_head` the next offset.
    ///
    /// It reads what it needs first: a failed read changes nothing
    /// ([`Error::Io`]). A failed write after that leaves the log where the
    /// disk now ends, as reopening it would find, and the log recovers by
    /// making the same changes again; when that fails too, the truncate
    /// fails with [`Error::WriteFailed`], and the recovery finishes it
    /// later.
    ///
    /// With `reset`, the V1 chain seed, it empties the log at `new_head`
    /// instead, wherever the head is: below it, at it or past it.
    async fn truncate(
        &mut self,
        shared: &Rc<Shared>,
        new_head: u64,
        reset: Option<u32>,
    ) -> Result<(), Error> {
        if !self.recover(shared, Retry::AfterBackoff).await? {
            return Err(self.recovering());
        }
        self.flush(shared).await?;
        if self.damaged() {
            // The open batch failed, and so did the recovery after it.
            return Err(self.recovering());
        }
        // Checked again here: the quorum may have moved since the call.
        if let Some(commit) = shared.quorum().filter(|commit| new_head <= *commit) {
            return Err(Error::BelowCommit { commit });
        }
        let head = shared.state.borrow().head;
        let plan = if let Some(chain) = reset {
            Plan {
                new_head,
                cut: Cut::Clear { chain },
            }
        } else {
            if new_head > head {
                return Err(Error::OutOfRange { head });
            }
            if new_head == head {
                return Ok(());
            }
            self.plan(shared, new_head).await?
        };
        let bases: Vec<u64> = shared.state.borrow().segments.keys().copied().collect();
        let Err(error) = self.apply(shared, &plan).await else {
            end_generation(shared, head, new_head);
            return Ok(());
        };
        let cause = write_cause(error)?;
        // The log ends where the disk now does: before the first segment
        // removed, or at the cut.
        let now = {
            let state = shared.state.borrow();
            let removed = bases
                .into_iter()
                .find(|base| !state.segments.contains_key(base));
            removed.map_or(state.head, |removed| removed.min(state.head))
        };
        if now < head {
            end_generation(shared, head, now);
        }
        self.damaged_by(shared, cause, Repair::Truncate(plan));
        if self.recover(shared, Retry::AfterBackoff).await? {
            Ok(())
        } else {
            Err(self.recovering())
        }
    }

    /// What a truncate to `new_head`, below the head, does: read from the
    /// log and its files, which it doesn't change.
    async fn plan(&mut self, shared: &Rc<Shared>, new_head: u64) -> Result<Plan, Error> {
        let first = shared.state.borrow().first_offset;
        let before_v1 = new_head > first && {
            let state = shared.state.borrow();
            state
                .segments
                .range(..new_head)
                .next_back()
                .is_some_and(|(_, info)| info.v0)
        };
        let cut = if new_head <= first {
            Cut::Clear { chain: 0 }
        } else if before_v1 {
            self.plan_v0(shared, new_head).await?
        } else {
            let (base, format) = {
                let state = shared.state.borrow();
                let (base, info) = state
                    .segments
                    .range(..=new_head)
                    .next_back()
                    .expect("a segment holds every offset from the first");
                (*base, info.format)
            };
            if format == Format::V1 {
                self.plan_v1(shared, new_head).await?
            } else if base == new_head {
                Cut::Restart { base }
            } else {
                self.plan_segment(shared, base, new_head).await?
            }
        };
        Ok(Plan { new_head, cut })
    }

    /// Changes the files and the log as `plan` says. Every step can be done
    /// again, so after a failure part way, applying the plan again finishes
    /// the truncate.
    async fn apply(&mut self, shared: &Rc<Shared>, plan: &Plan) -> Result<(), Error> {
        #[cfg(test)]
        if repair::meet(&[repair::Fault::Truncate]).is_some() {
            return Err(Error::Io(repair::injected()));
        }
        let new_head = plan.new_head;
        match &plan.cut {
            Cut::Clear { chain } => self.clear(shared, new_head, *chain).await,
            Cut::V0 {
                base,
                cut,
                positions,
                old_end,
            } => {
                self.cut_v0(shared, new_head, *base, *cut, positions, *old_end)
                    .await
            }
            Cut::V1 {
                base,
                cut,
                crc,
                positions,
                old_end,
            } => {
                let point = IndexPoint {
                    first_offset: new_head,
                    position: *cut,
                    crc: *crc,
                };
                self.cut_v1(shared, *base, point, positions, *old_end).await
            }
            Cut::Restart { base } => {
                self.remove_segments(shared, *base, true).await?;
                self.start_segment(shared, new_head).await
            }
            Cut::Segment {
                base,
                cut,
                kept,
                end,
            } => self.cut_segment(shared, *base, *cut, kept, *end).await,
        }
    }

    /// Removes every segment and starts the log at `head`, a V1 chain from
    /// `chain`.
    ///
    /// The new segment is made first, under its reset name, durable: from
    /// then on emptying the log is decided, and opening the log after a crash
    /// finishes it. The old segments go next, newest first, and the new
    /// one takes its name last. A crash before that leaves the old
    /// entries, or fewer of them; never an empty directory, which would
    /// reopen as a new log at 0.
    async fn clear(&mut self, shared: &Rc<Shared>, head: u64, chain: u32) -> Result<(), Error> {
        let format = shared.options.format;
        let pending = format.reset_path(&shared.dir, head);
        let segment = self.create_segment(shared, head, &pending).await?;
        self.remove_segments(shared, 0, true).await?;
        compio::fs::rename(&pending, format.segment_path(&shared.dir, head)).await?;
        self.sync_dir(shared).await?;
        self.chain = chain;
        self.adopt(shared, head, segment);
        shared.state.borrow_mut().first_offset = head;
        Ok(())
    }

    /// Plans a truncate so that `new_head` is next, where `new_head - 1` is
    /// in a V1 segment: finds the record of `new_head - 1`, the entries'
    /// positions up to it, and where the data ends now.
    async fn plan_v1(&mut self, shared: &Rc<Shared>, new_head: u64) -> Result<Cut, Error> {
        let options = &shared.options;
        let last = new_head - 1;
        let (base, reader) = {
            let state = shared.state.borrow();
            let (base, info) = state
                .segments
                .range(..=last)
                .next_back()
                .expect("a segment holds every offset from the first");
            (*base, info.reader.clone())
        };
        let path = Format::V1.segment_path(&shared.dir, base);
        let reader = match reader {
            Some(reader) => reader,
            None => SegmentReader::open(&path, shared.direct).await?,
        };
        let corrupt = |position| Error::Corrupt {
            segment: base,
            position,
        };
        let active = self.active.as_ref().map(Segment::base_offset) == Some(base);
        let (record, positions, old_end) = if active {
            let entry = usize::try_from(last - base).expect("an entry count");
            let at = v1::index_position(&self.positions, entry).ok_or(corrupt(0))?;
            let mut scanner =
                V1Scanner::new(reader, options.chunk_size, u64::MAX, at.into(), last, 0);
            let V1Scan::Record(record) = scanner.next().await? else {
                return Err(corrupt(at.into()));
            };
            let (reads, bytes) = scanner.reads();
            shared.metrics.disk_read(reads, bytes);
            let mut positions = self.positions.clone();
            positions.truncate(4 * (entry + 1));
            (record, positions, self.active().written())
        } else {
            let limit = reader.file_len().await?;
            let mut scanner = V1Scanner::new(reader, options.chunk_size, limit, 0, base, 0);
            let mut positions = Vec::new();
            let mut found = None;
            loop {
                match scanner.next().await? {
                    V1Scan::Record(record) if record.offset <= last => {
                        let at = u32::try_from(record.position).map_err(|_| corrupt(0))?;
                        positions.extend_from_slice(&at.to_be_bytes());
                        found = Some(record);
                    }
                    V1Scan::Record(_) => {}
                    V1Scan::End | V1Scan::Bad => break,
                }
            }
            let record = found
                .filter(|record| record.offset == last)
                .ok_or(corrupt(scanner.position()))?;
            let (reads, bytes) = scanner.reads();
            shared.metrics.disk_read(reads, bytes);
            (record, positions, scanner.position())
        };
        Ok(Cut::V1 {
            base,
            cut: record.end(),
            crc: record.crc,
            positions,
            old_end,
        })
    }

    /// Truncates so that `cut.first_offset` is next, cutting the V1 segment
    /// with `base` at `cut.position`, after the record of the entry before:
    /// removes the segments after it, zeroes it from the cut up to
    /// `old_end`, where its data ended, and continues writing it, chaining
    /// from that record's CRC (`cut.crc`), with `positions` as its index. A
    /// log that writes V2 seals it again and starts a V2 segment at the new
    /// head.
    async fn cut_v1(
        &mut self,
        shared: &Rc<Shared>,
        base: u64,
        cut: IndexPoint,
        positions: &[u8],
        old_end: u64,
    ) -> Result<(), Error> {
        let options = &shared.options;
        let new_head = cut.first_offset;
        let last = new_head - 1;
        let path = Format::V1.segment_path(&shared.dir, base);
        self.remove_segments(shared, base, false).await?;
        let mut segment = match self.active.take() {
            Some(active) if active.base_offset() == base => active,
            _ => {
                remove_file_if_exists(&v1_index_path(&shared.dir, base)).await?;
                AnySegment::open(
                    &path,
                    base,
                    Format::V1.file_len(options.segment_size),
                    shared.direct,
                )
                .await?
            }
        };
        let zeros =
            usize::try_from(old_end.saturating_sub(cut.position)).expect("inside a segment");
        // The segment ends at the cut from here on, whatever fails next.
        {
            let mut state = shared.state.borrow_mut();
            state.head = new_head;
            state.next_offset = new_head;
        }
        segment.truncate(cut.position, zeros, Some(last)).await?;
        self.chain = cut.crc;
        positions.clone_into(&mut self.positions);
        self.format = Format::V1;
        self.reopen_at(shared, &segment, base, cut.position).await?;
        self.active = Some(segment);
        if options.format == Format::V2 {
            self.seal_active(shared).await?;
            self.start_segment(shared, new_head).await?;
        }
        Ok(())
    }

    /// Plans a truncate so that `new_head` is next, where `new_head - 1` is
    /// in a segment of the format before V1: finds where the record of
    /// `new_head - 1` ends, the entries' positions up to it, and where the
    /// data ends now.
    async fn plan_v0(&mut self, shared: &Rc<Shared>, new_head: u64) -> Result<Cut, Error> {
        let options = &shared.options;
        let last = new_head - 1;
        let (base, reader) = {
            let state = shared.state.borrow();
            let (base, info) = state
                .segments
                .range(..=last)
                .next_back()
                .expect("a segment holds every offset from the first");
            (*base, info.reader.clone())
        };
        let path = v0_segment_path(&shared.dir, base);
        let reader = match reader {
            Some(reader) => reader,
            None => SegmentReader::open(&path, shared.direct).await?,
        };
        let corrupt = |position| Error::Corrupt {
            segment: base,
            position,
        };
        let limit = reader.file_len().await?;
        let mut scanner = V1Scanner::new(reader, options.chunk_size, limit, 0, base, 0).v0();
        let mut positions = Vec::new();
        let mut found = None;
        while let V1Scan::Record(record) = scanner.next().await? {
            if record.offset <= last {
                let at = u32::try_from(record.position).map_err(|_| corrupt(0))?;
                positions.extend_from_slice(&at.to_be_bytes());
                found = Some(record);
            }
        }
        let (reads, bytes) = scanner.reads();
        shared.metrics.disk_read(reads, bytes);
        let cut = found
            .filter(|record| record.offset == last)
            .ok_or(corrupt(scanner.position()))?
            .end();
        Ok(Cut::V0 {
            base,
            cut,
            positions,
            old_end: scanner.position(),
        })
    }

    /// Truncates so that `new_head` is next, where `new_head - 1` is in the
    /// segment with `base`, of the format before V1, its record ending at
    /// `cut`. fanwal never writes that format (the Go WAL would go on
    /// writing the segment): it removes the segments after that one, zeroes
    /// it from the cut up to `old_end`, where its data ended, and rewrites
    /// its index (`positions`), both durably, then starts a segment in the
    /// log's format at `new_head`, whose V1 chain starts from 0.
    ///
    /// A crash part way leaves the log as it was or shorter, never with a
    /// hole; when it leaves the segment last, opening seals it again from
    /// its data.
    async fn cut_v0(
        &mut self,
        shared: &Rc<Shared>,
        new_head: u64,
        base: u64,
        cut: u64,
        positions: &[u8],
        old_end: u64,
    ) -> Result<(), Error> {
        let options = &shared.options;
        let last = new_head - 1;
        let path = v0_segment_path(&shared.dir, base);
        self.remove_segments(shared, base, false).await?;
        {
            let mut state = shared.state.borrow_mut();
            state.head = new_head;
            state.next_offset = new_head;
            if let Some(info) = state.segments.get_mut(&base) {
                info.index.retain(|point| point.first_offset <= last);
            }
        }
        shared
            .cache
            .borrow_mut()
            .remove_from(base, cut / options.chunk_size_u64());
        if old_end > cut {
            let zeros = usize::try_from(old_end - cut).expect("inside a segment");
            zero_durably(&path, cut, zeros).await?;
        }
        write_index_file_durable(
            &v0_index_path(&shared.dir, base),
            v0::encode_index(positions),
        )
        .await?;
        self.chain = 0;
        self.start_segment(shared, new_head).await
    }

    /// Makes the segment with `base`, cut at `position`, the one being
    /// written: its state, its cached chunks, and the chunk the cut falls
    /// in, read back so the writer can fill it.
    async fn reopen_at(
        &mut self,
        shared: &Rc<Shared>,
        segment: &AnySegment,
        base: u64,
        position: u64,
    ) -> Result<(), Error> {
        let options = &shared.options;
        let chunk_size = options.chunk_size as u64;
        shared
            .cache
            .borrow_mut()
            .remove_from(base, position / chunk_size);
        {
            let mut state = shared.state.borrow_mut();
            let info = state
                .segments
                .get_mut(&base)
                .expect("the segment being cut");
            info.active = true;
            info.file_len = None;
            info.written = position;
            info.reader = Some(segment.reader());
            info.index.retain(|point| point.position < position);
        }
        self.tail = None;
        let index = position / chunk_size;
        let in_chunk = usize::try_from(position % chunk_size).expect("inside a chunk");
        // Past the segment size (a file written with a larger one) the writer
        // has no room left: it rolls over at its next append.
        if in_chunk > 0 && position < options.segment_size {
            let mut bytes = segment
                .reader()
                .read(index * chunk_size, options.chunk_len(index))
                .await?;
            shared.metrics.disk_read(1, bytes.len() as u64);
            bytes.truncate(in_chunk);
            let chunk = Rc::new(Chunk::from_vec(ChunkKey::new(base, index), bytes));
            let chunk = shared.cache.borrow_mut().insert(chunk, crate::state::now());
            self.tail = Some(chunk);
        }
        Ok(())
    }

    /// Plans a truncate inside the V2 segment with `base`: finds the record
    /// holding `new_head`, the entries of that record before `new_head`,
    /// and where the segment's data ends.
    async fn plan_segment(
        &mut self,
        shared: &Rc<Shared>,
        base: u64,
        new_head: u64,
    ) -> Result<Cut, Error> {
        let options = &shared.options;
        let (reader, from, end) = {
            let state = shared.state.borrow();
            let info = state
                .segments
                .get(&base)
                .expect("the segment holding the offset");
            let from = info.point_for(new_head).unwrap_or(IndexPoint::start(base));
            // Where its data ends: known once this process wrote it, else
            // anywhere up to the end of its file.
            let end = (info.written > 0).then_some(info.written);
            (info.reader.clone(), from, end)
        };
        let reader = match reader {
            Some(reader) => reader,
            None => SegmentReader::open(&segment_path(&shared.dir, base), shared.direct).await?,
        };
        // A file written with a larger segment size holds data past it.
        let extent = options.segment_size.max(reader.file_len().await?);
        let end = end.unwrap_or(extent);
        let mut scanner = Scanner::new(reader, base, options.chunk_size, extent, from, 0);
        let (cut, kept) = loop {
            let Some(record) = scanner.next_record().await? else {
                return Err(Error::Corrupt {
                    segment: base,
                    position: scanner.end().0,
                });
            };
            let batch = decode_batch(&record.payload).map_err(|_| Error::Corrupt {
                segment: base,
                position: record.start.position,
            })?;
            let count = batch.entries.len() as u64;
            if new_head < batch.first_offset + count {
                let mut cut = record.start;
                cut.first_offset = batch.first_offset;
                let keep = usize::try_from(new_head - batch.first_offset).expect("a count");
                let kept: Vec<Vec<u8>> = batch.entries[..keep]
                    .iter()
                    .map(|range| record.payload[range.clone()].to_vec())
                    .collect();
                break (cut, kept);
            }
        };
        let (reads, bytes) = scanner.reads();
        shared.metrics.disk_read(reads, bytes);
        Ok(Cut::Segment {
            base,
            cut,
            kept,
            end,
        })
    }

    /// Truncates inside the V2 segment with `base` at the record at `cut`,
    /// keeping `kept`, the record's entries before the new head; the
    /// segment's data ends at `end`.
    async fn cut_segment(
        &mut self,
        shared: &Rc<Shared>,
        base: u64,
        cut: IndexPoint,
        kept: &[Vec<u8>],
        end: u64,
    ) -> Result<(), Error> {
        let options = &shared.options;
        self.remove_segments(shared, base, false).await?;
        if !kept.is_empty() {
            return self.cut_keeping(shared, base, cut, kept, end).await;
        }
        let mut segment = match self.active.take() {
            Some(active) if active.base_offset() == base => active,
            _ => {
                AnySegment::open(
                    &segment_path(&shared.dir, base),
                    base,
                    options.segment_size,
                    shared.direct,
                )
                .await?
            }
        };
        let last = cut.first_offset.checked_sub(1).filter(|last| *last >= base);
        // The segment ends at the cut from here on, whatever fails next.
        {
            let mut state = shared.state.borrow_mut();
            state.head = cut.first_offset;
            state.next_offset = cut.first_offset;
        }
        // Every old byte after the cut is zeroed, not only the next header:
        // a record written there again with the same bytes would otherwise
        // chain on to the old records after it, and reopening would bring
        // back entries the truncate dropped.
        let old = usize::try_from(end.saturating_sub(cut.position)).expect("inside a segment");
        let zeros = old.max(end_marker_len(cut.position));
        segment.truncate(cut.position, zeros, last).await?;
        self.record = RecordWriter::resume(log_number(base), cut.position, cut.crc);
        self.format = Format::V2;
        self.reopen_at(shared, &segment, base, cut.position).await?;
        self.active = Some(segment);
        Ok(())
    }

    /// Truncates inside the batch at `cut` in the segment with `base`,
    /// keeping `kept`, the batch's entries before the new head.
    ///
    /// The batch stays on disk until they are durable in a file of their
    /// own: a segment starting at the batch's first offset, written at
    /// [`cut_path`] and then renamed into place. Readers move on to the
    /// next segment at its base, so the old batch is never read again;
    /// when the batch starts its segment, the new file replaces that one.
    /// A crash before the rename leaves the batch whole: the truncate
    /// didn't happen, and opening the log removes the file. Once the new
    /// segment has its name, the old one is zeroed from the batch on (up to
    /// `end`, where its data ends), so that removing the new one later never
    /// shows the old batch again.
    async fn cut_keeping(
        &mut self,
        shared: &Rc<Shared>,
        base: u64,
        cut: IndexPoint,
        kept: &[Vec<u8>],
        end: u64,
    ) -> Result<(), Error> {
        let first = cut.first_offset;
        let pending = cut_path(&shared.dir);
        remove_file_if_exists(&pending).await?;
        let segment = self.create_segment(shared, first, &pending).await?;
        // The old segment ends before the batch from here on: sealed, or
        // replaced when the batch starts it.
        let old = match self.active.take() {
            Some(active) if active.base_offset() == base => Some(active),
            other => {
                self.active = other;
                None
            }
        };
        if old.is_some() {
            self.tail = None;
        }
        {
            let chunk = cut.position / shared.options.chunk_size_u64();
            let mut cache = shared.cache.borrow_mut();
            let mut state = shared.state.borrow_mut();
            if first == base {
                cache.remove_segment(base);
            } else {
                cache.remove_from(base, chunk);
                if let Some(info) = state.segments.get_mut(&base) {
                    info.active = false;
                    info.index.retain(|point| point.position < cut.position);
                }
            }
            state.head = first;
            state.next_offset = first;
        }
        self.adopt(shared, first, segment);
        let mut batch = BatchBuilder::new(first);
        for entry in kept {
            batch.push(entry);
        }
        self.write_batch(shared, &mut batch).await?;
        compio::fs::rename(&pending, segment_path(&shared.dir, first)).await?;
        self.sync_dir(shared).await?;
        if first > base {
            let mut old = match old {
                Some(old) => old,
                None => {
                    AnySegment::open(
                        &segment_path(&shared.dir, base),
                        base,
                        shared.options.segment_size,
                        shared.direct,
                    )
                    .await?
                }
            };
            let zeros =
                usize::try_from(end.saturating_sub(cut.position)).expect("inside a segment");
            let zeros = zeros.max(end_marker_len(cut.position));
            old.truncate(cut.position, zeros, Some(first - 1)).await?;
            old.seal();
        }
        Ok(())
    }

    /// Deletes the sealed segments whose entries are all below `before`, in
    /// order. A V1 segment's index goes first; V1 files are never kept as
    /// spares. A segment whose file can't be removed goes back into the log,
    /// and the trim stops there: a later trim removes it before the segments
    /// after it, so the files on disk never have a hole.
    async fn trim(&mut self, shared: &Rc<Shared>, before: u64) -> Result<(), Error> {
        // A V1 index being written goes on disk before its segment goes.
        self.index_written(shared).await;
        let victims: Vec<(u64, Format)> = {
            let state = shared.state.borrow();
            state
                .segments
                .iter()
                .filter(|(base, info)| {
                    !info.active
                        && state
                            .next_segment(**base)
                            .is_some_and(|next| next <= before)
                })
                .map(|(base, info)| (*base, info.format))
                .collect()
        };
        if victims.is_empty() {
            return Ok(());
        }
        for (base, format) in &victims {
            // The segment and the first offset change together, before any
            // await: a cursor that reads in between must never be told to
            // go back to an offset whose segment is already gone.
            let (info, keep) = {
                let mut state = shared.state.borrow_mut();
                let info = state.segments.remove(base).expect("a listed segment");
                state.first_offset = *state
                    .segments
                    .keys()
                    .next()
                    .expect("the segment being written is never trimmed");
                let keep =
                    *format == Format::V2 && state.spares.len() < shared.options.recycle_segments;
                (info, keep)
            };
            shared.cache.borrow_mut().remove_segment(*base);
            if let Err(error) = self.remove_trimmed(shared, *base, &info, keep).await {
                let mut state = shared.state.borrow_mut();
                state.segments.insert(*base, info);
                state.first_offset = *base;
                drop(state);
                shared.head.notify();
                return Err(error);
            }
        }
        self.sync_dir(shared).await?;
        shared.head.notify();
        Ok(())
    }

    /// Removes the files of the trimmed segment with `base`, keeping the
    /// segment file as a spare when `keep`.
    async fn remove_trimmed(
        &self,
        shared: &Rc<Shared>,
        base: u64,
        info: &SegmentInfo,
        keep: bool,
    ) -> Result<(), Error> {
        let path = info.segment_path(&shared.dir, base);
        if let Some(index) = info.index_path(&shared.dir, base) {
            remove_file_if_exists(&index).await?;
        }
        if keep {
            compio::fs::rename(&path, spare_path(&shared.dir, base)).await?;
            shared.state.borrow_mut().spares.push(base);
        } else {
            compio::fs::remove_file(&path).await?;
        }
        Ok(())
    }
}

/// Runs `writer` in a task of its own and waits for it, so that a panic in
/// it is read here, never left for the runtime to report as unhandled: the
/// writer's `Drop` has stopped the log by then, and this makes sure of it.
/// Dropping the returned future (with the log's last handle) cancels the
/// writer.
pub(crate) async fn supervise(writer: Writer) {
    let shared = writer.shared.clone();
    let task = compio::runtime::spawn(writer.run());
    if let Err(compio::runtime::JoinError::Panicked(_)) = task.await
        && let Some(shared) = shared.upgrade()
    {
        writer_stopped(&shared, None);
    }
}

impl Drop for Writer {
    /// A writer dropped before it returned panicked: the runtime caught the
    /// panic and dropped its task (or the runtime shut down with the log
    /// open). The log stops, and every call after gets [`Error::Failed`].
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        if let Some(shared) = self.shared.upgrade() {
            writer_stopped(&shared, self.in_flight.take());
        }
    }
}

/// Stops the log whose writer is gone: the appends not durable, the
/// command it was running (`in_flight`) and the commands waiting for it
/// fail, and so does every call after.
///
/// It runs while the runtime drops the panicked task, where a panic would
/// abort the process, so it doesn't panic: a state still borrowed (it
/// can't be, as unwinding released every borrow) is left as it is.
fn writer_stopped(shared: &Rc<Shared>, in_flight: Option<Rc<Reply<Result<(), Error>>>>) {
    let Ok(mut state) = shared.state.try_borrow_mut() else {
        return;
    };
    let stopped = state.fail(Arc::new(io::Error::other("the log's writer task panicked")));
    state.writer_stopped = true;
    state.truncating = false;
    let commands: Vec<Command> = state.commands.drain(..).collect();
    let failed = state.failed();
    drop(state);
    let waiting = commands.iter().filter_map(Command::reply);
    for reply in in_flight.iter().chain(waiting) {
        reply.send(Err(failed.duplicate()));
    }
    shared.head.notify();
    if let Some(cause) = stopped {
        shared.hooks.push(HookEvent::Failed(cause));
    }
}

/// Checks that a batch starting at `first` is written at the head. Writing
/// it past the head would move the head over offsets never written, and
/// their appends would resolve as durable: the writer stops (and the log
/// fails) instead.
///
/// # Panics
///
/// When `first` isn't the head: a bug.
fn at_head(shared: &Shared, first: u64) {
    let head = shared.state.borrow().head;
    assert_eq!(
        first, head,
        "a batch is written at the head, or the entries from {head} to {first} would never be"
    );
}

/// Ends the log's generation, whose head was `ended`, and continues at
/// `head`: appends of the old generation below `ended` were durable, and
/// what was open is dropped.
fn end_generation(shared: &Rc<Shared>, ended: u64, head: u64) {
    let mut state = shared.state.borrow_mut();
    state.ended_heads.push(ended);
    state.generation += 1;
    state.open_batch = None;
    state.open_checksums = None;
    state.head = head;
    state.next_offset = head;
}

/// Writes `len` zeros at `at` in the file at `path`, and syncs them.
async fn zero_durably(path: &std::path::Path, at: u64, len: usize) -> Result<(), Error> {
    use compio::io::AsyncWriteAtExt;

    let mut file = compio::fs::OpenOptions::new()
        .write(true)
        .open(path)
        .await?;
    let compio::BufResult(result, _) = file.write_all_at(vec![0; len], at).await;
    result?;
    file.sync_data().await?;
    file.close().await?;
    Ok(())
}

/// Writes a V1 index file. A failed write removes what it left, if it can,
/// so that no reader of the directory finds a torn index.
async fn write_v1_index(path: PathBuf, file: Vec<u8>) -> std::io::Result<()> {
    let written = write_index_file(&path, file).await;
    if written.is_err() {
        let _ = remove_file_if_exists(&path).await;
    }
    written
}

#[cfg(test)]
#[path = "../tests/write/writer.rs"]
mod tests;
