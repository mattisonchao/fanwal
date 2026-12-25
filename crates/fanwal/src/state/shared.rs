use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::io;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::rc::{Rc, Weak};
use std::sync::Arc;

use compio::runtime::JoinHandle;
use fanwal_cache::{Chunk, ChunkKey};
use fanwal_codec::{BLOCK_SIZE, BatchBuilder, chain_seed, log_number};
use fanwal_segment::{SegmentReader, v0_index_path, v0_segment_path, v1_index_path};

use crate::error::Error;
use crate::log::{Format, HookQueue, Options, Recovery, Watches};
use crate::metrics::{LogCache, LogMetrics};
use crate::read::LoadSlot;
use crate::state::{Checksums, Reply, Signal};

/// What every handle of a log shares: the state, the cache, and the signals
/// between the writer coroutine, appends and cursors.
pub(crate) struct Shared {
    pub(crate) dir: PathBuf,
    pub(crate) options: Options,
    /// The largest entry `append` takes.
    pub(crate) max_entry: usize,
    pub(crate) direct: bool,
    pub(crate) state: RefCell<State>,
    pub(crate) cache: RefCell<LogCache>,
    pub(crate) metrics: LogMetrics,
    /// What opening the log found and did.
    pub(crate) recovery: Recovery,
    /// The commit watches the log holds, until it closes.
    pub(crate) watches: RefCell<Option<Watches>>,
    /// The application's hooks and their queue.
    pub(crate) hooks: Rc<HookQueue>,
    /// The task that runs the queued hooks, with hooks.
    pub(crate) hook_task: RefCell<Option<JoinHandle<()>>>,
    /// The head moved, or the log's status, segments or generation changed.
    pub(crate) head: Rc<Signal>,
    /// Wakes the writer coroutine.
    pub(crate) work: Rc<Signal>,
    /// The writer coroutine; dropping it with the last handle stops it.
    pub(crate) task: RefCell<Option<JoinHandle<()>>>,
    /// The trimmer, with an applied watch; dropping it with the last handle
    /// stops it.
    pub(crate) trimmer: RefCell<Option<JoinHandle<()>>>,
    /// Wakes the trimmer: a segment was sealed, the log was truncated or
    /// trimmed, or it closes.
    pub(crate) trimmer_wake: Rc<Signal>,
    /// The log is closing: the trimmer stops.
    pub(crate) trimmer_stop: Cell<bool>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Status {
    Open,
    /// The log stopped for good (a writer panic, corruption found while
    /// writing, a broken invariant); no more appends.
    Failed,
    Closed,
}

pub(crate) struct State {
    pub(crate) status: Status,
    /// Why the log stopped, once its status is [`Status::Failed`].
    pub(crate) failure: Option<Arc<io::Error>>,
    /// The writer task ended without closing the log (it panicked): no one
    /// runs commands any more.
    pub(crate) writer_stopped: bool,
    pub(crate) first_offset: u64,
    /// The offset the next durable entry gets.
    pub(crate) head: u64,
    /// The offset the next append gets.
    pub(crate) next_offset: u64,
    /// Appends not taken by the writer yet.
    pub(crate) open_batch: Option<BatchBuilder>,
    /// In V1, the CRCs of the open batch's records, for its appends; set and
    /// cleared with `open_batch`.
    pub(crate) open_checksums: Option<Rc<Checksums>>,
    pub(crate) segments: BTreeMap<u64, SegmentInfo>,
    /// Base offsets of the spare files kept for reuse.
    pub(crate) spares: Vec<u64>,
    /// The next segment file is ready and waits for a roll-over: a spare
    /// taken from `spares`, or a new file.
    pub(crate) next_file: bool,
    pub(crate) commands: VecDeque<Command>,
    /// Bumped by each truncate; appends, cursors and automatic
    /// trims from an older generation check what changed.
    pub(crate) generation: u64,
    /// For each ended generation, the head when it ended: every offset below
    /// it was durable.
    pub(crate) ended_heads: Vec<u64>,
    /// The generations that ended because a write failed, or the disk had
    /// no room for the next segment, with why: their appends not durable
    /// fail with [`Error::WriteFailed`] or [`Error::DiskFull`].
    pub(crate) dropped_generations: Vec<(u64, Dropped)>,
    /// A truncate is in progress; cursors wait for it.
    pub(crate) truncating: bool,
    /// Truncates called and not finished: appends made meanwhile
    /// would be dropped by them, so they fail at once.
    pub(crate) rewinds: usize,
    /// A delete closed the log: a delete through another handle finishes
    /// it.
    pub(crate) deleting: bool,
    pub(crate) loading: HashMap<ChunkKey, Rc<LoadSlot>>,
    /// Records joined from fragments in several blocks, by generation,
    /// segment and position, so cursors that reach one after another share
    /// its bytes instead of joining it again. Held weakly: a record lives as
    /// long as a cursor holds its entries.
    pub(crate) joined: HashMap<(u64, u64, u64), Joined>,
}

impl State {
    /// Stops the log with `cause`, unless it stopped already (the first
    /// cause is kept): no more appends, and the appends not yet durable
    /// fail. Returns the cause when this call stopped the log.
    pub(crate) fn fail(&mut self, cause: Arc<io::Error>) -> Option<Arc<io::Error>> {
        let stopped = (self.status != Status::Failed).then(|| {
            self.status = Status::Failed;
            self.failure = Some(cause.clone());
            cause
        });
        self.open_batch = None;
        self.open_checksums = None;
        stopped
    }

    /// The error every call on the stopped log gets.
    pub(crate) fn failed(&self) -> Error {
        Error::Failed(
            self.failure
                .clone()
                .expect("a failed log keeps the cause it failed with"),
        )
    }

    /// Why an entry of `generation`, which ended before the entry was
    /// durable, never will be: a write failed, the disk was full, or a
    /// truncate dropped it.
    pub(crate) fn dropped(&self, generation: u64) -> Error {
        match self
            .dropped_generations
            .iter()
            .find(|(ended, _)| *ended == generation)
        {
            Some((_, Dropped::DiskFull)) => Error::DiskFull,
            Some((_, Dropped::WriteFailed(cause))) => Error::WriteFailed(cause.clone()),
            None => Error::OutOfRange { head: self.head },
        }
    }

    /// The base offset of the segment after `base`.
    pub(crate) fn next_segment(&self, base: u64) -> Option<u64> {
        self.segments
            .range(base.saturating_add(1)..)
            .next()
            .map(|(base, _)| *base)
    }
}

/// Why the appends of a generation that ended were dropped, when it wasn't
/// a truncate.
#[derive(Clone, Debug)]
pub(crate) enum Dropped {
    /// The disk had no room for the next segment.
    DiskFull,
    /// A write or sync failed, with this cause.
    WriteFailed(Arc<io::Error>),
}

pub(crate) struct SegmentInfo {
    pub(crate) format: Format,
    /// Opened on the first read of a segment found on disk.
    pub(crate) reader: Option<SegmentReader>,
    /// For the segment being written, the bytes written and durable.
    pub(crate) written: u64,
    pub(crate) active: bool,
    /// Sparse positions where reading can start: about one per block.
    pub(crate) index: Vec<IndexPoint>,
    /// A sealed V1 segment whose index couldn't be read or rebuilt: reading
    /// it fails.
    pub(crate) damaged: bool,
    /// A sealed segment of the Go WAL's format before V1 (`.txn`), read as
    /// a V1 one with V0 records: always sealed, never written.
    pub(crate) v0: bool,
    /// A sealed segment's file length, read on its first load: a log
    /// reopened with another `segment_size` keeps files of the old one.
    pub(crate) file_len: Option<u64>,
}

impl SegmentInfo {
    pub(crate) fn sealed(format: Format) -> SegmentInfo {
        SegmentInfo {
            format,
            damaged: false,
            v0: false,
            file_len: None,
            reader: None,
            written: 0,
            active: false,
            index: Vec::new(),
        }
    }

    /// A sealed segment of the format before V1.
    pub(crate) fn sealed_v0() -> SegmentInfo {
        let mut info = SegmentInfo::sealed(Format::V1);
        info.v0 = true;
        info
    }

    /// The path of the segment with `base` in `dir`.
    pub(crate) fn segment_path(&self, dir: &Path, base: u64) -> PathBuf {
        if self.v0 {
            v0_segment_path(dir, base)
        } else {
            self.format.segment_path(dir, base)
        }
    }

    /// The path of the index file of the segment with `base` in `dir`, for
    /// the formats that have one.
    pub(crate) fn index_path(&self, dir: &Path, base: u64) -> Option<PathBuf> {
        match (self.v0, self.format) {
            (true, _) => Some(v0_index_path(dir, base)),
            (false, Format::V1) => Some(v1_index_path(dir, base)),
            (false, Format::V2) => None,
        }
    }

    /// Adds a point after the last one, unless it is in the same block.
    pub(crate) fn add_point(&mut self, point: IndexPoint) {
        let block = |position: u64| position / BLOCK_SIZE as u64;
        let new = match self.index.last() {
            None => true,
            Some(last) => {
                point.position > last.position && block(point.position) != block(last.position)
            }
        };
        if new {
            self.index.push(point);
        }
    }

    /// The point where reading the segment with `base` starts.
    pub(crate) fn start(&self, base: u64) -> IndexPoint {
        match self.format {
            Format::V1 => IndexPoint {
                first_offset: base,
                position: 0,
                crc: 0,
            },
            Format::V2 => IndexPoint::start(base),
        }
    }

    /// The last point at or before `offset`.
    pub(crate) fn point_for(&self, offset: u64) -> Option<IndexPoint> {
        let after = self
            .index
            .partition_point(|point| point.first_offset <= offset);
        after.checked_sub(1).map(|at| self.index[at])
    }
}

/// A position where a record starts (or the padding just before it), with
/// the chain value there and the record's first offset. In V1 the chain
/// value is the record's previous CRC, which reading doesn't need.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct IndexPoint {
    pub(crate) first_offset: u64,
    pub(crate) position: u64,
    pub(crate) crc: u32,
}

impl IndexPoint {
    /// The start of the V2 segment with `base` offset.
    pub(crate) fn start(base: u64) -> IndexPoint {
        IndexPoint {
            first_offset: base,
            position: 0,
            crc: chain_seed(log_number(base)),
        }
    }
}

/// A request to the writer coroutine.
pub(crate) enum Command {
    /// Makes `head` the next offset. With `reset`, the V1 chain seed: a
    /// reset, which empties the log at `head` wherever the head is.
    Truncate {
        head: u64,
        reset: Option<u32>,
        reply: Rc<Reply<Result<(), Error>>>,
    },
    Trim(u64, Rc<Reply<Result<(), Error>>>),
    /// An automatic trim of the sealed segments wholly below `before`, whose
    /// `before_trim` hook has run, never past the applied offset: skipped if
    /// the log is no longer at `generation`.
    AutoTrim {
        before: u64,
        generation: u64,
    },
    Close {
        delete: bool,
        reply: Rc<Reply<Result<(), Error>>>,
    },
    /// Makes the writer panic, to test what a panic in it does.
    #[cfg(any(test, compio_sim))]
    Panic,
}

impl Command {
    /// Where the command's caller waits for its result, if it waits.
    pub(crate) fn reply(&self) -> Option<&Rc<Reply<Result<(), Error>>>> {
        match self {
            Command::Truncate { reply, .. }
            | Command::Trim(_, reply)
            | Command::Close { reply, .. } => Some(reply),
            Command::AutoTrim { .. } => None,
            #[cfg(any(test, compio_sim))]
            Command::Panic => None,
        }
    }
}

/// A record a cursor joined from its fragments, which the cursors after it
/// share.
pub(crate) struct Joined {
    /// The CRC chain before its first fragment.
    pub(crate) start_crc: u32,
    /// The position after its last fragment.
    pub(crate) end: u64,
    /// The CRC chain after its last fragment.
    pub(crate) end_crc: u32,
    pub(crate) bytes: Weak<Vec<u8>>,
}

/// A cursor's decoded record: its entries, not all returned yet.
pub(crate) struct Pending {
    pub(crate) first_offset: u64,
    /// Each entry's bytes in `storage`.
    pub(crate) entries: Vec<Range<usize>>,
    pub(crate) storage: Storage,
    /// Each entry's V1 record CRCs, the previous record's as stored and its
    /// own, in step with `entries`; empty for V2.
    pub(crate) checksums: Vec<(u32, u32)>,
}

/// Where a record's bytes are.
#[derive(Clone)]
pub(crate) enum Storage {
    /// In a cached chunk: no copy.
    Chunk(Rc<Chunk>),
    /// Copied together from fragments in several blocks, or from a V1
    /// record across chunks.
    Owned(Rc<Vec<u8>>),
}

impl Storage {
    pub(crate) fn bytes(&self) -> &[u8] {
        match self {
            Storage::Chunk(chunk) => chunk.bytes(),
            Storage::Owned(bytes) => bytes,
        }
    }
}

impl Shared {
    /// The quorum commit offset, `None` without one or once closed.
    pub(crate) fn quorum(&self) -> Option<u64> {
        self.watches.borrow().as_ref().and_then(Watches::quorum)
    }

    /// How far a trim may go (see [`Watches::trim_limit`]); `None` without
    /// an applied watch.
    pub(crate) fn trim_limit(&self) -> Option<u64> {
        self.watches.borrow().as_ref().and_then(Watches::trim_limit)
    }

    /// Restates the segment files the log holds in its metrics.
    pub(crate) fn files_changed(&self) {
        let state = self.state.borrow();
        self.metrics.files(
            state.segments.len(),
            state.spares.len() + usize::from(state.next_file),
            self.options.segment_size,
        );
    }
}

#[cfg(test)]
#[path = "../tests/state/shared.rs"]
mod tests;
