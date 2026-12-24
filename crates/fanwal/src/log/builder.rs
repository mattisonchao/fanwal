use std::path::PathBuf;
use std::time::Duration;

use fanwal_cache::CHUNK_SIZE;
use fanwal_codec::{BATCH_HEADER_SIZE, BLOCK_SIZE, RecordWriter};
use fanwal_segment::IoMode;

use crate::error::Error;
use crate::log::Log;
use crate::log::{Buffer, CommitWatch, Format, Hooks, HooksSource, Permits};

/// The memory of a log opened without a [`Buffer`]: permits of its own.
pub(crate) const DEFAULT_MEMORY: usize = 64 << 20;

/// The smallest segment: two blocks.
pub(crate) const MIN_SEGMENT_SIZE: u64 = 2 * BLOCK_SIZE as u64;

/// The settings of a log.
#[derive(Clone, Debug)]
pub(crate) struct Options {
    /// A cap on entries below the largest a segment holds.
    pub(crate) max_entry_size: Option<usize>,
    pub(crate) prefetch: usize,
    pub(crate) cursor_ttl: Duration,
    /// [`CHUNK_SIZE`]; unit tests make it smaller to cross chunks sooner.
    pub(crate) chunk_size: usize,
    pub(crate) segment_size: u64,
    pub(crate) recycle_segments: usize,
    pub(crate) io_mode: IoMode,
    /// Where the log's metrics go; none are recorded without it.
    #[cfg(feature = "opentelemetry")]
    pub(crate) meter: Option<nanometer::Meter>,
    /// Attributes every series of the log carries, after `fanwal.log`.
    #[cfg(feature = "opentelemetry")]
    pub(crate) metric_attributes: Vec<opentelemetry::KeyValue>,
    /// The format of the segments the log writes: the one asked for, or,
    /// once open has looked at the disk, the one it resolved.
    pub(crate) format: Format,
    /// The format the builder was given; `None` keeps what is on disk.
    pub(crate) requested_format: Option<Format>,
    /// Where a log open creates starts.
    pub(crate) initial_offset: u64,
    /// The V1 chain seed of a log open creates, or of one that holds no
    /// entry yet; `None` when not given.
    pub(crate) initial_crc: Option<u32>,
    /// The applied offset: the trim limit.
    pub(crate) commit_watch: Option<CommitWatch>,
    /// The applied bytes the automatic trimmer keeps after a segment before
    /// it trims it.
    pub(crate) retain_size: u64,
    /// The quorum commit offset: the barrier.
    pub(crate) quorum_commit_watch: Option<CommitWatch>,
    /// The application's hooks.
    pub(crate) hooks: Option<HooksSource>,
    /// The thread's buffer; without one, `open` makes one of the log's own.
    pub(crate) buffer: Option<Buffer>,
}

impl Default for Options {
    fn default() -> Options {
        Options {
            max_entry_size: None,
            prefetch: 1,
            cursor_ttl: Duration::from_secs(30),
            chunk_size: CHUNK_SIZE,
            segment_size: 64 << 20,
            recycle_segments: 2,
            io_mode: IoMode::Auto,
            #[cfg(feature = "opentelemetry")]
            meter: None,
            #[cfg(feature = "opentelemetry")]
            metric_attributes: Vec::new(),
            format: Format::V2,
            requested_format: None,
            initial_offset: 0,
            initial_crc: None,
            commit_watch: None,
            retain_size: 0,
            quorum_commit_watch: None,
            hooks: None,
            buffer: None,
        }
    }
}

impl Options {
    pub(crate) fn chunk_size_u64(&self) -> u64 {
        self.chunk_size as u64
    }

    /// The length of chunk `index` of a segment: a whole chunk, or what is
    /// left of the segment for its last one.
    pub(crate) fn chunk_len(&self, index: u64) -> usize {
        let start = index * self.chunk_size_u64();
        let left = self.segment_size.saturating_sub(start);
        usize::try_from(left).map_or(self.chunk_size, |left| left.min(self.chunk_size))
    }

    /// The bytes of chunk `index` of the segment being written that may hold
    /// data, when `written` are written: [`chunk_len`](Options::chunk_len),
    /// or a whole chunk when the data goes past the segment size, as in a
    /// file written with a larger one.
    pub(crate) fn tail_chunk_len(&self, index: u64, written: u64) -> usize {
        if written > self.segment_size {
            self.chunk_size
        } else {
            self.chunk_len(index)
        }
    }

    /// The log's buffer: the one it was given, or a new one of its own.
    pub(crate) fn buffer(&mut self) -> Buffer {
        self.buffer
            .get_or_insert_with(|| {
                Buffer::new(&Permits::new(DEFAULT_MEMORY))
                    .expect("new permits have room for a buffer's minimum")
            })
            .clone()
    }

    /// How many chunks recovery keeps to warm the cache: what the buffer has
    /// room for, and at least two.
    pub(crate) fn warm_chunks(&self) -> usize {
        let room = self
            .buffer
            .as_ref()
            .map_or(DEFAULT_MEMORY, |buffer| buffer.inner().room());
        (room / self.chunk_size).max(2)
    }

    /// The largest entry a segment holds: with its 12-byte header in V1,
    /// framed as a batch of one in V2.
    pub(crate) fn largest_entry(&self, format: Format) -> usize {
        let size = usize::try_from(self.segment_size).unwrap_or(usize::MAX);
        match format {
            Format::V1 => size.saturating_sub(fanwal_codec::v1::HEADER_SIZE),
            Format::V2 => {
                // The largest that fits wherever a record starts, by
                // bisection: the framing grows with the entry.
                let fits = |entry: usize| {
                    RecordWriter::max_encoded_len(entry + BATCH_HEADER_SIZE + 10) <= size
                };
                let (mut fitting, mut too_large) = (0, size);
                while too_large - fitting > 1 {
                    let middle = fitting + (too_large - fitting) / 2;
                    if fits(middle) {
                        fitting = middle;
                    } else {
                        too_large = middle;
                    }
                }
                fitting
            }
        }
    }

    /// The largest entry `append` takes: the cap, or what a segment of the
    /// log's format holds.
    pub(crate) fn max_entry(&self) -> usize {
        let largest = self.largest_entry(self.format);
        self.max_entry_size.map_or(largest, |cap| cap.min(largest))
    }

    pub(crate) fn validate(&self) -> Result<(), Error> {
        fn invalid(name: &'static str, reason: String) -> Result<(), Error> {
            Err(Error::InvalidOption { name, reason })
        }
        if self.chunk_size == 0 || !self.chunk_size.is_multiple_of(BLOCK_SIZE) {
            return invalid(
                "chunk_size",
                format!(
                    "{} is not a whole number of {BLOCK_SIZE}-byte blocks",
                    self.chunk_size
                ),
            );
        }
        if self.segment_size < MIN_SEGMENT_SIZE
            || !self.segment_size.is_multiple_of(BLOCK_SIZE as u64)
        {
            return invalid(
                "segment_size",
                format!(
                    "{} is not a whole number of {BLOCK_SIZE}-byte blocks, at least {MIN_SEGMENT_SIZE}",
                    self.segment_size
                ),
            );
        }
        if let Some(format) = self.requested_format {
            // A format that was asked for is checked before anything is
            // made on disk; one kept from the disk once it is read.
            return self.validate_format(format);
        }
        Ok(())
    }

    /// Checks the settings that depend on the format, for `format`.
    pub(crate) fn validate_format(&self, format: Format) -> Result<(), Error> {
        fn invalid(name: &'static str, reason: String) -> Result<(), Error> {
            Err(Error::InvalidOption { name, reason })
        }
        if format == Format::V1 && self.segment_size > u64::from(u32::MAX) {
            return invalid(
                "segment_size",
                format!("{} is 4 GiB or more, too large for V1", self.segment_size),
            );
        }
        if let Some(cap) = self.max_entry_size {
            let largest = self.largest_entry(format);
            if cap == 0 || cap > largest {
                return invalid(
                    "max_entry_size",
                    format!(
                        "{cap} must be at least 1 and at most {largest}, the largest entry a {:?} segment of {} holds",
                        format, self.segment_size
                    ),
                );
            }
        }
        Ok(())
    }
}

/// Builds a [`Log`]: `Log::builder(dir)`, then settings, then
/// [`open`](LogBuilder::open).
///
/// ```no_run
/// # async fn example() -> Result<(), fanwal::Error> {
/// let log = fanwal::Log::builder("/data/wal")
///     .buffer(&fanwal::Buffer::new(&fanwal::Permits::new(16 << 20))?)
///     .segment_size(64 << 20)
///     .open()
///     .await?;
/// # Ok(())
/// # }
/// ```
#[must_use = "a builder does nothing until it is opened"]
#[derive(Clone, Debug)]
pub struct LogBuilder {
    dir: PathBuf,
    options: Options,
}

impl LogBuilder {
    pub(crate) fn new(dir: PathBuf) -> LogBuilder {
        LogBuilder {
            dir,
            options: Options::default(),
        }
    }

    /// Caches the log's chunks in `buffer`, the thread's [`Buffer`], shared
    /// with the other logs of the thread opened with it; see [`Buffer`] for
    /// how they share it. The log gives its chunks back when it closes or
    /// its last handle drops. Default: a buffer of the log's own, over
    /// [`Permits`] of 64 MiB of its own.
    pub fn buffer(mut self, buffer: &Buffer) -> LogBuilder {
        self.options.buffer = Some(buffer.clone());
        self
    }

    /// A cap on the entries `append` takes, below the largest a segment
    /// holds: `segment_size` - 12 in V1, and in V2 about `segment_size` less
    /// the framing of its blocks (7 bytes per 32 KiB block, and a few more).
    /// Default none: the largest a segment holds.
    ///
    /// Opening fails with [`Error::InvalidOption`] for 0 or a cap above the
    /// largest a segment holds.
    pub fn max_entry_size(mut self, bytes: usize) -> LogBuilder {
        self.options.max_entry_size = Some(bytes);
        self
    }

    /// How many chunks a cursor reads ahead when it misses the cache, while
    /// the cache has room. Default 1.
    pub fn prefetch(mut self, chunks: usize) -> LogBuilder {
        self.options.prefetch = chunks;
        self
    }

    /// How long a cursor may sit idle before, when the cache is full, it
    /// gives up its refs. Its next read is then a read from disk if its chunk
    /// was evicted meanwhile. Default 30 s.
    pub fn cursor_ttl(mut self, ttl: Duration) -> LogBuilder {
        self.options.cursor_ttl = ttl;
        self
    }

    /// The cache's unit, 256 KiB outside tests: smaller chunks make tests
    /// cross chunks sooner.
    #[cfg(test)]
    pub(crate) fn chunk_size(mut self, bytes: usize) -> LogBuilder {
        self.options.chunk_size = bytes;
        self
    }

    /// The size of a segment file: a whole number of 32 KiB blocks, at
    /// least 64 KiB. Default 64 MiB. The cache reads a segment in chunks of
    /// 256 KiB; its last chunk may be shorter.
    pub fn segment_size(mut self, bytes: u64) -> LogBuilder {
        self.options.segment_size = bytes;
        self
    }

    /// How many trimmed segment files are kept to be reused by later
    /// segments, instead of creating new files. Default 2.
    pub fn recycle_segments(mut self, count: usize) -> LogBuilder {
        self.options.recycle_segments = count;
        self
    }

    /// Direct or buffered I/O. Default [`IoMode::Auto`].
    pub fn io_mode(mut self, mode: IoMode) -> LogBuilder {
        self.options.io_mode = mode;
        self
    }

    /// Records the log's metrics through `provider`, under the
    /// instrumentation scope `fanwal`. Without a provider the log records
    /// nothing. The provider must come from `opentelemetry` 0.33.1, the
    /// version fanwal uses.
    ///
    /// Counters and up-down counters export through any reader;
    /// histograms (the durations, `fanwal.append.batch.entries` and
    /// `fanwal.cursor.lag`) only through nanometer's `Producer`, which the
    /// application registers with its reader. The metrics and their
    /// attributes are listed in the `metrics` skill.
    ///
    /// ```no_run
    /// # async fn example(provider: &opentelemetry_sdk::metrics::SdkMeterProvider) -> Result<(), fanwal::Error> {
    /// use opentelemetry::KeyValue;
    ///
    /// let log = fanwal::Log::builder("/data/wal")
    ///     .meter_provider(provider)
    ///     .metric_attributes(&[KeyValue::new("shard", "7")])
    ///     .open()
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    #[cfg(feature = "opentelemetry")]
    pub fn meter_provider<P>(mut self, provider: &P) -> LogBuilder
    where
        P: opentelemetry::metrics::MeterProvider + ?Sized,
    {
        self.options.meter = Some(nanometer::Meter::new(provider, crate::metrics::SCOPE));
        self
    }

    /// Attributes every series of the log carries, after `fanwal.log` (the
    /// log's directory). Of a key given twice the last value wins, so
    /// `fanwal.log` here names the log instead of its directory. Replaces
    /// the attributes given before.
    #[cfg(feature = "opentelemetry")]
    pub fn metric_attributes(mut self, attributes: &[opentelemetry::KeyValue]) -> LogBuilder {
        self.options.metric_attributes = attributes.to_vec();
        self
    }

    /// The format of the segments the log writes. Unset, the log keeps the
    /// format of what is on disk, and a new log is [`Format::V2`].
    ///
    /// Opening reads segments of either format. A directory moves from V1
    /// to V2 only, and only when asked: opening a directory that holds only
    /// V1 segments with `V2` seals the V1 segment being written (writes its
    /// index) and writes new segments in V2, while the V1 ones are read
    /// until trimmed. Opening a directory that holds any V2 segment with
    /// `V1` fails with [`Error::InvalidOption`]. Segments of the Go WAL's
    /// format before V1 (see [`Format::V1`]) are read in either format until
    /// trimmed.
    ///
    /// In V1, `segment_size` is below 4 GiB, an entry with its 12-byte
    /// header fits in a segment, and `recycle_segments` doesn't apply.
    pub fn format(mut self, format: Format) -> LogBuilder {
        self.options.format = format;
        self.options.requested_format = Some(format);
        self
    }

    /// The offset of the first entry of a log that [`open`](LogBuilder::open)
    /// creates: a log continues there after a snapshot, say. Default 0.
    ///
    /// A creation parameter: used only when the directory holds no log, and
    /// ignored when one exists. To start an existing log over at an offset,
    /// [`delete`](Log::delete) it and open it again with this.
    pub fn initial_offset(mut self, offset: u64) -> LogBuilder {
        self.options.initial_offset = offset;
        self
    }

    /// The CRC the V1 chain of a new log starts from: the first entry's
    /// record stores it as its previous CRC (the CRC of the entry before
    /// [`initial_offset`](LogBuilder::initial_offset), from a snapshot).
    /// Default 0. V2 ignores it.
    ///
    /// A creation parameter, like `initial_offset`, with one exception: a
    /// V1 log that holds no entry yet has nowhere to keep it, so given
    /// again when such a log is opened, it seeds the chain again. Pass it
    /// on every open until the first append is durable.
    pub fn initial_crc(mut self, crc: u32) -> LogBuilder {
        self.options.initial_crc = Some(crc);
        self
    }

    /// The applied offset: how far the application's state machine has
    /// applied the log, which the application sets as it goes. Default
    /// none.
    ///
    /// It is the trim limit, and with it the log trims itself: one task
    /// waits until the applied offset reaches the last entry of the oldest
    /// sealed segment, then the writer removes the sealed segments whose
    /// entries are all at or below it ([`retain_size`](LogBuilder::retain_size)
    /// can make a segment wait for more applied bytes after it). There is
    /// no timer: a segment waits
    /// to be sealed and applied, so the log may hold about one segment more
    /// than the applied offset needs. [`Log::trim`](crate::Log::trim) never
    /// removes an entry past it either. Without an applied watch the log
    /// trims only when `trim` is called.
    ///
    /// Set it to what is applied, never to the quorum offset, so the log
    /// never lets go of an entry the application does not hold yet; it is
    /// always at or below the
    /// [`quorum_commit_watch`](LogBuilder::quorum_commit_watch).
    ///
    /// Opening fails with [`Error::InvalidOption`] when another open log,
    /// or this one's quorum watch, holds `watch`.
    pub fn commit_watch(mut self, watch: &CommitWatch) -> LogBuilder {
        self.options.commit_watch = Some(watch.clone());
        self
    }

    /// How many applied bytes the automatic trimmer keeps after a segment
    /// before it trims the segment. Default 0: a sealed segment is trimmed
    /// as soon as all its entries are applied.
    ///
    /// For a state machine that makes what it applies durable only later,
    /// when its memtables flush, rather than in
    /// [`Hooks::before_trim`](crate::Hooks::before_trim): set it to the
    /// bytes it can hold unflushed (memtable size × count, plus a margin).
    /// Once that many applied bytes follow a segment, its entries have
    /// certainly left the memtables, and the segment can go.
    ///
    /// The log trims the oldest sealed segment once the entries after its
    /// last one, up to and including the applied offset (see
    /// [`commit_watch`](LogBuilder::commit_watch)), take at least `bytes`;
    /// entries appended but not applied don't count. Segments are still
    /// trimmed whole and oldest first.
    ///
    /// The bytes are segment bytes on disk, record framing included,
    /// counted from what the log knows without reading: record by record
    /// at the starts it indexes (about one per 32 KiB block), so the count
    /// is never more than the real bytes and at most about a block plus a
    /// record less. A segment sealed before the log was opened counts only
    /// what the log has indexed of it (a V2 one nothing until it is read),
    /// so after a reopen the log keeps more until new applied bytes make
    /// up the difference.
    ///
    /// Only the automatic trimmer, which needs an applied watch, keeps
    /// these bytes: [`Log::trim`](crate::Log::trim) stops only at the
    /// applied offset.
    pub fn retain_size(mut self, bytes: u64) -> LogBuilder {
        self.options.retain_size = bytes;
        self
    }

    /// The quorum commit offset: how far a quorum has committed the log,
    /// which the application sets as it learns it. Default none.
    ///
    /// It is the barrier: entries at or below it are committed and never
    /// lost. [`open`](LogBuilder::open) reads it once, without waiting,
    /// when it recovers the last segment: a damaged tail that starts past
    /// it is a write a crash cut short, which open discards (and zeroes);
    /// damage at or below it fails the open with [`Error::Corrupt`]. Without
    /// a quorum watch any damaged tail fails the open. A
    /// [`truncate`](crate::Log::truncate) to a head at or below it fails
    /// with [`Error::BelowCommit`].
    ///
    /// Opening fails with [`Error::InvalidOption`] when another open log,
    /// or this one's applied watch, holds `watch`.
    pub fn quorum_commit_watch(mut self, watch: &CommitWatch) -> LogBuilder {
        self.options.quorum_commit_watch = Some(watch.clone());
        self
    }

    /// What the application does when things happen to the log: see
    /// [`Hooks`]. Default none. The log drops them when it closes.
    pub fn hooks(mut self, hooks: impl Hooks + 'static) -> LogBuilder {
        self.options.hooks = Some(HooksSource::new(hooks));
        self
    }

    /// Opens the log, creating its directory if needed and recovering what
    /// is on disk.
    ///
    /// # Errors
    ///
    /// - [`Error::NoRuntime`] outside a compio runtime.
    /// - [`Error::InvalidOption`] for settings that can't work, or a watch
    ///   another log holds.
    /// - [`Error::Corrupt`] when the data is damaged other than in a tail
    ///   past the quorum commit offset (see
    ///   [`quorum_commit_watch`](LogBuilder::quorum_commit_watch)).
    /// - [`Error::UnsupportedFormat`] for a segment of the format before V1
    ///   after a newer one.
    /// - [`Error::Io`] when the file system fails.
    pub async fn open(self) -> Result<Log, Error> {
        super::open::open(self.dir, self.options).await
    }
}

#[cfg(test)]
#[path = "../tests/log/builder.rs"]
mod tests;
