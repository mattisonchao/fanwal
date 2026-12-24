use std::path::PathBuf;
use std::time::Duration;

use fanwal_codec::{BATCH_HEADER_SIZE, BLOCK_SIZE, RecordWriter};
use fanwal_segment::IoMode;

use crate::error::Error;
use crate::log::Log;
use crate::log::{Cache, Commit, CommitSource, CommitWatch, Format};

/// The settings of a log.
#[derive(Clone, Debug)]
pub(crate) struct Options {
    pub(crate) memory_limit: usize,
    pub(crate) max_entry_size: usize,
    pub(crate) prefetch: usize,
    pub(crate) cursor_ttl: Duration,
    pub(crate) chunk_size: usize,
    pub(crate) segment_size: u64,
    pub(crate) recycle_segments: usize,
    pub(crate) io_mode: IoMode,
    pub(crate) sync: bool,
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
    /// The quorum commit offset: the barrier.
    pub(crate) quorum_commit_watch: Option<CommitWatch>,
    pub(crate) commit: Option<CommitSource>,
    /// A cache shared with other logs, which replaces `memory_limit`.
    pub(crate) cache: Option<Cache>,
}

impl Default for Options {
    fn default() -> Options {
        Options {
            memory_limit: 64 << 20,
            max_entry_size: 1 << 20,
            prefetch: 1,
            cursor_ttl: Duration::from_secs(30),
            chunk_size: 256 << 10,
            segment_size: 64 << 20,
            recycle_segments: 2,
            io_mode: IoMode::Auto,
            sync: true,
            #[cfg(feature = "opentelemetry")]
            meter: None,
            #[cfg(feature = "opentelemetry")]
            metric_attributes: Vec::new(),
            format: Format::V2,
            requested_format: None,
            initial_offset: 0,
            initial_crc: None,
            commit_watch: None,
            quorum_commit_watch: None,
            commit: None,
            cache: None,
        }
    }
}

impl Options {
    pub(crate) fn chunk_size_u64(&self) -> u64 {
        self.chunk_size as u64
    }

    /// The memory the log's cache may take: the shared cache's limit, or
    /// `memory_limit`.
    pub(crate) fn cache_limit(&self) -> usize {
        self.cache
            .as_ref()
            .map_or(self.memory_limit, Cache::memory_limit)
    }

    /// How many chunks recovery keeps to warm the cache: what the cache has
    /// room for, and at least two.
    pub(crate) fn warm_chunks(&self) -> usize {
        let room = match &self.cache {
            Some(cache) => cache.memory_limit().saturating_sub(cache.used()),
            None => self.memory_limit,
        };
        (room / self.chunk_size).max(2)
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
        if self.segment_size < 2 * self.chunk_size_u64()
            || !self.segment_size.is_multiple_of(self.chunk_size_u64())
        {
            return invalid(
                "segment_size",
                format!(
                    "{} is not a whole number of chunks of {}, at least two",
                    self.segment_size, self.chunk_size
                ),
            );
        }
        if self.cache_limit() < 2 * self.chunk_size {
            return invalid(
                if self.cache.is_some() {
                    "cache"
                } else {
                    "memory_limit"
                },
                format!(
                    "{} is less than two chunks of {}",
                    self.cache_limit(),
                    self.chunk_size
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
        if format == Format::V1 {
            if self.segment_size > u64::from(u32::MAX) {
                return invalid(
                    "segment_size",
                    format!("{} is 4 GiB or more, too large for V1", self.segment_size),
                );
            }
            let framed = self.max_entry_size as u64 + fanwal_codec::v1::HEADER_SIZE as u64;
            if self.max_entry_size == 0 || framed > self.segment_size {
                return invalid(
                    "max_entry_size",
                    format!(
                        "{} must be at least 1 and, with its 12-byte header, at most segment_size {}",
                        self.max_entry_size, self.segment_size
                    ),
                );
            }
            return Ok(());
        }
        let largest = RecordWriter::max_encoded_len(self.max_entry_size + BATCH_HEADER_SIZE + 10);
        if self.max_entry_size == 0 || largest as u64 > self.segment_size / 4 {
            return invalid(
                "max_entry_size",
                format!(
                    "{} must be at least 1 and, framed, at most a quarter of segment_size {}",
                    self.max_entry_size, self.segment_size
                ),
            );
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
///     .memory_limit(16 << 20)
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

    /// All the log's memory: cached chunks, shared by every cursor. Default
    /// 64 MiB. Chunks that cursors or entries hold can take it over the
    /// limit; nothing else does. Ignored when the log is given a shared
    /// [`cache`](LogBuilder::cache).
    pub fn memory_limit(mut self, bytes: usize) -> LogBuilder {
        self.options.memory_limit = bytes;
        self
    }

    /// Reads through `cache`, a memory budget shared with other logs of the
    /// thread, instead of a cache of its own; [`memory_limit`](LogBuilder::memory_limit)
    /// is then ignored. The log keeps its own chunks in it and gives them
    /// back when it closes or its last handle drops; see [`Cache`] for how
    /// the logs share it. Default none: a cache of the log's own.
    ///
    /// Opening fails with [`Error::InvalidOption`] when the cache's limit is
    /// less than two of this log's chunks.
    pub fn cache(mut self, cache: &Cache) -> LogBuilder {
        self.options.cache = Some(cache.clone());
        self
    }

    /// The largest entry `append` takes. Default 1 MiB; framed, at most a
    /// quarter of `segment_size`.
    pub fn max_entry_size(mut self, bytes: usize) -> LogBuilder {
        self.options.max_entry_size = bytes;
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

    /// The cache's unit, a whole number of 32 KiB blocks. Default 256 KiB.
    pub fn chunk_size(mut self, bytes: usize) -> LogBuilder {
        self.options.chunk_size = bytes;
        self
    }

    /// The size of a segment file, a whole number of chunks. Default 64 MiB.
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

    /// Whether an append resolves only once its entry is on disk. Default
    /// `true`; with `false`, once it is written.
    pub fn sync(mut self, sync: bool) -> LogBuilder {
        self.options.sync = sync;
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
    /// It is the trim limit: [`Log::trim`](crate::Log::trim) never removes
    /// an entry past it. Set it to what is applied, never to the quorum
    /// offset, so the log never lets go of an entry the application does
    /// not hold yet; it is always at or below the
    /// [`quorum_commit_watch`](LogBuilder::quorum_commit_watch).
    ///
    /// Opening fails with [`Error::InvalidOption`] when another open log,
    /// or this one's quorum watch, holds `watch`.
    pub fn commit_watch(mut self, watch: &CommitWatch) -> LogBuilder {
        self.options.commit_watch = Some(watch.clone());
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

    /// The application's [`Commit`]: how far it has committed the log, and
    /// what it does before committed entries are trimmed. Default none.
    ///
    /// With one, the log trims itself each time a segment is sealed: it
    /// deletes the sealed segments whose entries are all at or below the
    /// commit offset, after [`Commit::before_trim`] succeeds (see
    /// [`Commit`]). Without one, only [`Log::trim`] trims.
    pub fn commit<C: Commit + 'static>(mut self, commit: C) -> LogBuilder {
        self.options.commit = Some(CommitSource::new(commit));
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
