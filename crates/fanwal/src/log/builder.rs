use std::path::PathBuf;
use std::time::Duration;

use fanwal_codec::{BATCH_HEADER_SIZE, BLOCK_SIZE, RecordWriter};
use fanwal_segment::IoMode;

use crate::error::Error;
use crate::log::Log;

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
        }
    }
}

impl Options {
    pub(crate) fn chunk_size_u64(&self) -> u64 {
        self.chunk_size as u64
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
        if self.memory_limit < 2 * self.chunk_size {
            return invalid(
                "memory_limit",
                format!(
                    "{} is less than two chunks of {}",
                    self.memory_limit, self.chunk_size
                ),
            );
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
    /// limit; nothing else does.
    pub fn memory_limit(mut self, bytes: usize) -> LogBuilder {
        self.options.memory_limit = bytes;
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

    /// Opens the log, creating its directory if needed and recovering what
    /// is on disk.
    ///
    /// # Errors
    ///
    /// - [`Error::NoRuntime`] outside a compio runtime.
    /// - [`Error::InvalidOption`] for settings that can't work.
    /// - [`Error::Corrupt`] when the data is damaged other than at its tail.
    /// - [`Error::Io`] when the file system fails.
    pub async fn open(self) -> Result<Log, Error> {
        super::open::open(self.dir, self.options).await
    }
}
