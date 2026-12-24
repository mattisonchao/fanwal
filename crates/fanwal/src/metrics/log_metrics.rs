use crate::error::Error;
use crate::metrics::defs::{
    APPEND_BATCH_ENTRIES, APPEND_BYTES, APPEND_DURATION, APPEND_ENTRIES, APPEND_ERRORS,
    CACHE_LIMIT, CACHE_LOOKUPS, CACHE_PREFETCHES, CACHE_RESULT, CURSOR_LAG, CURSOR_READ_BYTES,
    CURSOR_READ_ENTRIES, CURSORS_OPEN, DIRECTION, DISK_IO, DISK_OPERATIONS, DISK_SIZE,
    DISK_SYNC_DURATION, DISK_WRITE_DURATION, ERROR_TYPE, INDEX_ERRORS, RECOVERY_DURATION, SEGMENTS,
    TRIM_ERRORS, TRIM_TRIGGER, TRIMS, TRUNCATES, WRITE_RECOVERIES,
};
use crate::metrics::errors::Errors;
use crate::metrics::{Amount, Counter, Histogram, Latency, Meter};

/// The handles a log records with, made when it opens. The cache's own are
/// in [`LogCache`](crate::metrics::LogCache).
#[derive(Debug)]
pub(crate) struct LogMetrics {
    pub(crate) append_duration: Latency,
    append_bytes: Counter,
    append_entries: Counter,
    append_batch_entries: Histogram,
    append_errors: Errors,
    disk_read: Io,
    disk_write: Io,
    pub(crate) disk_write_duration: Latency,
    pub(crate) disk_sync_duration: Latency,
    disk_size: Amount,
    segments: Amount,
    cursors_open: Amount,
    cursor_read_bytes: Counter,
    cursor_read_entries: Counter,
    cursor_lag: Histogram,
    cache_limit: Amount,
    cache_hits: Counter,
    cache_misses: Counter,
    cache_prefetches: Counter,
    manual_trims: Counter,
    auto_trims: Counter,
    auto_trim_errors: Errors,
    before_trim_errors: Counter,
    truncates: Counter,
    index_errors: Counter,
    write_recoveries: Counter,
    pub(crate) recovery_duration: Latency,
}

impl LogMetrics {
    /// The handles of a log whose buffer's permits hold `memory_limit` bytes.
    pub(crate) fn new(meter: &Meter, memory_limit: usize) -> LogMetrics {
        let cache_limit = meter.amount(&CACHE_LIMIT);
        cache_limit.set(i64::try_from(memory_limit).unwrap_or(i64::MAX));
        LogMetrics {
            append_duration: meter.latency(&APPEND_DURATION),
            append_bytes: meter.counter(&APPEND_BYTES, &[]),
            append_entries: meter.counter(&APPEND_ENTRIES, &[]),
            append_batch_entries: meter.histogram(&APPEND_BATCH_ENTRIES),
            append_errors: Errors::new(meter, &APPEND_ERRORS),
            disk_read: Io::new(meter, "read"),
            disk_write: Io::new(meter, "write"),
            disk_write_duration: meter.latency(&DISK_WRITE_DURATION),
            disk_sync_duration: meter.latency(&DISK_SYNC_DURATION),
            disk_size: meter.amount(&DISK_SIZE),
            segments: meter.amount(&SEGMENTS),
            cursors_open: meter.amount(&CURSORS_OPEN),
            cursor_read_bytes: meter.counter(&CURSOR_READ_BYTES, &[]),
            cursor_read_entries: meter.counter(&CURSOR_READ_ENTRIES, &[]),
            cursor_lag: meter.histogram(&CURSOR_LAG),
            cache_limit,
            cache_hits: meter.counter(&CACHE_LOOKUPS, &[(CACHE_RESULT, "hit")]),
            cache_misses: meter.counter(&CACHE_LOOKUPS, &[(CACHE_RESULT, "miss")]),
            cache_prefetches: meter.counter(&CACHE_PREFETCHES, &[]),
            manual_trims: meter.counter(&TRIMS, &[(TRIM_TRIGGER, "manual")]),
            auto_trims: meter.counter(&TRIMS, &[(TRIM_TRIGGER, "auto")]),
            auto_trim_errors: Errors::new(meter, &TRIM_ERRORS),
            before_trim_errors: meter.counter(&TRIM_ERRORS, &[(ERROR_TYPE, "before_trim")]),
            truncates: meter.counter(&TRUNCATES, &[]),
            index_errors: meter.counter(&INDEX_ERRORS, &[]),
            write_recoveries: meter.counter(&WRITE_RECOVERIES, &[]),
            recovery_duration: meter.latency(&RECOVERY_DURATION),
        }
    }

    /// The writer wrote a record of `entries` appended entries, `bytes` of
    /// them.
    pub(crate) fn appended(&self, entries: usize, bytes: usize) {
        self.append_entries.add(entries as u64);
        self.append_bytes.add(bytes as u64);
        self.append_batch_entries.record(entries as u64);
    }

    /// An append failed with `error`.
    pub(crate) fn append_failed(&self, error: &Error) {
        self.append_errors.count(error);
    }

    /// The log read `bytes` from a segment file, in `reads` requests.
    pub(crate) fn disk_read(&self, reads: u64, bytes: u64) {
        self.disk_read.add(reads, bytes);
    }

    /// The log wrote `bytes` to a segment file, in one request.
    pub(crate) fn disk_written(&self, bytes: usize) {
        self.disk_write.add(1, bytes as u64);
    }

    /// The log now holds `segments` segment files and `spares` spare ones,
    /// each `segment_size` bytes.
    pub(crate) fn files(&self, segments: usize, spares: usize, segment_size: u64) {
        let files = segments + spares;
        let bytes = (files as u64).saturating_mul(segment_size);
        self.segments.set(segments as i64);
        self.disk_size.set(i64::try_from(bytes).unwrap_or(i64::MAX));
    }

    pub(crate) fn cursor_opened(&self) {
        self.cursors_open.add(1);
    }

    pub(crate) fn cursor_dropped(&self) {
        self.cursors_open.add(-1);
    }

    /// A cursor returned an entry of `bytes`, `lag` entries behind the head.
    pub(crate) fn cursor_read(&self, bytes: usize, lag: u64) {
        self.cursor_read_entries.add(1);
        self.cursor_read_bytes.add(bytes as u64);
        self.cursor_lag.record(lag);
    }

    /// A cursor found the chunk it looked for in the cache.
    pub(crate) fn cache_hit(&self) {
        self.cache_hits.add(1);
    }

    /// A cursor looked for a chunk the cache didn't have.
    pub(crate) fn cache_miss(&self) {
        self.cache_misses.add(1);
    }

    pub(crate) fn prefetched(&self) {
        self.cache_prefetches.add(1);
    }

    /// A trim started by `trigger` succeeded.
    pub(crate) fn trimmed(&self, trigger: Trigger) {
        match trigger {
            Trigger::Manual => self.manual_trims.add(1),
            Trigger::Auto => self.auto_trims.add(1),
        }
    }

    /// An automatic trim failed with `error` while removing files.
    pub(crate) fn auto_trim_failed(&self, error: &Error) {
        self.auto_trim_errors.count(error);
    }

    /// The application's `before_trim` failed: an automatic trim skipped.
    pub(crate) fn before_trim_failed(&self) {
        self.before_trim_errors.add(1);
    }

    pub(crate) fn truncated(&self) {
        self.truncates.add(1);
    }

    /// Writing a V1 index file failed; the log goes on without it.
    pub(crate) fn index_write_failed(&self) {
        self.index_errors.add(1);
    }

    /// The log recovered from a failed write: it takes appends again.
    pub(crate) fn write_recovered(&self) {
        self.write_recoveries.add(1);
    }

    /// The log closed: it takes its share of what it held back out. Open
    /// cursors keep theirs until they are dropped.
    pub(crate) fn closed(&self) {
        self.disk_size.set(0);
        self.segments.set(0);
        self.cache_limit.set(0);
    }
}

/// What started a trim, the `fanwal.trim.trigger` of `fanwal.trims`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Trigger {
    /// `Log::trim`.
    Manual,
    /// The trimmer, with an applied watch.
    Auto,
}

/// The bytes and requests of one direction of I/O.
#[derive(Debug)]
struct Io {
    bytes: Counter,
    operations: Counter,
}

impl Io {
    fn new(meter: &Meter, direction: &'static str) -> Io {
        Io {
            bytes: meter.counter(&DISK_IO, &[(DIRECTION, direction)]),
            operations: meter.counter(&DISK_OPERATIONS, &[(DIRECTION, direction)]),
        }
    }

    fn add(&self, operations: u64, bytes: u64) {
        self.operations.add(operations);
        self.bytes.add(bytes);
    }
}

#[cfg(test)]
#[path = "../tests/metrics/log_metrics.rs"]
mod tests;
