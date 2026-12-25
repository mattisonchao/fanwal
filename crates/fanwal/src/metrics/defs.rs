//! The name, unit and description of every metric, and the attributes they
//! carry.

/// The instrumentation scope every metric of fanwal is under.
#[cfg(feature = "opentelemetry")]
pub(crate) const SCOPE: &str = "fanwal";

/// The attribute every series carries: the log's directory.
#[cfg(feature = "opentelemetry")]
pub(crate) const LOG: &str = "fanwal.log";
/// Which way bytes moved, on `fanwal.disk.*`: `read` or `write`.
pub(crate) const DIRECTION: &str = "disk.io.direction";
/// Whether a cursor found its chunk cached, on `fanwal.cache.lookups`.
pub(crate) const CACHE_RESULT: &str = "fanwal.cache.result";
/// What went wrong, on `fanwal.append.errors` and `fanwal.trim.errors`.
pub(crate) const ERROR_TYPE: &str = "error.type";
/// What started a trim, on `fanwal.trims`: `manual` (`Log::trim`) or `auto`
/// (the trimmer, with an applied watch).
pub(crate) const TRIM_TRIGGER: &str = "fanwal.trim.trigger";

/// A metric's name, unit and description.
#[cfg_attr(
    not(feature = "opentelemetry"),
    allow(
        dead_code,
        reason = "only the opentelemetry backend reads a definition"
    )
)]
#[derive(Clone, Copy, Debug)]
pub(crate) struct Def {
    pub(crate) name: &'static str,
    /// The UCUM unit. Latencies are always in seconds and ignore it.
    pub(crate) unit: &'static str,
    pub(crate) description: &'static str,
}

pub(crate) const APPEND_DURATION: Def = Def {
    name: "fanwal.append.duration",
    unit: "s",
    description: "Time an append takes, from the call until its entry is durable",
};
pub(crate) const APPEND_BYTES: Def = Def {
    name: "fanwal.append.bytes",
    unit: "By",
    description: "Bytes of the entries written to disk",
};
pub(crate) const APPEND_ENTRIES: Def = Def {
    name: "fanwal.append.entries",
    unit: "{entry}",
    description: "Entries written to disk",
};
pub(crate) const APPEND_BATCH_ENTRIES: Def = Def {
    name: "fanwal.append.batch.entries",
    unit: "{entry}",
    description: "Entries in each record the writer wrote: how much it batched",
};
pub(crate) const APPEND_ERRORS: Def = Def {
    name: "fanwal.append.errors",
    unit: "{error}",
    description: "Appends that failed, by what went wrong",
};
pub(crate) const DISK_IO: Def = Def {
    name: "fanwal.disk.io",
    unit: "By",
    description: "Bytes the log read from and wrote to its segment files",
};
pub(crate) const DISK_OPERATIONS: Def = Def {
    name: "fanwal.disk.operations",
    unit: "{operation}",
    description: "Reads and writes the log made to its segment files",
};
pub(crate) const DISK_WRITE_DURATION: Def = Def {
    name: "fanwal.disk.write.duration",
    unit: "s",
    description: "Time a write of a record takes, its sync included",
};
pub(crate) const DISK_SYNC_DURATION: Def = Def {
    name: "fanwal.disk.sync.duration",
    unit: "s",
    description: "Time a sync of the log's directory takes, after segment files are removed or renamed",
};
pub(crate) const DISK_SIZE: Def = Def {
    name: "fanwal.disk.size",
    unit: "By",
    description: "Bytes of the log's segment files, spares and the next file made ready included",
};
pub(crate) const SEGMENTS: Def = Def {
    name: "fanwal.segments",
    unit: "{segment}",
    description: "Segments the log holds, not counting spares",
};
pub(crate) const CURSORS_OPEN: Def = Def {
    name: "fanwal.cursors.open",
    unit: "{cursor}",
    description: "Cursors opened and not yet dropped",
};
pub(crate) const CURSOR_READ_BYTES: Def = Def {
    name: "fanwal.cursor.read.bytes",
    unit: "By",
    description: "Bytes of the entries cursors returned",
};
pub(crate) const CURSOR_READ_ENTRIES: Def = Def {
    name: "fanwal.cursor.read.entries",
    unit: "{entry}",
    description: "Entries cursors returned",
};
pub(crate) const CURSOR_LAG: Def = Def {
    name: "fanwal.cursor.lag",
    unit: "{entry}",
    description: "Entries between the one a cursor returned and the head",
};
pub(crate) const CACHE_USAGE: Def = Def {
    name: "fanwal.cache.usage",
    unit: "By",
    description: "Memory the log's own cached chunks take",
};
pub(crate) const CACHE_LIMIT: Def = Def {
    name: "fanwal.cache.limit",
    unit: "By",
    description: "Memory the permits of the log's buffer hold for every buffer over them",
};
pub(crate) const CACHE_LOOKUPS: Def = Def {
    name: "fanwal.cache.lookups",
    unit: "{lookup}",
    description: "Chunks cursors looked for in the cache, by whether they were there",
};
pub(crate) const CACHE_PREFETCHES: Def = Def {
    name: "fanwal.cache.prefetches",
    unit: "{chunk}",
    description: "Chunks read from disk ahead of the cursors",
};
pub(crate) const CACHE_EVICTIONS: Def = Def {
    name: "fanwal.cache.evictions",
    unit: "{chunk}",
    description: "Chunks evicted from the cache to make room",
};
pub(crate) const TRIMS: Def = Def {
    name: "fanwal.trims",
    unit: "{trim}",
    description: "Trims that succeeded, by what started them",
};
pub(crate) const TRIM_ERRORS: Def = Def {
    name: "fanwal.trim.errors",
    unit: "{error}",
    description: "Automatic trims that failed, by what went wrong: before_trim, or the log's error",
};
pub(crate) const TRUNCATES: Def = Def {
    name: "fanwal.truncates",
    unit: "{truncate}",
    description: "Truncates and resets that succeeded",
};
pub(crate) const WRITE_RECOVERIES: Def = Def {
    name: "fanwal.write.recoveries",
    unit: "{recovery}",
    description: "Times the log recovered from a failed write or sync: it cut its segment back to the last durable entry and took appends again",
};
pub(crate) const INDEX_ERRORS: Def = Def {
    name: "fanwal.index.errors",
    unit: "{error}",
    description: "V1 index files that failed to write; an open rebuilds them from their segments",
};
pub(crate) const RECOVERY_DURATION: Def = Def {
    name: "fanwal.recovery.duration",
    unit: "s",
    description: "Time opening a log takes, recovery of its last segment included",
};
