//! A fan-out append-only log for [compio]: one writer, many cursors, direct
//! I/O.
//!
//! A [`Log`] lives on one compio thread. The writer appends encoded entries;
//! each [`append`](Log::append) copies its bytes into the open batch at once
//! and resolves to the entry's offset once it is durable. The log batches by
//! itself: one coroutine writes whatever arrived while the previous write was
//! in flight, with direct I/O where the file system supports it.
//!
//! Any number of [`Cursor`]s, opened and dropped at any time, read from one
//! cache shared by the whole log. Every cursor holds a ref on the chunk with
//! its next entry; when the cache is full it evicts the unreferenced chunk
//! with the earliest offset, so a slow cursor reads from disk and the writer
//! is never blocked.
//!
//! Logs of one thread (a log per shard, say) can share one memory budget, a
//! [`Cache`] given to each with [`LogBuilder::cache`]: each keeps its own
//! chunks, and when it is full the log holding the most memory gives one up.
//!
//! ```no_run
//! # async fn example(encoded: &[u8], from: u64) -> Result<(), fanwal::Error> {
//! use fanwal::Log;
//!
//! let log = Log::builder("/data/wal").memory_limit(64 << 20).open().await?;
//!
//! // Copied now; resolves once durable.
//! let offset = log.append(encoded).await?.offset;
//!
//! let mut cursor = log.cursor(from)?;
//! while let Some(entry) = cursor.next().await? {
//!     println!("{}: {} bytes", entry.offset(), entry.len());
//! #   break;
//! }
//!
//! // Deletes the segments below by hand; with a `Commit` the log also
//! // trims itself up to the commit offset (`LogBuilder::commit`).
//! log.trim(offset).await?;
//! # Ok(())
//! # }
//! ```
//!
//! A log exports metrics through OpenTelemetry once its builder is given a
//! meter provider ([`LogBuilder::meter_provider`]). That is the
//! `opentelemetry` feature, on by default; with `default-features = false`
//! the builder has no such method and fanwal depends on neither
//! `opentelemetry` nor `nanometer`. The metrics are listed in the `metrics`
//! skill of the repository.
//!
//! The code is laid out by path: `log/` (the handle, builder and opening),
//! `write/` (the writer coroutine), `read/` (cursors, entries and chunk
//! loads), `state/` (what they share) and `metrics/` (the handles they
//! record with).
//!
//! [compio]: https://github.com/compio-rs/compio

mod error;
mod log;
mod metrics;
mod read;
mod state;
#[cfg(test)]
#[path = "tests/support.rs"]
mod testing;
mod write;

pub use error::Error;
pub use fanwal_segment::IoMode;
pub use log::{
    Append, Cache, Commit, CommitWatch, Format, Log, LogBuilder, LogStatus, Recovery, WeakLog,
    remove,
};
pub use read::{Cursor, Entry, EntryMeta};
