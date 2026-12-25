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
//! cache of 256 KiB chunks shared by the whole log. Every cursor holds a ref
//! on the chunk with its next entry; when memory runs out the unreferenced
//! chunk with the earliest offset is evicted, so a slow cursor reads from
//! disk and the writer is never blocked.
//!
//! Memory is one [`Permits`] counter for the process and one [`Buffer`] per
//! thread, given to each log of the thread with [`LogBuilder::buffer`]: the
//! buffer holds every cached chunk of its logs and does all eviction, taking
//! memory from the permits only above its minimum.
//!
//! ```no_run
//! # async fn example(encoded: &[u8], from: u64) -> Result<(), fanwal::Error> {
//! use fanwal::Log;
//!
//! let log = Log::builder("/data/wal").open().await?;
//!
//! // Copied now; resolves once durable.
//! let offset = log.append(log.next_offset(), encoded).await?.offset;
//!
//! let mut cursor = log.cursor(from)?;
//! while let Some(entry) = cursor.next().await? {
//!     println!("{}: {} bytes", entry.offset(), entry.len());
//! #   break;
//! }
//!
//! // Deletes the segments below by hand; with an applied watch the log
//! // also trims itself up to it (`LogBuilder::commit_watch`).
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
    Append, Buffer, BufferBuilder, CommitSubscription, CommitWatch, Format, Hooks, Log, LogBuilder,
    Permits, Recovery, SealedSegment, remove,
};
pub use read::{Cursor, Entry, EntryMeta};
