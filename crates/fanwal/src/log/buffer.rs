use std::fmt;

use fanwal_cache::CHUNK_SIZE;

use crate::error::Error;
use crate::log::Permits;
use crate::state::Pending;

/// The memory of one thread's logs: it holds every cached chunk of the logs
/// opened with it and does all their eviction. Cheap to clone (a handle);
/// `!Send`, like a [`Log`](crate::Log).
///
/// Make one per thread over the process's [`Permits`] and give it to each
/// log's builder with [`LogBuilder::buffer`](crate::LogBuilder::buffer). A
/// log opened without one gets a buffer of its own over permits of 64 MiB
/// of its own.
///
/// A buffer takes its minimum from the permits when it is built. Inside
/// that minimum it caches and evicts chunks without touching any atomic.
/// Above it, each 256 KiB chunk takes memory from the permits with one
/// relaxed compare-and-swap, and chunks removed above the minimum (by a
/// trim, a truncate or a closed log) give theirs back. When the permits are
/// out, the buffer evicts one of its own chunks and reuses its memory: the
/// unreferenced chunk with the earliest offset of the log that holds the
/// most, so a log under its fair share keeps its chunks while a busy one
/// churns through its own. If nothing can go, cursors idle past their log's
/// [`cursor_ttl`](crate::LogBuilder::cursor_ttl) give up their refs first.
///
/// Chunks that cursors, entries or a writer hold are never evicted, so a
/// buffer can go over what it took by what is referenced. No buffer ever
/// evicts another's chunks or wakes another thread.
///
/// ```no_run
/// # async fn example() -> Result<(), fanwal::Error> {
/// use fanwal::{Buffer, Log, Permits};
///
/// let permits = Permits::new(256 << 20);
/// let buffer = Buffer::builder(&permits).min(16 << 20).build()?;
/// let first = Log::builder("/data/wal/0").buffer(&buffer).open().await?;
/// let second = Log::builder("/data/wal/1").buffer(&buffer).open().await?;
/// assert!(permits.used() >= 16 << 20);
/// # Ok(())
/// # }
/// ```
#[derive(Clone)]
pub struct Buffer {
    inner: fanwal_cache::Buffer<Pending>,
}

impl Buffer {
    /// A buffer over `permits` whose minimum is two chunks (512 KiB).
    ///
    /// # Errors
    ///
    /// [`Error::InvalidOption`] when the permits have less than that free.
    pub fn new(permits: &Permits) -> Result<Buffer, Error> {
        Buffer::builder(permits).build()
    }

    /// A builder for a buffer over `permits`, to set its minimum.
    pub fn builder(permits: &Permits) -> BufferBuilder {
        BufferBuilder {
            permits: permits.clone(),
            min: 2 * CHUNK_SIZE,
        }
    }

    /// The memory the chunks of every log of the buffer take now. It can be
    /// over what the buffer took from its permits by what is referenced.
    #[must_use]
    pub fn used(&self) -> usize {
        self.inner.used()
    }

    pub(crate) fn inner(&self) -> &fanwal_cache::Buffer<Pending> {
        &self.inner
    }
}

impl fmt::Debug for Buffer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Buffer")
            .field("min", &self.inner.min())
            .field("reserved", &self.inner.reserved())
            .field("used", &self.used())
            .field("logs", &self.inner.caches())
            .finish()
    }
}

/// Builds a [`Buffer`]: [`Buffer::builder`], then its minimum, then
/// [`build`](BufferBuilder::build).
#[must_use = "a builder does nothing until it is built"]
#[derive(Clone, Debug)]
pub struct BufferBuilder {
    permits: Permits,
    min: usize,
}

impl BufferBuilder {
    /// The memory the buffer takes from its permits when it is built and
    /// keeps until it is dropped: inside it, caching and evicting touch no
    /// atomic. Default two chunks (512 KiB).
    pub fn min(mut self, bytes: usize) -> BufferBuilder {
        self.min = bytes;
        self
    }

    /// Builds the buffer, taking its minimum from the permits.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidOption`] when the permits have less than the minimum
    /// free.
    pub fn build(self) -> Result<Buffer, Error> {
        let inner = fanwal_cache::Buffer::new(self.permits.inner(), self.min).ok_or_else(|| {
            Error::InvalidOption {
                name: "min",
                reason: format!(
                    "{} bytes aren't free in permits of {} ({} used)",
                    self.min,
                    self.permits.memory_limit(),
                    self.permits.used()
                ),
            }
        })?;
        Ok(Buffer { inner })
    }
}

#[cfg(test)]
#[path = "../tests/log/buffer.rs"]
mod tests;
