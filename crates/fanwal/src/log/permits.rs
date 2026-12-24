use std::fmt;

/// The memory for cached chunks that every [`Buffer`](crate::Buffer) of a
/// process shares: one counter of free bytes. Cheap to clone (a handle);
/// `Send` and `Sync`, so one `Permits` made at startup goes to every
/// thread.
///
/// Each thread's [`Buffer`](crate::Buffer) takes its minimum from the
/// permits once, when it is built, and more only while it holds more than
/// its minimum: one relaxed compare-and-swap per 256 KiB chunk. Chunks it
/// removes above its minimum go back. Memory never moves between threads
/// otherwise: when the permits run out, a buffer evicts its own chunks and
/// reuses their memory.
///
/// The permits count what buffers take, not what is referenced: chunks a
/// cursor, an entry or a writer holds are never evicted, so a buffer can
/// hold more than it took, and the limit is soft.
///
/// ```no_run
/// # async fn example() -> Result<(), fanwal::Error> {
/// use fanwal::{Buffer, Log, Permits};
///
/// // At startup, for the whole process:
/// let permits = Permits::new(1 << 30);
///
/// // On each thread, one buffer for all its logs:
/// let buffer = Buffer::new(&permits)?;
/// let first = Log::builder("/data/wal/0").buffer(&buffer).open().await?;
/// let second = Log::builder("/data/wal/1").buffer(&buffer).open().await?;
/// # Ok(())
/// # }
/// ```
#[derive(Clone)]
pub struct Permits {
    inner: fanwal_cache::Permits,
}

impl Permits {
    /// Permits for `memory_limit` bytes, all free.
    #[must_use]
    pub fn new(memory_limit: usize) -> Permits {
        Permits {
            inner: fanwal_cache::Permits::new(memory_limit),
        }
    }

    /// The memory every buffer together may take, as given to
    /// [`Permits::new`].
    #[must_use]
    pub fn memory_limit(&self) -> usize {
        self.inner.limit()
    }

    /// The memory buffers have taken: their minimums, and what they took
    /// above them.
    #[must_use]
    pub fn used(&self) -> usize {
        self.inner.used()
    }

    pub(crate) fn inner(&self) -> &fanwal_cache::Permits {
        &self.inner
    }
}

impl fmt::Debug for Permits {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Permits")
            .field("memory_limit", &self.memory_limit())
            .field("used", &self.used())
            .finish()
    }
}

#[cfg(test)]
#[path = "../tests/log/permits.rs"]
mod tests;
