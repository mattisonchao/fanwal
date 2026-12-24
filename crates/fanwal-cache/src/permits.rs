use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

/// The memory every [`Buffer`](crate::Buffer) of a process may take above
/// its minimum: one counter of free bytes, shared by every thread. Cheap to
/// clone; `Send` and `Sync`.
///
/// It is the one atomic in fanwal, and buffers touch it only above their
/// minimum: to take memory for a chunk, or to give back what a removed
/// chunk freed. Every update is relaxed: the counter guards no other
/// memory, only how much of it is taken.
#[derive(Clone)]
pub struct Permits {
    inner: Arc<Inner>,
}

struct Inner {
    limit: usize,
    free: AtomicUsize,
}

impl Permits {
    /// Permits for `limit` bytes, all free.
    #[must_use]
    pub fn new(limit: usize) -> Permits {
        Permits {
            inner: Arc::new(Inner {
                limit,
                free: AtomicUsize::new(limit),
            }),
        }
    }

    /// The bytes there are in all, as given to [`Permits::new`].
    #[must_use]
    pub fn limit(&self) -> usize {
        self.inner.limit
    }

    /// The bytes buffers have taken: their minimums and what they took
    /// above them.
    #[must_use]
    pub fn used(&self) -> usize {
        self.inner.limit - self.free()
    }

    /// The bytes no buffer has taken.
    #[must_use]
    pub fn free(&self) -> usize {
        self.inner.free.load(Ordering::Relaxed)
    }

    /// Takes exactly `bytes`, if that many are free.
    #[must_use]
    pub fn take_exact(&self, bytes: usize) -> bool {
        self.take(bytes, bytes).is_some()
    }

    /// Takes at least `at_least` bytes and up to `at_most`, as many as are
    /// free, with one compare-and-swap unless another thread races it.
    /// Returns how many it took, or `None` when fewer than `at_least` are
    /// free.
    #[must_use]
    pub fn take(&self, at_least: usize, at_most: usize) -> Option<usize> {
        let mut free = self.free();
        loop {
            if free < at_least {
                return None;
            }
            let taken = free.min(at_most.max(at_least));
            match self.inner.free.compare_exchange_weak(
                free,
                free - taken,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return Some(taken),
                // Another thread took or gave meanwhile: try again with
                // what is free now.
                Err(now) => free = now,
            }
        }
    }

    /// Gives back `bytes` taken before.
    pub fn give(&self, bytes: usize) {
        if bytes > 0 {
            self.inner.free.fetch_add(bytes, Ordering::Relaxed);
        }
    }
}

impl fmt::Debug for Permits {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Permits")
            .field("limit", &self.limit())
            .field("used", &self.used())
            .finish()
    }
}

#[cfg(test)]
#[path = "tests/permits.rs"]
mod tests;
