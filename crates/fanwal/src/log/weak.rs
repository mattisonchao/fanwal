use std::fmt;
use std::rc::Weak;

use crate::log::Log;
use crate::state::Shared;

/// A handle to a log that doesn't keep it alive: [`Log::downgrade`].
///
/// A [`Commit`](crate::Commit) that needs the log (to read its head, say)
/// holds a `WeakLog`, not a `Log`: the log holds its `Commit`, so a `Log`
/// in it would keep the log's state alive forever.
///
/// While [`open`](crate::LogBuilder::open) recovers a V1 log it may ask the
/// `Commit` for its commit offset before any `Log` exists, so a `WeakLog`
/// can't reach the log being opened then: [`upgrade`](WeakLog::upgrade)
/// gives `None` (or another log). [`WeakLog::default`] is a `WeakLog` to
/// no log, to start a `Commit` with before the log is open.
#[derive(Clone, Default)]
pub struct WeakLog {
    shared: Weak<Shared>,
}

impl WeakLog {
    pub(crate) fn new(shared: Weak<Shared>) -> WeakLog {
        WeakLog { shared }
    }

    /// A `Log` handle, while anything still holds the log's state: a
    /// `Log`, a [`Cursor`](crate::Cursor), an [`Append`](crate::Append) or
    /// the future of [`Log::wait_durable`]. The log may be closed or
    /// failed: see [`Log::status`]. `None` once they are all dropped.
    #[must_use]
    pub fn upgrade(&self) -> Option<Log> {
        self.shared.upgrade().map(Log::new)
    }
}

impl fmt::Debug for WeakLog {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WeakLog")
            .field("alive", &(self.shared.strong_count() > 0))
            .finish()
    }
}

#[cfg(test)]
#[path = "../tests/log/weak.rs"]
mod tests;
